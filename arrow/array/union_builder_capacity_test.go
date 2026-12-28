// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package array

import (
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type unionDimensions struct {
	public, typeCodes, offsets int
}

// The legacy int32 buffer reports byte capacity; the typed buffer reports
// element capacity. Normalize both to elements without inspecting storage.
func unionDimensionCapacities(b UnionBuilder) unionDimensions {
	switch x := b.(type) {
	case *DenseUnionBuilder:
		offsets := x.offsetsBuilder.Cap()
		if _, legacy := any(x.offsetsBuilder).(*int32BufferBuilder); legacy {
			offsets /= arrow.Int32SizeBytes
		}
		return unionDimensions{b.Cap(), x.typesBuilder.Cap(), offsets}
	case *SparseUnionBuilder:
		return unionDimensions{b.Cap(), x.typesBuilder.Cap(), 0}
	default:
		panic("unexpected union builder")
	}
}

func TestUnionBuilderReserveDoesNotGrow(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	for _, dense := range []bool{false, true} {
		t.Run(fmt.Sprintf("dense=%t", dense), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			var b UnionBuilder
			if dense {
				b = NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
			} else {
				b = NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
			}
			defer b.Release()
			capacities := func() unionDimensions { return unionDimensionCapacities(b) }
			appendValue := func(v int32) {
				b.Append(7)
				b.Child(0).(*Int32Builder).Append(v)
			}
			reserveAndAppend := func(label string, n, start int) {
				t.Helper()
				beforeLen := b.Len()
				b.Reserve(n)
				want := capacities()
				assert.GreaterOrEqual(t, want.public, beforeLen+n, "%s public capacity", label)
				assert.GreaterOrEqual(t, want.typeCodes, beforeLen+n, "%s type-code capacity", label)
				if dense {
					assert.GreaterOrEqual(t, want.offsets, beforeLen+n, "%s offset capacity", label)
				}
				changed := false
				for i := 0; i < n; i++ {
					appendValue(int32(start + i))
					got := capacities()
					if got != want && !changed {
						t.Errorf("%s append %d: capacity changed from %+v to %+v", label, i+1, want, got)
						changed = true
					}
				}
				require.Equal(t, beforeLen+n, b.Len())
			}
			checkValues := func(a Union, count, start int) {
				t.Helper()
				require.NoError(t, a.ValidateFull())
				require.Equal(t, count, a.Len())
				child := a.Field(0).(*Int32)
				require.Equal(t, count, child.Len())
				for i := 0; i < count; i++ {
					require.Equal(t, arrow.UnionTypeCode(7), a.TypeCode(i))
					require.Zero(t, a.ChildID(i))
					require.Equal(t, int32(start+i), child.Value(i))
					if dense {
						require.Equal(t, int32(i), a.(*DenseUnion).ValueOffset(i))
					}
				}
			}
			for i := 0; i < 70; i++ {
				appendValue(int32(i))
			}
			reserveAndAppend("nonempty", 100, 70)
			first := b.NewArray().(Union)
			defer first.Release()
			checkValues(first, 170, 0)
			require.Zero(t, b.Len())
			assert.Equal(t, unionDimensions{}, capacities(), "after NewArray")
			reserveAndAppend("reuse", 8, 1000)
			second := b.NewArray().(Union)
			defer second.Release()
			checkValues(second, 8, 1000)
			checkValues(first, 170, 0)
			require.Zero(t, b.Len())
			assert.Equal(t, unionDimensions{}, capacities(), "after second NewArray")
		})
	}
}

func TestUnionBuilderCapacityBoundariesAndCheckpoint(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	for _, dense := range []bool{false, true} {
		t.Run(fmt.Sprintf("dense=%t", dense), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			var b UnionBuilder
			if dense {
				b = NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
			} else {
				b = NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
			}
			defer b.Release()
			appendValue := func(v int32) {
				b.Append(7)
				b.Child(0).(*Int32Builder).Append(v)
			}

			b.Reserve(0)
			b.Reserve(-1)
			require.Zero(t, b.Cap())
			b.Reserve(1024)
			require.GreaterOrEqual(t, b.Cap(), 1024)
			for i := 0; i < 10; i++ {
				appendValue(int32(i))
			}
			checkpoint := newBuilderCheckpoint(b)
			beforeCap := b.Cap()
			appendValue(20)
			appendValue(21)
			checkpoint.restore()
			require.Equal(t, 10, b.Len())
			require.Equal(t, 10, b.Child(0).Len())
			require.Equal(t, beforeCap, b.Cap())
			appendValue(99)

			allocated := mem.CurrentAlloc()
			b.Resize(32)
			require.Equal(t, 11, b.Len())
			require.Less(t, mem.CurrentAlloc(), allocated)
			b.Reserve(1024)
			allocated = mem.CurrentAlloc()
			out := b.NewArray().(Union)
			defer out.Release()
			require.Less(t, mem.CurrentAlloc(), allocated)
			require.NoError(t, out.ValidateFull())
			require.Equal(t, 11, out.Len())
			for i := 0; i < 10; i++ {
				require.Equal(t, int32(i), out.Field(0).(*Int32).Value(i))
			}
			require.Equal(t, int32(99), out.Field(0).(*Int32).Value(10))
			require.Zero(t, b.Len())
			require.Zero(t, b.Cap())
		})
	}
}

// TestUnionBuilderRepeatedReserve observes actual dimension growth, not
// allocator-specific final capacity. The same fixture runs on all source versions.
func TestUnionBuilderRepeatedReserve(t *testing.T) {
	const rows = 2048
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	for _, dense := range []bool{false, true} {
		for _, batch := range []int{1, 16, rows / 2} {
			t.Run(fmt.Sprintf("dense=%t/batch=%d", dense, batch), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
				defer mem.AssertSize(t, 0)
				var b UnionBuilder
				if dense {
					b = NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
				} else {
					b = NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
				}
				defer b.Release()

				last := unionDimensionCapacities(b)
				typeGrowth, offsetGrowth := 0, 0
				observe := func() unionDimensions {
					got := unionDimensionCapacities(b)
					if got.typeCodes != last.typeCodes {
						typeGrowth++
					}
					if got.offsets != last.offsets {
						offsetGrowth++
					}
					last = got
					return got
				}
				shortReservations, growingBatches := 0, 0
				for start := 0; start < rows; start += batch {
					b.Reserve(batch)
					reserved := observe()
					if reserved.public < b.Len()+batch || reserved.typeCodes < b.Len()+batch ||
						(dense && reserved.offsets < b.Len()+batch) {
						shortReservations++
					}
					grew := false
					for i := 0; i < batch; i++ {
						b.Append(7)
						b.Child(0).(*Int32Builder).Append(int32(start + i))
						got := observe()
						if got.typeCodes != reserved.typeCodes || got.offsets != reserved.offsets {
							grew = true
						}
					}
					if grew {
						growingBatches++
					}
				}
				t.Logf("dimension capacity transitions: types=%d offsets=%d; short reservations=%d growing batches=%d",
					typeGrowth, offsetGrowth, shortReservations, growingBatches)
				assert.Zero(t, shortReservations)
				assert.Zero(t, growingBatches)
				// A generous logarithmic bound for 2048 modest appends. It
				// does not prescribe an exact allocator rounding or final capacity.
				assert.LessOrEqual(t, typeGrowth, 16)
				if dense {
					assert.LessOrEqual(t, offsetGrowth, 16)
				}

				a := b.NewArray().(Union)
				defer a.Release()
				require.NoError(t, a.ValidateFull())
				require.Equal(t, rows, a.Len())
				child := a.Field(0).(*Int32)
				require.Equal(t, rows, child.Len())
				for i := 0; i < rows; i++ {
					require.Equal(t, arrow.UnionTypeCode(7), a.TypeCode(i))
					require.Zero(t, a.ChildID(i))
					require.Equal(t, int32(i), child.Value(i))
					if dense {
						require.Equal(t, int32(i), a.(*DenseUnion).ValueOffset(i))
					}
				}
				require.Zero(t, b.Len())
				assert.Zero(t, b.Cap())
			})
		}
	}
}

// Parent builders call the public Union Reserve path recursively.
func TestUnionReservationThroughParentBuilders(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	const rows = 128
	for _, dense := range []bool{false, true} {
		t.Run(fmt.Sprintf("dense=%t", dense), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			var mode arrow.UnionMode = arrow.SparseMode
			if dense {
				mode = arrow.DenseMode
			}
			typ := arrow.UnionOf(mode, fields, codes)
			nested := arrow.Field{Name: "u", Type: typ}
			structBuilder := NewStructBuilder(mem, arrow.StructOf(nested))
			defer structBuilder.Release()
			recordBuilder := NewRecordBuilder(mem, arrow.NewSchema([]arrow.Field{nested}, nil))
			defer recordBuilder.Release()
			structUnion := structBuilder.FieldBuilder(0).(UnionBuilder)
			recordUnion := recordBuilder.Field(0).(UnionBuilder)
			appendChild := func(b UnionBuilder, v int32) {
				b.Append(7)
				b.Child(0).(*Int32Builder).Append(v)
			}
			short := 0
			for i := 0; i < rows; i++ {
				structBuilder.Reserve(1)
				recordBuilder.Reserve(1)
				if structUnion.Cap() < structUnion.Len()+1 || recordUnion.Cap() < recordUnion.Len()+1 {
					short++
				}
				structBuilder.Append(true)
				appendChild(structUnion, int32(i))
				appendChild(recordUnion, int32(i))
			}
			assert.Zero(t, short, "parent reservation should reach the union builder")
			s := structBuilder.NewStructArray()
			defer s.Release()
			r := recordBuilder.NewRecordBatch()
			defer r.Release()
			require.Equal(t, rows, s.Len())
			require.Equal(t, int64(rows), r.NumRows())
			for _, a := range []Union{s.Field(0).(Union), r.Column(0).(Union)} {
				require.NoError(t, a.ValidateFull())
				require.Equal(t, rows, a.Len())
				child := a.Field(0).(*Int32)
				require.Equal(t, rows, child.Len())
				for i := 0; i < rows; i++ {
					require.Equal(t, arrow.UnionTypeCode(7), a.TypeCode(i))
					require.Zero(t, a.ChildID(i))
					require.Equal(t, int32(i), child.Value(i))
					if dense {
						require.Equal(t, int32(i), a.(*DenseUnion).ValueOffset(i))
					}
				}
			}
		})
	}
}
