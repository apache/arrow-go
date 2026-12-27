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
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnionBuilderReserveDoesNotGrow(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	type dimensions struct {
		public, typeCodes, offsets int
	}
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
			capacities := func() dimensions {
				switch x := b.(type) {
				case *DenseUnionBuilder:
					return dimensions{b.Cap(), x.typesBuilder.Cap(), x.offsetsBuilder.Cap()}
				case *SparseUnionBuilder:
					return dimensions{b.Cap(), x.typesBuilder.Cap(), 0}
				default:
					t.Fatalf("unexpected builder %T", b)
					return dimensions{}
				}
			}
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
			assert.Equal(t, dimensions{}, capacities(), "after NewArray")
			reserveAndAppend("reuse", 8, 1000)
			second := b.NewArray().(Union)
			defer second.Release()
			checkValues(second, 8, 1000)
			checkValues(first, 170, 0)
			require.Zero(t, b.Len())
			assert.Equal(t, dimensions{}, capacities(), "after second NewArray")
		})
	}
}

// TestUnionGrowthCapacity exercises the numeric limits without allocating buffers.
func TestUnionGrowthCapacity(t *testing.T) {
	for _, maxInt := range []int{math.MaxInt32, math.MaxInt} {
		for _, width := range []int{1, 4} {
			t.Run(fmt.Sprintf("max=%d/width=%d", maxInt, width), func(t *testing.T) {
				maxCapacity := (maxInt - 63) / width
				require.Equal(t, 1024, unionGrowthCapacity(0, 0, 1024, width, maxInt))
				require.Equal(t, 1024, unionGrowthCapacity(1000, 1024, 24, width, maxInt))
				require.Equal(t, 1024, unionGrowthCapacity(1000, 1024, 0, width, maxInt))
				require.Equal(t, 1024, unionGrowthCapacity(1000, 1024, -1, width, maxInt))
				require.Equal(t, 2048, unionGrowthCapacity(1024, 1024, 1, width, maxInt))
				require.Equal(t, 4096, unionGrowthCapacity(1024, 1024, 3072, width, maxInt))
				// Optional geometric growth cannot reject a legal request.
				near := maxCapacity/2 + 1
				require.Equal(t, near+1, unionGrowthCapacity(near, near, 1, width, maxInt))
				require.Equal(t, maxCapacity, unionGrowthCapacity(maxCapacity-1, maxCapacity-1, 1, width, maxInt))
				require.Panics(t, func() {
					unionGrowthCapacity(maxCapacity, maxCapacity, 1, width, maxInt)
				})
				require.Panics(t, func() {
					unionGrowthCapacity(maxInt, maxInt, 1, width, maxInt)
				})
			})
		}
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
			require.Less(t, b.Cap(), 2048)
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
			b.Resize(-1)
			require.Equal(t, 11, b.Len())
			b.Resize(1)
			require.Equal(t, 11, b.Len())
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
