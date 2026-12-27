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
