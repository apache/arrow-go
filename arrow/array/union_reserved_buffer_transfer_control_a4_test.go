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

package array_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestUnionReservedBufferTransferCompatibility(t *testing.T) {
	const reserve = 256
	// NextPowerOf2 strictly grows a power of two to the next power.
	const expectedReservedCapacity = 512
	const typeCode arrow.UnionTypeCode = 5
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{typeCode}
	for _, mode := range []struct {
		name       string
		dense      bool
		newBuilder func(memory.Allocator) array.UnionBuilder
	}{
		{"sparse", false, func(mem memory.Allocator) array.UnionBuilder {
			return array.NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
		}},
		{"dense", true, func(mem memory.Allocator) array.UnionBuilder {
			return array.NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
		}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			checkBuffer := func(t *testing.T, name string, buf *memory.Buffer, length, capacity int) {
				t.Helper()
				if buf == nil {
					t.Errorf("%s buffer is nil", name)
					return
				}
				t.Logf("%s Len=%d Cap=%d len(Bytes)=%d nonnil=%t", name, buf.Len(), buf.Cap(), len(buf.Bytes()), buf.Bytes() != nil)
				if buf.Len() != length || buf.Cap() != capacity || len(buf.Bytes()) != length || buf.Bytes() == nil {
					t.Errorf("%s buffer transfer: got Len/Cap/Bytes %d/%d/%d nonnil=%t; want %d/%d/%d nonnil=true", name, buf.Len(), buf.Cap(), len(buf.Bytes()), buf.Bytes() != nil, length, capacity, length)
				}
			}
			checkLogical := func(t *testing.T, a array.Union, value int32, n int) {
				t.Helper()
				if err := a.ValidateFull(); err != nil {
					t.Fatalf("ValidateFull: %v", err)
				}
				if a.Len() != n || len(a.RawTypeCodes()) != n {
					t.Fatalf("logical lengths: array=%d codes=%d want=%d", a.Len(), len(a.RawTypeCodes()), n)
				}
				if n == 1 {
					if a.TypeCode(0) != typeCode || a.RawTypeCodes()[0] != typeCode || a.ChildID(0) != 0 || a.Field(0).(*array.Int32).Value(0) != value {
						t.Fatalf("logical value/type mismatch")
					}
				}
				if mode.dense {
					d := a.(*array.DenseUnion)
					if len(d.RawValueOffsets()) != n || (n == 1 && (d.ValueOffset(0) != 0 || d.RawValueOffsets()[0] != 0)) {
						t.Fatalf("logical offsets mismatch")
					}
				}
			}
			t.Run("reserved-nonempty-reuse", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				b := mode.newBuilder(mem)
				defer b.Release()
				b.Reserve(reserve)
				b.Append(typeCode)
				b.Child(0).(*array.Int32Builder).Append(42)
				first := b.NewArray().(array.Union)
				defer first.Release()
				checkLogical(t, first, 42, 1)
				checkBuffer(t, "type codes", first.TypeCodes(), 1, expectedReservedCapacity)
				if mode.dense {
					checkBuffer(t, "offsets", first.(*array.DenseUnion).ValueOffsets(), 4, expectedReservedCapacity*4)
				}
				b.Append(typeCode)
				b.Child(0).(*array.Int32Builder).Append(77)
				second := b.NewArray().(array.Union)
				defer second.Release()
				checkLogical(t, second, 77, 1)
				checkLogical(t, first, 42, 1)
				checkBuffer(t, "retained first type codes", first.TypeCodes(), 1, expectedReservedCapacity)
				if mode.dense {
					checkBuffer(t, "retained first offsets", first.(*array.DenseUnion).ValueOffsets(), 4, expectedReservedCapacity*4)
				}
			})
			for _, empty := range []struct {
				name    string
				reserve bool
			}{{"reserved-empty", true}, {"fresh-empty", false}} {
				t.Run(empty.name, func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)
					b := mode.newBuilder(mem)
					defer b.Release()
					size := 0
					if empty.reserve {
						b.Reserve(reserve)
						size = expectedReservedCapacity
					}
					a := b.NewArray().(array.Union)
					defer a.Release()
					checkLogical(t, a, 0, 0)
					checkBuffer(t, "type codes", a.TypeCodes(), size, size)
					if mode.dense {
						checkBuffer(t, "offsets", a.(*array.DenseUnion).ValueOffsets(), size*4, size*4)
					}
				})
			}
		})
	}
}
