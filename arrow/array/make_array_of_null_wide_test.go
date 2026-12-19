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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func wideNullTestFields(n int) []arrow.Field {
	types := []arrow.DataType{
		arrow.PrimitiveTypes.Int32,
		arrow.BinaryTypes.String,
		arrow.ListOf(arrow.PrimitiveTypes.Int64),
		arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32},
			arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
		),
		arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32),
		arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Float64),
	}
	fields := make([]arrow.Field, n)
	for i := range fields {
		fields[i] = arrow.Field{
			Name:     fmt.Sprintf("field_%04d", i),
			Type:     types[i%len(types)],
			Nullable: i%5 != 0,
		}
		if i%11 == 0 {
			fields[i].Metadata = arrow.NewMetadata([]string{"field"}, []string{fields[i].Name})
		}
	}
	return fields
}

func checkNullArrayTypes(t *testing.T, arr arrow.Array, fields []arrow.Field, length int) {
	t.Helper()
	if arr.Len() != length {
		t.Fatalf("length = %d, want %d", arr.Len(), length)
	}
	if err := array.ValidateFull(arr); err != nil {
		t.Fatalf("ValidateFull: %v", err)
	}
	nested, ok := arr.DataType().(arrow.NestedType)
	if !ok {
		t.Fatalf("type %s is not nested", arr.DataType())
	}
	if nested.NumFields() != len(fields) {
		t.Fatalf("num fields = %d, want %d", nested.NumFields(), len(fields))
	}
	for i, field := range fields {
		child := arr.(interface{ Field(int) arrow.Array }).Field(i)
		if !arrow.TypeEqual(child.DataType(), field.Type) || child.DataType().ID() != field.Type.ID() {
			t.Fatalf("child %d type = %s, want %s", i, child.DataType(), field.Type)
		}
	}
}

func TestMakeArrayOfNullWideStruct(t *testing.T) {
	const width = 512
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	fields := wideNullTestFields(width)
	typ := arrow.StructOf(fields...)
	for _, length := range []int{0, 1, 3} {
		arr := array.MakeArrayOfNull(mem, typ, length)
		checkNullArrayTypes(t, arr, fields, length)
		if arr.NullN() != length || length > 0 && !arr.IsNull(0) {
			t.Fatalf("length %d: expected all-null struct, NullN=%d", length, arr.NullN())
		}
		st := arr.(*array.Struct)
		for i := 0; i < width; i++ {
			if st.Field(i).Len() != length {
				t.Fatalf("length %d: child %d len = %d", length, i, st.Field(i).Len())
			}
		}
		arr.Release()
	}

	// A wide struct nested under a list must also preserve child types.
	nested := arrow.ListOf(typ)
	arr := array.MakeArrayOfNull(mem, nested, 2)
	if err := array.ValidateFull(arr); err != nil {
		t.Fatalf("ValidateFull nested list: %v", err)
	}
	listArr := arr.(*array.List)
	values := listArr.ListValues()
	checkNullArrayTypes(t, values, fields, 0)
	arr.Release()
}

func TestMakeArrayOfNullWideUnion(t *testing.T) {
	const width = 96
	codes := make([]arrow.UnionTypeCode, width)
	for i := range codes {
		codes[i] = arrow.UnionTypeCode((i*7 + 3) % 128)
	}
	fields := wideNullTestFields(width)
	for _, tc := range []struct {
		name string
		typ  arrow.DataType
	}{
		{"dense", arrow.DenseUnionOf(fields, codes)},
		{"sparse", arrow.SparseUnionOf(fields, codes)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			arr := array.MakeArrayOfNull(mem, tc.typ, 2)
			checkNullArrayTypes(t, arr, fields, 2)
			if err := array.ValidateFull(arr); err != nil {
				t.Fatalf("ValidateFull: %v", err)
			}
			union, ok := arr.(array.Union)
			if !ok {
				t.Fatalf("expected array.Union, got %T", arr)
			}
			if union.NumFields() != width {
				t.Fatalf("NumFields = %d, want %d", union.NumFields(), width)
			}
			expectedChildLen := 1
			if tc.name == "sparse" {
				expectedChildLen = 2
			}
			for i := 0; i < width; i++ {
				child := union.Field(i)
				if child.Len() != expectedChildLen {
					t.Fatalf("child %d len = %d, want %d", i, child.Len(), expectedChildLen)
				}
				if !arrow.TypeEqual(child.DataType(), fields[i].Type) {
					t.Fatalf("child %d type = %s, want %s", i, child.DataType(), fields[i].Type)
				}
			}
			arr.Release()
		})
	}
}

func BenchmarkMakeArrayOfNullWideStruct(b *testing.B) {
	for _, width := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			typ := arrow.StructOf(wideNullTestFields(width)...)
			b.ReportAllocs()
			for b.Loop() {
				arr := array.MakeArrayOfNull(memory.DefaultAllocator, typ, 4)
				arr.Release()
			}
		})
	}
}

func BenchmarkMakeArrayOfNullWideUnion(b *testing.B) {
	for _, width := range []int{16, 48, 112} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			codes := make([]arrow.UnionTypeCode, width)
			for i := range codes {
				codes[i] = arrow.UnionTypeCode(i)
			}
			typ := arrow.DenseUnionOf(wideNullTestFields(width), codes)
			b.ReportAllocs()
			for b.Loop() {
				arr := array.MakeArrayOfNull(memory.DefaultAllocator, typ, 4)
				arr.Release()
			}
		})
	}
}
