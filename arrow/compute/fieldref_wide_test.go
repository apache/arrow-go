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

package compute_test

import (
	"errors"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func wideFieldRefFields(n int, prefix string) []arrow.Field {
	fields := make([]arrow.Field, n)
	for i := range fields {
		fields[i] = arrow.Field{
			Name:     fmt.Sprintf("%s%04d", prefix, i),
			Type:     arrow.PrimitiveTypes.Int32,
			Nullable: true,
		}
	}
	return fields
}

func wideFieldRefNestedSchema(width int) (*arrow.Schema, *arrow.StructType, []arrow.Field) {
	nestedFields := wideFieldRefFields(width, "nested_")
	nestedFields[width/3].Name = "dup"
	nestedFields[width-1].Name = "dup"
	nested := arrow.StructOf(nestedFields...)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "head", Type: arrow.PrimitiveTypes.Int32},
		{Name: "s", Type: nested},
		{Name: "tail", Type: arrow.BinaryTypes.String},
	}, nil)
	return schema, nested, nestedFields
}

func TestFieldPathWideSchema(t *testing.T) {
	const width = 256
	fields := wideFieldRefFields(width, "field_")
	schema := arrow.NewSchema(fields, nil)
	for _, i := range []int{0, 1, width / 2, width - 1} {
		got, err := compute.FieldPath{i}.Get(schema)
		if err != nil {
			t.Fatalf("Get(%d): %v", i, err)
		}
		if !got.Equal(fields[i]) {
			t.Fatalf("Get(%d) = %v, want %v", i, *got, fields[i])
		}
		got.Name = "mutated"
		if schema.Field(i).Name != fields[i].Name {
			t.Fatalf("mutating Get result changed schema field %d", i)
		}

		got, err = compute.FieldPath{i}.GetFieldFromSlice(fields)
		if err != nil {
			t.Fatalf("GetFieldFromSlice(%d): %v", i, err)
		}
		if got != &fields[i] {
			t.Fatalf("GetFieldFromSlice(%d) did not alias the input slice", i)
		}
		got.Name = fields[i].Name
	}

	nested := arrow.StructOf(fields...)
	for _, i := range []int{0, width - 1} {
		got, err := compute.FieldPath{i}.GetFieldFromType(nested)
		if err != nil {
			t.Fatalf("GetFieldFromType(%d): %v", i, err)
		}
		if !got.Equal(fields[i]) {
			t.Fatalf("GetFieldFromType(%d) = %v, want %v", i, *got, fields[i])
		}
		got, err = compute.FieldPath{i}.GetField(arrow.Field{Name: "root", Type: nested})
		if err != nil || !got.Equal(fields[i]) {
			t.Fatalf("GetField(%d) = %v, %v", i, got, err)
		}
	}

	nestedSchema, wideStruct, nestedFields := wideFieldRefNestedSchema(width)
	for _, i := range []int{0, width / 3, width / 2, width - 1} {
		got, err := compute.FieldPath{1, i}.Get(nestedSchema)
		if err != nil {
			t.Fatalf("nested Get(%d): %v", i, err)
		}
		if !got.Equal(nestedFields[i]) {
			t.Fatalf("nested Get(%d) = %v, want %v", i, *got, nestedFields[i])
		}
	}

	// A nested path must not alias the nested type's field storage.
	got, err := compute.FieldPath{1, width - 1}.Get(nestedSchema)
	if err != nil {
		t.Fatal(err)
	}
	got.Name = "mutated"
	if wideStruct.Field(width-1).Name != "dup" {
		t.Fatal("mutating nested Get result changed the nested struct type")
	}

	// Error behavior.
	if _, err := (compute.FieldPath{}).Get(schema); !errors.Is(err, compute.ErrEmpty) {
		t.Fatalf("empty path error = %v", err)
	}
	if _, err := (compute.FieldPath{-1}).Get(schema); !errors.Is(err, compute.ErrIndexRange) {
		t.Fatalf("negative index error = %v", err)
	}
	if _, err := (compute.FieldPath{width}).Get(schema); !errors.Is(err, compute.ErrIndexRange) {
		t.Fatalf("out of range error = %v", err)
	}
	if _, err := (compute.FieldPath{0, 0}).Get(schema); !errors.Is(err, compute.ErrNoChildren) {
		t.Fatalf("no children error = %v", err)
	}
	if _, err := (compute.FieldPath{1, width}).Get(nestedSchema); !errors.Is(err, compute.ErrIndexRange) {
		t.Fatalf("nested out of range error = %v", err)
	}
	if _, err := (compute.FieldPath{1, 0, 0}).Get(nestedSchema); !errors.Is(err, compute.ErrNoChildren) {
		t.Fatalf("nested no children error = %v", err)
	}
}

func TestFieldPathWideGetColumn(t *testing.T) {
	const width = 256
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema, nested, _ := wideFieldRefNestedSchema(width)
	head := array.MakeArrayOfNull(mem, arrow.PrimitiveTypes.Int32, 3)
	defer head.Release()
	wideStruct := array.MakeArrayOfNull(mem, nested, 3)
	defer wideStruct.Release()
	tail := array.MakeArrayOfNull(mem, arrow.BinaryTypes.String, 3)
	defer tail.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{head, wideStruct, tail}, 3)
	defer rec.Release()

	arr, err := compute.FieldPath{1, width - 1}.GetColumn(rec)
	if err != nil {
		t.Fatal(err)
	}
	if arr != wideStruct.(*array.Struct).Field(width-1) {
		t.Fatal("nested GetColumn returned the wrong child array")
	}
	arr, err = compute.FieldPath{1}.GetColumn(rec)
	if err != nil || arr != wideStruct {
		t.Fatalf("GetColumn struct column = %v, %v", arr, err)
	}
	if _, err := (compute.FieldPath{}).GetColumn(rec); !errors.Is(err, compute.ErrEmpty) {
		t.Fatalf("empty path column error = %v", err)
	}
	if _, err := (compute.FieldPath{3}).GetColumn(rec); !errors.Is(err, compute.ErrIndexRange) {
		t.Fatalf("out of range column error = %v", err)
	}
	if _, err := (compute.FieldPath{0, 0}).GetColumn(rec); !errors.Is(err, compute.ErrNoChildren) {
		t.Fatalf("no children column error = %v", err)
	}
	if _, err := (compute.FieldPath{1, width}).GetColumn(rec); !errors.Is(err, compute.ErrIndexRange) {
		t.Fatalf("nested out of range column error = %v", err)
	}
}

func TestFieldRefWideSchema(t *testing.T) {
	const width = 256
	fields := wideFieldRefFields(width, "field_")
	fields[3].Name = "dup"
	fields[200].Name = "dup"
	schema := arrow.NewSchema(fields, nil)

	lastName := fmt.Sprintf("field_%04d", width-1)
	for _, ref := range []compute.FieldRef{
		compute.FieldRefName(lastName),
		compute.FieldRefIndex(width - 1),
	} {
		path, err := ref.FindOne(schema)
		if err != nil {
			t.Fatalf("FindOne(%v): %v", ref, err)
		}
		if len(path) != 1 || path[0] != width-1 {
			t.Fatalf("FindOne(%v) = %v, want [%d]", ref, path, width-1)
		}
		field, err := ref.GetOneField(schema)
		if err != nil {
			t.Fatalf("GetOneField(%v): %v", ref, err)
		}
		if !field.Equal(fields[width-1]) {
			t.Fatalf("GetOneField(%v) = %v, want %v", ref, *field, fields[width-1])
		}
		field.Name = "mutated"
		if schema.Field(width-1).Name != lastName {
			t.Fatal("mutating GetOneField result changed the schema")
		}
		if field, err = ref.GetOneOrNone(schema); err != nil || field == nil || field.Name != lastName {
			t.Fatalf("GetOneOrNone(%v) = %v, %v", ref, field, err)
		}
	}

	if _, err := compute.FieldRefName("missing").FindOne(schema); !errors.Is(err, compute.ErrNoMatch) {
		t.Fatalf("missing FindOne error = %v", err)
	}
	if path, err := compute.FieldRefName("missing").FindOneOrNone(schema); err != nil || path != nil {
		t.Fatalf("missing FindOneOrNone = %v, %v", path, err)
	}
	if field, err := compute.FieldRefName("missing").GetOneOrNone(schema); err != nil || field != nil {
		t.Fatalf("missing GetOneOrNone = %v, %v", field, err)
	}
	if _, err := compute.FieldRefName("dup").FindOne(schema); !errors.Is(err, compute.ErrMultipleMatches) {
		t.Fatalf("duplicate FindOne error = %v", err)
	}
	if _, err := compute.FieldRefIndex(width).FindOne(schema); !errors.Is(err, compute.ErrNoMatch) {
		t.Fatalf("out of range FindOne error = %v", err)
	}
	if _, err := compute.FieldRefIndex(-1).FindOne(schema); !errors.Is(err, compute.ErrNoMatch) {
		t.Fatalf("negative FindOne error = %v", err)
	}
	paths := compute.FieldRefName("dup").FindAll(fields)
	if len(paths) != 2 || paths[0][0] != 3 || paths[1][0] != 200 {
		t.Fatalf("FindAll duplicate paths = %v", paths)
	}

	nestedSchema, _, _ := wideFieldRefNestedSchema(width)
	ref := compute.FieldRefList("s", "nested_0000")
	path, err := ref.FindOne(nestedSchema)
	if err != nil {
		t.Fatal(err)
	}
	want := compute.FieldPath{1, 0}
	if len(path) != 2 || path[0] != want[0] || path[1] != want[1] {
		t.Fatalf("nested FindOne = %v, want %v", path, want)
	}
	field, err := compute.FieldRefList("s", "nested_0000").GetOneField(nestedSchema)
	if err != nil || field.Name != "nested_0000" {
		t.Fatalf("nested GetOneField = %v, %v", field, err)
	}
	dotRef, err := compute.NewFieldRefFromDotPath(".s.nested_0000")
	if err != nil {
		t.Fatal(err)
	}
	if path, err := dotRef.FindOne(nestedSchema); err != nil || len(path) != 2 || path[0] != 1 || path[1] != 0 {
		t.Fatalf("dotpath FindOne = %v, %v", path, err)
	}
	if _, err := compute.FieldRefList("s", "dup").FindOne(nestedSchema); !errors.Is(err, compute.ErrMultipleMatches) {
		t.Fatalf("nested duplicate FindOne error = %v", err)
	}
	if path, err := compute.FieldRefList("s", "missing").FindOneOrNone(nestedSchema); err != nil || path != nil {
		t.Fatalf("nested missing FindOneOrNone = %v, %v", path, err)
	}

	// Matching against a field's type must also find nested duplicate names.
	nestedField := nestedSchema.Field(1)
	matches := compute.FieldRefName("dup").FindAllField(nestedField)
	if len(matches) != 2 || matches[0][0] != width/3 || matches[1][0] != width-1 {
		t.Fatalf("FindAllField duplicates = %v", matches)
	}
	if matches := compute.FieldRefName("missing").FindAllField(nestedField); len(matches) != 0 {
		t.Fatalf("FindAllField missing = %v", matches)
	}
	matches = compute.FieldRefName("nested_0000").FindAllField(nestedField)
	if len(matches) != 1 || len(matches[0]) != 1 || matches[0][0] != 0 {
		t.Fatalf("FindAllField = %v", matches)
	}
	rootField := arrow.Field{Name: "root", Type: arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32},
		nestedField,
	)}
	matches = compute.FieldRefList("s", "nested_0000").FindAllField(rootField)
	if len(matches) != 1 || len(matches[0]) != 2 || matches[0][0] != 1 || matches[0][1] != 0 {
		t.Fatalf("nested FindAllField = %v", matches)
	}

	// Child access for list, map and run-end-encoded types.
	listType := arrow.ListOfField(arrow.Field{Name: "elem", Type: arrow.PrimitiveTypes.Int64, Nullable: false})
	if got, err := (compute.FieldPath{0}).GetFieldFromType(listType); err != nil || !got.Equal(listType.ElemField()) {
		t.Fatalf("list child = %v, %v", got, err)
	}
	mapType := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)
	if got, err := (compute.FieldPath{0}).GetFieldFromType(mapType); err != nil || !got.Equal(mapType.Fields()[0]) {
		t.Fatalf("map child = %v, %v", got, err)
	}
	reeType := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)
	reeType.ValueNullable = false
	reeFields := reeType.Fields()
	for i := range reeFields {
		if got, err := (compute.FieldPath{i}).GetFieldFromType(reeType); err != nil || !got.Equal(reeFields[i]) {
			t.Fatalf("run-end child %d = %v, %v", i, got, err)
		}
	}
}

func TestFieldRefWideRecord(t *testing.T) {
	const width = 256
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	fields := wideFieldRefFields(width, "field_")
	fields[3].Name = "dup"
	fields[200].Name = "dup"
	schema := arrow.NewSchema(fields, nil)
	cols := make([]arrow.Array, width)
	for i := range cols {
		cols[i] = array.MakeArrayOfNull(mem, arrow.PrimitiveTypes.Int32, 3)
	}
	rec := array.NewRecordBatch(schema, cols, 3)
	defer func() {
		rec.Release()
		for _, c := range cols {
			c.Release()
		}
	}()

	lastName := fmt.Sprintf("field_%04d", width-1)
	arr, err := compute.FieldRefName(lastName).GetOneColumnOrNone(rec)
	if err != nil || arr != cols[width-1] {
		t.Fatalf("GetOneColumnOrNone = %v, %v", arr, err)
	}
	if arr, err := compute.FieldRefName("missing").GetOneColumnOrNone(rec); err != nil || arr != nil {
		t.Fatalf("missing GetOneColumnOrNone = %v, %v", arr, err)
	}
	if _, err := compute.FieldRefName("dup").GetOneColumnOrNone(rec); !errors.Is(err, compute.ErrMultipleMatches) {
		t.Fatalf("duplicate GetOneColumnOrNone error = %v", err)
	}
	all, err := compute.FieldRefName("dup").GetAllColumns(rec)
	if err != nil || len(all) != 2 || all[0] != cols[3] || all[1] != cols[200] {
		t.Fatalf("GetAllColumns = %v, %v", all, err)
	}

	// Nested column access through a wide struct.
	numCols := 32
	nested := arrow.StructOf(wideFieldRefFields(numCols, "child_")...)
	nestedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32},
		{Name: "s", Type: nested},
	}, nil)
	a := array.MakeArrayOfNull(mem, arrow.PrimitiveTypes.Int32, 2)
	defer a.Release()
	s := array.MakeArrayOfNull(mem, nested, 2)
	defer s.Release()
	nrec := array.NewRecordBatch(nestedSchema, []arrow.Array{a, s}, 2)
	defer nrec.Release()
	child, err := compute.FieldRefList("s", "child_0031").GetOneColumnOrNone(nrec)
	if err != nil || child != s.(*array.Struct).Field(31) {
		t.Fatalf("nested GetOneColumnOrNone = %v, %v", child, err)
	}
}

func BenchmarkFieldPathGetWideSchema(b *testing.B) {
	for _, width := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			schema := arrow.NewSchema(wideFieldRefFields(width, "field_"), nil)
			path := compute.FieldPath{width - 1}
			b.ReportAllocs()
			for b.Loop() {
				wideFieldRefSink, wideFieldRefErr = path.Get(schema)
			}
		})
	}
}

func BenchmarkFieldPathGetColumnWideStruct(b *testing.B) {
	for _, width := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			schema, nested, _ := wideFieldRefNestedSchema(width)
			mem := memory.NewGoAllocator()
			head := array.MakeArrayOfNull(mem, arrow.PrimitiveTypes.Int32, 2)
			wideStruct := array.MakeArrayOfNull(mem, nested, 2)
			tail := array.MakeArrayOfNull(mem, arrow.BinaryTypes.String, 2)
			rec := array.NewRecordBatch(schema, []arrow.Array{head, wideStruct, tail}, 2)
			defer func() {
				rec.Release()
				head.Release()
				wideStruct.Release()
				tail.Release()
			}()
			path := compute.FieldPath{1, width - 1}
			b.ReportAllocs()
			for b.Loop() {
				wideFieldRefArrSink, wideFieldRefErr = path.GetColumn(rec)
			}
		})
	}
}

func BenchmarkFieldRefFindOneWideSchema(b *testing.B) {
	for _, width := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			schema := arrow.NewSchema(wideFieldRefFields(width, "field_"), nil)
			ref := compute.FieldRefName(fmt.Sprintf("field_%04d", width-1))
			b.ReportAllocs()
			for b.Loop() {
				wideFieldRefPathSink, wideFieldRefErr = ref.FindOne(schema)
			}
		})
	}
}

func BenchmarkFieldRefGetOneFieldWideSchema(b *testing.B) {
	for _, width := range []int{64, 256, 1024} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			schema := arrow.NewSchema(wideFieldRefFields(width, "field_"), nil)
			ref := compute.FieldRefName(fmt.Sprintf("field_%04d", width-1))
			b.ReportAllocs()
			for b.Loop() {
				wideFieldRefSink, wideFieldRefErr = ref.GetOneField(schema)
			}
		})
	}
}

var (
	wideFieldRefSink     *arrow.Field
	wideFieldRefArrSink  arrow.Array
	wideFieldRefPathSink compute.FieldPath
	wideFieldRefErr      error
)
