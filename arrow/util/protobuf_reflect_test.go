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

package util

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/util/util_message"
	"github.com/stoewer/go-strcase"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
)

type Fixture struct {
	msg     proto.Message
	schema  string
	jsonStr string
}

type J map[string]any

func AllTheTypesFixture() Fixture {
	e := J{"field1": "Example"}

	m := J{
		"str":          "Hello",
		"int32":        10,
		"int64":        100,
		"sint32":       -10,
		"sin64":        -100,
		"uint32":       10,
		"uint64":       100,
		"fixed32":      10,
		"fixed64":      1000,
		"sfixed32":     10,
		"bool":         false,
		"bytes":        "SGVsbG8sIHdvcmxkIQ==",
		"double":       1.1,
		"enum":         "OPTION_1",
		"message":      e,
		"oneof":        []any{0, "World"},
		"any":          J{"field1": "Example"},
		"simple_map":   []J{{"key": 99, "value": "Hello"}},
		"complex_map":  []J{{"key": "complex", "value": e}},
		"simple_list":  []any{"Hello", "World"},
		"complex_list": []J{e},
	}
	jm, err := json.Marshal(m)
	if err != nil {
		panic(err)
	}
	jsonString := string(jm)

	exampleMsg := util_message.ExampleMessage{
		Field1: "Example",
	}
	anyMsg, _ := anypb.New(&exampleMsg)

	msg := util_message.AllTheTypes{
		Str:      "Hello",
		Int32:    10,
		Int64:    100,
		Sint32:   -10,
		Sin64:    -100,
		Uint32:   10,
		Uint64:   100,
		Fixed32:  10,
		Fixed64:  1000,
		Sfixed32: 10,
		Bool:     false,
		Bytes:    []byte("Hello, world!"),
		Double:   1.1,
		Enum:     util_message.AllTheTypes_OPTION_1,
		Message:  &exampleMsg,
		Oneof:    &util_message.AllTheTypes_Oneofstring{Oneofstring: "World"},
		Any:      anyMsg,
		//Breaks the test as the Golang maps have a non-deterministic order
		//SimpleMap:   map[int32]string{99: "Hello", 100: "World", 98: "How", 101: "Are", 1: "You"},
		SimpleMap:   map[int32]string{99: "Hello"},
		ComplexMap:  map[string]*util_message.ExampleMessage{"complex": &exampleMsg},
		SimpleList:  []string{"Hello", "World"},
		ComplexList: []*util_message.ExampleMessage{&exampleMsg},
	}

	schema := `schema:
  fields: 22
    - str: type=utf8, nullable
    - int32: type=int32, nullable
    - int64: type=int64, nullable
    - sint32: type=int32, nullable
    - sin64: type=int64, nullable
    - uint32: type=uint32, nullable
    - uint64: type=uint64, nullable
    - fixed32: type=uint32, nullable
    - fixed64: type=uint64, nullable
    - sfixed32: type=int32, nullable
    - bool: type=bool, nullable
    - bytes: type=binary, nullable
    - double: type=float64, nullable
    - enum: type=dictionary<values=utf8, indices=int32, ordered=false>, nullable
    - message: type=struct<field1: utf8 nullable>, nullable
    - oneofstring: type=utf8, nullable
    - oneofmessage: type=struct<field1: utf8 nullable>, nullable
    - any: type=struct<field1: utf8 nullable>, nullable
    - simple_map: type=map<int32, utf8, items_nullable>, nullable
    - complex_map: type=map<utf8, struct<field1: utf8 nullable>, items_nullable>, nullable
    - simple_list: type=list<item: utf8, nullable>, nullable
    - complex_list: type=list<item: struct<field1: utf8 nullable>, nullable>, nullable`

	return Fixture{
		msg:     &msg,
		schema:  schema,
		jsonStr: jsonString,
	}
}

func AllTheTypesNoAnyFixture() Fixture {
	exampleMsg := util_message.ExampleMessage{
		Field1: "Example",
	}

	msg := util_message.AllTheTypesNoAny{
		Str:      "Hello",
		Int32:    10,
		Int64:    100,
		Sint32:   -10,
		Sin64:    -100,
		Uint32:   10,
		Uint64:   100,
		Fixed32:  10,
		Fixed64:  1000,
		Sfixed32: 10,
		Bool:     false,
		Bytes:    []byte("Hello, world!"),
		Double:   1.1,
		Enum:     util_message.AllTheTypesNoAny_OPTION_1,
		Message:  &exampleMsg,
		Oneof:    &util_message.AllTheTypesNoAny_Oneofstring{Oneofstring: "World"},
		//Breaks the test as the Golang maps have a non-deterministic order
		//SimpleMap:   map[int32]string{99: "Hello", 100: "World", 98: "How", 101: "Are", 1: "You"},
		SimpleMap:   map[int32]string{99: "Hello"},
		ComplexMap:  map[string]*util_message.ExampleMessage{"complex": &exampleMsg},
		SimpleList:  []string{"Hello", "World"},
		ComplexList: []*util_message.ExampleMessage{&exampleMsg},
	}

	schema := `schema:
  fields: 22
    - str: type=utf8, nullable
    - int32: type=int32, nullable
    - int64: type=int64, nullable
    - sint32: type=int32, nullable
    - sin64: type=int64, nullable
    - uint32: type=uint32, nullable
    - uint64: type=uint64, nullable
    - fixed32: type=uint32, nullable
    - fixed64: type=uint64, nullable
    - sfixed32: type=int32, nullable
    - bool: type=bool, nullable
    - bytes: type=binary, nullable
    - double: type=float64, nullable
    - enum: type=dictionary<values=utf8, indices=int32, ordered=false>, nullable
    - message: type=struct<field1: utf8>, nullable
    - oneofstring: type=utf8, nullable
    - oneofmessage: type=struct<field1: utf8>, nullable
    - simple_map: type=map<int32, utf8, items_nullable>, nullable
    - complex_map: type=map<utf8, struct<field1: utf8>, items_nullable>, nullable
    - simple_list: type=list<item: utf8, nullable>, nullable
    - complex_list: type=list<item: struct<field1: utf8>, nullable>, nullable`

	jsonStr := `{
			"str":"Hello",
			"int32":10,
			"int64":100,
			"sint32":-10,
			"sin64":-100,
			"uint32":10,
			"uint64":100,
			"fixed32":10,
			"fixed64":1000,
			"sfixed32":10,
			"bool":false,
			"bytes":"SGVsbG8sIHdvcmxkIQ==",
			"double":1.1,
			"enum":"OPTION_1",
			"message":{"field1":"Example"},
			"oneofmessage": { "field1": null },
			"oneofstring": "World",
			"simple_map":[{"key":99,"value":"Hello"}],
			"complex_map":[{"key":"complex","value":{"field1":"Example"}}],
			"simple_list":["Hello","World"],
			"complex_list":[{"field1":"Example"}]
		}`

	return Fixture{
		msg:     &msg,
		schema:  schema,
		jsonStr: jsonStr,
	}
}

func CheckSchema(t *testing.T, pmr *ProtobufMessageReflection, want string) {
	got := pmr.Schema().String()
	require.Equal(t, got, want, "got: %s\nwant: %s", got, want)
}

func CheckRecord(t *testing.T, pmr *ProtobufMessageReflection, jsonStr string) {
	rec := pmr.Record(nil)
	defer rec.Release()
	got, err := json.Marshal(rec)
	assert.NoError(t, err)
	assert.JSONEq(t, jsonStr, string(got), "got: %s\nwant: %s", got, jsonStr)
}

func TestGetSchema(t *testing.T) {
	f := AllTheTypesFixture()

	pmr := NewProtobufMessageReflection(f.msg)
	CheckSchema(t, pmr, f.schema)

	pmr = NewProtobufMessageReflection(f.msg, WithOneOfHandler(OneOfDenseUnion))
	want := `schema:
  fields: 21
    - str: type=utf8, nullable
    - int32: type=int32, nullable
    - int64: type=int64, nullable
    - sint32: type=int32, nullable
    - sin64: type=int64, nullable
    - uint32: type=uint32, nullable
    - uint64: type=uint64, nullable
    - fixed32: type=uint32, nullable
    - fixed64: type=uint64, nullable
    - sfixed32: type=int32, nullable
    - bool: type=bool, nullable
    - bytes: type=binary, nullable
    - double: type=float64, nullable
    - enum: type=dictionary<values=utf8, indices=int32, ordered=false>, nullable
    - message: type=struct<field1: utf8 nullable>, nullable
    - oneof: type=dense_union<oneofstring: type=utf8, nullable=0, oneofmessage: type=struct<field1: utf8 nullable>, nullable=1>, nullable
    - any: type=struct<field1: utf8 nullable>, nullable
    - simple_map: type=map<int32, utf8, items_nullable>, nullable
    - complex_map: type=map<utf8, struct<field1: utf8 nullable>, items_nullable>, nullable
    - simple_list: type=list<item: utf8, nullable>, nullable
    - complex_list: type=list<item: struct<field1: utf8 nullable>, nullable>, nullable`
	CheckSchema(t, pmr, want)

	excludeComplex := func(pfr *ProtobufFieldReflection) bool {
		return pfr.isMap() || pfr.isList() || pfr.isStruct()
	}

	pmr = NewProtobufMessageReflection(f.msg, WithExclusionPolicy(excludeComplex))
	want = `schema:
  fields: 15
    - str: type=utf8, nullable
    - int32: type=int32, nullable
    - int64: type=int64, nullable
    - sint32: type=int32, nullable
    - sin64: type=int64, nullable
    - uint32: type=uint32, nullable
    - uint64: type=uint64, nullable
    - fixed32: type=uint32, nullable
    - fixed64: type=uint64, nullable
    - sfixed32: type=int32, nullable
    - bool: type=bool, nullable
    - bytes: type=binary, nullable
    - double: type=float64, nullable
    - enum: type=dictionary<values=utf8, indices=int32, ordered=false>, nullable
    - oneofstring: type=utf8, nullable`
	CheckSchema(t, pmr, want)

	pmr = NewProtobufMessageReflection(
		f.msg,
		WithExclusionPolicy(excludeComplex),
		WithFieldNameFormatter(strcase.UpperCamelCase),
	)
	want = `schema:
  fields: 15
    - Str: type=utf8, nullable
    - Int32: type=int32, nullable
    - Int64: type=int64, nullable
    - Sint32: type=int32, nullable
    - Sin64: type=int64, nullable
    - Uint32: type=uint32, nullable
    - Uint64: type=uint64, nullable
    - Fixed32: type=uint32, nullable
    - Fixed64: type=uint64, nullable
    - Sfixed32: type=int32, nullable
    - Bool: type=bool, nullable
    - Bytes: type=binary, nullable
    - Double: type=float64, nullable
    - Enum: type=dictionary<values=utf8, indices=int32, ordered=false>, nullable
    - Oneofstring: type=utf8, nullable`
	CheckSchema(t, pmr, want)

	onlyEnum := func(pfr *ProtobufFieldReflection) bool {
		return !pfr.isEnum()
	}
	pmr = NewProtobufMessageReflection(
		f.msg,
		WithExclusionPolicy(onlyEnum),
		WithEnumHandler(EnumNumber),
	)
	want = `schema:
  fields: 1
    - enum: type=int32, nullable`
	CheckSchema(t, pmr, want)

	pmr = NewProtobufMessageReflection(
		f.msg,
		WithExclusionPolicy(onlyEnum),
		WithEnumHandler(EnumValue),
	)
	want = `schema:
  fields: 1
    - enum: type=utf8, nullable`
	CheckSchema(t, pmr, want)
}

func TestMapSchemaDoesNotDependOnValues(t *testing.T) {
	withValues := util_message.AllTheTypesNoAny{
		SimpleMap: map[int32]string{1: "one", 2: "two"},
	}
	empty := util_message.AllTheTypesNoAny{}

	withValuesSchema := NewProtobufMessageReflection(&withValues).Schema()
	emptySchema := NewProtobufMessageReflection(&empty).Schema()
	require.True(t, withValuesSchema.Equal(emptySchema))
}

func TestMalformedAnyUsesPhysicalFields(t *testing.T) {
	msg := util_message.AllTheTypes{
		Any: &anypb.Any{TypeUrl: "invalid.example/missing", Value: []byte{1, 2, 3}},
	}

	pmr := NewProtobufMessageReflection(&msg)
	anyFields := pmr.Schema().Field(17).Type.(*arrow.StructType).Fields()
	require.Len(t, anyFields, 2)
	assert.Equal(t, "type_url", anyFields[0].Name)
	assert.Equal(t, "value", anyFields[1].Name)

	rec := pmr.Record(nil)
	defer rec.Release()
	assert.EqualValues(t, 1, rec.NumRows())
}

func TestRecordFromProtobuf(t *testing.T) {
	f := AllTheTypesFixture()

	pmr := NewProtobufMessageReflection(f.msg, WithOneOfHandler(OneOfDenseUnion))
	CheckRecord(t, pmr, fmt.Sprintf(`[%s]`, f.jsonStr))

	onlyEnum := func(pfr *ProtobufFieldReflection) bool { return !pfr.isEnum() }
	pmr = NewProtobufMessageReflection(f.msg, WithExclusionPolicy(onlyEnum), WithEnumHandler(EnumValue))
	jsonStr := `[ { "enum":"OPTION_1" } ]`
	CheckRecord(t, pmr, jsonStr)

	pmr = NewProtobufMessageReflection(f.msg, WithExclusionPolicy(onlyEnum), WithEnumHandler(EnumNumber))
	jsonStr = `[ { "enum":1 } ]`
	CheckRecord(t, pmr, jsonStr)
}

func TestRecordReleasesConstructionBuffers(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	pmr := NewProtobufMessageReflection(AllTheTypesNoAnyFixture().msg, WithEnumHandler(EnumNumber))
	rec := pmr.Record(mem)
	rec.Release()
	mem.AssertSize(t, 0)
}

func TestRecordWithErrorReportsFieldConversion(t *testing.T) {
	msg := AllTheTypesNoAnyFixture().msg.(*util_message.AllTheTypesNoAny)
	msg.Enum = util_message.AllTheTypesNoAny_ExampleEnum(999)
	pmr := NewProtobufMessageReflection(msg)
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	rec, err := pmr.RecordWithError(mem)
	assert.Nil(t, rec)
	require.Error(t, err)
	assert.ErrorContains(t, err, `failed to append protobuf field "enum"`)
	assert.ErrorContains(t, err, "enum value 999 is not defined")
	mem.AssertSize(t, 0)
}

func TestRecordWithAllFieldsExcluded(t *testing.T) {
	pmr := NewProtobufMessageReflection(AllTheTypesNoAnyFixture().msg,
		WithExclusionPolicy(func(*ProtobufFieldReflection) bool { return true }))
	rec := pmr.Record(nil)
	defer rec.Release()

	assert.EqualValues(t, 1, rec.NumRows())
	assert.Zero(t, rec.NumCols())
}

func TestRecordWithErrorReportsUnknownEnumValueForEnumValueHandler(t *testing.T) {
	msg := AllTheTypesNoAnyFixture().msg.(*util_message.AllTheTypesNoAny)
	msg.Enum = util_message.AllTheTypesNoAny_ExampleEnum(999)
	onlyEnum := func(pfr *ProtobufFieldReflection) bool { return !pfr.isEnum() }
	pmr := NewProtobufMessageReflection(msg, WithExclusionPolicy(onlyEnum), WithEnumHandler(EnumValue))
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())

	rec, err := pmr.RecordWithError(mem)
	assert.Nil(t, rec)
	require.Error(t, err)
	assert.ErrorContains(t, err, `failed to append protobuf field "enum"`)
	assert.ErrorContains(t, err, "enum value 999 is not defined")
	mem.AssertSize(t, 0)
}

func TestRecordWithErrorReturnsOneRowForZeroFieldSchema(t *testing.T) {
	excludeAll := func(*ProtobufFieldReflection) bool { return true }
	pmr := NewProtobufMessageReflection(&util_message.AllTheTypesNoAny{}, WithExclusionPolicy(excludeAll))

	rec, err := pmr.RecordWithError(memory.DefaultAllocator)
	require.NoError(t, err)
	require.NotNil(t, rec)
	defer rec.Release()
	require.EqualValues(t, 1, rec.NumRows())
	require.EqualValues(t, 0, rec.NumCols())
}

func TestRecordFromEmptyMessage(t *testing.T) {
	pmr := NewProtobufMessageReflection(&emptypb.Empty{})
	rec := pmr.Record(nil)
	defer rec.Release()

	assert.EqualValues(t, 1, rec.NumRows())
	assert.Zero(t, rec.NumCols())
}

func TestNullRecordFromProtobuf(t *testing.T) {
	pmr := NewProtobufMessageReflection(&util_message.AllTheTypes{})
	CheckRecord(t, pmr, `[{
		"str":"",
		"int32":0,
		"int64":0,
		"sint32":0,
		"sin64":0,
		"uint32":0,
		"uint64":0,
		"fixed32":0,
		"fixed64":0,
		"sfixed32":0,
		"bool":false,
		"bytes":"",
		"double":0,
		"enum":"OPTION_0",
		"message":null,
		"oneofmessage":{"field1":""},
		"oneofstring":"",
		"any": null,
		"simple_map":[],
		"complex_map":[],
		"simple_list":[],
		"complex_list":[]
	}]`)
}

func TestExcludedNested(t *testing.T) {
	msg := util_message.ExampleMessage{
		Field1: "Example",
	}
	schema := `schema:
  fields: 2
    - simple_a: type=list<item: struct<field1: utf8 nullable>, nullable>, nullable
    - simple_b: type=list<item: struct<field1: utf8 nullable>, nullable>, nullable`

	simpleNested := util_message.SimpleNested{
		SimpleA: []*util_message.ExampleMessage{&msg},
		SimpleB: []*util_message.ExampleMessage{&msg},
	}
	pmr := NewProtobufMessageReflection(&simpleNested)
	jsonStr := `[{ "simple_a":[{"field1":"Example"}], "simple_b":[{"field1":"Example"}] }]`
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	//exclude one value
	simpleNested = util_message.SimpleNested{
		SimpleA: []*util_message.ExampleMessage{&msg},
	}
	jsonStr = `[{ "simple_a":[{"field1":"Example"}], "simple_b":[]}]`
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	////exclude both values
	simpleNested = util_message.SimpleNested{}
	jsonStr = `[{ "simple_a":[], "simple_b":[] }]`
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	f := AllTheTypesNoAnyFixture()
	schema = `schema:
  fields: 2
    - all_the_types_no_any_a: type=list<item: struct<str: utf8 nullable, int32: int32 nullable, int64: int64 nullable, sint32: int32 nullable, sin64: int64 nullable, uint32: uint32 nullable, uint64: uint64 nullable, fixed32: uint32 nullable, fixed64: uint64 nullable, sfixed32: int32 nullable, bool: bool nullable, bytes: binary nullable, double: float64 nullable, enum: dictionary<values=utf8, indices=int32, ordered=false> nullable, message: struct<field1: utf8 nullable> nullable, oneofstring: utf8 nullable, oneofmessage: struct<field1: utf8 nullable> nullable, simple_map: map<int32, utf8, items_nullable> nullable, complex_map: map<utf8, struct<field1: utf8 nullable>, items_nullable> nullable, simple_list: list<item: utf8, nullable> nullable, complex_list: list<item: struct<field1: utf8 nullable>, nullable> nullable>, nullable>, nullable
    - all_the_types_no_any_b: type=list<item: struct<str: utf8 nullable, int32: int32 nullable, int64: int64 nullable, sint32: int32 nullable, sin64: int64 nullable, uint32: uint32 nullable, uint64: uint64 nullable, fixed32: uint32 nullable, fixed64: uint64 nullable, sfixed32: int32 nullable, bool: bool nullable, bytes: binary nullable, double: float64 nullable, enum: dictionary<values=utf8, indices=int32, ordered=false> nullable, message: struct<field1: utf8 nullable> nullable, oneofstring: utf8 nullable, oneofmessage: struct<field1: utf8 nullable> nullable, simple_map: map<int32, utf8, items_nullable> nullable, complex_map: map<utf8, struct<field1: utf8 nullable>, items_nullable> nullable, simple_list: list<item: utf8, nullable> nullable, complex_list: list<item: struct<field1: utf8 nullable>, nullable> nullable>, nullable>, nullable`

	complexNested := util_message.ComplexNested{
		AllTheTypesNoAnyA: []*util_message.AllTheTypesNoAny{f.msg.(*util_message.AllTheTypesNoAny)},
		AllTheTypesNoAnyB: []*util_message.AllTheTypesNoAny{f.msg.(*util_message.AllTheTypesNoAny)},
	}
	jsonStr = fmt.Sprintf(`[{ "all_the_types_no_any_a": [%s], "all_the_types_no_any_b": [%s] }]`, f.jsonStr, f.jsonStr)
	pmr = NewProtobufMessageReflection(&complexNested)
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	// exclude one value
	complexNested = util_message.ComplexNested{
		AllTheTypesNoAnyB: []*util_message.AllTheTypesNoAny{f.msg.(*util_message.AllTheTypesNoAny)},
	}
	jsonStr = fmt.Sprintf(`[{ "all_the_types_no_any_a": [], "all_the_types_no_any_b": [%s] }]`, f.jsonStr)
	pmr = NewProtobufMessageReflection(&complexNested)
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	// exclude both values
	complexNested = util_message.ComplexNested{}
	jsonStr = `[{ "all_the_types_no_any_a": [], "all_the_types_no_any_b": [] }]`
	pmr = NewProtobufMessageReflection(&complexNested)
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	schema = `schema:
  fields: 2
    - complex_nested: type=struct<all_the_types_no_any_a: list<item: struct<str: utf8 nullable, int32: int32 nullable, int64: int64 nullable, sint32: int32 nullable, sin64: int64 nullable, uint32: uint32 nullable, uint64: uint64 nullable, fixed32: uint32 nullable, fixed64: uint64 nullable, sfixed32: int32 nullable, bool: bool nullable, bytes: binary nullable, double: float64 nullable, enum: dictionary<values=utf8, indices=int32, ordered=false> nullable, message: struct<field1: utf8 nullable> nullable, oneofstring: utf8 nullable, oneofmessage: struct<field1: utf8 nullable> nullable, simple_map: map<int32, utf8, items_nullable> nullable, complex_map: map<utf8, struct<field1: utf8 nullable>, items_nullable> nullable, simple_list: list<item: utf8, nullable> nullable, complex_list: list<item: struct<field1: utf8 nullable>, nullable> nullable>, nullable> nullable, all_the_types_no_any_b: list<item: struct<str: utf8 nullable, int32: int32 nullable, int64: int64 nullable, sint32: int32 nullable, sin64: int64 nullable, uint32: uint32 nullable, uint64: uint64 nullable, fixed32: uint32 nullable, fixed64: uint64 nullable, sfixed32: int32 nullable, bool: bool nullable, bytes: binary nullable, double: float64 nullable, enum: dictionary<values=utf8, indices=int32, ordered=false> nullable, message: struct<field1: utf8 nullable> nullable, oneofstring: utf8 nullable, oneofmessage: struct<field1: utf8 nullable> nullable, simple_map: map<int32, utf8, items_nullable> nullable, complex_map: map<utf8, struct<field1: utf8 nullable>, items_nullable> nullable, simple_list: list<item: utf8, nullable> nullable, complex_list: list<item: struct<field1: utf8 nullable>, nullable> nullable>, nullable> nullable>, nullable
    - simple_nested: type=struct<simple_a: list<item: struct<field1: utf8 nullable>, nullable> nullable, simple_b: list<item: struct<field1: utf8 nullable>, nullable> nullable>, nullable`

	deepNested := util_message.DeepNested{
		ComplexNested: &complexNested,
		SimpleNested:  &simpleNested,
	}
	jsonStr = `[{ "simple_nested": {"simple_a":[], "simple_b":[]}, "complex_nested": {"all_the_types_no_any_a": [], "all_the_types_no_any_b": []} }]`
	pmr = NewProtobufMessageReflection(&deepNested)
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	// exclude one value
	deepNested = util_message.DeepNested{
		ComplexNested: &complexNested,
	}
	jsonStr = `[{ "simple_nested": null, "complex_nested": {"all_the_types_no_any_a": [], "all_the_types_no_any_b": []} }]`
	pmr = NewProtobufMessageReflection(&deepNested)
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)

	// exclude both values
	deepNested = util_message.DeepNested{}
	pmr = NewProtobufMessageReflection(&deepNested)
	jsonStr = `[{ "simple_nested": null, "complex_nested": null }]`
	CheckSchema(t, pmr, schema)
	CheckRecord(t, pmr, jsonStr)
}

func TestRecordReturnsOneRowForZeroFieldSchema(t *testing.T) {
	excludeAll := func(*ProtobufFieldReflection) bool { return true }
	pmr := NewProtobufMessageReflection(&util_message.AllTheTypesNoAny{}, WithExclusionPolicy(excludeAll))

	rec := pmr.Record(memory.DefaultAllocator)
	require.NotNil(t, rec)
	defer rec.Release()
	require.EqualValues(t, 1, rec.NumRows())
	require.EqualValues(t, 0, rec.NumCols())
}

type testProtobufReflection struct {
	ProtobufFieldReflection
}

func (tpr testProtobufReflection) isNull() bool {
	return false
}

func TestAppendValueOrNull(t *testing.T) {
	unsupportedField := arrow.Field{Name: "Test", Type: arrow.FixedWidthTypes.Time32s}
	schema := arrow.NewSchema([]arrow.Field{unsupportedField}, nil)
	mem := memory.NewGoAllocator()
	recordBuilder := array.NewRecordBuilder(mem, schema)
	pmfr := ProtobufMessageFieldReflection{
		protobufReflection: &testProtobufReflection{},
		Field:              arrow.Field{Name: "Test", Type: arrow.FixedWidthTypes.Time32s},
	}
	got := pmfr.AppendValueOrNull(recordBuilder.Field(0), mem)
	want := "not able to appendValueOrNull for type TIME32"
	assert.EqualErrorf(t, got, want, "Error is: %v, want: %v", got, want)
}

func TestAppendEnumReleasesDictionaryValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	pmr := NewProtobufMessageReflection(AllTheTypesNoAnyFixture().msg)
	var enumField *ProtobufMessageFieldReflection
	for i := range pmr.fields {
		if pmr.fields[i].Type.ID() == arrow.DICTIONARY {
			enumField = &pmr.fields[i]
			break
		}
	}
	require.NotNil(t, enumField)

	bldr := array.NewDictionaryBuilder(mem, enumField.Type.(*arrow.DictionaryType))
	require.NoError(t, enumField.AppendValueOrNull(bldr, mem))
	bldr.Release()
	mem.AssertSize(t, 0)
}

func TestGetMapKeyRejectsUnsupportedType(t *testing.T) {
	_, err := getMapKey(reflect.ValueOf(struct{}{}))
	require.Error(t, err)
	assert.ErrorContains(t, err, "unsupported map key kind")
}

func TestMapAppendReturnsContextualErrorForUnsupportedKey(t *testing.T) {
	msg := util_message.AllTheTypesNoAny{SimpleMap: map[int32]string{1: "value"}}
	pmr := NewProtobufMessageReflection(&msg)

	var field *ProtobufMessageFieldReflection
	for i := range pmr.fields {
		if pmr.fields[i].name() == "simple_map" {
			field = &pmr.fields[i]
			break
		}
	}
	require.NotNil(t, field)
	fr := field.protobufReflection.(*ProtobufFieldReflection)

	badMapReflection := &protobufMapReflection{
		ProtobufFieldReflection: ProtobufFieldReflection{
			parent:        fr.parent,
			descriptor:    fr.descriptor,
			prValue:       fr.prValue,
			rValue:        reflect.ValueOf(map[struct{}]string{{}: "value"}),
			schemaOptions: fr.schemaOptions,
		},
	}
	badField := ProtobufMessageFieldReflection{
		parent:             field.parent,
		protobufReflection: badMapReflection,
		Field:              field.Field,
	}

	schema := arrow.NewSchema([]arrow.Field{badField.Field}, nil)
	mem := memory.NewGoAllocator()
	recordBuilder := array.NewRecordBuilder(mem, schema)

	err := badField.AppendValueOrNull(recordBuilder.Field(0), mem)
	require.Error(t, err)
	assert.ErrorContains(t, err, "failed to append map field")
	assert.ErrorContains(t, err, "simple_map")
}

func TestRecordFromProtobufStruct(t *testing.T) {
	message, err := structpb.NewStruct(map[string]any{
		"null":   nil,
		"number": 1.5,
		"string": "a <b> & c",
		"bool":   true,
		"struct": map[string]any{"z": 1, "a": map[string]any{"deep": "value"}},
		"list":   []any{1, "two", []any{false}, map[string]any{}},
	})
	require.NoError(t, err)
	excludeNull := WithExclusionPolicy(func(pfr *ProtobufFieldReflection) bool {
		return pfr.GetDescriptor().Name() == "null_value"
	})

	tests := []struct {
		name   string
		msg    proto.Message
		opts   []option
		schema string
		want   string
	}{
		{
			name: "map values",
			msg:  message,
			schema: `schema:
  fields: 1
    - fields: type=map<utf8, extension<arrow.json[storage_type=utf8]>, items_nullable>, nullable`,
			want: `[{"fields": [
				{"key": "null", "value": null},
				{"key": "number", "value": 1.5},
				{"key": "string", "value": "a <b> & c"},
				{"key": "bool", "value": true},
				{"key": "struct", "value": {"a": {"deep": "value"}, "z": 1}},
				{"key": "list", "value": [1, "two", [false], {}]}
			]}]`,
		},
		{
			name: "list items",
			msg:  message.Fields["list"].GetListValue(),
			schema: `schema:
  fields: 1
    - values: type=list<item: extension<arrow.json[storage_type=utf8]>, nullable>, nullable`,
			want: `[{"values": [1, "two", [false], {}]}]`,
		},
		{
			name: "struct field",
			msg:  message.Fields["struct"],
			opts: []option{excludeNull},
			schema: `schema:
  fields: 5
    - number_value: type=float64, nullable
    - string_value: type=utf8, nullable
    - bool_value: type=bool, nullable
    - struct_value: type=extension<arrow.json[storage_type=utf8]>, nullable
    - list_value: type=extension<arrow.json[storage_type=utf8]>, nullable`,
			want: `[{"number_value": 0, "string_value": "", "bool_value": false, "struct_value": {"a": {"deep": "value"}, "z": 1}, "list_value": null}]`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			pmr := NewProtobufMessageReflection(test.msg, test.opts...)
			CheckSchema(t, pmr, test.schema)

			record, err := pmr.RecordWithError(mem)
			require.NoError(t, err)
			defer record.Release()

			got, err := record.MarshalJSON()
			require.NoError(t, err)
			var gotRows, wantRows []map[string]any
			require.NoError(t, json.Unmarshal(got, &gotRows))
			require.NoError(t, json.Unmarshal([]byte(test.want), &wantRows))
			require.Len(t, gotRows, 1)
			for name, want := range wantRows[0] {
				if name == "fields" {
					assert.ElementsMatch(t, want, gotRows[0][name])
				} else {
					assert.Equal(t, want, gotRows[0][name])
				}
			}
			assert.Len(t, gotRows[0], len(wantRows[0]))
		})
	}
}

func TestRecordFromProtobufStructStoresCompactJSON(t *testing.T) {
	list, err := structpb.NewList([]any{map[string]any{"b": []any{1, 2}, "a": "x y"}, nil})
	require.NoError(t, err)

	record, err := NewProtobufMessageReflection(list).RecordWithError(nil)
	require.NoError(t, err)
	defer record.Release()

	values := record.Column(0).(*array.List).ListValues().(*extensions.JSONArray)
	require.Equal(t, 2, values.Len())
	assert.Equal(t, `{"a":"x y","b":[1,2]}`, values.Storage().(*array.String).Value(0))
	assert.Equal(t, `null`, values.Storage().(*array.String).Value(1))
	assert.Zero(t, values.NullN())
}

func TestRecordFromProtobufStructReportsInvalidValues(t *testing.T) {
	list := &structpb.ListValue{Values: []*structpb.Value{structpb.NewNumberValue(math.NaN())}}

	_, err := NewProtobufMessageReflection(list).RecordWithError(nil)
	require.ErrorContains(t, err, "NaN")
}

func TestUnionReflectionHandlesUnsetAndNilOneofValues(t *testing.T) {
	tests := []struct {
		name           string
		msg            proto.Message
		expectedActive arrow.UnionTypeCode
	}{
		{"unset", &util_message.AllTheTypes{}, -1},
		{"nil pointer", &util_message.AllTheTypes{Oneof: (*util_message.AllTheTypes_Oneofmessage)(nil)}, -1},
		{"valid", &util_message.AllTheTypes{Oneof: &util_message.AllTheTypes_Oneofstring{Oneofstring: "value"}}, 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pmr := NewProtobufMessageReflection(test.msg, WithOneOfHandler(OneOfDenseUnion))
			var field *ProtobufMessageFieldReflection
			for i := range pmr.fields {
				if pmr.fields[i].name() == "oneof" {
					field = &pmr.fields[i]
					break
				}
			}
			require.NotNil(t, field)

			fr := field.protobufReflection.(*ProtobufFieldReflection)
			assert.NotPanics(t, func() {
				gotActive := fr.asUnion().whichOne()
				assert.Equal(t, test.expectedActive, gotActive)
				if test.expectedActive == -1 {
					assert.Nil(t, fr.asUnion().getField())
				} else {
					assert.NotNil(t, fr.asUnion().getField())
				}
			})
		})
	}
}
