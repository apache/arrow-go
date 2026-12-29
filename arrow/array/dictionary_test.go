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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type PrimitiveDictionaryTestSuite struct {
	suite.Suite

	mem    *memory.CheckedAllocator
	typ    arrow.DataType
	reftyp reflect.Type
}

func (p *PrimitiveDictionaryTestSuite) SetupTest() {
	p.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
}

func (p *PrimitiveDictionaryTestSuite) TearDownTest() {
	p.mem.AssertSize(p.T(), 0)
}

func TestPrimitiveDictionaryBuilders(t *testing.T) {
	tests := []struct {
		name   string
		typ    arrow.DataType
		reftyp reflect.Type
	}{
		{"int8", arrow.PrimitiveTypes.Int8, reflect.TypeOf(int8(0))},
		{"uint8", arrow.PrimitiveTypes.Uint8, reflect.TypeOf(uint8(0))},
		{"int16", arrow.PrimitiveTypes.Int16, reflect.TypeOf(int16(0))},
		{"uint16", arrow.PrimitiveTypes.Uint16, reflect.TypeOf(uint16(0))},
		{"int32", arrow.PrimitiveTypes.Int32, reflect.TypeOf(int32(0))},
		{"uint32", arrow.PrimitiveTypes.Uint32, reflect.TypeOf(uint32(0))},
		{"int64", arrow.PrimitiveTypes.Int64, reflect.TypeOf(int64(0))},
		{"uint64", arrow.PrimitiveTypes.Uint64, reflect.TypeOf(uint64(0))},
		{"float32", arrow.PrimitiveTypes.Float32, reflect.TypeOf(float32(0))},
		{"float64", arrow.PrimitiveTypes.Float64, reflect.TypeOf(float64(0))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			suite.Run(t, &PrimitiveDictionaryTestSuite{typ: tt.typ, reftyp: tt.reftyp})
		})
	}
}

func (p *PrimitiveDictionaryTestSuite) TestDictionaryBuilderBasic() {
	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: p.typ}
	bldr := array.NewDictionaryBuilder(p.mem, expectedType)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appfn := builder.MethodByName("Append")
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	bldr.AppendNull()

	p.EqualValues(4, bldr.Len())
	p.EqualValues(1, bldr.NullN())

	p.EqualValues(2, bldr.DictionarySize())

	arr := bldr.NewArray().(*array.Dictionary)
	defer arr.Release()

	p.True(arrow.TypeEqual(expectedType, arr.DataType()))
	expectedDict, _, err := array.FromJSON(p.mem, expectedType.ValueType, strings.NewReader("[1, 2]"))
	p.NoError(err)
	defer expectedDict.Release()

	expectedIndices, _, err := array.FromJSON(p.mem, expectedType.IndexType, strings.NewReader("[0, 1, 0, null]"))
	p.NoError(err)
	defer expectedIndices.Release()

	expected := array.NewDictionaryArray(expectedType, expectedIndices, expectedDict)
	defer expected.Release()

	p.True(array.Equal(expected, arr))
}

func (p *PrimitiveDictionaryTestSuite) TestDictionaryBuilderInit() {
	valueType := p.typ
	dictArr, _, err := array.FromJSON(p.mem, valueType, strings.NewReader("[1, 2]"))
	p.NoError(err)
	defer dictArr.Release()

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: valueType}
	bldr := array.NewDictionaryBuilderWithDict(p.mem, dictType, dictArr)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appfn := builder.MethodByName("Append")
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	bldr.AppendNull()

	p.EqualValues(4, bldr.Len())
	p.EqualValues(1, bldr.NullN())

	arr := bldr.NewDictionaryArray()
	defer arr.Release()

	expectedIndices, _, err := array.FromJSON(p.mem, dictType.IndexType, strings.NewReader("[0, 1, 0, null]"))
	p.NoError(err)
	defer expectedIndices.Release()

	expected := array.NewDictionaryArray(dictType, expectedIndices, dictArr)
	defer expected.Release()

	p.True(array.Equal(expected, arr))
}

func (p *PrimitiveDictionaryTestSuite) TestDictionaryBuilderReserveAndAppend() {
	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: p.typ}
	bldr := array.NewDictionaryBuilder(p.mem, expectedType)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appendFn := builder.MethodByName("UnsafeAppend")
	validFn := builder.MethodByName("UnsafeAppendBoolToBitmap")

	bldr.Reserve(7)
	validFn.Call([]reflect.Value{reflect.ValueOf(true)})
	validFn.Call([]reflect.Value{reflect.ValueOf(false)})
	appendFn.Call([]reflect.Value{reflect.ValueOf(0).Convert(p.reftyp)})
	appendFn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})
	validFn.Call([]reflect.Value{reflect.ValueOf(false)})
	appendFn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})
	appendFn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})

	p.EqualValues(7, bldr.Len())
	p.EqualValues(2, bldr.NullN())

	p.EqualValues(3, bldr.DictionarySize())

	arr := bldr.NewArray().(*array.Dictionary)
	defer arr.Release()

	p.True(arrow.TypeEqual(expectedType, arr.DataType()))
	expectedDict, _, err := array.FromJSON(p.mem, expectedType.ValueType, strings.NewReader("[0, 1, 2]"))
	p.NoError(err)
	defer expectedDict.Release()

	expectedIndices, _, err := array.FromJSON(p.mem, expectedType.IndexType, strings.NewReader("[0, null, 0, 1, null, 1, 2]"))
	p.NoError(err)
	defer expectedIndices.Release()

	expected := array.NewDictionaryArray(expectedType, expectedIndices, expectedDict)
	defer expected.Release()

	p.True(array.Equal(expected, arr))
}

func (p *PrimitiveDictionaryTestSuite) TestDictionaryNewBuilder() {
	valueType := p.typ
	dictArr, _, err := array.FromJSON(p.mem, valueType, strings.NewReader("[1, 2]"))
	p.NoError(err)
	defer dictArr.Release()

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: valueType}
	bldr := array.NewBuilder(p.mem, dictType)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appfn := builder.MethodByName("Append")
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	bldr.AppendNull()

	p.EqualValues(4, bldr.Len())
	p.EqualValues(1, bldr.NullN())

	arr := bldr.NewArray().(*array.Dictionary)
	defer arr.Release()

	expectedIndices, _, err := array.FromJSON(p.mem, dictType.IndexType, strings.NewReader("[0, 1, 0, null]"))
	p.NoError(err)
	defer expectedIndices.Release()

	expected := array.NewDictionaryArray(dictType, expectedIndices, dictArr)
	defer expected.Release()

	p.True(array.Equal(expected, arr))
}

func (p *PrimitiveDictionaryTestSuite) TestDictionaryBuilderAppendArr() {
	valueType := p.typ
	intermediate, _, err := array.FromJSON(p.mem, valueType, strings.NewReader("[1, 2, 1]"))
	p.NoError(err)
	defer intermediate.Release()

	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: p.typ}
	bldr := array.NewDictionaryBuilder(p.mem, expectedType)
	defer bldr.Release()

	bldr.AppendArray(intermediate)
	result := bldr.NewArray()
	defer result.Release()

	expectedDict, _, err := array.FromJSON(p.mem, expectedType.ValueType, strings.NewReader("[1, 2]"))
	p.NoError(err)
	defer expectedDict.Release()

	expectedIndices, _, err := array.FromJSON(p.mem, expectedType.IndexType, strings.NewReader("[0, 1, 0]"))
	p.NoError(err)
	defer expectedIndices.Release()

	expected := array.NewDictionaryArray(expectedType, expectedIndices, expectedDict)
	defer expected.Release()

	p.True(array.Equal(expected, result))
}

func (p *PrimitiveDictionaryTestSuite) TestDictionaryBuilderDeltaDictionary() {
	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: p.typ}
	bldr := array.NewDictionaryBuilder(p.mem, expectedType)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appfn := builder.MethodByName("Append")
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())

	result := bldr.NewArray()
	defer result.Release()

	exdict, _, err := array.FromJSON(p.mem, p.typ, strings.NewReader("[1, 2]"))
	p.NoError(err)
	defer exdict.Release()
	exindices, _, err := array.FromJSON(p.mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 0, 1]"))
	p.NoError(err)
	defer exindices.Release()
	expected := array.NewDictionaryArray(result.DataType().(*arrow.DictionaryType), exindices, exdict)
	defer expected.Release()
	p.True(array.Equal(expected, result))

	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())

	indices, delta, err := bldr.NewDelta()
	p.NoError(err)
	defer indices.Release()
	defer delta.Release()

	exindices, _, _ = array.FromJSON(p.mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[1, 2, 2, 0, 2]"))
	defer exindices.Release()
	exdelta, _, _ := array.FromJSON(p.mem, p.typ, strings.NewReader("[3]"))
	defer exdelta.Release()

	p.True(array.Equal(exindices, indices))
	p.True(array.Equal(exdelta, delta))
}

func (p *PrimitiveDictionaryTestSuite) TestDictionaryBuilderDoubleDeltaDictionary() {
	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: p.typ}
	bldr := array.NewDictionaryBuilder(p.mem, expectedType)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appfn := builder.MethodByName("Append")
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())

	result := bldr.NewArray()
	defer result.Release()

	exdict, _, err := array.FromJSON(p.mem, p.typ, strings.NewReader("[1, 2]"))
	p.NoError(err)
	defer exdict.Release()
	exindices, _, err := array.FromJSON(p.mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 0, 1]"))
	p.NoError(err)
	defer exindices.Release()
	expected := array.NewDictionaryArray(result.DataType().(*arrow.DictionaryType), exindices, exdict)
	defer expected.Release()
	p.True(array.Equal(expected, result))

	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())

	indices, delta, err := bldr.NewDelta()
	p.NoError(err)
	defer indices.Release()
	defer delta.Release()

	exindices, _, _ = array.FromJSON(p.mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[1, 2, 2, 0, 2]"))
	defer exindices.Release()
	exdelta, _, _ := array.FromJSON(p.mem, p.typ, strings.NewReader("[3]"))
	defer exdelta.Release()

	p.True(array.Equal(exindices, indices))
	p.True(array.Equal(exdelta, delta))

	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(4).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(5).Convert(p.reftyp)})[0].Interface())

	indices, delta, err = bldr.NewDelta()
	p.NoError(err)
	defer indices.Release()
	defer delta.Release()

	exindices, _, _ = array.FromJSON(p.mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 2, 3, 4]"))
	defer exindices.Release()
	exdelta, _, _ = array.FromJSON(p.mem, p.typ, strings.NewReader("[4, 5]"))
	defer exdelta.Release()

	p.True(array.Equal(exindices, indices))
	p.True(array.Equal(exdelta, delta))
}

func (p *PrimitiveDictionaryTestSuite) TestNewResetBehavior() {
	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: p.typ}
	bldr := array.NewDictionaryBuilder(p.mem, expectedType)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appfn := builder.MethodByName("Append")
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	bldr.AppendNull()
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())

	p.Less(0, bldr.Cap())
	p.Less(0, bldr.NullN())
	p.Equal(4, bldr.Len())

	result := bldr.NewDictionaryArray()
	defer result.Release()

	p.Zero(bldr.Cap())
	p.Zero(bldr.Len())
	p.Zero(bldr.NullN())

	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())
	bldr.AppendNull()
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(4).Convert(p.reftyp)})[0].Interface())

	result = bldr.NewDictionaryArray()
	defer result.Release()

	p.Equal(4, result.Dictionary().Len())
}

func (p *PrimitiveDictionaryTestSuite) TestResetFull() {
	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int32Type{}, ValueType: p.typ}
	bldr := array.NewDictionaryBuilder(p.mem, expectedType)
	defer bldr.Release()

	builder := reflect.ValueOf(bldr)
	appfn := builder.MethodByName("Append")
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	bldr.AppendNull()
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())

	result := bldr.NewDictionaryArray()
	defer result.Release()

	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(3).Convert(p.reftyp)})[0].Interface())
	result = bldr.NewDictionaryArray()
	defer result.Release()

	exindices, _, _ := array.FromJSON(p.mem, arrow.PrimitiveTypes.Int32, strings.NewReader("[2]"))
	exdict, _, _ := array.FromJSON(p.mem, p.typ, strings.NewReader("[1, 2, 3]"))
	defer exindices.Release()
	defer exdict.Release()

	p.True(array.Equal(exindices, result.Indices()))
	p.True(array.Equal(exdict, result.Dictionary()))

	bldr.ResetFull()
	p.Nil(appfn.Call([]reflect.Value{reflect.ValueOf(4).Convert(p.reftyp)})[0].Interface())
	result = bldr.NewDictionaryArray()
	defer result.Release()

	exindices, _, _ = array.FromJSON(p.mem, arrow.PrimitiveTypes.Int32, strings.NewReader("[0]"))
	exdict, _, _ = array.FromJSON(p.mem, p.typ, strings.NewReader("[4]"))
	defer exindices.Release()
	defer exdict.Release()

	p.True(array.Equal(exindices, result.Indices()))
	p.True(array.Equal(exdict, result.Dictionary()))
}

func (p *PrimitiveDictionaryTestSuite) TestStringRoundTrip() {
	dt := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: p.typ}
	b := array.NewDictionaryBuilder(p.mem, dt)
	defer b.Release()

	builder := reflect.ValueOf(b)
	fn := builder.MethodByName("Append")
	p.Nil(fn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	p.Nil(fn.Call([]reflect.Value{reflect.ValueOf(2).Convert(p.reftyp)})[0].Interface())
	p.Nil(fn.Call([]reflect.Value{reflect.ValueOf(1).Convert(p.reftyp)})[0].Interface())
	b.AppendNull()

	p.EqualValues(4, b.Len())
	p.EqualValues(1, b.NullN())

	arr := b.NewArray().(*array.Dictionary)
	defer arr.Release()
	p.True(arrow.TypeEqual(dt, arr.DataType()))

	b1 := array.NewDictionaryBuilder(p.mem, dt)
	defer b1.Release()

	for i := 0; i < arr.Len(); i++ {
		p.NoError(b1.AppendValueFromString(arr.ValueStr(i)))
	}

	arr1 := b1.NewArray().(*array.Dictionary)
	defer arr1.Release()

	p.Equal(arr.Len(), arr1.Len())
	p.True(array.Equal(arr, arr1))
}

func TestBasicStringDictionaryBuilder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.BinaryDictionaryBuilder)
	assert.NoError(t, builder.Append([]byte("test")))
	assert.NoError(t, builder.AppendString("test2"))
	assert.NoError(t, builder.AppendString("test"))

	assert.Equal(t, "test", builder.ValueStr(builder.GetValueIndex(0)))
	assert.Equal(t, "test2", builder.ValueStr(builder.GetValueIndex(1)))
	assert.Equal(t, "test", builder.ValueStr(builder.GetValueIndex(2)))

	result := bldr.NewDictionaryArray()
	defer result.Release()

	exdict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["test", "test2"]`))
	defer exdict.Release()
	exint, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 0]"))
	defer exint.Release()

	assert.True(t, arrow.TypeEqual(dictType, result.DataType()))
	expected := array.NewDictionaryArray(dictType, exint, exdict)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))
}

func TestStringDictionaryInsertValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	exdict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["c", "a", "b", "d"]`))
	defer exdict.Release()

	invalidDict, _, err := array.FromJSON(mem, arrow.BinaryTypes.Binary, strings.NewReader(`["ZQ==", "Zg=="]`))
	assert.NoError(t, err)
	defer invalidDict.Release()

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int16Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.BinaryDictionaryBuilder)
	assert.NoError(t, builder.InsertStringDictValues(exdict.(*array.String)))
	// inserting again should have no effect
	assert.NoError(t, builder.InsertStringDictValues(exdict.(*array.String)))

	assert.Error(t, builder.InsertDictValues(invalidDict.(*array.Binary)))

	for i := 0; i < 2; i++ {
		builder.AppendString("c")
		builder.AppendString("a")
		builder.AppendString("b")
		builder.AppendNull()
		builder.AppendString("d")
	}

	assert.Equal(t, 10, bldr.Len())

	result := bldr.NewDictionaryArray()
	defer result.Release()

	exindices, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int16, strings.NewReader("[0, 1, 2, null, 3, 0, 1, 2, null, 3]"))
	defer exindices.Release()
	expected := array.NewDictionaryArray(dictType, exindices, exdict)
	defer expected.Release()
	assert.True(t, array.Equal(expected, result))
}

func TestStringDictionaryBuilderInit(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictArr, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["test", "test2"]`))
	defer dictArr.Release()
	intarr, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 0]"))
	defer intarr.Release()

	dictType := &arrow.DictionaryType{IndexType: intarr.DataType().(arrow.FixedWidthDataType), ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilderWithDict(mem, dictType, dictArr)
	defer bldr.Release()

	builder := bldr.(*array.BinaryDictionaryBuilder)
	assert.NoError(t, builder.AppendString("test"))
	assert.NoError(t, builder.AppendString("test2"))
	assert.NoError(t, builder.AppendString("test"))

	result := bldr.NewDictionaryArray()
	defer result.Release()

	expected := array.NewDictionaryArray(dictType, intarr, dictArr)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))
}

func TestStringDictionaryBuilderAppendEmptyValue(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictArr, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["existing"]`))
	require.NoError(t, err)
	defer dictArr.Release()

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilderWithDict(mem, dictType, dictArr)
	defer bldr.Release()

	bldr.AppendEmptyValue()
	bldr.AppendEmptyValues(2)

	result := bldr.NewDictionaryArray()
	defer result.Release()

	dict := result.Dictionary().(*array.String)
	assert.Equal(t, 2, dict.Len())
	assert.Equal(t, "existing", dict.Value(0))
	assert.Empty(t, dict.Value(1))
	for i := 0; i < result.Len(); i++ {
		assert.False(t, result.IsNull(i))
		assert.Equal(t, 1, result.GetValueIndex(i))
		assert.Empty(t, result.GetOneForMarshal(i))
	}
}

func TestStringDictionaryBuilderOnlyNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	bldr.AppendNull()
	result := bldr.NewDictionaryArray()
	defer result.Release()

	dict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader("[]"))
	defer dict.Release()
	intarr, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[null]"))
	defer intarr.Release()

	expected := array.NewDictionaryArray(dictType, intarr, dict)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))
}

func TestStringDictionaryBuilderDelta(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.BinaryDictionaryBuilder)
	assert.NoError(t, builder.AppendString("test"))
	assert.NoError(t, builder.AppendString("test2"))
	assert.NoError(t, builder.AppendString("test"))

	result := bldr.NewDictionaryArray()
	defer result.Release()

	exdict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["test", "test2"]`))
	defer exdict.Release()
	exint, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 0]"))
	defer exint.Release()

	assert.True(t, arrow.TypeEqual(dictType, result.DataType()))
	expected := array.NewDictionaryArray(dictType, exint, exdict)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))

	assert.NoError(t, builder.AppendString("test2"))
	assert.NoError(t, builder.AppendString("test3"))
	assert.NoError(t, builder.AppendString("test2"))

	indices, delta, err := builder.NewDelta()
	assert.NoError(t, err)
	defer indices.Release()
	defer delta.Release()

	exdelta, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["test3"]`))
	defer exdelta.Release()
	exint, _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[1, 2, 1]"))
	defer exint.Release()

	assert.True(t, array.Equal(exdelta, delta))
	assert.True(t, array.Equal(exint, indices))
}

func TestStringDictionaryBuilderBigDelta(t *testing.T) {
	const testlen = 2048

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int16Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()
	builder := bldr.(*array.BinaryDictionaryBuilder)

	strbldr := array.NewStringBuilder(mem)
	defer strbldr.Release()

	intbldr := array.NewInt16Builder(mem)
	defer intbldr.Release()

	for idx := int16(0); idx < testlen; idx++ {
		var b strings.Builder
		b.WriteString("test")
		fmt.Fprint(&b, idx)

		val := b.String()
		assert.NoError(t, builder.AppendString(val))
		strbldr.Append(val)
		intbldr.Append(idx)
	}

	result := bldr.NewDictionaryArray()
	defer result.Release()
	strarr := strbldr.NewStringArray()
	defer strarr.Release()
	intarr := intbldr.NewInt16Array()
	defer intarr.Release()

	expected := array.NewDictionaryArray(dictType, intarr, strarr)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))

	strbldr2 := array.NewStringBuilder(mem)
	defer strbldr2.Release()
	intbldr2 := array.NewInt16Builder(mem)
	defer intbldr2.Release()

	for idx := int16(0); idx < testlen; idx++ {
		builder.AppendString("test1")
		intbldr2.Append(1)
	}
	for idx := int16(0); idx < testlen; idx++ {
		builder.AppendString("test_new_value1")
		intbldr2.Append(testlen)
	}
	strbldr2.Append("test_new_value1")

	indices2, delta2, err := bldr.NewDelta()
	assert.NoError(t, err)
	defer indices2.Release()
	defer delta2.Release()
	strarr2 := strbldr2.NewStringArray()
	defer strarr2.Release()
	intarr2 := intbldr2.NewInt16Array()
	defer intarr2.Release()

	assert.True(t, array.Equal(intarr2, indices2))
	assert.True(t, array.Equal(strarr2, delta2))

	strbldr3 := array.NewStringBuilder(mem)
	defer strbldr3.Release()
	intbldr3 := array.NewInt16Builder(mem)
	defer intbldr3.Release()

	for idx := int16(0); idx < testlen; idx++ {
		assert.NoError(t, builder.AppendString("test2"))
		intbldr3.Append(2)
	}
	for idx := int16(0); idx < testlen; idx++ {
		assert.NoError(t, builder.AppendString("test_new_value2"))
		intbldr3.Append(testlen + 1)
	}
	strbldr3.Append("test_new_value2")

	indices3, delta3, err := bldr.NewDelta()
	assert.NoError(t, err)
	defer indices3.Release()
	defer delta3.Release()
	strarr3 := strbldr3.NewStringArray()
	defer strarr3.Release()
	intarr3 := intbldr3.NewInt16Array()
	defer intarr3.Release()

	assert.True(t, array.Equal(intarr3, indices3))
	assert.True(t, array.Equal(strarr3, delta3))
}

func assertDictArrayJSON(t *testing.T, mem memory.Allocator, dt *arrow.DictionaryType, indices, dict string, got arrow.Array) {
	t.Helper()
	expected, err := array.DictArrayFromJSON(mem, dt, indices, dict)
	require.NoError(t, err)
	defer expected.Release()
	assert.Truef(t, array.Equal(expected, got), "got: %s, expected: %s", got, expected)
}

func assertJSONArray(t *testing.T, mem memory.Allocator, dt arrow.DataType, values string, got arrow.Array) {
	t.Helper()
	expected, _, err := array.FromJSON(mem, dt, strings.NewReader(values))
	require.NoError(t, err)
	defer expected.Release()
	assert.Truef(t, array.Equal(expected, got), "got: %s, expected: %s", got, expected)
}

func TestDictionaryBuilderReusesUnchangedDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType).(*array.BinaryDictionaryBuilder)
	defer bldr.Release()

	require.NoError(t, bldr.AppendString("a"))
	require.NoError(t, bldr.AppendString("b"))
	first := bldr.NewDictionaryArray()

	require.NoError(t, bldr.AppendString("b"))
	bldr.AppendNull()
	second := bldr.NewDictionaryArray()
	defer second.Release()

	assert.Same(t, first.Data().Dictionary(), second.Data().Dictionary())
	first.Release()

	require.NoError(t, bldr.AppendString("c"))
	third := bldr.NewDictionaryArray()
	defer third.Release()
	assert.NotSame(t, second.Data().Dictionary(), third.Data().Dictionary())

	require.NoError(t, bldr.AppendString("a"))
	fourth := bldr.NewDictionaryArray()
	defer fourth.Release()
	assert.Same(t, third.Data().Dictionary(), fourth.Data().Dictionary())

	assertDictArrayJSON(t, mem, dictType, `[1, null]`, `["a", "b"]`, second)
	assertDictArrayJSON(t, mem, dictType, `[2]`, `["a", "b", "c"]`, third)
	assertDictArrayJSON(t, mem, dictType, `[0]`, `["a", "b", "c"]`, fourth)
}

func TestDictionaryBuilderResetFullRebuildsDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType).(*array.BinaryDictionaryBuilder)
	defer bldr.Release()

	require.NoError(t, bldr.AppendString("a"))
	require.NoError(t, bldr.AppendString("b"))
	first := bldr.NewDictionaryArray()
	defer first.Release()

	bldr.ResetFull()
	require.NoError(t, bldr.AppendString("x"))
	require.NoError(t, bldr.AppendString("y"))
	second := bldr.NewDictionaryArray()
	defer second.Release()

	assertDictArrayJSON(t, mem, dictType, `[0, 1]`, `["a", "b"]`, first)
	assertDictArrayJSON(t, mem, dictType, `[0, 1]`, `["x", "y"]`, second)
}

func TestDictionaryBuilderNewDeltaWithReusedDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType).(*array.BinaryDictionaryBuilder)
	defer bldr.Release()

	require.NoError(t, bldr.AppendString("a"))
	require.NoError(t, bldr.AppendString("b"))
	first := bldr.NewDictionaryArray()
	defer first.Release()

	require.NoError(t, bldr.AppendString("b"))
	indices, delta, err := bldr.NewDelta()
	require.NoError(t, err)
	defer indices.Release()
	defer delta.Release()
	assertJSONArray(t, mem, arrow.PrimitiveTypes.Int8, `[1]`, indices)
	assertJSONArray(t, mem, arrow.BinaryTypes.String, `[]`, delta)

	require.NoError(t, bldr.AppendString("c"))
	indices2, delta2, err := bldr.NewDelta()
	require.NoError(t, err)
	defer indices2.Release()
	defer delta2.Release()
	assertJSONArray(t, mem, arrow.PrimitiveTypes.Int8, `[2]`, indices2)
	assertJSONArray(t, mem, arrow.BinaryTypes.String, `["c"]`, delta2)
}

func TestDictionaryBuilderReusesDictionaryForValueTypes(t *testing.T) {
	tests := []struct {
		valueType arrow.DataType
		values    string
	}{
		{arrow.PrimitiveTypes.Int64, `[1, 2, 1]`},
		{&arrow.FixedSizeBinaryType{ByteWidth: 3}, `["YWJj", "ZGVm", "YWJj"]`},
	}
	for _, tt := range tests {
		t.Run(tt.valueType.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			values, _, err := array.FromJSON(mem, tt.valueType, strings.NewReader(tt.values))
			require.NoError(t, err)
			defer values.Release()
			bldr := array.NewDictionaryBuilder(mem, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: tt.valueType})
			defer bldr.Release()

			require.NoError(t, bldr.AppendArray(values))
			first := bldr.NewDictionaryArray()
			defer first.Release()
			require.NoError(t, bldr.AppendArray(values))
			second := bldr.NewDictionaryArray()
			defer second.Release()

			assert.Same(t, first.Data().Dictionary(), second.Data().Dictionary())
			distinct := array.NewSlice(values, 0, 2)
			defer distinct.Release()
			assert.Truef(t, array.Equal(distinct, second.Dictionary()), "got: %s, expected: %s", second.Dictionary(), distinct)
		})
	}
}

func TestStringDictionaryBuilderIsNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.BinaryDictionaryBuilder)
	assert.NoError(t, builder.AppendString("test"))
	builder.AppendNull()
	assert.NoError(t, builder.AppendString("test2"))
	assert.NoError(t, builder.AppendString("test"))

	assert.False(t, bldr.IsNull(0))
	assert.True(t, bldr.IsNull(1))
	assert.False(t, bldr.IsNull(2))
	assert.False(t, bldr.IsNull(3))
}

func TestFixedSizeBinaryDictionaryBuilder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: &arrow.FixedSizeBinaryType{ByteWidth: 4}}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.FixedSizeBinaryDictionaryBuilder)
	test := []byte{12, 12, 11, 12}
	test2 := []byte{12, 12, 11, 11}
	assert.NoError(t, builder.Append(test))
	assert.NoError(t, builder.Append(test2))
	assert.NoError(t, builder.Append(test))

	result := builder.NewDictionaryArray()
	defer result.Release()

	fsbBldr := array.NewFixedSizeBinaryBuilder(mem, dictType.ValueType.(*arrow.FixedSizeBinaryType))
	defer fsbBldr.Release()

	fsbBldr.Append(test)
	fsbBldr.Append(test2)
	fsbArr := fsbBldr.NewFixedSizeBinaryArray()
	defer fsbArr.Release()

	intbldr := array.NewInt8Builder(mem)
	defer intbldr.Release()

	intbldr.AppendValues([]int8{0, 1, 0}, nil)
	intArr := intbldr.NewInt8Array()
	defer intArr.Release()

	expected := array.NewDictionaryArray(dictType, intArr, fsbArr)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))
}

func TestFixedSizeBinaryDictionaryBuilderInit(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	fsbBldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 4})
	defer fsbBldr.Release()

	test, test2 := []byte("abcd"), []byte("wxyz")
	fsbBldr.AppendValues([][]byte{test, test2}, nil)
	dictArr := fsbBldr.NewFixedSizeBinaryArray()
	defer dictArr.Release()

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: dictArr.DataType()}
	bldr := array.NewDictionaryBuilderWithDict(mem, dictType, dictArr)
	defer bldr.Release()

	builder := bldr.(*array.FixedSizeBinaryDictionaryBuilder)
	assert.NoError(t, builder.Append(test))
	assert.NoError(t, builder.Append(test2))
	assert.NoError(t, builder.Append(test))

	result := builder.NewDictionaryArray()
	defer result.Release()

	indices, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 0]"))
	defer indices.Release()

	expected := array.NewDictionaryArray(dictType, indices, dictArr)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))
}

func TestFixedSizeBinaryDictionaryBuilderMakeBuilder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	fsbBldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 4})
	defer fsbBldr.Release()

	test, test2 := []byte("abcd"), []byte("wxyz")
	fsbBldr.AppendValues([][]byte{test, test2}, nil)
	dictArr := fsbBldr.NewFixedSizeBinaryArray()
	defer dictArr.Release()

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: dictArr.DataType()}
	bldr := array.NewBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.FixedSizeBinaryDictionaryBuilder)
	assert.NoError(t, builder.Append(test))
	assert.NoError(t, builder.Append(test2))
	assert.NoError(t, builder.Append(test))

	result := builder.NewDictionaryArray()
	defer result.Release()

	indices, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader("[0, 1, 0]"))
	defer indices.Release()

	expected := array.NewDictionaryArray(dictType, indices, dictArr)
	defer expected.Release()

	assert.True(t, array.Equal(expected, result))
}

func TestFixedSizeBinaryDictionaryBuilderDeltaDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: &arrow.FixedSizeBinaryType{ByteWidth: 4}}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.FixedSizeBinaryDictionaryBuilder)
	test := []byte{12, 12, 11, 12}
	test2 := []byte{12, 12, 11, 11}
	test3 := []byte{12, 12, 11, 10}

	assert.NoError(t, builder.Append(test))
	assert.NoError(t, builder.Append(test2))
	assert.NoError(t, builder.Append(test))

	result1 := bldr.NewDictionaryArray()
	defer result1.Release()

	fsbBuilder := array.NewFixedSizeBinaryBuilder(mem, dictType.ValueType.(*arrow.FixedSizeBinaryType))
	defer fsbBuilder.Release()

	fsbBuilder.AppendValues([][]byte{test, test2}, nil)
	fsbArr1 := fsbBuilder.NewFixedSizeBinaryArray()
	defer fsbArr1.Release()

	intBuilder := array.NewInt8Builder(mem)
	defer intBuilder.Release()
	intBuilder.AppendValues([]int8{0, 1, 0}, nil)
	intArr1 := intBuilder.NewInt8Array()
	defer intArr1.Release()

	expected := array.NewDictionaryArray(dictType, intArr1, fsbArr1)
	defer expected.Release()
	assert.True(t, array.Equal(expected, result1))

	assert.NoError(t, builder.Append(test))
	assert.NoError(t, builder.Append(test2))
	assert.NoError(t, builder.Append(test3))

	indices2, delta2, err := builder.NewDelta()
	assert.NoError(t, err)
	defer indices2.Release()
	defer delta2.Release()

	fsbBuilder.Append(test3)
	fsbArr2 := fsbBuilder.NewFixedSizeBinaryArray()
	defer fsbArr2.Release()

	intBuilder.AppendValues([]int8{0, 1, 2}, nil)
	intArr2 := intBuilder.NewInt8Array()
	defer intArr2.Release()

	assert.True(t, array.Equal(intArr2, indices2))
	assert.True(t, array.Equal(fsbArr2, delta2))
}

func TestFixedSizeBinaryDictionaryStringRoundTrip(t *testing.T) {
	// 1. create array
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: &arrow.FixedSizeBinaryType{ByteWidth: 4}}
	b := array.NewDictionaryBuilder(mem, dictType)
	defer b.Release()

	builder := b.(*array.FixedSizeBinaryDictionaryBuilder)
	test := []byte{12, 12, 11, 12}
	test2 := []byte{12, 12, 11, 11}
	assert.NoError(t, builder.Append(test))
	assert.NoError(t, builder.Append(test2))
	assert.NoError(t, builder.Append(test))

	arr := builder.NewDictionaryArray()
	defer arr.Release()

	// 2. create array via AppendValueFromString
	b1 := array.NewDictionaryBuilder(mem, dictType)
	defer b1.Release()

	for i := 0; i < arr.Len(); i++ {
		assert.NoError(t, b1.AppendValueFromString(arr.ValueStr(i)))
	}

	arr1 := b1.NewArray().(*array.Dictionary)
	defer arr1.Release()

	assert.True(t, array.Equal(arr, arr1))
}

func TestNarrowDecimalDictionary(t *testing.T) {
	for _, dt := range []arrow.DataType{
		&arrow.Decimal32Type{Precision: 9, Scale: 2},
		&arrow.Decimal64Type{Precision: 18, Scale: 2},
	} {
		t.Run(dt.Name(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			typ := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: dt}
			seed, _, err := array.FromJSON(mem, dt, strings.NewReader(`["-1.25", null]`))
			require.NoError(t, err)
			defer seed.Release()
			b := array.NewDictionaryBuilderWithDict(mem, typ, seed)
			defer b.Release()

			// All entry points must use the same unscaled value as the dictionary key.
			switch typed := b.(type) {
			case *array.Decimal32DictionaryBuilder:
				require.NoError(t, typed.Append(-125))
			case *array.Decimal64DictionaryBuilder:
				require.NoError(t, typed.Append(-125))
			default:
				t.Fatalf("unexpected builder %T", b)
			}
			b.AppendEmptyValue()
			values, _, err := array.FromJSON(mem, dt, strings.NewReader(`["0.00", null, "4.25", "-1.25"]`))
			require.NoError(t, err)
			defer values.Release()
			require.NoError(t, b.AppendArray(values))
			got := b.NewDictionaryArray()
			defer got.Release()
			want, err := array.DictArrayFromJSON(mem, typ, "[0, 2, 2, null, 3, 0]", `["-1.25", null, "0.00", "4.25"]`)
			require.NoError(t, err)
			defer want.Release()
			require.True(t, array.Equal(want, got))

			u, err := array.NewDictionaryUnifier(mem, dt)
			require.NoError(t, err)
			defer u.Release()
			require.NoError(t, u.Unify(seed))
			indices, err := u.UnifyAndTranspose(values)
			require.NoError(t, err)
			defer indices.Release()
			checkTransposeMap(t, indices, []int32{2, 1, 3, 0})
			_, unified, err := u.GetResult()
			require.NoError(t, err)
			defer unified.Release()
			require.True(t, array.Equal(got.Dictionary(), unified))
		})
	}
}

func BenchmarkNarrowDecimalDictionary(b *testing.B) {
	b.Run("decimal32", func(b *testing.B) {
		benchmarkDecimalDictionary[decimal.Decimal32](b, &arrow.Decimal32Type{Precision: 9, Scale: 2})
	})
	b.Run("decimal64", func(b *testing.B) {
		benchmarkDecimalDictionary[decimal.Decimal64](b, &arrow.Decimal64Type{Precision: 18, Scale: 2})
	})
}

func benchmarkDecimalDictionary[T decimal.Decimal32 | decimal.Decimal64](b *testing.B, dt arrow.DataType) {
	typ := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: dt}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		builder := array.NewDictionaryBuilder(memory.DefaultAllocator, typ)
		builder.Reserve(4096)
		typed := builder.(interface{ Append(T) error })
		for j := 0; j < 4096; j++ {
			if err := typed.Append(T(j%512 - 256)); err != nil {
				b.Fatal(err)
			}
		}
		builder.NewDictionaryArray().Release()
		builder.Release()
	}
}

func TestDecimal128DictionaryBuilderBasic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	test := []decimal128.Num{decimal128.FromI64(12), decimal128.FromI64(12), decimal128.FromI64(11), decimal128.FromI64(12)}
	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: &arrow.Decimal128Type{Precision: 2, Scale: 0}}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.Decimal128DictionaryBuilder)
	for _, v := range test {
		assert.NoError(t, builder.Append(v))
	}

	result := bldr.NewDictionaryArray()
	defer result.Release()

	indices, _, _ := array.FromJSON(mem, dictType.IndexType, strings.NewReader("[0, 0, 1, 0]"))
	defer indices.Release()
	dict, _, _ := array.FromJSON(mem, dictType.ValueType, strings.NewReader("[12, 11]"))
	defer dict.Release()

	expected := array.NewDictionaryArray(dictType, indices, dict)
	defer expected.Release()

	assert.True(t, array.ApproxEqual(expected, result))
}

func TestDecimal256DictionaryBuilderBasic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	test := []decimal256.Num{decimal256.FromI64(12), decimal256.FromI64(12), decimal256.FromI64(11), decimal256.FromI64(12)}
	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: &arrow.Decimal256Type{Precision: 2, Scale: 0}}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.Decimal256DictionaryBuilder)
	for _, v := range test {
		assert.NoError(t, builder.Append(v))
	}

	result := bldr.NewDictionaryArray()
	defer result.Release()

	indices, _, _ := array.FromJSON(mem, dictType.IndexType, strings.NewReader("[0, 0, 1, 0]"))
	defer indices.Release()
	dict, _, _ := array.FromJSON(mem, dictType.ValueType, strings.NewReader("[12, 11]"))
	defer dict.Release()

	expected := array.NewDictionaryArray(dictType, indices, dict)
	defer expected.Release()

	assert.True(t, array.ApproxEqual(expected, result))
}

func TestNullDictionaryBuilderBasic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: arrow.Null}
	bldr := array.NewBuilder(mem, dictType)
	defer bldr.Release()

	builder := bldr.(*array.NullDictionaryBuilder)
	builder.AppendNulls(3)
	assert.Equal(t, 3, builder.Len())
	assert.Equal(t, 3, builder.NullN())

	nullarr, _, _ := array.FromJSON(mem, arrow.Null, strings.NewReader("[null, null, null]"))
	defer nullarr.Release()

	assert.NoError(t, builder.AppendArray(nullarr))
	assert.Equal(t, 6, bldr.Len())
	assert.Equal(t, 6, bldr.NullN())

	result := builder.NewDictionaryArray()
	defer result.Release()
	assert.Equal(t, 6, result.Len())
	assert.Equal(t, 6, result.NullN())
}

func TestDictionaryEquals(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	var (
		isValid                     = []bool{true, true, false, true, true, true}
		dict, dict2                 arrow.Array
		indices, indices2, indices3 arrow.Array
	)

	dict, _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["foo", "bar", "baz"]`))
	defer dict.Release()
	dictType := &arrow.DictionaryType{IndexType: &arrow.Uint16Type{}, ValueType: arrow.BinaryTypes.String}

	dict2, _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["foo", "bar", "baz", "qux"]`))
	defer dict2.Release()
	dictType2 := &arrow.DictionaryType{IndexType: &arrow.Uint16Type{}, ValueType: arrow.BinaryTypes.String}

	idxbuilder := array.NewUint16Builder(mem)
	defer idxbuilder.Release()

	idxbuilder.AppendValues([]uint16{1, 2, math.MaxUint16, 0, 2, 0}, isValid)
	indices = idxbuilder.NewArray()
	defer indices.Release()

	idxbuilder.AppendValues([]uint16{1, 2, 0, 0, 2, 0}, isValid)
	indices2 = idxbuilder.NewArray()
	defer indices2.Release()

	idxbuilder.AppendValues([]uint16{1, 1, 0, 0, 2, 0}, isValid)
	indices3 = idxbuilder.NewArray()
	defer indices3.Release()

	var (
		arr  = array.NewDictionaryArray(dictType, indices, dict)
		arr2 = array.NewDictionaryArray(dictType, indices2, dict)
		arr3 = array.NewDictionaryArray(dictType2, indices, dict2)
		arr4 = array.NewDictionaryArray(dictType, indices3, dict)
	)
	defer func() {
		arr.Release()
		arr2.Release()
		arr3.Release()
		arr4.Release()
	}()

	assert.True(t, array.Equal(arr, arr))
	// equal because the unequal index is masked by null
	assert.True(t, array.Equal(arr, arr2))
	// unequal dictionaries
	assert.False(t, array.Equal(arr, arr3))
	// unequal indices
	assert.False(t, array.Equal(arr, arr4))
	assert.True(t, array.SliceEqual(arr, 3, 6, arr4, 3, 6))
	assert.False(t, array.SliceEqual(arr, 1, 3, arr4, 1, 3))

	sz := arr.Len()
	slice := array.NewSlice(arr, 2, int64(sz))
	defer slice.Release()
	slice2 := array.NewSlice(arr, 2, int64(sz))
	defer slice2.Release()

	assert.Equal(t, sz-2, slice.Len())
	assert.True(t, array.Equal(slice, slice2))
	assert.True(t, array.SliceEqual(arr, 2, int64(arr.Len()), slice, 0, int64(slice.Len())))

	// chained slice
	slice2 = array.NewSlice(arr, 1, int64(arr.Len()))
	defer slice2.Release()
	slice2 = array.NewSlice(slice2, 1, int64(slice2.Len()))
	defer slice2.Release()

	assert.True(t, array.Equal(slice, slice2))
	slice = array.NewSlice(arr, 1, 4)
	defer slice.Release()
	slice2 = array.NewSlice(arr, 1, 4)
	defer slice2.Release()

	assert.Equal(t, 3, slice.Len())
	assert.True(t, array.Equal(slice, slice2))
	assert.True(t, array.SliceEqual(arr, 1, 4, slice, 0, int64(slice.Len())))
}

func TestDictionaryIndexTypes(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictIndexTypes := []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64,
	}

	for _, indextyp := range dictIndexTypes {
		t.Run(indextyp.Name(), func(t *testing.T) {
			scope := memory.NewCheckedAllocatorScope(mem)
			defer scope.CheckSize(t)

			dictType := &arrow.DictionaryType{IndexType: indextyp, ValueType: arrow.BinaryTypes.String}
			bldr := array.NewDictionaryBuilder(mem, dictType)
			defer bldr.Release()

			builder := bldr.(*array.BinaryDictionaryBuilder)
			builder.AppendString("foo")
			builder.AppendString("bar")
			builder.AppendString("foo")
			builder.AppendString("baz")
			builder.Append(nil)

			assert.Equal(t, 5, builder.Len())
			assert.Equal(t, 1, builder.NullN())

			result := builder.NewDictionaryArray()
			defer result.Release()

			expectedIndices, _, _ := array.FromJSON(mem, indextyp, strings.NewReader("[0, 1, 0, 2, null]"))
			defer expectedIndices.Release()

			assert.True(t, array.Equal(expectedIndices, result.Indices()))
		})
	}
}

func TestDictionaryFromArrays(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["foo", "bar", "baz"]`))
	defer dict.Release()

	dictIndexTypes := []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64,
	}

	for _, indextyp := range dictIndexTypes {
		t.Run(indextyp.Name(), func(t *testing.T) {
			scope := memory.NewCheckedAllocatorScope(mem)
			defer scope.CheckSize(t)

			dictType := &arrow.DictionaryType{IndexType: indextyp, ValueType: arrow.BinaryTypes.String}
			indices1, _, _ := array.FromJSON(mem, indextyp, strings.NewReader("[1, 2, 0, 0, 2, 0]"))
			defer indices1.Release()

			indices2, _, _ := array.FromJSON(mem, indextyp, strings.NewReader("[1, 2, 0, 3, 2, 0]"))
			defer indices2.Release()

			arr1, err := array.NewValidatedDictionaryArray(dictType, indices1, dict)
			assert.NoError(t, err)
			defer arr1.Release()

			_, err = array.NewValidatedDictionaryArray(dictType, indices2, dict)
			assert.Error(t, err)

			switch indextyp.ID() {
			case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64:
				indices3, _, _ := array.FromJSON(mem, indextyp, strings.NewReader("[1, 2, 0, null, 2, 0]"))
				defer indices3.Release()
				bitutil.ClearBit(indices3.Data().Buffers()[0].Bytes(), 2)
				arr3, err := array.NewValidatedDictionaryArray(dictType, indices3, dict)
				assert.NoError(t, err)
				defer arr3.Release()
			}

			indices4, _, _ := array.FromJSON(mem, indextyp, strings.NewReader("[1, 2, null, 3, 2, 0]"))
			defer indices4.Release()
			_, err = array.NewValidatedDictionaryArray(dictType, indices4, dict)
			assert.Error(t, err)

			diffIndexType := arrow.PrimitiveTypes.Int8
			if indextyp.ID() == arrow.INT8 {
				diffIndexType = arrow.PrimitiveTypes.Uint8
			}
			_, err = array.NewValidatedDictionaryArray(&arrow.DictionaryType{IndexType: diffIndexType, ValueType: arrow.BinaryTypes.String}, indices4, dict)
			assert.Error(t, err)
		})
	}
}

func TestValidatedDictionaryAllowsSignedIndexAtTypeLimit(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	indicesBuilder := array.NewInt8Builder(mem)
	indicesBuilder.Append(127)
	indices := indicesBuilder.NewArray()
	indicesBuilder.Release()
	defer indices.Release()

	dictBuilder := array.NewStringBuilder(mem)
	for i := 0; i < 128; i++ {
		dictBuilder.AppendString(fmt.Sprintf("value-%d", i))
	}
	dict := dictBuilder.NewArray()
	dictBuilder.Release()
	defer dict.Release()

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	result, err := array.NewValidatedDictionaryArray(dictType, indices, dict)
	require.NoError(t, err)
	require.NotNil(t, result)
	defer result.Release()
}

func TestListOfDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	rootBuilder := array.NewBuilder(mem, arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String}))
	defer rootBuilder.Release()

	listBldr := rootBuilder.(*array.ListBuilder)
	dictBldr := listBldr.ValueBuilder().(*array.BinaryDictionaryBuilder)

	listBldr.Append(true)
	expected := []string{}
	for _, a := range []byte("abc") {
		for _, d := range []byte("def") {
			for _, g := range []byte("ghi") {
				for _, j := range []byte("jkl") {
					for _, m := range []byte("mno") {
						for _, p := range []byte("pqr") {
							if a+d+g+j+m+p%16 == 0 {
								listBldr.Append(true)
							}

							str := string([]byte{a, d, g, j, m, p})
							dictBldr.AppendString(str)
							expected = append(expected, str)
						}
					}
				}
			}
		}
	}

	strbldr := array.NewStringBuilder(mem)
	defer strbldr.Release()
	strbldr.AppendValues(expected, nil)

	expectedDict := strbldr.NewStringArray()
	defer expectedDict.Release()

	arr := rootBuilder.NewArray()
	defer arr.Release()

	actualDict := arr.(*array.List).ListValues().(*array.Dictionary)
	assert.True(t, array.Equal(expectedDict, actualDict.Dictionary()))
}

func TestDictionaryCanCompareIndices(t *testing.T) {
	makeDict := func(mem memory.Allocator, idxType, valueType arrow.DataType, dictJSON string) *array.Dictionary {
		indices, _, _ := array.FromJSON(mem, idxType, strings.NewReader("[]"))
		defer indices.Release()
		dict, _, _ := array.FromJSON(mem, valueType, strings.NewReader(dictJSON))
		defer dict.Release()

		out, _ := array.NewValidatedDictionaryArray(&arrow.DictionaryType{IndexType: idxType, ValueType: valueType}, indices, dict)
		return out
	}

	compareSwap := func(t *testing.T, l, r *array.Dictionary, expected bool) {
		assert.Equalf(t, expected, l.CanCompareIndices(r), "left: %s\nright: %s\n", l, r)
		assert.Equalf(t, expected, r.CanCompareIndices(l), "left: %s\nright: %s\n", r, l)
	}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("same", func(t *testing.T) {
		arr := makeDict(mem, arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String, `["foo", "bar"]`)
		defer arr.Release()
		same := makeDict(mem, arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String, `["foo", "bar"]`)
		defer same.Release()
		compareSwap(t, arr, same, true)
	})

	t.Run("prefix dict", func(t *testing.T) {
		arr := makeDict(mem, arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String, `["foo", "bar", "quux"]`)
		defer arr.Release()
		prefixDict := makeDict(mem, arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String, `["foo", "bar"]`)
		defer prefixDict.Release()
		compareSwap(t, arr, prefixDict, true)
	})

	t.Run("indices need cast", func(t *testing.T) {
		arr := makeDict(mem, arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String, `["foo", "bar"]`)
		defer arr.Release()
		needcast := makeDict(mem, arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String, `["foo", "bar"]`)
		defer needcast.Release()
		compareSwap(t, arr, needcast, false)
	})

	t.Run("non prefix", func(t *testing.T) {
		arr := makeDict(mem, arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String, `["foo", "bar", "quux"]`)
		defer arr.Release()
		nonPrefix := makeDict(mem, arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String, `["foo", "blink"]`)
		defer nonPrefix.Release()
		compareSwap(t, arr, nonPrefix, false)
	})
}

func TestDictionaryGetValueIndex(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	indicesJson := "[5, 0, 1, 3, 2, 4]"
	indices64, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(indicesJson))
	defer indices64.Release()
	dict, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader("[10, 20, 30, 40, 50, 60]"))
	defer dict.Release()

	dictIndexTypes := []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64,
	}
	i64Index := indices64.(*array.Int64)
	for _, idxt := range dictIndexTypes {
		t.Run(idxt.Name(), func(t *testing.T) {
			indices, _, _ := array.FromJSON(mem, idxt, strings.NewReader(indicesJson))
			defer indices.Release()
			dictType := &arrow.DictionaryType{IndexType: idxt, ValueType: arrow.PrimitiveTypes.Int32}

			dictArr := array.NewDictionaryArray(dictType, indices, dict)
			defer dictArr.Release()

			const offset = 1
			slicedDictArr := array.NewSlice(dictArr, offset, int64(dictArr.Len()))
			defer slicedDictArr.Release()
			assert.EqualValues(t, "10", slicedDictArr.(*array.Dictionary).ValueStr(0))
			for i := 0; i < indices.Len(); i++ {
				assert.EqualValues(t, i64Index.Value(i), dictArr.GetValueIndex(i))
				if i < slicedDictArr.Len() {
					assert.EqualValues(t, i64Index.Value(i+offset), slicedDictArr.(*array.Dictionary).GetValueIndex(i))
				}
			}
		})
	}
}

func checkTransposeMap(t *testing.T, b *memory.Buffer, exp []int32) bool {
	got := arrow.Int32Traits.CastFromBytes(b.Bytes())
	return assert.Equal(t, exp, got)
}

func TestDictionaryUnifierNumeric(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := arrow.PrimitiveTypes.Int64

	d1, _, err := array.FromJSON(mem, dictType, strings.NewReader(`[3, 4, 7]`))
	require.NoError(t, err)
	d2, _, err := array.FromJSON(mem, dictType, strings.NewReader(`[1, 7, 4, 8]`))
	require.NoError(t, err)
	d3, _, err := array.FromJSON(mem, dictType, strings.NewReader(`[1, -200]`))
	require.NoError(t, err)

	expected := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: dictType}
	expectedDict, _, err := array.FromJSON(mem, dictType, strings.NewReader(`[3, 4, 7, 1, 8, -200]`))
	require.NoError(t, err)
	defer func() {
		d1.Release()
		d2.Release()
		d3.Release()
		expectedDict.Release()
	}()

	unifier, err := array.NewDictionaryUnifier(mem, dictType)
	assert.NoError(t, err)
	defer unifier.Release()

	assert.NoError(t, unifier.Unify(d1))
	assert.NoError(t, unifier.Unify(d2))
	assert.NoError(t, unifier.Unify(d3))

	invalid, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, -200]`))
	defer invalid.Release()
	assert.EqualError(t, unifier.Unify(invalid), "dictionary type different from unifier: int32, expected: int64")

	outType, outDict, err := unifier.GetResult()
	assert.NoError(t, err)
	defer outDict.Release()
	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	b1, err := unifier.UnifyAndTranspose(d1)
	assert.NoError(t, err)
	b2, err := unifier.UnifyAndTranspose(d2)
	assert.NoError(t, err)
	b3, err := unifier.UnifyAndTranspose(d3)
	assert.NoError(t, err)

	outType, outDict, err = unifier.GetResult()
	assert.NoError(t, err)
	defer func() {
		outDict.Release()
		b1.Release()
		b2.Release()
		b3.Release()
	}()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	checkTransposeMap(t, b1, []int32{0, 1, 2})
	checkTransposeMap(t, b2, []int32{3, 2, 1, 4})
	checkTransposeMap(t, b3, []int32{3, 5})
}

func TestDictionaryUnifierString(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := arrow.BinaryTypes.String
	d1, _, err := array.FromJSON(mem, dictType, strings.NewReader(`["foo", "bar"]`))
	require.NoError(t, err)
	defer d1.Release()

	d2, _, err := array.FromJSON(mem, dictType, strings.NewReader(`["quux", "foo"]`))
	require.NoError(t, err)
	defer d2.Release()

	expected := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: dictType}
	expectedDict, _, _ := array.FromJSON(mem, dictType, strings.NewReader(`["foo", "bar", "quux"]`))
	defer expectedDict.Release()

	unifier, err := array.NewDictionaryUnifier(mem, dictType)
	assert.NoError(t, err)
	defer unifier.Release()

	assert.NoError(t, unifier.Unify(d1))
	assert.NoError(t, unifier.Unify(d2))
	outType, outDict, err := unifier.GetResult()
	assert.NoError(t, err)
	defer outDict.Release()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	b1, err := unifier.UnifyAndTranspose(d1)
	assert.NoError(t, err)
	b2, err := unifier.UnifyAndTranspose(d2)
	assert.NoError(t, err)

	outType, outDict, err = unifier.GetResult()
	assert.NoError(t, err)
	defer func() {
		outDict.Release()
		b1.Release()
		b2.Release()
	}()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	checkTransposeMap(t, b1, []int32{0, 1})
	checkTransposeMap(t, b2, []int32{2, 0})
}

func TestDictionaryUnifierBinary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := arrow.BinaryTypes.Binary
	d1, _, err := array.FromJSON(mem, dictType, strings.NewReader(`["Zm9vCg==", "YmFyCg=="]`)) // base64("foo\n"), base64("bar\n")
	require.NoError(t, err)
	defer d1.Release()

	d2, _, err := array.FromJSON(mem, dictType, strings.NewReader(`["cXV1eAo=", "Zm9vCg=="]`)) // base64("quux\n"), base64("foo\n")
	require.NoError(t, err)
	defer d2.Release()

	expected := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: dictType}
	expectedDict, _, _ := array.FromJSON(mem, dictType, strings.NewReader(`["Zm9vCg==", "YmFyCg==", "cXV1eAo="]`))
	defer expectedDict.Release()

	unifier := array.NewBinaryDictionaryUnifier(mem)
	defer unifier.Release()

	assert.NoError(t, unifier.Unify(d1))
	assert.NoError(t, unifier.Unify(d2))
	outType, outDict, err := unifier.GetResult()
	assert.NoError(t, err)
	defer outDict.Release()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	b1, err := unifier.UnifyAndTranspose(d1)
	assert.NoError(t, err)
	b2, err := unifier.UnifyAndTranspose(d2)
	assert.NoError(t, err)

	outType, outDict, err = unifier.GetResult()
	assert.NoError(t, err)
	defer func() {
		outDict.Release()
		b1.Release()
		b2.Release()
	}()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	checkTransposeMap(t, b1, []int32{0, 1})
	checkTransposeMap(t, b2, []int32{2, 0})
}

func TestDictionaryUnifierFixedSizeBinary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	data := memory.NewBufferBytes([]byte(`foobarbazqux`))

	fsbData := array.NewData(dictType, 2, []*memory.Buffer{nil, memory.SliceBuffer(data, 0, 6)}, nil, 0, 0)
	defer fsbData.Release()
	d1 := array.NewFixedSizeBinaryData(fsbData)
	fsbData = array.NewData(dictType, 3, []*memory.Buffer{nil, memory.SliceBuffer(data, 3, 9)}, nil, 0, 0)
	defer fsbData.Release()
	d2 := array.NewFixedSizeBinaryData(fsbData)

	fsbData = array.NewData(dictType, 4, []*memory.Buffer{nil, data}, nil, 0, 0)
	defer fsbData.Release()
	expectedDict := array.NewFixedSizeBinaryData(fsbData)
	expected := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: dictType}

	unifier, err := array.NewDictionaryUnifier(mem, dictType)
	assert.NoError(t, err)

	defer func() {
		d1.Release()
		d2.Release()
		expectedDict.Release()
		unifier.Release()
	}()

	assert.NoError(t, unifier.Unify(d1))
	assert.NoError(t, unifier.Unify(d2))
	outType, outDict, err := unifier.GetResult()
	assert.NoError(t, err)
	defer outDict.Release()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	b1, err := unifier.UnifyAndTranspose(d1)
	assert.NoError(t, err)
	b2, err := unifier.UnifyAndTranspose(d2)
	assert.NoError(t, err)

	outType, outDict, err = unifier.GetResult()
	assert.NoError(t, err)
	defer func() {
		outDict.Release()
		b1.Release()
		b2.Release()
	}()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)

	checkTransposeMap(t, b1, []int32{0, 1})
	checkTransposeMap(t, b2, []int32{1, 2, 3})
}

func TestDictionaryUnifierLarge(t *testing.T) {
	// unifying larger dictionaries should choose the right index type
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.Reserve(120)
	for i := int32(0); i < 120; i++ {
		bldr.UnsafeAppend(i)
	}

	d1 := bldr.NewInt32Array()
	defer d1.Release()
	assert.EqualValues(t, 120, d1.Len())

	bldr.Reserve(30)
	for i := int32(110); i < 140; i++ {
		bldr.UnsafeAppend(i)
	}

	d2 := bldr.NewInt32Array()
	defer d2.Release()
	assert.EqualValues(t, 30, d2.Len())

	bldr.Reserve(140)
	for i := int32(0); i < 140; i++ {
		bldr.UnsafeAppend(i)
	}

	expectedDict := bldr.NewInt32Array()
	defer expectedDict.Release()
	assert.EqualValues(t, 140, expectedDict.Len())

	// int8 would be too narrow to hold all the values
	expected := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.PrimitiveTypes.Int32}

	unifier, err := array.NewDictionaryUnifier(mem, arrow.PrimitiveTypes.Int32)
	assert.NoError(t, err)
	defer unifier.Release()

	assert.NoError(t, unifier.Unify(d1))
	assert.NoError(t, unifier.Unify(d2))
	outType, outDict, err := unifier.GetResult()
	assert.NoError(t, err)
	defer outDict.Release()

	assert.Truef(t, arrow.TypeEqual(expected, outType), "got: %s, expected: %s", outType, expected)
	assert.Truef(t, array.Equal(expectedDict, outDict), "got: %s, expected: %s", outDict, expectedDict)
}

func checkDictionaryArray(t *testing.T, arr, expectedVals, expectedIndices arrow.Array) bool {
	require.IsType(t, (*array.Dictionary)(nil), arr)
	dictArr := arr.(*array.Dictionary)
	ret := true
	ret = ret && assert.Truef(t, array.Equal(expectedVals, dictArr.Dictionary()), "got: %s, expected: %s", dictArr.Dictionary(), expectedVals)
	return ret && assert.Truef(t, array.Equal(expectedIndices, dictArr.Indices()), "got: %s, expected: %s", dictArr.Indices(), expectedIndices)
}

func TestDictionaryUnifierSimpleChunkedArray(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	chunk1, _, _ := array.FromJSON(mem, dictType, strings.NewReader(`["ab", "cd", null, "cd"]`))
	chunk2, _, _ := array.FromJSON(mem, dictType, strings.NewReader(`["ef", "cd", "ef"]`))
	chunk3, _, _ := array.FromJSON(mem, dictType, strings.NewReader(`["ef", "ab", null, "ab"]`))
	chunk4, _, _ := array.FromJSON(mem, dictType, strings.NewReader(`[]`))
	chunked := arrow.NewChunked(dictType, []arrow.Array{chunk1, chunk2, chunk3, chunk4})
	defer func() {
		chunk1.Release()
		chunk2.Release()
		chunk3.Release()
		chunk4.Release()
		chunked.Release()
	}()

	unified, err := array.UnifyChunkedDicts(mem, chunked)
	assert.NoError(t, err)
	defer unified.Release()

	assert.Len(t, unified.Chunks(), 4)
	expectedDict, _, _ := array.FromJSON(mem, dictType.ValueType, strings.NewReader(`["ab", "cd", "ef"]`))
	defer expectedDict.Release()

	c1Indices, _, _ := array.FromJSON(mem, dictType.IndexType, strings.NewReader(`[0, 1, null, 1]`))
	defer c1Indices.Release()
	c2Indices, _, _ := array.FromJSON(mem, dictType.IndexType, strings.NewReader(`[2, 1, 2]`))
	defer c2Indices.Release()
	c3Indices, _, _ := array.FromJSON(mem, dictType.IndexType, strings.NewReader(`[2, 0, null, 0]`))
	defer c3Indices.Release()
	c4Indices, _, _ := array.FromJSON(mem, dictType.IndexType, strings.NewReader(`[]`))
	defer c4Indices.Release()
	checkDictionaryArray(t, unified.Chunk(0), expectedDict, c1Indices)
	checkDictionaryArray(t, unified.Chunk(1), expectedDict, c2Indices)
	checkDictionaryArray(t, unified.Chunk(2), expectedDict, c3Indices)
	checkDictionaryArray(t, unified.Chunk(3), expectedDict, c4Indices)
}

func TestDictionaryUnifierChunkedArrayZeroChunks(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	chunked := arrow.NewChunked(dictType, []arrow.Array{})
	unified, err := array.UnifyChunkedDicts(mem, chunked)
	assert.NoError(t, err)
	assert.True(t, array.ChunkedEqual(unified, chunked))
}

func TestDictionaryUnifierChunkedArrayOneChunk(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	chunk1, _, _ := array.FromJSON(mem, dictType, strings.NewReader(`["ab", "cd", null, "cd"]`))
	defer chunk1.Release()

	chunked := arrow.NewChunked(dictType, []arrow.Array{chunk1})
	defer chunked.Release()

	unified, err := array.UnifyChunkedDicts(mem, chunked)
	assert.NoError(t, err)
	defer unified.Release()

	assert.True(t, array.ChunkedEqual(unified, chunked))
	assert.Same(t, unified, chunked)
}

func TestDictionaryUnifierChunkedArrayNoDict(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	typ := arrow.PrimitiveTypes.Int8
	chunk1, _, _ := array.FromJSON(mem, typ, strings.NewReader(`[1, 1, 2, 3]`))
	defer chunk1.Release()

	chunk2, _, _ := array.FromJSON(mem, typ, strings.NewReader(`[5, 8, 13]`))
	defer chunk2.Release()

	chunked := arrow.NewChunked(typ, []arrow.Array{chunk1, chunk2})
	defer chunked.Release()

	unified, err := array.UnifyChunkedDicts(mem, chunked)
	assert.NoError(t, err)
	defer unified.Release()

	assert.True(t, array.ChunkedEqual(unified, chunked))
	assert.Same(t, unified, chunked)
}

func TestDictionaryUnifierChunkedArrayNested(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	typ := arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String})
	chunk1, _, err := array.FromJSON(mem, typ, strings.NewReader(`[["ab", "cd"], ["cd"]]`))
	assert.NoError(t, err)
	// defer chunk1.Release()
	chunk2, _, err := array.FromJSON(mem, typ, strings.NewReader(`[[], ["ef", "cd", "ef"]]`))
	assert.NoError(t, err)
	// defer chunk2.Release()
	chunked := arrow.NewChunked(typ, []arrow.Array{chunk1, chunk2})
	// defer chunked.Release()

	unified, err := array.UnifyChunkedDicts(mem, chunked)
	assert.NoError(t, err)
	// defer unified.Release()
	assert.Len(t, unified.Chunks(), 2)

	expectedDict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["ab", "cd", "ef"]`))
	// defer expectedDict.Release()

	unified1 := unified.Chunk(0).(*array.List)
	assert.Equal(t, []int32{0, 2, 3}, unified1.Offsets())
	expectedIndices1, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int16, strings.NewReader(`[0, 1, 1]`))
	// defer expectedIndices1.Release()
	checkDictionaryArray(t, unified1.ListValues(), expectedDict, expectedIndices1)

	unified2 := unified.Chunk(1).(*array.List)
	assert.Equal(t, []int32{0, 0, 3}, unified2.Offsets())
	expectedIndices2, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int16, strings.NewReader(`[2, 1, 2]`))
	// defer expectedIndices2.Release()
	checkDictionaryArray(t, unified2.ListValues(), expectedDict, expectedIndices2)
	defer func() {
		expectedIndices1.Release()
		expectedIndices2.Release()
		expectedDict.Release()
		unified.Release()
		chunked.Release()
		chunk2.Release()
		chunk1.Release()
	}()
}

func TestDictionaryUnifierChunkedArrayExtension(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := types.NewDictExtensionType()
	chunk1, _, err := array.FromJSON(mem, dt, strings.NewReader(`["ab", null, "cd", "ab"]`))
	assert.NoError(t, err)
	defer chunk1.Release()

	chunk2, _, err := array.FromJSON(mem, dt, strings.NewReader(`["ef", "ab", "ab"]`))
	assert.NoError(t, err)
	defer chunk2.Release()

	chunked := arrow.NewChunked(dt, []arrow.Array{chunk1, chunk2})
	defer chunked.Release()
	unified, err := array.UnifyChunkedDicts(mem, chunked)
	assert.NoError(t, err)
	defer unified.Release()
	assert.Len(t, unified.Chunks(), 2)

	expectedDict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["ab", "cd", "ef"]`))
	defer expectedDict.Release()

	unified1 := unified.Chunk(0).(array.ExtensionArray)
	assert.Truef(t, arrow.TypeEqual(dt, unified1.DataType()), "expected: %s, got: %s", dt, unified1.DataType())
	indices, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, null, 1, 0]`))
	defer indices.Release()
	checkDictionaryArray(t, unified1.Storage(), expectedDict, indices)

	unified2 := unified.Chunk(1).(array.ExtensionArray)
	assert.Truef(t, arrow.TypeEqual(dt, unified2.DataType()), "expected: %s, got: %s", dt, unified1.DataType())
	indices, _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[2, 0, 0]`))
	defer indices.Release()
	checkDictionaryArray(t, unified2.Storage(), expectedDict, indices)
}

func TestDictionaryUnifierChunkedArrayNestedDict(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	innerType := arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint32, ValueType: arrow.BinaryTypes.String})
	innerDict1, _, err := array.FromJSON(mem, innerType, strings.NewReader(`[["ab", "cd"], [], ["cd", null]]`))
	assert.NoError(t, err)
	defer innerDict1.Release()
	indices1, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[2, 1, 0, 1, 2]`))
	defer indices1.Release()

	chunk1 := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: innerType}, indices1, innerDict1)
	defer chunk1.Release()

	innerDict2, _, err := array.FromJSON(mem, innerType, strings.NewReader(`[["cd", "ef"], ["cd", null], []]`))
	assert.NoError(t, err)
	defer innerDict2.Release()
	indices2, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2, 2, 0]`))
	defer indices2.Release()

	chunk2 := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: indices2.DataType(), ValueType: innerType}, indices2, innerDict2)
	defer chunk2.Release()

	chunked := arrow.NewChunked(chunk1.DataType(), []arrow.Array{chunk1, chunk2})
	defer chunked.Release()

	unified, err := array.UnifyChunkedDicts(mem, chunked)
	assert.Nil(t, unified)
	assert.EqualError(t, err, "unimplemented dictionary value type, list<item: dictionary<values=utf8, indices=uint32, ordered=false>, nullable>")
}

func TestDictionaryUnifierTableZeroColumns(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{}, nil)
	table := array.NewTable(schema, []arrow.Column{}, 42)
	defer table.Release()

	unified, err := array.UnifyTableDicts(mem, table)
	assert.NoError(t, err)
	assert.True(t, schema.Equal(unified.Schema()))
	assert.EqualValues(t, 42, unified.NumRows())
	assert.True(t, array.TableEqual(table, unified))
}

func TestDictionaryAppendIndices(t *testing.T) {
	indexTypes := []arrow.DataType{
		arrow.PrimitiveTypes.Int8,
		arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint64,
	}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dict, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a", "b", "c", "d", "e", "f"]`))
	require.NoError(t, err)
	defer dict.Release()

	indices := []int{3, 4, 0, 3, 1, 4, 4, 5}

	for _, typ := range indexTypes {
		t.Run(typ.String(), func(t *testing.T) {
			scoped := memory.NewCheckedAllocatorScope(mem)
			defer scoped.CheckSize(t)

			dictType := &arrow.DictionaryType{
				IndexType: typ, ValueType: dict.DataType()}
			bldr := array.NewDictionaryBuilderWithDict(mem, dictType, dict)
			defer bldr.Release()

			bldr.AppendIndices(indices, nil)

			arr := bldr.NewDictionaryArray()
			defer arr.Release()

			arrIndices := arr.Indices()
			assert.EqualValues(t, len(indices), arr.Len())
			assert.EqualValues(t, len(indices), arrIndices.Len())

			assert.Equal(t, fmt.Sprint(indices), arrIndices.String())
		})
	}

	valid := []bool{true, false, true, false, true, true, false, true}
	for _, typ := range indexTypes {
		t.Run(fmt.Sprintf("%s with validity", typ), func(t *testing.T) {
			scoped := memory.NewCheckedAllocatorScope(mem)
			defer scoped.CheckSize(t)

			dictType := &arrow.DictionaryType{
				IndexType: typ, ValueType: dict.DataType()}
			bldr := array.NewDictionaryBuilderWithDict(mem, dictType, dict)
			defer bldr.Release()

			bldr.AppendIndices(indices[:3], valid[:3])
			bldr.AppendIndices(indices[3:], valid[3:])

			arr := bldr.NewDictionaryArray()
			defer arr.Release()

			assert.EqualValues(t, len(indices), arr.Len())
			assert.EqualValues(t, 3, arr.NullN())
			for i, wantValid := range valid {
				assert.Equal(t, !wantValid, arr.IsNull(i))
				assert.Equal(t, indices[i], arr.GetValueIndex(i))
			}
		})
	}

	t.Run("validity length mismatch", func(t *testing.T) {
		dictType := &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int32, ValueType: dict.DataType()}
		bldr := array.NewDictionaryBuilderWithDict(mem, dictType, dict)
		defer bldr.Release()

		assert.PanicsWithValue(t, "len(indices) != len(valid) && len(valid) != 0", func() {
			bldr.AppendIndices([]int{0}, []bool{true, false})
		})
	})
}

type panicAllocator struct {
	n       int
	paniced bool
	memory.Allocator
}

func (p *panicAllocator) Allocate(size int) []byte {
	if size > p.n {
		p.paniced = true
		panic("panic allocator")
	}
	return p.Allocator.Allocate(size)
}

func (p *panicAllocator) Reallocate(size int, b []byte) []byte {
	return p.Allocator.Reallocate(size, b)
}

func (p *panicAllocator) Free(b []byte) {
	p.Allocator.Free(b)
}

func TestBinaryDictionaryPanic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	allocator := &panicAllocator{
		n:         400,
		Allocator: mem,
	}

	expectedType := &arrow.DictionaryType{IndexType: &arrow.Int8Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(allocator, expectedType)
	defer bldr.Release()

	bldr.AppendNull()
	allocator.n = 0 // force panic
	func() {
		defer func() {
			recover()
		}()
		bldr.NewArray()
	}()
	assert.True(t, allocator.paniced)
}

func TestDictionaryBuilderDuration(t *testing.T) {
	// verify fix for https://github.com/apache/arrow-go/issues/516
	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.FixedWidthTypes.Duration_ms}
	bldr := array.NewDictionaryBuilder(memory.DefaultAllocator, dictType)
	defer bldr.Release()

	b := bldr.(*array.DurationDictionaryBuilder)
	assert.NoError(t, b.Append(arrow.Duration(42)))
	arr := b.NewDictionaryArray()
	defer arr.Release()
}

func BenchmarkBinaryDictionaryBuilder(b *testing.B) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(b, 0)

	dictType := &arrow.DictionaryType{IndexType: &arrow.Int32Type{}, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(mem, dictType)
	defer bldr.Release()

	randString := func() string {
		return fmt.Sprintf("test-%d", rand.Intn(30))
	}

	builder := bldr.(*array.BinaryDictionaryBuilder)
	for i := 0; i < b.N; i++ {
		assert.NoError(b, builder.AppendString(randString()))
	}
}

func TestDictionaryBuilderBinaryLikeValueTypes(t *testing.T) {
	const long = "a value longer than twelve bytes"
	cases := []struct {
		name   string
		vt     arrow.DataType
		binary bool
	}{
		{"string_view", arrow.BinaryTypes.StringView, false},
		{"binary_view", arrow.BinaryTypes.BinaryView, true},
		{"large_utf8", arrow.BinaryTypes.LargeString, false},
		{"large_binary", arrow.BinaryTypes.LargeBinary, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: tc.vt}
			isView := tc.vt.ID() == arrow.STRING_VIEW || tc.vt.ID() == arrow.BINARY_VIEW

			jsonValues := func(vals ...any) string {
				out := make([]any, len(vals))
				for i, v := range vals {
					if s, ok := v.(string); ok && tc.binary {
						v = base64.StdEncoding.EncodeToString([]byte(s))
					}
					out[i] = v
				}
				b, err := json.Marshal(out)
				require.NoError(t, err)
				return string(b)
			}
			fromJSON := func(mem memory.Allocator, typ arrow.DataType, js string) arrow.Array {
				arr, _, err := array.FromJSON(mem, typ, strings.NewReader(js))
				require.NoError(t, err)
				return arr
			}
			requireDict := func(t *testing.T, mem memory.Allocator, got arrow.Array, indices, dict string) {
				t.Helper()
				require.NoError(t, array.ValidateFull(got))
				want, err := array.DictArrayFromJSON(mem, dt, indices, dict)
				require.NoError(t, err)
				defer want.Release()
				assert.Truef(t, array.Equal(want, got), "got %v, want %v", got, want)
			}
			newBuilder := func(t *testing.T, mem memory.Allocator) *array.BinaryDictionaryBuilder {
				t.Helper()
				bldr := array.NewBuilder(mem, dt)
				b, ok := bldr.(*array.BinaryDictionaryBuilder)
				require.Truef(t, ok, "got builder %T", bldr)
				return b
			}

			t.Run("append", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				b := newBuilder(t, mem)
				defer b.Release()
				require.NoError(t, b.AppendString("alpha"))
				b.AppendNull()
				require.NoError(t, b.AppendString(long))
				require.NoError(t, b.Append([]byte("alpha")))
				b.AppendEmptyValue()
				require.NoError(t, b.AppendString(""))

				arr := b.NewArray()
				defer arr.Release()
				requireDict(t, mem, arr, `[0, null, 1, 0, 2, 2]`, jsonValues("alpha", long, ""))
			})

			t.Run("delta", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				b := newBuilder(t, mem)
				defer b.Release()
				require.NoError(t, b.AppendString("alpha"))
				require.NoError(t, b.AppendString("beta"))
				first := b.NewArray()
				defer first.Release()
				requireDict(t, mem, first, `[0, 1]`, jsonValues("alpha", "beta"))

				require.NoError(t, b.AppendString("beta"))
				require.NoError(t, b.AppendString(long))
				require.NoError(t, b.AppendString("gamma"))
				indices, delta, err := b.NewDelta()
				require.NoError(t, err)
				defer indices.Release()
				defer delta.Release()

				require.NoError(t, array.ValidateFull(delta))
				wantIdx := fromJSON(mem, arrow.PrimitiveTypes.Int32, `[1, 2, 3]`)
				defer wantIdx.Release()
				assert.Truef(t, array.Equal(wantIdx, indices), "indices: got %v", indices)
				wantDelta := fromJSON(mem, tc.vt, jsonValues(long, "gamma"))
				defer wantDelta.Release()
				assert.Truef(t, array.Equal(wantDelta, delta), "delta: got %v", delta)
			})

			t.Run("initial dictionary", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				init := fromJSON(mem, tc.vt, jsonValues("alpha", long))
				defer init.Release()
				bldr := array.NewDictionaryBuilderWithDict(mem, dt, init)
				defer bldr.Release()
				assert.Equal(t, 2, bldr.DictionarySize())

				b := bldr.(*array.BinaryDictionaryBuilder)
				require.NoError(t, b.AppendString(long))
				require.NoError(t, b.AppendString("beta"))
				require.NoError(t, b.AppendString("alpha"))

				arr := b.NewArray()
				defer arr.Release()
				requireDict(t, mem, arr, `[1, 2, 0]`, jsonValues("alpha", long, "beta"))
			})

			t.Run("FromJSON", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				arr := fromJSON(mem, dt, jsonValues("alpha", nil, long, "alpha"))
				defer arr.Release()
				requireDict(t, mem, arr, `[0, null, 1, 0]`, jsonValues("alpha", long))
			})

			t.Run("record builder", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				schema := arrow.NewSchema([]arrow.Field{{Name: "f", Type: dt, Nullable: true}}, nil)
				rb := array.NewRecordBuilder(mem, schema)
				defer rb.Release()
				fb, ok := rb.Field(0).(*array.BinaryDictionaryBuilder)
				require.Truef(t, ok, "got builder %T", rb.Field(0))
				require.NoError(t, fb.AppendString("alpha"))
				fb.AppendNull()
				require.NoError(t, fb.AppendString(long))

				rec := rb.NewRecordBatch()
				defer rec.Release()
				require.NoError(t, array.ValidateRecordFull(rec))
				requireDict(t, mem, rec.Column(0), `[0, null, 1]`, jsonValues("alpha", long))
			})

			t.Run("empty delta", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				b := newBuilder(t, mem)
				defer b.Release()
				require.NoError(t, b.AppendString(long))
				first := b.NewArray()
				defer first.Release()

				indices, delta, err := b.NewDelta()
				require.NoError(t, err)
				defer indices.Release()
				defer delta.Release()
				assert.Zero(t, indices.Len())
				assert.Zero(t, delta.Len())
				require.NoError(t, array.ValidateFull(delta))
			})

			if isView {
				t.Run("single data buffer", func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					b := newBuilder(t, mem)
					defer b.Release()
					// 600 values of 100 bytes exceed the 32 KiB default block size.
					for i := 0; i < 600; i++ {
						require.NoError(t, b.AppendString(fmt.Sprintf("%0100d", i)))
					}
					arr := b.NewArray()
					defer arr.Release()
					require.NoError(t, array.ValidateFull(arr))

					bufs := arr.(*array.Dictionary).Dictionary().Data().Buffers()
					require.Len(t, bufs, 3, "validity, views, one data buffer")
					assert.Equal(t, 600*100, bufs[2].Len())
				})

				t.Run("inline values have no data buffer", func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					b := newBuilder(t, mem)
					defer b.Release()
					require.NoError(t, b.AppendString("a"))
					require.NoError(t, b.AppendString("twelve bytes"))
					arr := b.NewArray()
					defer arr.Release()
					require.NoError(t, array.ValidateFull(arr))

					assert.Len(t, arr.(*array.Dictionary).Dictionary().Data().Buffers(), 2, "validity and views only")
				})

				t.Run("initial dictionary null slot", func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					init := fromJSON(mem, tc.vt, jsonValues("alpha", nil, long))
					defer init.Release()
					views := init.Data().Buffers()[1].Bytes()
					hdrSize := arrow.ViewHeaderTraits.BytesRequired(1)
					for i := hdrSize; i < 2*hdrSize; i++ {
						views[i] = 0xFF
					}
					require.True(t, init.IsNull(1))
					require.NoError(t, array.ValidateFull(init))

					bldr := array.NewDictionaryBuilderWithDict(mem, dt, init)
					defer bldr.Release()
					assert.Equal(t, 3, bldr.DictionarySize())

					b := bldr.(*array.BinaryDictionaryBuilder)
					require.NoError(t, b.AppendString(""))
					require.NoError(t, b.AppendString(long))
					arr := b.NewArray()
					defer arr.Release()
					requireDict(t, mem, arr, `[3, 2]`, jsonValues("alpha", nil, long, ""))
				})
			}

			t.Run("unifier", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				u, err := array.NewDictionaryUnifier(mem, tc.vt)
				require.NoError(t, err)
				defer u.Release()

				d1 := fromJSON(mem, tc.vt, jsonValues("alpha", nil, long))
				defer d1.Release()
				d2 := fromJSON(mem, tc.vt, jsonValues(long, "beta", "alpha"))
				defer d2.Release()

				require.NoError(t, u.Unify(d1))
				transposed, err := u.UnifyAndTranspose(d2)
				require.NoError(t, err)
				defer transposed.Release()
				assert.Equal(t, []int32{2, 3, 0}, arrow.Int32Traits.CastFromBytes(transposed.Bytes())[:3])

				outType, outDict, err := u.GetResult()
				require.NoError(t, err)
				defer outDict.Release()
				assert.True(t, arrow.TypeEqual(tc.vt, outType.(*arrow.DictionaryType).ValueType))
				require.NoError(t, array.ValidateFull(outDict))
				want := fromJSON(mem, tc.vt, jsonValues("alpha", nil, long, "beta"))
				defer want.Release()
				assert.Truef(t, array.Equal(want, outDict), "unified: got %v", outDict)
			})
		})
	}
}

func TestDictionaryBuilderInsertDictValuesNulls(t *testing.T) {
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	fromJSON := func(t *testing.T, mem memory.Allocator, dt arrow.DataType, data string) arrow.Array {
		t.Helper()
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(data))
		require.NoError(t, err)
		return arr
	}

	fsbType := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	decType := &arrow.Decimal128Type{Precision: 10, Scale: 2}
	strInit, strAppend := `["p", null, "", "a"]`, `["", null, "a"]`
	binInit := fmt.Sprintf(`[%q, null, %q, %q]`, b64("p"), b64(""), b64("a"))
	binAppend := fmt.Sprintf(`[%q, null, %q]`, b64(""), b64("a"))

	cases := []struct {
		name       string
		vt         arrow.DataType
		initJSON   string // [prefix, null, zero/empty, nonZero]
		appendJSON string // [zero/empty, null, nonZero]
		insert     func(b array.DictionaryBuilder, arr arrow.Array) error
	}{
		{
			name:       "Int32",
			vt:         arrow.PrimitiveTypes.Int32,
			initJSON:   `[9, null, 0, 1]`,
			appendJSON: `[0, null, 1]`,
			insert: func(b array.DictionaryBuilder, arr arrow.Array) error {
				return b.(*array.Int32DictionaryBuilder).InsertDictValues(arr.(*array.Int32))
			},
		},
		{
			name:       "String",
			vt:         arrow.BinaryTypes.String,
			initJSON:   strInit,
			appendJSON: strAppend,
			insert: func(b array.DictionaryBuilder, arr arrow.Array) error {
				return b.(*array.BinaryDictionaryBuilder).InsertStringDictValues(arr.(*array.String))
			},
		},
		{
			name:       "Binary",
			vt:         arrow.BinaryTypes.Binary,
			initJSON:   binInit,
			appendJSON: binAppend,
			insert: func(b array.DictionaryBuilder, arr arrow.Array) error {
				return b.(*array.BinaryDictionaryBuilder).InsertDictValues(arr.(*array.Binary))
			},
		},
		{name: "LargeString", vt: arrow.BinaryTypes.LargeString, initJSON: strInit, appendJSON: strAppend},
		{name: "LargeBinary", vt: arrow.BinaryTypes.LargeBinary, initJSON: binInit, appendJSON: binAppend},
		{name: "StringView", vt: arrow.BinaryTypes.StringView, initJSON: strInit, appendJSON: strAppend},
		{name: "BinaryView", vt: arrow.BinaryTypes.BinaryView, initJSON: binInit, appendJSON: binAppend},
		{
			name:       "FixedSizeBinary",
			vt:         fsbType,
			initJSON:   fmt.Sprintf(`[%q, null, %q, %q]`, b64("ppp"), b64("\x00\x00\x00"), b64("abc")),
			appendJSON: fmt.Sprintf(`[%q, null, %q]`, b64("\x00\x00\x00"), b64("abc")),
			insert: func(b array.DictionaryBuilder, arr arrow.Array) error {
				return b.(*array.FixedSizeBinaryDictionaryBuilder).InsertDictValues(arr.(*array.FixedSizeBinary))
			},
		},
		{
			name:       "Decimal128",
			vt:         decType,
			initJSON:   `["9.99", null, "0.00", "1.00"]`,
			appendJSON: `["0.00", null, "1.00"]`,
			insert: func(b array.DictionaryBuilder, arr arrow.Array) error {
				return b.(*array.Decimal128DictionaryBuilder).InsertDictValues(arr.(*array.Decimal128))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: tc.vt}
			full := fromJSON(t, mem, tc.vt, tc.initJSON)
			defer full.Release()
			init := array.NewSlice(full, 1, 4) // [null, zero/empty, nonZero] with non-zero offset
			defer init.Release()

			toAppend := fromJSON(t, mem, tc.vt, tc.appendJSON)
			defer toAppend.Release()
			wantIdx := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1, null, 2]`)
			defer wantIdx.Release()

			checkBuilder := func(t *testing.T, bldr array.DictionaryBuilder) {
				t.Helper()
				assert.Equal(t, 3, bldr.DictionarySize())
				require.NoError(t, bldr.AppendArray(toAppend))

				arr := bldr.NewDictionaryArray()
				defer arr.Release()
				require.NoError(t, array.ValidateFull(arr))

				dict := arr.Dictionary()
				assert.Equal(t, 1, dict.NullN())
				assert.True(t, dict.IsNull(0))
				assert.True(t, dict.IsValid(1))
				assert.True(t, dict.IsValid(2))
				assert.Truef(t, array.Equal(init, dict), "dict mismatch: got %v, want %v", dict, init)
				assert.Truef(t, array.Equal(wantIdx, arr.Indices()), "indices mismatch: got %v, want %v", arr.Indices(), wantIdx)
			}

			t.Run("NewDictionaryBuilderWithDict", func(t *testing.T) {
				bldr := array.NewDictionaryBuilderWithDict(mem, dt, init)
				defer bldr.Release()
				checkBuilder(t, bldr)
			})

			if tc.insert != nil {
				t.Run("InsertDictValues", func(t *testing.T) {
					bldr := array.NewDictionaryBuilder(mem, dt)
					defer bldr.Release()
					require.NoError(t, tc.insert(bldr, init))
					checkBuilder(t, bldr)
				})
			}
		})
	}

	t.Run("DuplicateNullsDeduplicated", func(t *testing.T) {
		dupCases := []struct {
			name         string
			vt           arrow.DataType
			initJSON     string
			appendJSON   string
			wantDictJSON string
		}{
			{
				name:         "Int32",
				vt:           arrow.PrimitiveTypes.Int32,
				initJSON:     `[null, 0, null, 1]`,
				appendJSON:   `[0, null, 1]`,
				wantDictJSON: `[null, 0, 1]`,
			},
			{
				name:         "String",
				vt:           arrow.BinaryTypes.String,
				initJSON:     `[null, "", null, "a"]`,
				appendJSON:   `["", null, "a"]`,
				wantDictJSON: `[null, "", "a"]`,
			},
		}

		for _, tc := range dupCases {
			t.Run(tc.name, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: tc.vt}
				init := fromJSON(t, mem, tc.vt, tc.initJSON)
				defer init.Release()
				toAppend := fromJSON(t, mem, tc.vt, tc.appendJSON)
				defer toAppend.Release()

				bldr := array.NewDictionaryBuilderWithDict(mem, dt, init)
				defer bldr.Release()
				assert.Equal(t, 3, bldr.DictionarySize())
				require.NoError(t, bldr.AppendArray(toAppend))

				arr := bldr.NewDictionaryArray()
				defer arr.Release()
				require.NoError(t, array.ValidateFull(arr))

				wantDict := fromJSON(t, mem, tc.vt, tc.wantDictJSON)
				defer wantDict.Release()
				wantIdx := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1, null, 2]`)
				defer wantIdx.Release()

				assert.Truef(t, array.Equal(wantDict, arr.Dictionary()), "dict: got %v", arr.Dictionary())
				assert.Truef(t, array.Equal(wantIdx, arr.Indices()), "indices: got %v", arr.Indices())
			})
		}
	})

	t.Run("NewDeltaWithNull", func(t *testing.T) {
		deltaCases := []struct {
			name           string
			vt             arrow.DataType
			firstJSON      string
			nullOnlyJSON   string
			nullAndValJSON string
			insert         func(b array.DictionaryBuilder, arr arrow.Array) error
		}{
			{
				name:           "FixedSizeBinary",
				vt:             fsbType,
				firstJSON:      fmt.Sprintf(`[%q]`, b64("aaa")),
				nullOnlyJSON:   `[null]`,
				nullAndValJSON: fmt.Sprintf(`[null, %q]`, b64("bbb")),
				insert: func(b array.DictionaryBuilder, arr arrow.Array) error {
					return b.(*array.FixedSizeBinaryDictionaryBuilder).InsertDictValues(arr.(*array.FixedSizeBinary))
				},
			},
			{
				name:           "Decimal128",
				vt:             decType,
				firstJSON:      `["1.00"]`,
				nullOnlyJSON:   `[null]`,
				nullAndValJSON: `[null, "2.00"]`,
				insert: func(b array.DictionaryBuilder, arr arrow.Array) error {
					return b.(*array.Decimal128DictionaryBuilder).InsertDictValues(arr.(*array.Decimal128))
				},
			},
		}

		for _, tc := range deltaCases {
			for _, sub := range []struct {
				name      string
				deltaJSON string
			}{
				{name: "NullAtEnd", deltaJSON: tc.nullOnlyJSON},
				{name: "NullFollowedByValue", deltaJSON: tc.nullAndValJSON},
			} {
				t.Run(tc.name+"/"+sub.name, func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: tc.vt}
					bldr := array.NewDictionaryBuilder(mem, dt)
					defer bldr.Release()

					first := fromJSON(t, mem, tc.vt, tc.firstJSON)
					defer first.Release()
					require.NoError(t, bldr.AppendArray(first))
					arr := bldr.NewArray()
					arr.Release()

					wantDelta := fromJSON(t, mem, tc.vt, sub.deltaJSON)
					defer wantDelta.Release()
					require.NoError(t, tc.insert(bldr, wantDelta))

					indices, delta, err := bldr.NewDelta()
					require.NoError(t, err)
					defer indices.Release()
					defer delta.Release()
					require.NoError(t, array.ValidateFull(delta))
					assert.Truef(t, array.Equal(wantDelta, delta), "delta mismatch: got %v, want %v", delta, wantDelta)
				})
			}
		}
	})
}

func TestDictionaryConcurrentAccess(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.BinaryTypes.String,
	}

	for range 16 {
		idxArr, _, err := array.FromJSON(mem, dictType.IndexType, strings.NewReader(`[0, null, 1, 2, null, 0]`))
		require.NoError(t, err)
		dictVals, _, err := array.FromJSON(mem, dictType.ValueType, strings.NewReader(`["alpha", null, "gamma"]`))
		require.NoError(t, err)

		unknownDictData := array.NewData(
			dictVals.DataType(),
			dictVals.Len(),
			dictVals.Data().Buffers(),
			nil,
			array.UnknownNullCount,
			dictVals.Data().Offset(),
		)
		dictVals.Release()

		dictData := array.NewDataWithDictionary(
			dictType,
			idxArr.Len(),
			idxArr.Data().Buffers(),
			array.UnknownNullCount,
			idxArr.Data().Offset(),
			unknownDictData,
		)
		unknownDictData.Release()
		idxArr.Release()

		dictArr := array.NewDictionaryData(dictData)
		dictData.Release()

		require.Equal(t, array.UnknownNullCount, dictArr.Data().NullN())
		require.Equal(t, array.UnknownNullCount, dictArr.Data().Dictionary().NullN())

		const workers = 16
		gotDicts := make([]arrow.Array, workers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := range workers {
			go func(id int) {
				defer wg.Done()
				<-start
				dictArr.Retain()
				defer dictArr.Release()
				d := dictArr.Dictionary()
				gotDicts[id] = d
				assert.Equal(t, 1, d.NullN())
				assert.Equal(t, 2, dictArr.NullN())
				assert.Equal(t, "alpha", dictArr.ValueStr(0))
			}(i)
		}
		close(start)
		wg.Wait()

		for i := 1; i < workers; i++ {
			assert.Same(t, gotDicts[0], gotDicts[i])
		}
		assert.Equal(t, 2, dictArr.Data().NullN())
		assert.Equal(t, 1, dictArr.Data().Dictionary().NullN())

		dictArr.Release()
	}

	t.Run("empty nil dictionary", func(t *testing.T) {
		scoped := memory.NewCheckedAllocatorScope(mem)
		defer scoped.CheckSize(t)

		emptyData := array.NewData(dictType, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
		defer emptyData.Release()

		dictArr := array.NewDictionaryData(emptyData)
		defer dictArr.Release()

		const workers = 16
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for range workers {
			go func() {
				defer wg.Done()
				<-start
				dictArr.Retain()
				defer dictArr.Release()
				assert.Nil(t, dictArr.Dictionary())
				assert.Nil(t, dictArr.Dictionary())
			}()
		}
		close(start)
		wg.Wait()

		assert.Nil(t, dictArr.Dictionary())
	})
}

func TestUnifyChunkedDictsSliceWithoutNulls(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	first, err := array.DictArrayFromJSON(mem, dt, `[0, 1]`, `["a", "b"]`)
	require.NoError(t, err)
	defer first.Release()
	second, err := array.DictArrayFromJSON(mem, dt, `[null, 0, 1, 0]`, `["c", "a"]`)
	require.NoError(t, err)
	defer second.Release()

	// the null is before the start of the slice
	sliced := array.NewSlice(second, 1, 4)
	defer sliced.Release()
	require.Zero(t, sliced.NullN())

	chunked := arrow.NewChunked(dt, []arrow.Array{first, sliced})
	defer chunked.Release()

	unified, err := array.UnifyChunkedDicts(mem, chunked)
	require.NoError(t, err)
	defer unified.Release()

	result := unified.Chunk(1).(*array.Dictionary)
	values := result.Dictionary().(*array.String)
	var got []string
	for i := 0; i < result.Len(); i++ {
		require.Truef(t, result.IsValid(i), "index %d", i)
		got = append(got, values.Value(result.GetValueIndex(i)))
	}
	require.Equal(t, []string{"c", "a", "c"}, got)
}

func TestUnifyChunkedDictsEmptyChunk(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	first, err := array.DictArrayFromJSON(mem, dt, `[0, 1]`, `["a", "b"]`)
	require.NoError(t, err)
	defer first.Release()

	// The second dictionary has another order, so its indices can't be reused.
	noRows, err := array.DictArrayFromJSON(mem, dt, `[]`, `["b", "c"]`)
	require.NoError(t, err)
	defer noRows.Release()

	base, err := array.DictArrayFromJSON(mem, dt, `[0, 1]`, `["b", "c"]`)
	require.NoError(t, err)
	defer base.Release()
	sliced := array.NewSlice(base, 1, 1)
	defer sliced.Release()

	for name, empty := range map[string]arrow.Array{"no rows": noRows, "empty slice": sliced} {
		t.Run(name, func(t *testing.T) {
			chunked := arrow.NewChunked(dt, []arrow.Array{first, empty})
			defer chunked.Release()

			unified, err := array.UnifyChunkedDicts(mem, chunked)
			require.NoError(t, err)
			defer unified.Release()

			require.Equal(t, 2, unified.Len())
			require.Len(t, unified.Chunks(), 2)
			for _, chunk := range unified.Chunks() {
				require.Equal(t, `["a" "b" "c"]`, chunk.(*array.Dictionary).Dictionary().String())
			}
			require.Zero(t, unified.Chunk(1).Len())
		})
	}
}

func TestDictionaryAppendStringValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView} {
		b := array.NewDictionaryBuilder(mem, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: dt})
		defer b.Release()
		for _, v := range []string{"", "東京", array.NullValueStr, "東京"} {
			require.NoError(t, b.AppendValueFromString(v))
		}
		a := b.NewDictionaryArray()
		defer a.Release()
		require.Equal(t, 2, a.Dictionary().Len())
		require.Equal(t, "", a.ValueStr(0))
		require.Equal(t, "東京", a.ValueStr(1))
		require.True(t, a.IsNull(2))
		require.Equal(t, a.GetValueIndex(1), a.GetValueIndex(3))
	}
}
