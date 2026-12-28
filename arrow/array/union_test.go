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
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	internaljson "github.com/apache/arrow-go/v18/internal/json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

func uint8ArrFromSlice(ids ...uint8) arrow.Array {
	data := array.NewData(arrow.PrimitiveTypes.Uint8, len(ids),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Uint8Traits.CastToBytes(ids))}, nil, 0, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

func int32ArrFromSlice(offsets ...int32) arrow.Array {
	data := array.NewData(arrow.PrimitiveTypes.Int32, len(offsets),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))}, nil, 0, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

func TestUnionBuilderChildBounds(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{0}
	tests := []struct {
		name string
		new  func() array.UnionBuilder
	}{
		{
			name: "dense",
			new: func() array.UnionBuilder {
				return array.NewDenseUnionBuilder(memory.DefaultAllocator, arrow.DenseUnionOf(fields, codes))
			},
		},
		{
			name: "sparse",
			new: func() array.UnionBuilder {
				return array.NewSparseUnionBuilder(memory.DefaultAllocator, arrow.SparseUnionOf(fields, codes))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			builder := tt.new()
			defer builder.Release()

			for _, index := range []int{-1, len(fields)} {
				assert.PanicsWithValue(t, "arrow/array: invalid child index for union builder", func() {
					builder.Child(index)
				})
			}
		})
	}
}

type unionJSONDecoder struct {
	name  string
	apply func(array.UnionBuilder, string) error
}

func unionJSONDecoders() []unionJSONDecoder {
	return []unionJSONDecoder{
		{
			name: "UnmarshalJSON",
			apply: func(builder array.UnionBuilder, typeCode string) error {
				return builder.UnmarshalJSON([]byte("[[" + typeCode + ", 1]]"))
			},
		},
		{
			name: "AppendValueFromString",
			apply: func(builder array.UnionBuilder, typeCode string) error {
				return builder.AppendValueFromString("[" + typeCode + ", 1]")
			},
		},
		{
			name: "UnmarshalOne",
			apply: func(builder array.UnionBuilder, typeCode string) error {
				dec := internaljson.NewDecoder(strings.NewReader("[" + typeCode + ", 1]"))
				return builder.UnmarshalOne(dec)
			},
		},
	}
}

func TestUnionBuilderRejectsInvalidJSONTypeCodes(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	cases := []struct {
		name string
		new  func() array.UnionBuilder
	}{
		{
			name: "dense",
			new: func() array.UnionBuilder {
				return array.NewDenseUnionBuilder(memory.DefaultAllocator, arrow.DenseUnionOf(fields, []arrow.UnionTypeCode{0}))
			},
		},
		{
			name: "sparse",
			new: func() array.UnionBuilder {
				return array.NewSparseUnionBuilder(memory.DefaultAllocator, arrow.SparseUnionOf(fields, []arrow.UnionTypeCode{0}))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, decoder := range unionJSONDecoders() {
				t.Run(decoder.name, func(t *testing.T) {
					for _, typeCode := range []string{"256", "-1", "127", "1.5", "null", "-1e-400", "127.00000000000000001"} {
						t.Run(typeCode, func(t *testing.T) {
							builder := tc.new()
							defer builder.Release()
							assert.Error(t, decoder.apply(builder, typeCode))
						})
					}
				})
			}
		})
	}
}

func TestUnionBuilderRejectsRoundedJSONTypeCodes(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	cases := []struct {
		name string
		new  func() array.UnionBuilder
	}{
		{
			name: "dense",
			new: func() array.UnionBuilder {
				return array.NewDenseUnionBuilder(memory.DefaultAllocator, arrow.DenseUnionOf(fields, []arrow.UnionTypeCode{127}))
			},
		},
		{
			name: "sparse",
			new: func() array.UnionBuilder {
				return array.NewSparseUnionBuilder(memory.DefaultAllocator, arrow.SparseUnionOf(fields, []arrow.UnionTypeCode{127}))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, decoder := range unionJSONDecoders() {
				t.Run(decoder.name, func(t *testing.T) {
					builder := tc.new()
					defer builder.Release()
					assert.Error(t, decoder.apply(builder, "127.00000000000000001"))
				})
			}
		})
	}
}

func TestUnionBuilderUnmarshalOnePreservesDecoderConfiguration(t *testing.T) {
	unionFields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	cases := []struct {
		name string
		typ  arrow.DataType
	}{
		{
			name: "dense",
			typ:  arrow.DenseUnionOf(unionFields, []arrow.UnionTypeCode{0}),
		},
		{
			name: "sparse",
			typ:  arrow.SparseUnionOf(unionFields, []arrow.UnionTypeCode{0}),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dtype := arrow.StructOf(
				arrow.Field{Name: "u", Type: tc.typ},
				arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int32},
			)
			for _, input := range []struct {
				name string
				json string
			}{
				{name: "integer first", json: `{"i":1.5,"u":[0,1]}`},
				{name: "union first", json: `{"u":[0,1],"i":1.5}`},
			} {
				t.Run(input.name, func(t *testing.T) {
					builder := array.NewStructBuilder(memory.DefaultAllocator, dtype)
					defer builder.Release()

					dec := internaljson.NewDecoder(strings.NewReader(input.json))
					require.NoError(t, builder.UnmarshalOne(dec))
				})
			}
		})
	}
}

func TestUnionBuilderCanAppendMaxTypeCodeChild(t *testing.T) {
	cases := []struct {
		name string
		new  func(memory.Allocator) array.UnionBuilder
	}{
		{
			name: "dense",
			new: func(mem memory.Allocator) array.UnionBuilder {
				return array.NewEmptyDenseUnionBuilder(mem)
			},
		},
		{
			name: "sparse",
			new: func(mem memory.Allocator) array.UnionBuilder {
				return array.NewEmptySparseUnionBuilder(mem)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			builder := tc.new(mem)
			defer builder.Release()
			appendChild := func(name string) arrow.UnionTypeCode {
				child := array.NewInt32Builder(mem)
				defer child.Release()
				return builder.AppendChild(child, name)
			}

			for i := 0; i <= int(arrow.MaxUnionTypeCode); i++ {
				code := appendChild(fmt.Sprintf("child-%d", i))
				assert.EqualValues(t, i, code)
			}
			assert.Equal(t, int(arrow.MaxUnionTypeCode)+1, builder.Type().(arrow.UnionType).NumFields())

			assert.PanicsWithValue(t, "arrow/array: too many children typeids", func() {
				appendChild("overflow")
			})
			assert.Equal(t, int(arrow.MaxUnionTypeCode)+1, builder.Type().(arrow.UnionType).NumFields())
		})
	}
}

func TestUnionSliceEquals(t *testing.T) {
	unionFields := []arrow.Field{
		{Name: "u0", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "u1", Type: arrow.PrimitiveTypes.Uint8, Nullable: true},
	}

	typeCodes := []arrow.UnionTypeCode{5, 10}
	sparseType := arrow.SparseUnionOf(unionFields, typeCodes)
	denseType := arrow.DenseUnionOf(unionFields, typeCodes)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "sparse", Type: sparseType, Nullable: true},
		{Name: "dense", Type: denseType, Nullable: true},
	}, nil)

	sparseChildren := make([]arrow.Array, 2)
	denseChildren := make([]arrow.Array, 2)

	const length = 7

	typeIDsBuffer := memory.NewBufferBytes(arrow.Uint8Traits.CastToBytes([]uint8{5, 10, 5, 5, 10, 10, 5}))
	sparseChildren[0] = int32ArrFromSlice(0, 1, 2, 3, 4, 5, 6)
	defer sparseChildren[0].Release()
	sparseChildren[1] = uint8ArrFromSlice(10, 11, 12, 13, 14, 15, 16)
	defer sparseChildren[1].Release()

	denseChildren[0] = int32ArrFromSlice(0, 2, 3, 7)
	defer denseChildren[0].Release()
	denseChildren[1] = uint8ArrFromSlice(11, 14, 15)
	defer denseChildren[1].Release()

	offsetsBuffer := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 0, 1, 2, 1, 2, 3}))
	sparse := array.NewSparseUnion(sparseType, length, sparseChildren, typeIDsBuffer, 0)
	dense := array.NewDenseUnion(denseType, length, denseChildren, typeIDsBuffer, offsetsBuffer, 0)

	defer sparse.Release()
	defer dense.Release()

	batch := array.NewRecordBatch(schema, []arrow.Array{sparse, dense}, -1)
	defer batch.Release()

	checkUnion := func(arr arrow.Array) {
		size := arr.Len()
		slice := array.NewSlice(arr, 2, int64(size))
		defer slice.Release()
		assert.EqualValues(t, size-2, slice.Len())

		slice2 := array.NewSlice(arr, 2, int64(arr.Len()))
		defer slice2.Release()
		assert.EqualValues(t, size-2, slice2.Len())

		assert.True(t, array.Equal(slice, slice2))
		assert.True(t, array.SliceEqual(arr, 2, int64(arr.Len()), slice, 0, int64(slice.Len())))

		// chain slices
		slice2 = array.NewSlice(arr, 1, int64(arr.Len()))
		defer slice2.Release()
		slice2 = array.NewSlice(slice2, 1, int64(slice2.Len()))
		defer slice2.Release()
		assert.True(t, array.Equal(slice, slice2))

		slice, slice2 = array.NewSlice(arr, 1, 6), array.NewSlice(arr, 1, 6)
		defer slice.Release()
		defer slice2.Release()
		assert.EqualValues(t, 5, slice.Len())

		assert.True(t, array.Equal(slice, slice2))
		assert.True(t, array.SliceEqual(arr, 1, 6, slice, 0, 5))
	}

	checkUnion(batch.Column(0))
	checkUnion(batch.Column(1))
}

func TestSparseUnionApproxEqualSlicesWithDifferentOffsets(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	leftChild, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Float64, strings.NewReader(`[0, 1, 2, 3, 4]`))
	require.NoError(t, err)
	defer leftChild.Release()
	rightChild, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Float64, strings.NewReader(`[1, 2, 3, 4, 5]`))
	require.NoError(t, err)
	defer rightChild.Release()
	leftIDs, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, 0, 0, 0, 0]`))
	require.NoError(t, err)
	defer leftIDs.Release()
	rightIDs, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, 0, 0, 0, 0]`))
	require.NoError(t, err)
	defer rightIDs.Release()

	left, err := array.NewSparseUnionFromArrays(leftIDs, []arrow.Array{leftChild})
	require.NoError(t, err)
	defer left.Release()
	right, err := array.NewSparseUnionFromArrays(rightIDs, []arrow.Array{rightChild})
	require.NoError(t, err)
	defer right.Release()

	leftSlice := array.NewSlice(left, 1, 3)
	defer leftSlice.Release()
	rightSlice := array.NewSlice(right, 0, 2)
	defer rightSlice.Release()

	assert.True(t, array.ApproxEqual(leftSlice, rightSlice))
}

func TestSparseUnionGetFlattenedField(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	ty := arrow.SparseUnionOf([]arrow.Field{
		{Name: "ints", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "strs", Type: arrow.BinaryTypes.String, Nullable: true},
	}, []arrow.UnionTypeCode{2, 7})
	ints, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[0, 1, 2, 3]`))
	defer ints.Release()
	strs, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a", null, "c", "d"]`))
	defer strs.Release()
	idsArr, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[2, 7, 2, 7]`))
	defer idsArr.Release()
	ids := idsArr.Data().Buffers()[1]

	const length = 4

	t.Run("flattened", func(t *testing.T) {
		scoped := memory.NewCheckedAllocatorScope(mem)
		defer scoped.CheckSize(t)

		arr := array.NewSparseUnion(ty, length, []arrow.Array{ints, strs}, ids, 0)
		defer arr.Release()

		flattened, err := arr.GetFlattenedField(mem, 0)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[0, null, 2, null]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		flattened, err = arr.GetFlattenedField(mem, 1)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`[null, null, null, "d"]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		sliced := array.NewSlice(arr, 1, 3).(*array.SparseUnion)
		defer sliced.Release()

		flattened, err = sliced.GetFlattenedField(mem, 0)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[null, 2]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		flattened, err = sliced.GetFlattenedField(mem, 1)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`[null, null]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		_, err = arr.GetFlattenedField(mem, -1)
		assert.Error(t, err)
		_, err = arr.GetFlattenedField(mem, 2)
		assert.Error(t, err)
	})

	t.Run("offset children", func(t *testing.T) {
		scoped := memory.NewCheckedAllocatorScope(mem)
		defer scoped.CheckSize(t)

		strSlice, intSlice := array.NewSlice(strs, 1, 3), array.NewSlice(ints, 1, 3)
		defer strSlice.Release()
		defer intSlice.Release()

		arr := array.NewSparseUnion(ty, length-2, []arrow.Array{intSlice, strSlice}, ids, 0)
		defer arr.Release()

		flattened, err := arr.GetFlattenedField(mem, 0)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[1, null]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		flattened, err = arr.GetFlattenedField(mem, 1)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`[null, "c"]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		sliced := array.NewSlice(arr, 1, 2).(*array.SparseUnion)
		defer sliced.Release()

		flattened, err = sliced.GetFlattenedField(mem, 0)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[null]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		flattened, err = sliced.GetFlattenedField(mem, 1)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["c"]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)
	})

	t.Run("empty flattened", func(t *testing.T) {
		scoped := memory.NewCheckedAllocatorScope(mem)
		defer scoped.CheckSize(t)

		strSlice, intSlice := array.NewSlice(strs, length, length), array.NewSlice(ints, length, length)
		defer strSlice.Release()
		defer intSlice.Release()

		arr := array.NewSparseUnion(ty, 0, []arrow.Array{intSlice, strSlice}, ids, 0)
		defer arr.Release()

		flattened, err := arr.GetFlattenedField(mem, 0)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)

		flattened, err = arr.GetFlattenedField(mem, 1)
		assert.NoError(t, err)
		defer flattened.Release()
		expected, _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`[]`))
		defer expected.Release()

		assert.Truef(t, array.Equal(flattened, expected), "expected: %s, got: %s", expected, flattened)
	})
}

func TestSparseUnionValidate(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	a, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[4, 5]`))
	defer a.Release()
	dt := arrow.SparseUnionOf([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, []arrow.UnionTypeCode{0})
	children := []arrow.Array{a}

	typeIDsArr, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, 0, 0]`))
	defer typeIDsArr.Release()
	typeIDs := typeIDsArr.Data().Buffers()[1]

	arr := array.NewSparseUnion(dt, 2, children, typeIDs, 0)
	assert.NoError(t, arr.ValidateFull())
	arr.Release()

	arr = array.NewSparseUnion(dt, 1, children, typeIDs, 1)
	assert.NoError(t, arr.ValidateFull())
	arr.Release()

	arr = array.NewSparseUnion(dt, 0, children, typeIDs, 2)
	assert.NoError(t, arr.ValidateFull())
	arr.Release()

	// length + offset < child length but that's ok!
	arr = array.NewSparseUnion(dt, 1, children, typeIDs, 0)
	assert.NoError(t, arr.ValidateFull())
	arr.Release()

	// length + offset > child length! BAD!
	assert.Panics(t, func() {
		arr = array.NewSparseUnion(dt, 1, children, typeIDs, 2)
	})

	// offset > child length
	assert.Panics(t, func() {
		arr = array.NewSparseUnion(dt, 0, children, typeIDs, 3)
	})
}

func TestDenseUnionEmptySlice(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := arrow.DenseUnionOf([]arrow.Field{
		{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, []arrow.UnionTypeCode{0})
	bldr := array.NewDenseUnionBuilder(mem, dt)
	defer bldr.Release()
	for i := range int32(3) {
		bldr.Append(0)
		bldr.Child(0).(*array.Int32Builder).Append(i)
	}
	arr := bldr.NewDenseUnionArray()
	defer arr.Release()

	for offset := range int64(4) {
		slice := array.NewSlice(arr, offset, offset).(*array.DenseUnion)
		assert.Empty(t, slice.RawValueOffsets())
		assert.Equal(t, "[]", slice.String())
		assert.NoError(t, slice.ValidateFull())
		assert.True(t, array.Equal(slice, slice))

		out, err := slice.MarshalJSON()
		assert.NoError(t, err)
		assert.JSONEq(t, "[]", string(out))
		slice.Release()
	}
}

func TestDenseUnionValidateEmpty(t *testing.T) {
	child := array.NewNull(0)
	defer child.Release()

	dt := arrow.DenseUnionOf([]arrow.Field{{Name: "null", Type: arrow.Null}}, []arrow.UnionTypeCode{0})
	arr := array.NewDenseUnion(dt, 0, []arrow.Array{child}, nil, nil, 0)
	defer arr.Release()

	require.Nil(t, arr.Data().Buffers()[2])
	assert.NoError(t, arr.ValidateFull())
}

type UnionFactorySuite struct {
	suite.Suite

	mem             *memory.CheckedAllocator
	codes           []arrow.UnionTypeCode
	typeIDs         arrow.Array
	logicalTypeIDs  arrow.Array
	invalidTypeIDs  arrow.Array
	invalidTypeIDs2 arrow.Array
}

func (s *UnionFactorySuite) typeidsFromSlice(ids ...int8) arrow.Array {
	data := array.NewData(arrow.PrimitiveTypes.Int8, len(ids),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int8Traits.CastToBytes(ids))}, nil, 0, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

func (s *UnionFactorySuite) offsetsFromSlice(offsets ...int32) arrow.Array {
	data := array.NewData(arrow.PrimitiveTypes.Int32, len(offsets),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))}, nil, 0, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

func (s *UnionFactorySuite) SetupTest() {
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	s.codes = []arrow.UnionTypeCode{1, 2, 4, 127}
	s.typeIDs = s.typeidsFromSlice(0, 1, 2, 0, 1, 3, 2, 0, 2, 1)
	s.logicalTypeIDs = s.typeidsFromSlice(1, 2, 4, 1, 2, 127, 4, 1, 4, 2)
	s.invalidTypeIDs = s.typeidsFromSlice(1, 2, 4, 1, -2, 127, 4, 1, 4, 2)
	s.invalidTypeIDs2 = s.typeidsFromSlice(1, 2, 4, 1, 3, 127, 4, 1, 4, 2)
}

func (s *UnionFactorySuite) TearDownTest() {
	s.typeIDs.Release()
	s.logicalTypeIDs.Release()
	s.invalidTypeIDs.Release()
	s.invalidTypeIDs2.Release()
	s.mem.AssertSize(s.T(), 0)
}

func (s *UnionFactorySuite) checkFields(arr array.Union, fields []string) {
	ty := arr.DataType().(arrow.UnionType)
	s.Len(ty.Fields(), len(fields))
	for i, f := range ty.Fields() {
		s.Equal(fields[i], f.Name)
	}
}

func (s *UnionFactorySuite) checkCodes(arr array.Union, codes []arrow.UnionTypeCode) {
	ty := arr.DataType().(arrow.UnionType)
	s.Equal(codes, ty.TypeCodes())
}

func (s *UnionFactorySuite) checkUnion(arr array.Union, mode arrow.UnionMode, fields []string, codes []arrow.UnionTypeCode) {
	s.Equal(mode, arr.Mode())
	s.checkFields(arr, fields)
	s.checkCodes(arr, codes)
	typeIDs := s.typeIDs.(*array.Int8)
	for i := 0; i < typeIDs.Len(); i++ {
		s.EqualValues(typeIDs.Value(i), arr.ChildID(i))
	}
	s.Nil(arr.Field(-1))
	s.Nil(arr.Field(typeIDs.Len()))
}

func (s *UnionFactorySuite) TestMakeDenseUnions() {
	// typeIDs:                  {0, 1, 2, 0, 1, 3, 2, 0, 2, 1}
	offsets := s.offsetsFromSlice(0, 0, 0, 1, 1, 0, 1, 2, 1, 2)
	defer offsets.Release()

	children := make([]arrow.Array, 4)
	children[0], _, _ = array.FromJSON(s.mem, arrow.BinaryTypes.String, strings.NewReader(`["abc", "def", "xyz"]`))
	defer children[0].Release()
	children[1], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Uint8, strings.NewReader(`[10, 20, 30]`))
	defer children[1].Release()
	children[2], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64, strings.NewReader(`[1.618, 2.718, 3.142]`))
	defer children[2].Release()
	children[3], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[-12]`))
	defer children[3].Release()

	fieldNames := []string{"str", "int1", "real", "int2"}

	s.Run("without fields and codes", func() {
		result, err := array.NewDenseUnionFromArrays(s.typeIDs, offsets, children)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.DenseMode, []string{"0", "1", "2", "3"}, []arrow.UnionTypeCode{0, 1, 2, 3})
	})

	s.Run("with fields", func() {
		_, err := array.NewDenseUnionFromArraysWithFields(s.typeIDs, offsets, children, []string{"one"})
		s.Error(err)
		result, err := array.NewDenseUnionFromArraysWithFields(s.typeIDs, offsets, children, fieldNames)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.DenseMode, fieldNames, []arrow.UnionTypeCode{0, 1, 2, 3})
	})

	s.Run("with codes", func() {
		_, err := array.NewDenseUnionFromArrays(s.logicalTypeIDs, offsets, children, 0)
		s.Error(err)
		result, err := array.NewDenseUnionFromArrays(s.logicalTypeIDs, offsets, children, s.codes...)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.DenseMode, []string{"0", "1", "2", "3"}, s.codes)
	})

	s.Run("with fields and codes", func() {
		_, err := array.NewDenseUnionFromArraysWithFieldCodes(s.logicalTypeIDs, offsets, children, []string{"one"}, s.codes)
		s.Error(err)
		result, err := array.NewDenseUnionFromArraysWithFieldCodes(s.logicalTypeIDs, offsets, children, fieldNames, s.codes)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.DenseMode, fieldNames, s.codes)
	})

	s.Run("invalid type codes", func() {
		result, err := array.NewDenseUnionFromArrays(s.invalidTypeIDs, offsets, children, s.codes...)
		s.NoError(err)
		defer result.Release()
		s.Error(result.ValidateFull())
		result, err = array.NewDenseUnionFromArrays(s.invalidTypeIDs2, offsets, children, s.codes...)
		s.NoError(err)
		defer result.Release()
		s.Error(result.ValidateFull())
	})

	s.Run("invalid offsets", func() {
		// offset out of bounds at index 5
		invalidOffsets := s.offsetsFromSlice(0, 0, 0, 1, 1, 1, 1, 2, 1, 2)
		defer invalidOffsets.Release()
		result, err := array.NewDenseUnionFromArrays(s.typeIDs, invalidOffsets, children)
		s.NoError(err)
		defer result.Release()
		s.Error(result.ValidateFull())

		// negative offset at index 5
		invalidOffsets = s.offsetsFromSlice(0, 0, 0, 1, 1, -1, 1, 2, 1, 2)
		defer invalidOffsets.Release()
		result, err = array.NewDenseUnionFromArrays(s.typeIDs, invalidOffsets, children)
		s.NoError(err)
		defer result.Release()
		s.Error(result.ValidateFull())

		// non-monotonic offset at index 3
		invalidOffsets = s.offsetsFromSlice(1, 0, 0, 0, 1, 0, 1, 2, 1, 2)
		defer invalidOffsets.Release()
		result, err = array.NewDenseUnionFromArrays(s.typeIDs, invalidOffsets, children)
		s.NoError(err)
		defer result.Release()
		s.Error(result.ValidateFull())
	})

	s.Run("mismatched type ids and offset lengths", func() {
		shortOffsets := s.offsetsFromSlice(0, 0, 0, 1, 1, 0, 1, 2, 1)
		defer shortOffsets.Release()
		result, err := array.NewDenseUnionFromArrays(s.typeIDs, shortOffsets, children)
		s.Nil(result)
		s.EqualError(err, "arrow/array: union typeIDs and offsets must have the same length")

		longOffsets := s.offsetsFromSlice(0, 0, 0, 1, 1, 0, 1, 2, 1, 2, 0)
		defer longOffsets.Release()
		result, err = array.NewDenseUnionFromArrays(s.typeIDs, longOffsets, children)
		s.Nil(result)
		s.EqualError(err, "arrow/array: union typeIDs and offsets must have the same length")
	})

	s.Run("mismatched type id and offset data offsets", func() {
		expected, err := array.NewDenseUnionFromArrays(s.typeIDs, offsets, children)
		s.NoError(err)
		defer expected.Release()

		baseTypeIDs := s.typeidsFromSlice(3, 0, 1, 2, 0, 1, 3, 2, 0, 2, 1)
		defer baseTypeIDs.Release()
		slicedTypeIDs := array.NewSlice(baseTypeIDs, 1, int64(baseTypeIDs.Len()))
		defer slicedTypeIDs.Release()

		result, err := array.NewDenseUnionFromArrays(slicedTypeIDs, offsets, children)
		s.NoError(err)
		defer result.Release()
		s.Zero(result.Data().Offset())
		s.NoError(result.ValidateFull())
		s.True(array.Equal(expected, result))

		baseOffsets := s.offsetsFromSlice(99, 0, 0, 0, 1, 1, 0, 1, 2, 1, 2)
		defer baseOffsets.Release()
		slicedOffsets := array.NewSlice(baseOffsets, 1, int64(baseOffsets.Len()))
		defer slicedOffsets.Release()

		result, err = array.NewDenseUnionFromArrays(s.typeIDs, slicedOffsets, children)
		s.NoError(err)
		defer result.Release()
		s.Zero(result.Data().Offset())
		s.NoError(result.ValidateFull())
		s.True(array.Equal(expected, result))

		baseOffsets = s.offsetsFromSlice(-1, -1, 0, 0, 0, 1, 1, 0, 1, 2, 1, 2)
		defer baseOffsets.Release()
		slicedOffsets = array.NewSlice(baseOffsets, 2, int64(baseOffsets.Len()))
		defer slicedOffsets.Release()
		s.Equal(1, slicedTypeIDs.Data().Offset())
		s.Equal(2, slicedOffsets.Data().Offset())

		result, err = array.NewDenseUnionFromArrays(slicedTypeIDs, slicedOffsets, children)
		s.NoError(err)
		defer result.Release()
		s.Zero(result.Data().Offset())
		s.NoError(result.ValidateFull())
		s.True(array.Equal(expected, result))
	})
}

func (s *UnionFactorySuite) TestDenseUnionStringRoundTrip() {
	// typeIDs:                  {0, 1, 2, 0, 1, 3, 2, 0, 2, 1}
	offsets := s.offsetsFromSlice(0, 0, 0, 1, 1, 0, 1, 2, 1, 2)
	defer offsets.Release()

	children := make([]arrow.Array, 4)
	children[0], _, _ = array.FromJSON(s.mem, arrow.BinaryTypes.String, strings.NewReader(`["abc", "def", "xyz"]`))
	defer children[0].Release()
	children[1], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Uint8, strings.NewReader(`[10, 20, 30]`))
	defer children[1].Release()
	children[2], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64, strings.NewReader(`[1.618, 2.718, 3.142]`))
	defer children[2].Release()
	children[3], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[-12]`))
	defer children[3].Release()

	fields := []string{"str", "int1", "real", "int2"}

	// 1. create array
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(s.T(), 0)

	dt := arrow.DenseUnionFromArrays(children, fields, s.codes)
	arr, err := array.NewDenseUnionFromArraysWithFieldCodes(s.logicalTypeIDs, offsets, children, fields, s.codes)
	s.NoError(err)
	defer arr.Release()

	// 2. create array via AppendValueFromString
	b1 := array.NewDenseUnionBuilder(mem, dt)
	defer b1.Release()

	for i := 0; i < arr.Len(); i++ {
		s.NoError(b1.AppendValueFromString(arr.ValueStr(i)))
	}

	arr1 := b1.NewArray().(*array.DenseUnion)
	defer arr1.Release()

	s.True(array.Equal(arr, arr1))
}

func (s *UnionFactorySuite) TestMakeSparse() {
	children := make([]arrow.Array, 4)
	children[0], _, _ = array.FromJSON(s.mem, arrow.BinaryTypes.String,
		strings.NewReader(`["abc", "", "", "def", "", "", "", "xyz", "", ""]`))
	children[1], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Uint8,
		strings.NewReader(`[0, 10, 0, 0, 20, 0, 0, 0, 0, 30]`))
	children[2], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64,
		strings.NewReader(`[0.0, 0.0, 1.618, 0.0, 0.0, 0.0, 2.718, 0.0, 3.142, 0.0]`))
	children[3], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8,
		strings.NewReader(`[0, 0, 0, 0, 0, -12, 0, 0, 0, 0]`))
	for _, c := range children {
		defer c.Release()
	}

	fieldNames := []string{"str", "int1", "real", "int2"}

	s.Run("without fields and codes", func() {
		result, err := array.NewSparseUnionFromArrays(s.typeIDs, children)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.SparseMode, []string{"0", "1", "2", "3"}, []arrow.UnionTypeCode{0, 1, 2, 3})
	})

	s.Run("with fields", func() {
		_, err := array.NewSparseUnionFromArraysWithFields(s.typeIDs, children, []string{"one"})
		s.Error(err)
		result, err := array.NewSparseUnionFromArraysWithFields(s.typeIDs, children, fieldNames)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.SparseMode, fieldNames, []arrow.UnionTypeCode{0, 1, 2, 3})
	})

	s.Run("with codes", func() {
		_, err := array.NewSparseUnionFromArrays(s.logicalTypeIDs, children, 0)
		s.Error(err)
		result, err := array.NewSparseUnionFromArrays(s.logicalTypeIDs, children, s.codes...)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.SparseMode, []string{"0", "1", "2", "3"}, s.codes)
	})

	s.Run("with fields and codes", func() {
		_, err := array.NewSparseUnionFromArraysWithFieldCodes(s.logicalTypeIDs, children, []string{"one"}, s.codes)
		s.Error(err)
		result, err := array.NewSparseUnionFromArraysWithFieldCodes(s.logicalTypeIDs, children, fieldNames, s.codes)
		s.NoError(err)
		defer result.Release()
		s.NoError(result.ValidateFull())
		s.checkUnion(result, arrow.SparseMode, fieldNames, s.codes)
	})

	s.Run("invalid type codes", func() {
		result, err := array.NewSparseUnionFromArrays(s.invalidTypeIDs, children, s.codes...)
		s.NoError(err)
		defer result.Release()
		s.Error(result.ValidateFull())
		result, err = array.NewSparseUnionFromArrays(s.invalidTypeIDs2, children, s.codes...)
		s.NoError(err)
		defer result.Release()
		s.Error(result.ValidateFull())
	})

	s.Run("sliced type ids", func() {
		expected, err := array.NewSparseUnionFromArrays(s.typeIDs, children)
		s.NoError(err)
		defer expected.Release()

		baseTypeIDs := s.typeidsFromSlice(3, 0, 1, 2, 0, 1, 3, 2, 0, 2, 1)
		defer baseTypeIDs.Release()
		slicedTypeIDs := array.NewSlice(baseTypeIDs, 1, int64(baseTypeIDs.Len()))
		defer slicedTypeIDs.Release()

		result, err := array.NewSparseUnionFromArrays(slicedTypeIDs, children)
		s.NoError(err)
		defer result.Release()
		s.Zero(result.Data().Offset())
		s.NoError(result.ValidateFull())
		s.True(array.Equal(expected, result))
	})

	s.Run("invalid child length", func() {
		children[3], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8,
			strings.NewReader(`[0, 0, 0, 0, 0, -12, 0, 0, 0]`))
		defer children[3].Release()

		_, err := array.NewSparseUnionFromArrays(s.typeIDs, children)
		s.Error(err)
	})
}

func (s *UnionFactorySuite) TestSparseUnionStringRoundTrip() {
	children := make([]arrow.Array, 4)
	children[0], _, _ = array.FromJSON(s.mem, arrow.BinaryTypes.String,
		strings.NewReader(`["abc", "", "", "def", "", "", "", "xyz", "", ""]`))
	defer children[0].Release()
	children[1], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Uint8,
		strings.NewReader(`[0, 10, 0, 0, 20, 0, 0, 0, 0, 30]`))
	defer children[1].Release()
	children[2], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64,
		strings.NewReader(`[0.0, 0.0, 1.618, 0.0, 0.0, 0.0, 2.718, 0.0, 3.142, 0.0]`))
	defer children[2].Release()
	children[3], _, _ = array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8,
		strings.NewReader(`[0, 0, 0, 0, 0, -12, 0, 0, 0, 0]`))
	defer children[3].Release()

	fields := []string{"str", "int1", "real", "int2"}

	// 1. create array
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(s.T(), 0)

	dt := arrow.SparseUnionFromArrays(children, fields, s.codes)

	arr, err := array.NewSparseUnionFromArraysWithFieldCodes(s.logicalTypeIDs, children, fields, s.codes)
	s.NoError(err)
	defer arr.Release()

	// 2. create array via AppendValueFromString
	b1 := array.NewSparseUnionBuilder(mem, dt)
	defer b1.Release()

	for i := 0; i < arr.Len(); i++ {
		s.NoError(b1.AppendValueFromString(arr.ValueStr(i)))
	}

	arr1 := b1.NewArray().(*array.SparseUnion)
	defer arr1.Release()

	s.True(array.Equal(arr, arr1))
}

type UnionBuilderSuite struct {
	suite.Suite

	I8  arrow.UnionTypeCode
	STR arrow.UnionTypeCode
	DBL arrow.UnionTypeCode

	mem              *memory.CheckedAllocator
	expectedTypes    []arrow.UnionTypeCode
	expectedTypesArr arrow.Array
	i8Bldr           *array.Int8Builder
	strBldr          *array.StringBuilder
	dblBldr          *array.Float64Builder
	unionBldr        array.UnionBuilder
	actual           array.Union
}

func (s *UnionBuilderSuite) SetupTest() {
	s.I8, s.STR, s.DBL = 8, 13, 7

	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	s.expectedTypes = make([]arrow.UnionTypeCode, 0)

	s.i8Bldr = array.NewInt8Builder(s.mem)
	s.strBldr = array.NewStringBuilder(s.mem)
	s.dblBldr = array.NewFloat64Builder(s.mem)
}

func (s *UnionBuilderSuite) TearDownTest() {
	if s.expectedTypesArr != nil {
		s.expectedTypesArr.Release()
		s.expectedTypesArr = nil
	}
	s.i8Bldr.Release()
	s.strBldr.Release()
	s.dblBldr.Release()
	if s.actual != nil {
		s.actual.Release()
		s.actual = nil
	}

	s.mem.AssertSize(s.T(), 0)
}

func (s *UnionBuilderSuite) createExpectedTypesArr() {
	data := array.NewData(arrow.PrimitiveTypes.Int8, len(s.expectedTypes),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int8Traits.CastToBytes(s.expectedTypes))}, nil, 0, 0)
	defer data.Release()
	s.expectedTypesArr = array.MakeFromData(data)
}

func (s *UnionBuilderSuite) appendInt(i int8) {
	s.expectedTypes = append(s.expectedTypes, s.I8)
	s.unionBldr.Append(s.I8)
	s.i8Bldr.Append(i)
	if s.unionBldr.Mode() == arrow.SparseMode {
		s.strBldr.AppendEmptyValue()
		s.dblBldr.AppendEmptyValue()
	}
}

func (s *UnionBuilderSuite) appendString(str string) {
	s.expectedTypes = append(s.expectedTypes, s.STR)
	s.unionBldr.Append(s.STR)
	s.strBldr.Append(str)
	if s.unionBldr.Mode() == arrow.SparseMode {
		s.i8Bldr.AppendEmptyValue()
		s.dblBldr.AppendEmptyValue()
	}
}

func (s *UnionBuilderSuite) appendDbl(dbl float64) {
	s.expectedTypes = append(s.expectedTypes, s.DBL)
	s.unionBldr.Append(s.DBL)
	s.dblBldr.Append(dbl)
	if s.unionBldr.Mode() == arrow.SparseMode {
		s.strBldr.AppendEmptyValue()
		s.i8Bldr.AppendEmptyValue()
	}
}

func (s *UnionBuilderSuite) appendBasics() {
	s.appendInt(33)
	s.appendString("abc")
	s.appendDbl(1.0)
	s.appendDbl(-1.0)
	s.appendString("")
	s.appendInt(10)
	s.appendString("def")
	s.appendInt(-10)
	s.appendDbl(0.5)

	s.Equal(9, s.unionBldr.Len())

	s.actual = s.unionBldr.NewArray().(array.Union)
	s.NoError(s.actual.ValidateFull())
	s.createExpectedTypesArr()
}

func (s *UnionBuilderSuite) appendNullsAndEmptyValues() {
	s.appendString("abc")
	s.unionBldr.AppendNull()
	s.unionBldr.AppendEmptyValue()
	s.expectedTypes = append(s.expectedTypes, s.I8, s.I8, s.I8)
	s.appendInt(42)
	s.unionBldr.AppendNulls(2)
	s.unionBldr.AppendEmptyValues(2)
	s.expectedTypes = append(s.expectedTypes, s.I8, s.I8, s.I8)

	s.Equal(8, s.unionBldr.Len())

	s.actual = s.unionBldr.NewArray().(array.Union)
	s.NoError(s.actual.ValidateFull())
	s.createExpectedTypesArr()
}

func (s *UnionBuilderSuite) appendInferred() {
	s.I8 = s.unionBldr.AppendChild(s.i8Bldr, "i8")
	s.EqualValues(0, s.I8)
	s.appendInt(33)
	s.appendInt(10)

	s.STR = s.unionBldr.AppendChild(s.strBldr, "str")
	s.EqualValues(1, s.STR)
	s.appendString("abc")
	s.appendString("")
	s.appendString("def")
	s.appendInt(-10)

	s.DBL = s.unionBldr.AppendChild(s.dblBldr, "dbl")
	s.EqualValues(2, s.DBL)
	s.appendDbl(1.0)
	s.appendDbl(-1.0)
	s.appendDbl(0.5)

	s.Equal(9, s.unionBldr.Len())

	s.actual = s.unionBldr.NewArray().(array.Union)
	s.NoError(s.actual.ValidateFull())
	s.createExpectedTypesArr()

	s.EqualValues(0, s.I8)
	s.EqualValues(1, s.STR)
	s.EqualValues(2, s.DBL)
}

func (s *UnionBuilderSuite) appendListOfInferred(utyp arrow.UnionType) *array.List {
	listBldr := array.NewListBuilder(s.mem, utyp)
	defer listBldr.Release()

	s.unionBldr = listBldr.ValueBuilder().(array.UnionBuilder)

	listBldr.Append(true)
	s.I8 = s.unionBldr.AppendChild(s.i8Bldr, "i8")
	s.EqualValues(0, s.I8)
	s.appendInt(10)

	listBldr.Append(true)
	s.STR = s.unionBldr.AppendChild(s.strBldr, "str")
	s.EqualValues(1, s.STR)
	s.appendString("abc")
	s.appendInt(-10)

	listBldr.Append(true)
	s.DBL = s.unionBldr.AppendChild(s.dblBldr, "dbl")
	s.EqualValues(2, s.DBL)
	s.appendDbl(0.5)

	s.Equal(4, s.unionBldr.Len())

	s.createExpectedTypesArr()
	return listBldr.NewListArray()
}

func (s *UnionBuilderSuite) assertArraysEqual(expected, actual arrow.Array) {
	s.Truef(array.Equal(expected, actual), "expected: %s, got: %s", expected, actual)
}

func (s *UnionBuilderSuite) TestDenseUnionBasics() {
	s.unionBldr = array.NewDenseUnionBuilderWithBuilders(s.mem,
		arrow.DenseUnionOf([]arrow.Field{
			{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "dbl", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		}, []arrow.UnionTypeCode{s.I8, s.STR, s.DBL}),
		[]array.Builder{s.i8Bldr, s.strBldr, s.dblBldr})
	defer s.unionBldr.Release()

	s.appendBasics()

	expectedI8, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[33, 10, -10]`))
	expectedStr, _, _ := array.FromJSON(s.mem, arrow.BinaryTypes.String, strings.NewReader(`["abc", "", "def"]`))
	expectedDbl, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64, strings.NewReader(`[1.0, -1.0, 0.5]`))
	expectedOffsets, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, 0, 0, 1, 1, 1, 2, 2, 2]`))

	defer func() {
		expectedI8.Release()
		expectedStr.Release()
		expectedDbl.Release()
		expectedOffsets.Release()
	}()

	expected, err := array.NewDenseUnionFromArraysWithFieldCodes(s.expectedTypesArr,
		expectedOffsets,
		[]arrow.Array{expectedI8, expectedStr, expectedDbl},
		[]string{"i8", "str", "dbl"},
		[]arrow.UnionTypeCode{s.I8, s.STR, s.DBL})
	s.NoError(err)
	defer expected.Release()

	s.Equal(expected.DataType().String(), s.actual.DataType().String())
	s.assertArraysEqual(expected, s.actual)
}

func (s *UnionBuilderSuite) TestDenseBuilderNullsAndEmpty() {
	s.unionBldr = array.NewDenseUnionBuilderWithBuilders(s.mem,
		arrow.DenseUnionOf([]arrow.Field{
			{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "dbl", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		}, []arrow.UnionTypeCode{s.I8, s.STR, s.DBL}),
		[]array.Builder{s.i8Bldr, s.strBldr, s.dblBldr})
	defer s.unionBldr.Release()

	s.appendNullsAndEmptyValues()

	// four null / empty values (the latter implementation-defined) appended to I8
	expectedI8, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[null, 0, 42, null, 0]`))
	expectedStr, _, _ := array.FromJSON(s.mem, arrow.BinaryTypes.String, strings.NewReader(`["abc"]`))
	expectedDbl, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64, strings.NewReader(`[]`))
	expectedOffsets, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, 0, 1, 2, 3, 3, 4, 4]`))

	defer func() {
		expectedI8.Release()
		expectedStr.Release()
		expectedDbl.Release()
		expectedOffsets.Release()
	}()

	expected, err := array.NewDenseUnionFromArraysWithFieldCodes(s.expectedTypesArr,
		expectedOffsets,
		[]arrow.Array{expectedI8, expectedStr, expectedDbl},
		[]string{"i8", "str", "dbl"},
		[]arrow.UnionTypeCode{s.I8, s.STR, s.DBL})
	s.NoError(err)
	defer expected.Release()

	s.Equal(expected.DataType().String(), s.actual.DataType().String())
	s.assertArraysEqual(expected, s.actual)

	// physical arrays must be as expected
	s.assertArraysEqual(expectedI8, s.actual.Field(0))
	s.assertArraysEqual(expectedStr, s.actual.Field(1))
	s.assertArraysEqual(expectedDbl, s.actual.Field(2))
}

func (s *UnionBuilderSuite) TestDenseUnionInferredTyped() {
	s.unionBldr = array.NewEmptyDenseUnionBuilder(s.mem)
	defer s.unionBldr.Release()

	s.appendInferred()

	expectedI8, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[33, 10, -10]`))
	expectedStr, _, _ := array.FromJSON(s.mem, arrow.BinaryTypes.String, strings.NewReader(`["abc", "", "def"]`))
	expectedDbl, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64, strings.NewReader(`[1.0, -1.0, 0.5]`))
	expectedOffsets, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, 1, 0, 1, 2, 2, 0, 1, 2]`))

	defer func() {
		expectedI8.Release()
		expectedStr.Release()
		expectedDbl.Release()
		expectedOffsets.Release()
	}()

	expected, err := array.NewDenseUnionFromArraysWithFieldCodes(s.expectedTypesArr,
		expectedOffsets,
		[]arrow.Array{expectedI8, expectedStr, expectedDbl},
		[]string{"i8", "str", "dbl"},
		[]arrow.UnionTypeCode{s.I8, s.STR, s.DBL})
	s.NoError(err)
	defer expected.Release()

	s.Equal(expected.DataType().String(), s.actual.DataType().String())
	s.assertArraysEqual(expected, s.actual)
}

func (s *UnionBuilderSuite) TestDenseUnionListOfInferredType() {
	actual := s.appendListOfInferred(arrow.DenseUnionOf([]arrow.Field{}, []arrow.UnionTypeCode{}))
	defer actual.Release()

	expectedType := arrow.ListOf(arrow.DenseUnionOf(
		[]arrow.Field{
			{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "dbl", Type: arrow.PrimitiveTypes.Float64, Nullable: true}},
		[]arrow.UnionTypeCode{s.I8, s.STR, s.DBL}))
	s.Equal(expectedType.String(), actual.DataType().String())
}

func (s *UnionBuilderSuite) TestSparseUnionBasics() {
	s.unionBldr = array.NewSparseUnionBuilderWithBuilders(s.mem,
		arrow.SparseUnionOf([]arrow.Field{
			{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "dbl", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		}, []arrow.UnionTypeCode{s.I8, s.STR, s.DBL}),
		[]array.Builder{s.i8Bldr, s.strBldr, s.dblBldr})
	defer s.unionBldr.Release()

	s.appendBasics()

	expectedI8, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8,
		strings.NewReader(`[33, null, null, null, null, 10, null, -10, null]`))
	expectedStr, _, _ := array.FromJSON(s.mem, arrow.BinaryTypes.String,
		strings.NewReader(`[null, "abc", null, null, "", null, "def", null, null]`))
	expectedDbl, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64,
		strings.NewReader(`[null, null, 1.0, -1.0, null, null, null, null, 0.5]`))

	defer func() {
		expectedI8.Release()
		expectedStr.Release()
		expectedDbl.Release()
	}()

	expected, err := array.NewSparseUnionFromArraysWithFieldCodes(s.expectedTypesArr,
		[]arrow.Array{expectedI8, expectedStr, expectedDbl},
		[]string{"i8", "str", "dbl"},
		[]arrow.UnionTypeCode{s.I8, s.STR, s.DBL})
	s.NoError(err)
	defer expected.Release()

	s.Equal(expected.DataType().String(), s.actual.DataType().String())
	s.assertArraysEqual(expected, s.actual)
}

func (s *UnionBuilderSuite) TestSparseBuilderNullsAndEmpty() {
	s.unionBldr = array.NewSparseUnionBuilderWithBuilders(s.mem,
		arrow.SparseUnionOf([]arrow.Field{
			{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "dbl", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		}, []arrow.UnionTypeCode{s.I8, s.STR, s.DBL}),
		[]array.Builder{s.i8Bldr, s.strBldr, s.dblBldr})
	defer s.unionBldr.Release()

	s.appendNullsAndEmptyValues()

	// "abc", null, 0, 42, null, null, 0, 0
	// getting 0 for empty values is implementation-defined
	expectedI8, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8,
		strings.NewReader(`[0, null, 0, 42, null, null, 0, 0]`))
	expectedStr, _, _ := array.FromJSON(s.mem, arrow.BinaryTypes.String,
		strings.NewReader(`["abc", "", "", "", "", "", "", ""]`))
	expectedDbl, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64,
		strings.NewReader(`[0, 0, 0, 0, 0, 0, 0, 0]`))

	defer func() {
		expectedI8.Release()
		expectedStr.Release()
		expectedDbl.Release()
	}()

	expected, err := array.NewSparseUnionFromArraysWithFieldCodes(s.expectedTypesArr,
		[]arrow.Array{expectedI8, expectedStr, expectedDbl},
		[]string{"i8", "str", "dbl"},
		[]arrow.UnionTypeCode{s.I8, s.STR, s.DBL})
	s.NoError(err)
	defer expected.Release()

	s.Equal(expected.DataType().String(), s.actual.DataType().String())
	s.assertArraysEqual(expected, s.actual)

	// physical arrays must be as expected
	s.assertArraysEqual(expectedI8, s.actual.Field(0))
	s.assertArraysEqual(expectedStr, s.actual.Field(1))
	s.assertArraysEqual(expectedDbl, s.actual.Field(2))
}

func (s *UnionBuilderSuite) TestSparseUnionInferredType() {
	s.unionBldr = array.NewEmptySparseUnionBuilder(s.mem)
	defer s.unionBldr.Release()

	s.appendInferred()

	expectedI8, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Int8,
		strings.NewReader(`[33, 10, null, null, null, -10, null, null, null]`))
	expectedStr, _, _ := array.FromJSON(s.mem, arrow.BinaryTypes.String,
		strings.NewReader(`[null, null, "abc", "", "def", null, null, null, null]`))
	expectedDbl, _, _ := array.FromJSON(s.mem, arrow.PrimitiveTypes.Float64,
		strings.NewReader(`[null, null, null, null, null, null,1.0, -1.0, 0.5]`))

	defer func() {
		expectedI8.Release()
		expectedStr.Release()
		expectedDbl.Release()
	}()

	expected, err := array.NewSparseUnionFromArraysWithFieldCodes(s.expectedTypesArr,
		[]arrow.Array{expectedI8, expectedStr, expectedDbl},
		[]string{"i8", "str", "dbl"},
		[]arrow.UnionTypeCode{s.I8, s.STR, s.DBL})
	s.NoError(err)
	defer expected.Release()

	s.Equal(expected.DataType().String(), s.actual.DataType().String())
	s.assertArraysEqual(expected, s.actual)
}

func (s *UnionBuilderSuite) TestSparseUnionStructWithUnion() {
	bldr := array.NewStructBuilder(s.mem, arrow.StructOf(arrow.Field{Name: "u", Type: arrow.SparseUnionFromArrays(nil, nil, nil)}))
	defer bldr.Release()

	unionBldr := bldr.FieldBuilder(0).(array.UnionBuilder)
	int32Bldr := array.NewInt32Builder(s.mem)
	defer int32Bldr.Release()

	s.EqualValues(0, unionBldr.AppendChild(int32Bldr, "i"))
	expectedType := arrow.StructOf(arrow.Field{Name: "u",
		Type: arrow.SparseUnionOf([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, []arrow.UnionTypeCode{0})})
	s.Truef(arrow.TypeEqual(expectedType, bldr.Type()), "expected: %s, got: %s", expectedType, bldr.Type())
}

func ExampleSparseUnionBuilder() {
	dt1 := arrow.SparseUnionOf([]arrow.Field{
		{Name: "c", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint16, ValueType: arrow.BinaryTypes.String}},
	}, []arrow.UnionTypeCode{0})
	dt2 := arrow.StructOf(arrow.Field{Name: "a", Type: dt1})

	pool := memory.DefaultAllocator
	bldr := array.NewStructBuilder(pool, dt2)
	defer bldr.Release()

	bldrDt1 := bldr.FieldBuilder(0).(*array.SparseUnionBuilder)
	binDictBldr := bldrDt1.Child(0).(*array.BinaryDictionaryBuilder)

	bldr.Append(true)
	bldrDt1.Append(0)
	binDictBldr.AppendString("foo")

	bldr.Append(true)
	bldrDt1.Append(0)
	binDictBldr.AppendString("bar")

	out := bldr.NewArray().(*array.Struct)
	defer out.Release()

	fmt.Println(out)

	// Output:
	// {[{c=foo} {c=bar}]}
}

func TestUnions(t *testing.T) {
	suite.Run(t, new(UnionFactorySuite))
	suite.Run(t, new(UnionBuilderSuite))
}

func TestDenseUnionBuilderZeroBulkAppendDoesNotMutateChildren(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	typ := arrow.DenseUnionOf(
		[]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}},
		[]arrow.UnionTypeCode{0},
	)
	builder := array.NewDenseUnionBuilder(mem, typ)
	defer builder.Release()

	builder.AppendNulls(0)
	builder.AppendEmptyValues(0)
	assert.Zero(t, builder.Len())
	assert.Zero(t, builder.Child(0).Len())

	builder.Append(0)
	builder.Child(0).(*array.Int32Builder).Append(42)
	result := builder.NewDenseUnionArray()
	defer result.Release()
	assert.EqualValues(t, 0, result.ValueOffset(0))
	assert.EqualValues(t, 42, result.Field(0).(*array.Int32).Value(0))
}

func TestNestedUnionStructDict(t *testing.T) {
	// ARROW-18274
	dt1 := arrow.SparseUnionOf([]arrow.Field{
		{Name: "c", Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Uint16,
			ValueType: arrow.BinaryTypes.String,
			Ordered:   false,
		}},
	}, []arrow.UnionTypeCode{0})
	dt2 := arrow.StructOf(
		arrow.Field{Name: "b", Type: dt1},
	)
	dt3 := arrow.SparseUnionOf([]arrow.Field{
		{Name: "a", Type: dt2},
	}, []arrow.UnionTypeCode{0})
	pool := memory.NewGoAllocator()

	builder := array.NewSparseUnionBuilder(pool, dt3)
	defer builder.Release()
	arr := builder.NewArray()
	defer arr.Release()
	assert.Equal(t, 0, arr.Len())
}

func TestNestedUnionDictUnion(t *testing.T) {
	dt1 := arrow.SparseUnionOf([]arrow.Field{
		{Name: "c", Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Uint16,
			ValueType: arrow.BinaryTypes.String,
			Ordered:   false,
		}},
	}, []arrow.UnionTypeCode{0})
	dt2 := arrow.SparseUnionOf([]arrow.Field{
		{Name: "a", Type: dt1},
	}, []arrow.UnionTypeCode{0})
	pool := memory.NewGoAllocator()

	builder := array.NewSparseUnionBuilder(pool, dt2)
	defer builder.Release()
	arr := builder.NewArray()
	defer arr.Release()
	assert.Equal(t, 0, arr.Len())
}

// TestUnionDimensionBufferReuse verifies the dimensions survive reuse of either
// union builder; dense bulk values must continue sharing exactly one child.
func TestUnionDimensionBufferReuse(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	dense := array.NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
	defer dense.Release()
	dense.Reserve(256)
	dense.Resize(32)
	dense.Append(7)
	dense.Child(0).(*array.Int32Builder).Append(42)
	dense.AppendNulls(97)
	dense.AppendEmptyValues(33)
	first := dense.NewDenseUnionArray()
	defer first.Release()
	assert.NoError(t, first.ValidateFull())
	assert.Equal(t, 131, first.Len())
	assert.Equal(t, 3, first.Field(0).Len())
	for i := 0; i < first.Len(); i++ {
		assert.Equal(t, arrow.UnionTypeCode(7), first.TypeCode(i))
		want := int32(0)
		if i >= 98 {
			want = 2
		} else if i >= 1 {
			want = 1
		}
		assert.Equal(t, want, first.ValueOffset(i))
	}
	dense.Append(7)
	dense.Child(0).(*array.Int32Builder).Append(99)
	second := dense.NewDenseUnionArray()
	defer second.Release()
	assert.Equal(t, int32(99), second.Field(0).(*array.Int32).Value(0))
	assert.Equal(t, int32(42), first.Field(0).(*array.Int32).Value(0))
	assert.Equal(t, int32(2), first.ValueOffset(130))
	sparse := array.NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
	defer sparse.Release()
	sparse.Reserve(256)
	sparse.Resize(32)
	sparse.AppendNulls(97)
	sparse.AppendEmptyValues(33)
	third := sparse.NewSparseUnionArray()
	defer third.Release()
	assert.NoError(t, third.ValidateFull())
	assert.Equal(t, 130, third.Len())
	sparse.Append(7)
	sparse.Child(0).(*array.Int32Builder).Append(99)
	fourth := sparse.NewSparseUnionArray()
	defer fourth.Release()
	assert.Equal(t, 130, third.Field(0).Len())
	for i := 0; i < third.Len(); i++ {
		assert.Equal(t, arrow.UnionTypeCode(7), third.TypeCode(i))
	}
	assert.Equal(t, int32(99), fourth.Field(0).(*array.Int32).Value(0))
}

// TestUnionFreshEmptyDimensionBuffers checks logical empty dimensions and reuse,
// independent of the raw backing buffer's reservation size.
func TestUnionFreshEmptyDimensionBuffers(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	dense := array.NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
	defer dense.Release()
	sparse := array.NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
	defer sparse.Release()
	emptyDense := dense.NewDenseUnionArray()
	defer emptyDense.Release()
	emptySparse := sparse.NewSparseUnionArray()
	defer emptySparse.Release()
	assert.NotNil(t, emptyDense.TypeCodes())
	assert.NotNil(t, emptyDense.ValueOffsets())
	assert.NotNil(t, emptySparse.TypeCodes())
	assert.NotNil(t, emptyDense.RawTypeCodes())
	assert.NotNil(t, emptyDense.RawValueOffsets())
	assert.NotNil(t, emptySparse.RawTypeCodes())
	assert.Empty(t, emptyDense.RawTypeCodes())
	assert.Empty(t, emptyDense.RawValueOffsets())
	assert.Empty(t, emptySparse.RawTypeCodes())
	dense.Reserve(256)
	sparse.Reserve(256)
	dense.Resize(0)
	sparse.Resize(0)
	reservedDense := dense.NewDenseUnionArray()
	defer reservedDense.Release()
	reservedSparse := sparse.NewSparseUnionArray()
	defer reservedSparse.Release()
	assert.Zero(t, reservedDense.Len())
	assert.Zero(t, reservedSparse.Len())
	assert.NoError(t, reservedDense.ValidateFull())
	assert.NoError(t, reservedSparse.ValidateFull())
	dense.Append(7)
	dense.Child(0).(*array.Int32Builder).Append(42)
	sparse.Append(7)
	sparse.Child(0).(*array.Int32Builder).Append(42)
	gotDense := dense.NewDenseUnionArray()
	defer gotDense.Release()
	gotSparse := sparse.NewSparseUnionArray()
	defer gotSparse.Release()
	assert.Equal(t, int32(42), gotDense.Field(0).(*array.Int32).Value(0))
	assert.Equal(t, int32(42), gotSparse.Field(0).(*array.Int32).Value(0))
	assert.Empty(t, emptyDense.RawTypeCodes())
	assert.Empty(t, emptyDense.RawValueOffsets())
	assert.Empty(t, emptySparse.RawTypeCodes())
	require.NoError(t, gotDense.ValidateFull())
	require.NoError(t, gotSparse.ValidateFull())
	assert.Equal(t, []arrow.UnionTypeCode{7}, gotDense.RawTypeCodes())
	assert.Equal(t, []arrow.UnionTypeCode{7}, gotSparse.RawTypeCodes())
	assert.Equal(t, []int32{0}, gotDense.RawValueOffsets())
	assert.Equal(t, 0, gotDense.ChildID(0))
	assert.Equal(t, 0, gotSparse.ChildID(0))
}

// TestUnionBuilderCapacityContract checks the public element capacity rather
// than the allocation size of the raw dimension buffers.
func TestUnionBuilderCapacityContract(t *testing.T) {
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	for _, dense := range []bool{false, true} {
		t.Run(fmt.Sprintf("dense=%t", dense), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			var b array.UnionBuilder
			if dense {
				b = array.NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
			} else {
				b = array.NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
			}
			defer b.Release()
			appendValue := func(v int32) {
				b.Append(7)
				b.Child(0).(*array.Int32Builder).Append(v)
			}
			b.Reserve(128)
			assert.GreaterOrEqual(t, b.Cap(), 128)
			for i := 0; i < 70; i++ {
				appendValue(int32(i))
			}
			require.Equal(t, 70, b.Len())
			b.Reserve(100)
			assert.GreaterOrEqual(t, b.Cap(), b.Len()+100)
			b.Resize(512)
			assert.GreaterOrEqual(t, b.Cap(), 512)
			b.Resize(80) // smaller than the prior reservation, but not the used length
			assert.GreaterOrEqual(t, b.Cap(), 80)
			require.Equal(t, 70, b.Len())
			for i := 70; i < 170; i++ {
				appendValue(int32(i))
				assert.GreaterOrEqual(t, b.Cap(), b.Len())
			}
			out := b.NewArray()
			defer out.Release()
			require.Equal(t, 170, out.Len())
			require.NoError(t, out.(interface{ ValidateFull() error }).ValidateFull())
			switch a := out.(type) {
			case *array.DenseUnion:
				for i := 0; i < a.Len(); i++ {
					require.Equal(t, arrow.UnionTypeCode(7), a.TypeCode(i))
					require.Equal(t, int32(i), a.ValueOffset(i))
					require.Equal(t, int32(i), a.Field(0).(*array.Int32).Value(i))
				}
			case *array.SparseUnion:
				for i := 0; i < a.Len(); i++ {
					require.Equal(t, arrow.UnionTypeCode(7), a.TypeCode(i))
					require.Equal(t, int32(i), a.Field(0).(*array.Int32).Value(i))
				}
			default:
				t.Fatalf("unexpected union type %T", out)
			}

			require.Zero(t, b.Len())
			assert.Zero(t, b.Cap())
			b.Reserve(8)
			assert.GreaterOrEqual(t, b.Cap(), 8)
			appendValue(999)
			next := b.NewArray()
			defer next.Release()
			require.Equal(t, 1, next.Len())
			require.NoError(t, next.(interface{ ValidateFull() error }).ValidateFull())
			switch a := next.(type) {
			case *array.DenseUnion:
				require.Equal(t, int32(999), a.Field(0).(*array.Int32).Value(0))
				require.Equal(t, int32(0), a.ValueOffset(0))
				require.Equal(t, int32(169), out.(*array.DenseUnion).Field(0).(*array.Int32).Value(169))
			case *array.SparseUnion:
				require.Equal(t, int32(999), a.Field(0).(*array.Int32).Value(0))
				require.Equal(t, int32(169), out.(*array.SparseUnion).Field(0).(*array.Int32).Value(169))
			}
			require.Zero(t, b.Len())
			assert.Zero(t, b.Cap())
		})
	}
}

func TestUnionBuilderLogicalEmptyAndDenseNulls(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	fields := []arrow.Field{
		{Name: "value", Type: arrow.PrimitiveTypes.Int32},
		{Name: "other", Type: arrow.PrimitiveTypes.Int32},
	}
	codes := []arrow.UnionTypeCode{7, 9}
	dense := array.NewDenseUnionBuilder(mem, arrow.DenseUnionOf(fields, codes))
	defer dense.Release()
	sparse := array.NewSparseUnionBuilder(mem, arrow.SparseUnionOf(fields, codes))
	defer sparse.Release()
	for _, reserve := range []bool{false, true} {
		if reserve {
			dense.Reserve(128)
			sparse.Reserve(128)
		}
		d := dense.NewDenseUnionArray()
		s := sparse.NewSparseUnionArray()
		require.NoError(t, d.ValidateFull())
		require.NoError(t, s.ValidateFull())
		require.Zero(t, d.Len())
		require.Zero(t, s.Len())
		require.NotNil(t, d.TypeCodes())
		require.NotNil(t, d.ValueOffsets())
		require.NotNil(t, s.TypeCodes())
		require.NotNil(t, d.RawTypeCodes())
		require.NotNil(t, d.RawValueOffsets())
		require.NotNil(t, s.RawTypeCodes())
		require.Empty(t, d.RawTypeCodes())
		require.Empty(t, d.RawValueOffsets())
		require.Empty(t, s.RawTypeCodes())
		d.Release()
		s.Release()
	}

	dense.Append(9)
	dense.Child(1).(*array.Int32Builder).Append(12)
	dense.Reserve(65)
	assert.GreaterOrEqual(t, dense.Cap(), dense.Len()+65)
	dense.AppendNulls(65)
	require.Equal(t, 66, dense.Len())
	require.Equal(t, 1, dense.Child(0).Len())
	require.Equal(t, 1, dense.Child(1).Len())
	dense.Append(9)
	dense.Child(1).(*array.Int32Builder).Append(13)
	a := dense.NewDenseUnionArray()
	defer a.Release()
	require.NoError(t, a.ValidateFull())
	require.Equal(t, 67, a.Len())
	require.Equal(t, 1, a.Field(0).Len())
	require.True(t, a.Field(0).IsNull(0))
	require.Equal(t, 2, a.Field(1).Len())
	for i := 1; i <= 65; i++ {
		require.Equal(t, arrow.UnionTypeCode(7), a.TypeCode(i))
		require.Equal(t, int32(0), a.ValueOffset(i))
	}
	require.Equal(t, arrow.UnionTypeCode(9), a.TypeCode(66))
	require.Equal(t, int32(1), a.ValueOffset(66))
	require.Equal(t, int32(13), a.Field(1).(*array.Int32).Value(1))
	assert.Zero(t, dense.Cap())
}

// BenchmarkUnionRepeatedReservation covers repeated explicit reservations,
// including the case where only two larger batches fill the same row count.
func BenchmarkUnionRepeatedReservation(b *testing.B) {
	const rows = 2048
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	for _, dense := range []bool{false, true} {
		for _, batch := range []int{1, 16, rows / 2} {
			b.Run(fmt.Sprintf("dense=%t/batch=%d", dense, batch), func(b *testing.B) {
				var builder array.UnionBuilder
				if dense {
					builder = array.NewDenseUnionBuilder(memory.DefaultAllocator, arrow.DenseUnionOf(fields, codes))
				} else {
					builder = array.NewSparseUnionBuilder(memory.DefaultAllocator, arrow.SparseUnionOf(fields, codes))
				}
				defer builder.Release()
				b.ReportAllocs()
				for b.Loop() {
					for start := 0; start < rows; start += batch {
						builder.Reserve(batch)
						for i := 0; i < batch; i++ {
							builder.Append(7)
							builder.Child(0).(*array.Int32Builder).Append(int32(start + i))
						}
					}
					out := builder.NewArray()
					if out.Len() != rows {
						out.Release()
						b.Fatalf("unexpected row count")
					}
					out.Release()
				}
			})
		}
	}
}

// BenchmarkUnionInitialReservation measures a single uneven initial reservation
// followed by scalar appends that cross the reserved capacity.
func BenchmarkUnionInitialReservation(b *testing.B) {
	const rows = 1537
	fields := []arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}
	codes := []arrow.UnionTypeCode{7}
	for _, dense := range []bool{false, true} {
		b.Run(fmt.Sprintf("dense=%t", dense), func(b *testing.B) {
			var builder array.UnionBuilder
			if dense {
				builder = array.NewDenseUnionBuilder(memory.DefaultAllocator, arrow.DenseUnionOf(fields, codes))
			} else {
				builder = array.NewSparseUnionBuilder(memory.DefaultAllocator, arrow.SparseUnionOf(fields, codes))
			}
			defer builder.Release()
			b.ReportAllocs()
			for b.Loop() {
				builder.Reserve(1500)
				for i := 0; i < rows; i++ {
					builder.Append(7)
					builder.Child(0).(*array.Int32Builder).Append(int32(i))
				}
				out := builder.NewArray()
				if out.Len() != rows {
					out.Release()
					b.Fatal("unexpected row count")
				}
				out.Release()
			}
		})
	}
}

// TestUnionBulkBenchmarkLogicalOutput checks the larger exact bulk benchmark
// workloads, including the builder reuse lifecycle, outside the timed loop.
func TestUnionBulkBenchmarkLogicalOutput(t *testing.T) {
	for _, tc := range bulkUnionBuilderFactories {
		for _, rows := range []int{1024, 65536} {
			for _, empty := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/rows_%d/empty=%t", tc.name, rows, empty), func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
					defer mem.AssertSize(t, 0)
					builder := tc.new(mem)
					defer builder.Release()

					appendBatch := func() array.Union {
						if empty {
							builder.AppendEmptyValues(rows)
						} else {
							builder.AppendNulls(rows)
						}
						return builder.NewArray().(array.Union)
					}
					check := func(result array.Union) {
						t.Helper()
						require.NoError(t, result.ValidateFull())
						require.Equal(t, rows, result.Len())
						child := result.Field(0).(*array.String)
						for i := 0; i < rows; i++ {
							if result.TypeCode(i) != 8 || result.ChildID(i) != 0 {
								t.Fatalf("row %d: unexpected selected child", i)
							}
							offset := i
							if dense, ok := result.(*array.DenseUnion); ok {
								offset = int(dense.ValueOffset(i))
							}
							if offset < 0 || offset >= child.Len() {
								t.Fatalf("row %d: invalid selected child offset", i)
							}
							if child.IsNull(offset) == empty {
								t.Fatalf("row %d: unexpected null validity", i)
							}
							if empty && child.Value(offset) != "" {
								t.Fatalf("row %d: expected empty string", i)
							}
						}
					}
					first := appendBatch()
					defer first.Release()
					check(first)
					require.Zero(t, builder.Len())
					second := appendBatch()
					defer second.Release()
					check(second)
					check(first)
					require.Zero(t, builder.Len())
				})
			}
		}
	}
}
