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

//go:build go1.24

package compute_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/compute/internal/kernels"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/apache/arrow-go/v18/internal/testing/gen"
	"github.com/apache/arrow-go/v18/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

const randomSeed = 0x0ff1ce

type FilterKernelTestSuite struct {
	suite.Suite

	mem                 *memory.CheckedAllocator
	dropOpts, emitNulls compute.FilterOptions
}

func (f *FilterKernelTestSuite) SetupSuite() {
	f.dropOpts.NullSelection = compute.SelectionDropNulls
	f.emitNulls.NullSelection = compute.SelectionEmitNulls
}

func (f *FilterKernelTestSuite) SetupTest() {
	f.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
}

func (f *FilterKernelTestSuite) TearDownTest() {
	f.mem.AssertSize(f.T(), 0)
}

func (f *FilterKernelTestSuite) getArr(dt arrow.DataType, str string) arrow.Array {
	arr, _, err := array.FromJSON(f.mem, dt, strings.NewReader(str))
	f.Require().NoError(err)
	return arr
}

// assertDictionaryLogicalEqual compares two dictionary arrays by decoding both to the
// value type and comparing. Use when logical equality is desired (same decoded values)
// rather than physical (same indices and dictionary).
func assertDictionaryLogicalEqual(t *testing.T, ctx context.Context, expected, actual arrow.Array) bool {
	valueType := expected.DataType().(*arrow.DictionaryType).ValueType
	castOpts := compute.NewCastOptions(valueType, true)
	decodedExpected, err := compute.CastArray(ctx, expected, castOpts)
	require.NoError(t, err)
	defer decodedExpected.Release()
	decodedActual, err := compute.CastArray(ctx, actual, castOpts)
	require.NoError(t, err)
	defer decodedActual.Release()
	return assertArraysEqual(t, decodedExpected, decodedActual)
}

func (f *FilterKernelTestSuite) doAssertFilter(values, filter, expected arrow.Array) {
	ctx := compute.WithAllocator(context.TODO(), f.mem)
	valDatum := compute.NewDatum(values)
	defer valDatum.Release()
	filterDatum := compute.NewDatum(filter)
	defer filterDatum.Release()

	f.Run("emit_null", func() {
		out, err := compute.Filter(ctx, valDatum, filterDatum, f.emitNulls)
		f.Require().NoError(err)
		defer out.Release()
		actual := out.(*compute.ArrayDatum).MakeArray()
		defer actual.Release()
		if expected.DataType().ID() == arrow.DICTIONARY {
			assertDictionaryLogicalEqual(f.T(), ctx, expected, actual)
		} else {
			f.Truef(array.Equal(expected, actual), "expected: %s\ngot: %s", expected, actual)
		}
	})

	// f.Run("drop", func() {
	// 	out, err := compute.Filter(ctx, valDatum, filterDatum, f.dropOpts)
	// 	f.NoError(err)
	// 	defer out.Release()
	// 	actual := out.(*compute.ArrayDatum).MakeArray()
	// 	defer actual.Release()
	// 	f.Truef(array.Equal(expected, actual), "expected: %s\ngot: %s", expected, actual)
	// })
}

func (f *FilterKernelTestSuite) assertFilter(values, filter, expected arrow.Array) {
	f.doAssertFilter(values, filter, expected)

	if values.DataType().ID() == arrow.DENSE_UNION {
		// concatenation of dense union not supported
		return
	}

	// check slicing: add(M=3) dummy values at the start and end of values
	// add N(=2) dummy values at the start and end of filter
	f.Run("sliced values and filter", func() {
		valuesFiller := array.MakeArrayOfNull(f.mem, values.DataType(), 3)
		defer valuesFiller.Release()
		filterFiller, _, _ := array.FromJSON(f.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(`[true, false]`))
		defer filterFiller.Release()

		valuesSliced, err := array.Concatenate([]arrow.Array{valuesFiller, values, valuesFiller}, f.mem)
		f.Require().NoError(err)
		defer valuesSliced.Release()

		filterSliced, err := array.Concatenate([]arrow.Array{filterFiller, filter, filterFiller}, f.mem)
		f.Require().NoError(err)
		defer filterSliced.Release()

		valuesSliced = array.NewSlice(valuesSliced, 3, int64(3+values.Len()))
		filterSliced = array.NewSlice(filterSliced, 2, int64(2+filter.Len()))
		defer valuesSliced.Release()
		defer filterSliced.Release()

		f.doAssertFilter(valuesSliced, filterSliced, expected)
	})
}

func (f *FilterKernelTestSuite) assertFilterJSON(dt arrow.DataType, values, filter, expected string) {
	valuesArr, _, _ := array.FromJSON(f.mem, dt, strings.NewReader(values))
	defer valuesArr.Release()
	filterArr, _, _ := array.FromJSON(f.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(filter))
	defer filterArr.Release()
	expectedArr, _, _ := array.FromJSON(f.mem, dt, strings.NewReader(expected))
	defer expectedArr.Release()

	f.assertFilter(valuesArr, filterArr, expectedArr)
}

func (f *FilterKernelTestSuite) TestNoValidityBitmapButUnknownNullCount() {
	values := f.getArr(arrow.PrimitiveTypes.Int32, `[1, 2, 3, 4]`)
	defer values.Release()
	filter := f.getArr(arrow.FixedWidthTypes.Boolean, `[true, true, false, true]`)
	defer filter.Release()

	expected, err := compute.FilterArray(context.TODO(), values, filter, *compute.DefaultFilterOptions())
	f.Require().NoError(err)
	defer expected.Release()

	filter.Data().(*array.Data).SetNullN(array.UnknownNullCount)
	result, err := compute.FilterArray(context.TODO(), values, filter, *compute.DefaultFilterOptions())
	f.Require().NoError(err)
	defer result.Release()

	assertArraysEqual(f.T(), expected, result)
}

type TakeKernelTestSuite struct {
	suite.Suite

	mem *memory.CheckedAllocator
	ctx context.Context
}

func (tk *TakeKernelTestSuite) SetupTest() {
	tk.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	tk.ctx = compute.WithAllocator(context.TODO(), tk.mem)
}

func (tk *TakeKernelTestSuite) TearDownTest() {
	tk.mem.AssertSize(tk.T(), 0)
}

func (tk *TakeKernelTestSuite) assertTakeArrays(values, indices, expected arrow.Array) {
	actual, err := compute.TakeArray(tk.ctx, values, indices)
	tk.Require().NoError(err)
	defer actual.Release()

	if expected.DataType().ID() == arrow.DICTIONARY {
		assertDictionaryLogicalEqual(tk.T(), tk.ctx, expected, actual)
	} else {
		assertArraysEqual(tk.T(), expected, actual)
	}
}

func (tk *TakeKernelTestSuite) takeJSON(dt arrow.DataType, values string, idxType arrow.DataType, indices string) (arrow.Array, error) {
	valArr, _, _ := array.FromJSON(tk.mem, dt, strings.NewReader(values))
	defer valArr.Release()
	indArr, _, _ := array.FromJSON(tk.mem, idxType, strings.NewReader(indices))
	defer indArr.Release()

	return compute.TakeArray(tk.ctx, valArr, indArr)
}

func (tk *TakeKernelTestSuite) checkTake(dt arrow.DataType, valuesJSON, indicesJSON, expJSON string) {
	values, _, _ := array.FromJSON(tk.mem, dt, strings.NewReader(valuesJSON))
	defer values.Release()
	expected, _, _ := array.FromJSON(tk.mem, dt, strings.NewReader(expJSON))
	defer expected.Release()

	for _, idxType := range []arrow.DataType{arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint32} {
		tk.Run(fmt.Sprintf("idxtype %s", idxType), func() {
			indices, _, _ := array.FromJSON(tk.mem, idxType, strings.NewReader(indicesJSON))
			defer indices.Release()

			tk.assertTakeArrays(values, indices, expected)

			if dt.ID() != arrow.DENSE_UNION {
				tk.Run("sliced values", func() {
					valuesFiller := array.MakeArrayOfNull(tk.mem, dt, 2)
					defer valuesFiller.Release()

					valuesSliced, _ := array.Concatenate([]arrow.Array{valuesFiller, values, valuesFiller}, tk.mem)
					defer valuesSliced.Release()
					valuesSliced = array.NewSlice(valuesSliced, 2, 2+int64(values.Len()))
					defer valuesSliced.Release()

					tk.assertTakeArrays(valuesSliced, indices, expected)
				})
			}

			tk.Run("sliced indices", func() {
				zero, _ := scalar.MakeScalarParam(0, idxType)
				indicesFiller, _ := scalar.MakeArrayFromScalar(zero, 3, tk.mem)
				defer indicesFiller.Release()
				indicesSliced, _ := array.Concatenate([]arrow.Array{indicesFiller, indices, indicesFiller}, tk.mem)
				defer indicesSliced.Release()
				indicesSliced = array.NewSlice(indicesSliced, 3, int64(indices.Len()+3))
				defer indicesSliced.Release()

				tk.assertTakeArrays(values, indicesSliced, expected)
			})
		})
	}
}

func (tk *TakeKernelTestSuite) assertTakeNull(values, indices, expected string) {
	tk.checkTake(arrow.Null, values, indices, expected)
}

func (tk *TakeKernelTestSuite) assertTakeBool(values, indices, expected string) {
	tk.checkTake(arrow.FixedWidthTypes.Boolean, values, indices, expected)
}

func (tk *TakeKernelTestSuite) assertNoValidityBitmapButUnknownNullCount(values, indices arrow.Array) {
	tk.Zero(values.NullN())
	tk.Zero(indices.NullN())
	exp, err := compute.TakeArray(tk.ctx, values, indices)
	tk.Require().NoError(err)
	defer exp.Release()

	newValuesData := values.Data().(*array.Data).Copy()
	newValuesData.SetNullN(array.UnknownNullCount)
	newValuesData.Buffers()[0].Release()
	newValuesData.Buffers()[0] = nil
	defer newValuesData.Release()
	newValues := array.MakeFromData(newValuesData)

	newIndicesData := indices.Data().(*array.Data).Copy()
	newIndicesData.SetNullN(array.UnknownNullCount)
	newIndicesData.Buffers()[0].Release()
	newIndicesData.Buffers()[0] = nil
	defer newIndicesData.Release()
	newIndices := array.MakeFromData(newIndicesData)

	defer newValues.Release()
	defer newIndices.Release()

	result, err := compute.TakeArray(tk.ctx, newValues, newIndices)
	tk.Require().NoError(err)
	defer result.Release()

	assertArraysEqual(tk.T(), exp, result)
}

func (tk *TakeKernelTestSuite) assertNoValidityBitmapUnknownNullCountJSON(dt arrow.DataType, values, indices string) {
	vals, _, _ := array.FromJSON(tk.mem, dt, strings.NewReader(values))
	defer vals.Release()
	inds, _, _ := array.FromJSON(tk.mem, arrow.PrimitiveTypes.Int16, strings.NewReader(indices))
	defer inds.Release()
	tk.assertNoValidityBitmapButUnknownNullCount(vals, inds)
}

type TakeKernelTest struct {
	TakeKernelTestSuite
}

func (tk *TakeKernelTest) TestTakeNull() {
	tk.assertTakeNull(`[null, null, null]`, `[0, 1, 0]`, `[null, null, null]`)
	tk.assertTakeNull(`[null, null, null]`, `[0, 2]`, `[null, null]`)

	_, err := tk.takeJSON(arrow.Null, `[null, null, null]`, arrow.PrimitiveTypes.Int8, `[0, 9, 0]`)
	tk.ErrorIs(err, arrow.ErrIndex)
	_, err = tk.takeJSON(arrow.Null, `[null, null, null]`, arrow.PrimitiveTypes.Int8, `[0, -1, 0]`)
	tk.ErrorIs(err, arrow.ErrIndex)
}

func (tk *TakeKernelTest) TestInvalidIndexType() {
	_, err := tk.takeJSON(arrow.Null, `[null, null, null]`, arrow.PrimitiveTypes.Float32, `[0.0, 1.0, 0.1]`)
	tk.ErrorIs(err, arrow.ErrNotImplemented)
}

func (tk *TakeKernelTest) TestDefaultOptions() {
	indArr, _, _ := array.FromJSON(tk.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[null, 2, 0, 3]`))
	defer indArr.Release()
	valArr, _, _ := array.FromJSON(tk.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[7, 8, 9, null]`))
	defer valArr.Release()

	indices, values := compute.NewDatum(indArr), compute.NewDatum(valArr)
	defer indices.Release()
	defer values.Release()

	noOptions, err := compute.CallFunction(tk.ctx, "take", nil, values, indices)
	tk.Require().NoError(err)
	defer noOptions.Release()

	explicitDefaults, err := compute.CallFunction(tk.ctx, "take", compute.DefaultTakeOptions(), values, indices)
	tk.Require().NoError(err)
	defer explicitDefaults.Release()

	assertDatumsEqual(tk.T(), explicitDefaults, noOptions, nil, nil)
}

func (tk *TakeKernelTest) TestTakeBoolean() {
	tk.assertTakeBool(`[true, true, true]`, `[]`, `[]`)
	tk.assertTakeBool(`[true, false, true]`, `[0, 1, 0]`, `[true, false, true]`)
	tk.assertTakeBool(`[null, false, true]`, `[0, 1, 0]`, `[null, false, null]`)
	tk.assertTakeBool(`[true, false, true]`, `[null, 1, 0]`, `[null, false, true]`)

	tk.assertNoValidityBitmapUnknownNullCountJSON(arrow.FixedWidthTypes.Boolean, `[true, false, true]`, `[1, 0, 0]`)
	_, err := tk.takeJSON(arrow.FixedWidthTypes.Boolean, `[true, false, true]`, arrow.PrimitiveTypes.Int8, `[0, 9, 0]`)
	tk.ErrorIs(err, arrow.ErrIndex)
	_, err = tk.takeJSON(arrow.FixedWidthTypes.Boolean, `[true, false, true]`, arrow.PrimitiveTypes.Int8, `[0, -1, 0]`)
	tk.ErrorIs(err, arrow.ErrIndex)
}

type FilterKernelWithNull struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithNull) TestFilterNull() {
	f.assertFilterJSON(arrow.Null, `[]`, `[]`, `[]`)
	f.assertFilterJSON(arrow.Null, `[null, null, null]`, `[false, true, false]`, `[null]`)
	f.assertFilterJSON(arrow.Null, `[null, null, null]`, `[true, true, false]`, `[null, null]`)
}

type FilterKernelWithBoolean struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithBoolean) TestFilterBoolean() {
	f.assertFilterJSON(arrow.FixedWidthTypes.Boolean, `[]`, `[]`, `[]`)
	f.assertFilterJSON(arrow.FixedWidthTypes.Boolean,
		`[true, false, true]`, `[false, true, false]`, `[false]`)
	f.assertFilterJSON(arrow.FixedWidthTypes.Boolean,
		`[null, false, true]`, `[false, true, false]`, `[false]`)
	f.assertFilterJSON(arrow.FixedWidthTypes.Boolean,
		`[true, false, true]`, `[null, true, false]`, `[null, false]`)
}

// assertFilterByRow filters values under both null selection behaviors and compares each
// result, values and validity, with one built by visiting the rows one at a time.
func (f *FilterKernelWithBoolean) assertFilterByRow(values, filter *array.Boolean) {
	ctx := compute.WithAllocator(context.TODO(), f.mem)
	for _, tc := range []struct {
		name string
		opts compute.FilterOptions
	}{{"drop", f.dropOpts}, {"emit_null", f.emitNulls}} {
		f.Run(tc.name, func() {
			bldr := array.NewBooleanBuilder(f.mem)
			defer bldr.Release()
			for i := 0; i < values.Len(); i++ {
				switch {
				case filter.IsNull(i):
					if tc.opts.NullSelection == compute.SelectionEmitNulls {
						bldr.AppendNull()
					}
				case !filter.Value(i):
				case values.IsNull(i):
					bldr.AppendNull()
				default:
					bldr.Append(values.Value(i))
				}
			}
			expected := bldr.NewArray()
			defer expected.Release()

			actual, err := compute.FilterArray(ctx, values, filter, tc.opts)
			f.Require().NoError(err)
			defer actual.Release()
			assertArraysEqual(f.T(), expected, actual)
		})
	}
}

func (f *FilterKernelWithBoolean) TestFilterBooleanWithNulls() {
	dt := arrow.FixedWidthTypes.Boolean
	// several rows are kept from a 64-row word of the filter that is only partly selected
	f.assertFilterJSON(dt, `[true, null, false, true, null, false]`,
		`[true, true, false, true, true, true]`, `[true, null, true, null, false]`)
	f.assertFilterJSON(dt, `[true, false, true, false, true]`,
		`[true, null, true, false, true]`, `[true, null, true, true]`)
	f.assertFilterJSON(dt, `[true, null, false, true, null, false]`,
		`[true, true, null, false, true, true]`, `[true, null, null, null, false]`)

	const length = 400
	valueAt := func(i int) bool { return i%3 == 0 }
	// these rows leave words that are fully selected, unselected and partly selected
	keep := func(i int) bool { return (i >= 10 && i < 150) || (i >= 300 && i < 395) }

	type nullRows struct {
		name   string
		isNull func(i int) bool
	}
	noNulls := nullRows{"no nulls", func(int) bool { return false }}
	// one null leaves most words free of nulls, a null every few rows leaves none
	valueNulls := []nullRows{
		noNulls,
		{"one null", func(i int) bool { return i == 100 }},
		{"nulls", func(i int) bool { return i%5 == 0 }},
	}
	filterNulls := []nullRows{noNulls, {"nulls", func(i int) bool { return i%7 == 0 }}}

	// build returns the rows as a slice that starts offset rows into a longer array
	build := func(offset int, value, isNull func(i int) bool) *array.Boolean {
		data, valid := make([]bool, length+2*offset), make([]bool, length+2*offset)
		for i := range data {
			data[i], valid[i] = true, true
			if row := i - offset; row >= 0 && row < length {
				data[i], valid[i] = value(row), !isNull(row)
			}
		}
		whole := exec.ArrayFromSliceWithValid(f.mem, data, valid)
		defer whole.Release()
		return array.NewSlice(whole, int64(offset), int64(offset+length)).(*array.Boolean)
	}

	for _, vn := range valueNulls {
		for _, fn := range filterNulls {
			for _, offsets := range [][2]int{{0, 0}, {3, 2}} {
				name := fmt.Sprintf("values with %s at offset %d, filter with %s at offset %d",
					vn.name, offsets[0], fn.name, offsets[1])
				f.Run(name, func() {
					values := build(offsets[0], valueAt, vn.isNull)
					defer values.Release()
					filter := build(offsets[1], keep, fn.isNull)
					defer filter.Release()

					f.assertFilterByRow(values, filter)
				})
			}
		}
	}
}

func (f *FilterKernelWithBoolean) TestDefaultOptions() {
	values := f.getArr(arrow.PrimitiveTypes.Int8, `[7, 8, null, 9]`)
	valDatum := compute.NewDatum(values)
	values.Release()
	defer valDatum.Release()
	filter := f.getArr(arrow.FixedWidthTypes.Boolean, `[true, true, false, null]`)
	filterDatum := compute.NewDatum(filter)
	filter.Release()
	defer filterDatum.Release()

	noOpts, err := compute.CallFunction(context.TODO(), "filter", nil, valDatum, filterDatum)
	f.Require().NoError(err)
	defer noOpts.Release()

	defOpts, err := compute.CallFunction(context.TODO(), "filter", compute.DefaultFilterOptions(), valDatum, filterDatum)
	f.Require().NoError(err)
	defer defOpts.Release()

	assertDatumsEqual(f.T(), defOpts, noOpts, nil, nil)
}

type FilterKernelExtension struct {
	FilterKernelTestSuite
}

func (f *FilterKernelExtension) TestExtension() {
	dt := types.NewSmallintType()
	arrow.RegisterExtensionType(dt)
	defer arrow.UnregisterExtensionType(dt.ExtensionName())

	f.assertFilterJSON(dt, `[]`, `[]`, `[]`)
	f.assertFilterJSON(dt, `[9]`, `[false]`, `[]`)
	f.assertFilterJSON(dt, `[9]`, `[true]`, `[9]`)
	f.assertFilterJSON(dt, `[9]`, `[null]`, `[null]`)
	f.assertFilterJSON(dt, `[null]`, `[false]`, `[]`)
	f.assertFilterJSON(dt, `[null]`, `[true]`, `[null]`)
	f.assertFilterJSON(dt, `[null]`, `[null]`, `[null]`)

	f.assertFilterJSON(dt, `[7, 8, 9]`, `[false, true, false]`, `[8]`)
	f.assertFilterJSON(dt, `[7, 8, 9]`, `[true, false, true]`, `[7, 9]`)
	f.assertFilterJSON(dt, `[null, 8, 9]`, `[false, true, false]`, `[8]`)
	f.assertFilterJSON(dt, `[7, 8, 9]`, `[null, true, false]`, `[null, 8]`)
	f.assertFilterJSON(dt, `[7, 8, 9]`, `[true, null, true]`, `[7, null, 9]`)

	val := f.getArr(dt, `[7, 8, 9]`)
	defer val.Release()
	filter := f.getArr(arrow.FixedWidthTypes.Boolean, `[false, true, true, true, false, true]`)
	defer filter.Release()
	filter = array.NewSlice(filter, 3, 6)
	defer filter.Release()
	exp := f.getArr(dt, `[7, 9]`)
	defer exp.Release()

	f.assertFilter(val, filter, exp)

	invalidFilter := f.getArr(arrow.FixedWidthTypes.Boolean, `[]`)
	defer invalidFilter.Release()

	_, err := compute.FilterArray(context.TODO(), val, invalidFilter, f.emitNulls)
	f.ErrorIs(err, arrow.ErrInvalid)
	_, err = compute.FilterArray(context.TODO(), val, invalidFilter, f.dropOpts)
	f.ErrorIs(err, arrow.ErrInvalid)
}

type FilterKernelNumeric struct {
	FilterKernelTestSuite

	dt arrow.DataType
}

func (f *FilterKernelNumeric) TestFilterNumeric() {
	f.Run(f.dt.String(), func() {
		f.assertFilterJSON(f.dt, `[]`, `[]`, `[]`)
		f.assertFilterJSON(f.dt, `[9]`, `[false]`, `[]`)
		f.assertFilterJSON(f.dt, `[9]`, `[true]`, `[9]`)
		f.assertFilterJSON(f.dt, `[9]`, `[null]`, `[null]`)
		f.assertFilterJSON(f.dt, `[null]`, `[false]`, `[]`)
		f.assertFilterJSON(f.dt, `[null]`, `[true]`, `[null]`)
		f.assertFilterJSON(f.dt, `[null]`, `[null]`, `[null]`)

		f.assertFilterJSON(f.dt, `[7, 8, 9]`, `[false, true, false]`, `[8]`)
		f.assertFilterJSON(f.dt, `[7, 8, 9]`, `[true, false, true]`, `[7, 9]`)
		f.assertFilterJSON(f.dt, `[null, 8, 9]`, `[false, true, false]`, `[8]`)
		f.assertFilterJSON(f.dt, `[7, 8, 9]`, `[null, true, false]`, `[null, 8]`)
		f.assertFilterJSON(f.dt, `[7, 8, 9]`, `[true, null, true]`, `[7, null, 9]`)

		val := f.getArr(f.dt, `[7, 8, 9]`)
		defer val.Release()
		filter := f.getArr(arrow.FixedWidthTypes.Boolean, `[false, true, true, true, false, true]`)
		defer filter.Release()
		filter = array.NewSlice(filter, 3, 6)
		defer filter.Release()
		exp := f.getArr(f.dt, `[7, 9]`)
		defer exp.Release()

		f.assertFilter(val, filter, exp)

		invalidFilter := f.getArr(arrow.FixedWidthTypes.Boolean, `[]`)
		defer invalidFilter.Release()

		_, err := compute.FilterArray(context.TODO(), val, invalidFilter, f.emitNulls)
		f.ErrorIs(err, arrow.ErrInvalid)
		_, err = compute.FilterArray(context.TODO(), val, invalidFilter, f.dropOpts)
		f.ErrorIs(err, arrow.ErrInvalid)
	})
}

type comparator[T arrow.NumericType] func(a, b T) bool

func getComparator[T arrow.NumericType](op kernels.CompareOperator) comparator[T] {
	return []comparator[T]{
		// EQUAL
		func(a, b T) bool { return a == b },
		// NOT EQUAL
		func(a, b T) bool { return a != b },
		// GREATER
		func(a, b T) bool { return a > b },
		// GREATER_EQUAL
		func(a, b T) bool { return a >= b },
		// LESS
		func(a, b T) bool { return a < b },
		// LESS_EQUAL
		func(a, b T) bool { return a <= b },
	}[int8(op)]
}

func compareAndFilterImpl[T arrow.NumericType](mem memory.Allocator, data []T, fn func(T) bool) arrow.Array {
	filtered := make([]T, 0, len(data))
	for _, v := range data {
		if fn(v) {
			filtered = append(filtered, v)
		}
	}
	return exec.ArrayFromSlice(mem, filtered)
}

func compareAndFilterValue[T arrow.NumericType](mem memory.Allocator, data []T, val T, op kernels.CompareOperator) arrow.Array {
	cmp := getComparator[T](op)
	return compareAndFilterImpl(mem, data, func(e T) bool { return cmp(e, val) })
}

func compareAndFilterSlice[T arrow.NumericType](mem memory.Allocator, data, other []T, op kernels.CompareOperator) arrow.Array {
	cmp := getComparator[T](op)
	i := 0
	return compareAndFilterImpl(mem, data, func(e T) bool {
		ret := cmp(e, other[i])
		i++
		return ret
	})
}

func createFilterImpl[T arrow.NumericType](mem memory.Allocator, data []T, fn func(T) bool) arrow.Array {
	bldr := array.NewBooleanBuilder(mem)
	defer bldr.Release()
	for _, v := range data {
		bldr.Append(fn(v))
	}
	return bldr.NewArray()
}

func createFilterValue[T arrow.NumericType](mem memory.Allocator, data []T, val T, op kernels.CompareOperator) arrow.Array {
	cmp := getComparator[T](op)
	return createFilterImpl(mem, data, func(e T) bool { return cmp(e, val) })
}

func createFilterSlice[T arrow.NumericType](mem memory.Allocator, data, other []T, op kernels.CompareOperator) arrow.Array {
	cmp := getComparator[T](op)
	i := 0
	return createFilterImpl(mem, data, func(e T) bool {
		ret := cmp(e, other[i])
		i++
		return ret
	})
}

func compareScalarAndFilterRandomNumeric[T arrow.NumericType](t *testing.T, mem memory.Allocator) {
	dt := arrow.GetDataType[T]()

	rng := gen.NewRandomArrayGenerator(randomSeed, mem)
	t.Run("compare scalar and filter", func(t *testing.T) {
		for i := 3; i < 10; i++ {
			length := int64(1 << i)
			t.Run(fmt.Sprintf("random %d", length), func(t *testing.T) {
				arr := rng.Numeric(dt.ID(), length, 0, 100, 0)
				defer arr.Release()
				data := arrow.GetData[T](arr.Data().Buffers()[1].Bytes())
				for _, op := range []kernels.CompareOperator{kernels.CmpEQ, kernels.CmpNE, kernels.CmpGT, kernels.CmpLE} {
					selection := createFilterValue(mem, data, 50, op)
					defer selection.Release()

					filtered, err := compute.FilterArray(context.TODO(), arr, selection, *compute.DefaultFilterOptions())
					assert.NoError(t, err)
					defer filtered.Release()

					expected := compareAndFilterValue(mem, data, 50, op)
					defer expected.Release()

					assertArraysEqual(t, expected, filtered)
				}
			})
		}
	})
}

func compareArrayAndFilterRandomNumeric[T arrow.NumericType](t *testing.T, mem memory.Allocator) {
	dt := arrow.GetDataType[T]()
	rng := gen.NewRandomArrayGenerator(randomSeed, mem)
	t.Run("compare array and filter", func(t *testing.T) {
		for i := 3; i < 10; i++ {
			length := int64(1 << i)
			t.Run(fmt.Sprintf("length %d", length), func(t *testing.T) {
				lhs := rng.Numeric(dt.ID(), length, 0, 100, 0)
				defer lhs.Release()
				rhs := rng.Numeric(dt.ID(), length, 0, 100, 0)
				defer rhs.Release()

				data := arrow.GetData[T](lhs.Data().Buffers()[1].Bytes())
				other := arrow.GetData[T](rhs.Data().Buffers()[1].Bytes())
				for _, op := range []kernels.CompareOperator{kernels.CmpEQ, kernels.CmpNE, kernels.CmpGT, kernels.CmpLE} {
					selection := createFilterSlice(mem, data, other, op)
					defer selection.Release()

					filtered, err := compute.FilterArray(context.TODO(), lhs, selection, *compute.DefaultFilterOptions())
					require.NoError(t, err)
					defer filtered.Release()

					expected := compareAndFilterSlice(mem, data, other, op)
					defer expected.Release()

					assertArraysEqual(t, expected, filtered)
				}
			})
		}
	})
}

func (f *FilterKernelNumeric) TestCompareScalarAndFilterRandom() {
	switch f.dt.ID() {
	case arrow.INT8:
		compareScalarAndFilterRandomNumeric[int8](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[int8](f.T(), f.mem)
	case arrow.UINT8:
		compareScalarAndFilterRandomNumeric[uint8](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[uint8](f.T(), f.mem)
	case arrow.INT16:
		compareScalarAndFilterRandomNumeric[int16](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[int16](f.T(), f.mem)
	case arrow.UINT16:
		compareScalarAndFilterRandomNumeric[uint16](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[uint16](f.T(), f.mem)
	case arrow.INT32:
		compareScalarAndFilterRandomNumeric[int32](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[int32](f.T(), f.mem)
	case arrow.UINT32:
		compareScalarAndFilterRandomNumeric[uint32](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[uint32](f.T(), f.mem)
	case arrow.INT64:
		compareScalarAndFilterRandomNumeric[int64](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[int64](f.T(), f.mem)
	case arrow.UINT64:
		compareScalarAndFilterRandomNumeric[uint64](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[uint64](f.T(), f.mem)
	case arrow.FLOAT32:
		compareScalarAndFilterRandomNumeric[float32](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[float32](f.T(), f.mem)
	case arrow.FLOAT64:
		compareScalarAndFilterRandomNumeric[float64](f.T(), f.mem)
		compareArrayAndFilterRandomNumeric[float64](f.T(), f.mem)
	}
}

type FilterKernelWithDecimal struct {
	FilterKernelTestSuite

	dt arrow.DataType
}

func (f *FilterKernelWithDecimal) TestFilterDecimalNumeric() {
	f.assertFilterJSON(f.dt, `[]`, `[]`, `[]`)

	f.assertFilterJSON(f.dt, `["9.00"]`, `[false]`, `[]`)
	f.assertFilterJSON(f.dt, `["9.00"]`, `[true]`, `["9.00"]`)
	f.assertFilterJSON(f.dt, `["9.00"]`, `[null]`, `[null]`)
	f.assertFilterJSON(f.dt, `[null]`, `[false]`, `[]`)
	f.assertFilterJSON(f.dt, `[null]`, `[true]`, `[null]`)
	f.assertFilterJSON(f.dt, `[null]`, `[null]`, `[null]`)

	f.assertFilterJSON(f.dt, `["7.12", "8.00", "9.87"]`, `[false, true, false]`, `["8.00"]`)
	f.assertFilterJSON(f.dt, `["7.12", "8.00", "9.87"]`, `[true, false, true]`, `["7.12", "9.87"]`)
	f.assertFilterJSON(f.dt, `[null, "8.00", "9.87"]`, `[false, true, false]`, `["8.00"]`)
	f.assertFilterJSON(f.dt, `["7.12", "8.00", "9.87"]`, `[null, true, false]`, `[null, "8.00"]`)
	f.assertFilterJSON(f.dt, `["7.12", "8.00", "9.87"]`, `[true, null, true]`, `["7.12", null, "9.87"]`)

	val := f.getArr(f.dt, `["7.12", "8.00", "9.87"]`)
	defer val.Release()
	filter := f.getArr(arrow.FixedWidthTypes.Boolean, `[false, true, true, true, false, true]`)
	defer filter.Release()
	filter = array.NewSlice(filter, 3, 6)
	defer filter.Release()
	exp := f.getArr(f.dt, `["7.12", "9.87"]`)
	defer exp.Release()

	f.assertFilter(val, filter, exp)

	invalidFilter := f.getArr(arrow.FixedWidthTypes.Boolean, `[]`)
	defer invalidFilter.Release()

	_, err := compute.FilterArray(context.TODO(), val, invalidFilter, f.emitNulls)
	f.ErrorIs(err, arrow.ErrInvalid)
	_, err = compute.FilterArray(context.TODO(), val, invalidFilter, f.dropOpts)
	f.ErrorIs(err, arrow.ErrInvalid)
}

type FilterKernelWithString struct {
	FilterKernelTestSuite

	dt arrow.DataType
}

func (f *FilterKernelWithString) TestFilterString() {
	f.Run(f.dt.String(), func() {
		f.assertFilterJSON(f.dt, `[]`, `[]`, `[]`)
		f.assertFilterJSON(f.dt, `["YQ==", "Yg==", "Yw=="]`, `[false, true, false]`, `["Yg=="]`)
		f.assertFilterJSON(f.dt, `[null, "Yg==", "Yw=="]`, `[false, true, false]`, `["Yg=="]`)
		f.assertFilterJSON(f.dt, `["YQ==", "Yg==", "Yw=="]`, `[null, true, false]`, `[null, "Yg=="]`)
	})
}

type FilterKernelWithList struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithList) TestListInt32() {
	dt := arrow.ListOf(arrow.PrimitiveTypes.Int32)
	listJSON := `[[], [1, 2], null, [3]]`
	f.assertFilterJSON(dt, `[]`, `[]`, `[]`)
	f.assertFilterJSON(dt, listJSON, `[false, false, false, false]`, `[]`)
	f.assertFilterJSON(dt, listJSON, `[false, true, true, null]`, `[[1, 2], null, null]`)
	f.assertFilterJSON(dt, listJSON, `[false, false, true, null]`, `[null, null]`)
	f.assertFilterJSON(dt, listJSON, `[true, false, false, true]`, `[[], [3]]`)
	f.assertFilterJSON(dt, listJSON, `[true, true, true, true]`, listJSON)
	f.assertFilterJSON(dt, listJSON, `[false, true, false, true]`, `[[1, 2], [3]]`)
}

func (f *FilterKernelWithList) TestListListInt32() {
	dt := arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int32))
	listJSON := `[
		[],
		[[1], [2, null, 2], []],
		null,
		[[3, null], null]
	]`

	f.assertFilterJSON(dt, listJSON, `[false, false, false, false]`, `[]`)
	f.assertFilterJSON(dt, listJSON, `[false, true, true, null]`, `[
		[[1], [2, null, 2], []],
		null,
		null
	]`)
	f.assertFilterJSON(dt, listJSON, `[false, false, true, null]`, `[null, null]`)
	f.assertFilterJSON(dt, listJSON, `[true, false, false, true]`, `[
		[],
		[[3, null], null]
	]`)
	f.assertFilterJSON(dt, listJSON, `[true, true, true, true]`, listJSON)
	f.assertFilterJSON(dt, listJSON, `[false, true, false, true]`, `[
		[[1], [2, null, 2], []],
		[[3, null], null]
	]`)
}

func (f *FilterKernelWithList) TestLargeListInt32() {
	dt := arrow.LargeListOf(arrow.PrimitiveTypes.Int32)
	listJSON := `[[], [1, 2], null, [3]]`
	f.assertFilterJSON(dt, `[]`, `[]`, `[]`)
	f.assertFilterJSON(dt, listJSON, `[false, false, false, false]`, `[]`)
	f.assertFilterJSON(dt, listJSON, `[false, true, true, null]`, `[[1, 2], null, null]`)
}

func (f *FilterKernelWithList) TestListViewInt32() {
	for _, dt := range []arrow.DataType{
		arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32),
	} {
		f.Run(dt.String(), func() {
			listJSON := `[[], [1, 2], null, [3]]`
			f.assertFilterJSON(dt, `[]`, `[]`, `[]`)
			f.assertFilterJSON(dt, listJSON, `[false, false, false, false]`, `[]`)
			f.assertFilterJSON(dt, listJSON, `[false, true, true, null]`, `[[1, 2], null, null]`)
			f.assertFilterJSON(dt, listJSON, `[false, false, true, null]`, `[null, null]`)
			f.assertFilterJSON(dt, listJSON, `[true, false, false, true]`, `[[], [3]]`)
			f.assertFilterJSON(dt, listJSON, `[true, true, true, true]`, listJSON)
			f.assertFilterJSON(dt, listJSON, `[false, true, false, true]`, `[[1, 2], [3]]`)
		})
	}
}

func (f *FilterKernelWithList) TestFixedSizeListInt32() {
	dt := arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Int32)
	listJSON := `[null, [1, null, 3], [4, 5, 6], [7, 8, null]]`
	f.assertFilterJSON(dt, listJSON, `[false, false, false, false]`, `[]`)
	f.assertFilterJSON(dt, listJSON, `[false, true, true, null]`, `[[1, null, 3], [4, 5, 6], null]`)
	f.assertFilterJSON(dt, listJSON, `[false, false, true, null]`, `[[4, 5, 6], null]`)
	f.assertFilterJSON(dt, listJSON, `[true, true, true, true]`, listJSON)
	f.assertFilterJSON(dt, listJSON, `[false, true, false, true]`, `[[1, null, 3], [7, 8, null]]`)
}

type FilterKernelWithUnion struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithUnion) TestDenseUnion() {
	dt := arrow.DenseUnionOf([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}, []arrow.UnionTypeCode{2, 5})

	unionJSON := `[
		[2, null],
		[2, 222],
		[5, "hello"],
		[5, "eh"],
		[2, null],
		[2, 111],
		[5, null]
	]`

	f.assertFilterJSON(dt, unionJSON, `[false, false, false, false, false, false, false]`, `[]`)
	f.assertFilterJSON(dt, unionJSON, `[false, true, true, null, false, true, true]`, `[
		[2, 222],
		[5, "hello"],
		[2, null],
		[2, 111],
		[5, null]
	]`)
	f.assertFilterJSON(dt, unionJSON, `[true, false, true, false, true, false, false]`, `[
		[2, null],
		[5, "hello"],
		[2, null]
	]`)
	f.assertFilterJSON(dt, unionJSON, `[true, true, true, true, true, true, true]`, unionJSON)

	// sliced
	// (check this manually as concat of dense unions isn't supported)
	unionArr, _, _ := array.FromJSON(f.mem, dt, strings.NewReader(unionJSON))
	defer unionArr.Release()

	filterArr, _, _ := array.FromJSON(f.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(`[false, true, true, null, false, true, true]`))
	defer filterArr.Release()

	expected, _, _ := array.FromJSON(f.mem, dt, strings.NewReader(`[[5, "hello"], [2, null], [2, 111]]`))
	defer expected.Release()

	values := array.NewSlice(unionArr, 2, 6)
	defer values.Release()
	filter := array.NewSlice(filterArr, 2, 6)
	defer filter.Release()
	f.assertFilter(values, filter, expected)
}

type FilterKernelWithStruct struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithStruct) TestStruct() {
	dt := arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true})

	structJSON := `[
		null,
		{"a": 1, "b": ""},
		{"a": 2, "b": "hello"},
		{"a": 4, "b": "eh"}
	]`

	f.assertFilterJSON(dt, structJSON, `[false, false, false, false]`, `[]`)
	f.assertFilterJSON(dt, structJSON, `[false, true, true, null]`, `[
		{"a": 1, "b": ""},
		{"a": 2, "b": "hello"},
		null
	]`)
	f.assertFilterJSON(dt, structJSON, `[true, true, true, true]`, structJSON)
	f.assertFilterJSON(dt, structJSON, `[true, false, true, false]`, `[null, {"a": 2, "b": "hello"}]`)
}

type FilterKernelWithMap struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithMap) TestMapStringInt32() {
	dt := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)
	mapJSON := `[
		[],
		[{"key": "a", "value": 1}],
		null,
		[{"key": "b", "value": 2}, {"key": "c", "value": null}]
	]`

	f.assertFilterJSON(dt, mapJSON, `[false, false, false, false]`, `[]`)
	f.assertFilterJSON(dt, mapJSON, `[false, true, true, null]`, `[
		[{"key": "a", "value": 1}],
		null,
		null
	]`)
	f.assertFilterJSON(dt, mapJSON, `[true, false, false, true]`, `[
		[],
		[{"key": "b", "value": 2}, {"key": "c", "value": null}]
	]`)
	f.assertFilterJSON(dt, mapJSON, `[true, true, true, true]`, mapJSON)
}

func (f *FilterKernelWithMap) TestMapIntListString() {
	dt := arrow.MapOf(arrow.PrimitiveTypes.Int32, arrow.ListOf(arrow.BinaryTypes.String))
	mapJSON := `[
		[{"key": 1, "value": ["a"]}],
		[{"key": 2, "value": ["b", null]}, {"key": 3, "value": null}],
		[],
		[{"key": 4, "value": []}]
	]`

	f.assertFilterJSON(dt, mapJSON, `[false, true, false, true]`, `[
		[{"key": 2, "value": ["b", null]}, {"key": 3, "value": null}],
		[{"key": 4, "value": []}]
	]`)
	f.assertFilterJSON(dt, mapJSON, `[true, null, true, false]`, `[
		[{"key": 1, "value": ["a"]}],
		null,
		[]
	]`)
}

type FilterKernelWithRecordBatch struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithRecordBatch) doFilter(sc *arrow.Schema, batchJSON, selection string, opts compute.FilterOptions) (arrow.RecordBatch, error) {
	rec, _, err := array.RecordFromJSON(f.mem, sc, strings.NewReader(batchJSON))
	if err != nil {
		return nil, err
	}
	defer rec.Release()

	batch := compute.NewDatum(rec)
	defer batch.Release()

	filter, _, _ := array.FromJSON(f.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(selection))
	defer filter.Release()
	filterDatum := compute.NewDatum(filter)
	defer filterDatum.Release()

	outDatum, err := compute.Filter(context.TODO(), batch, filterDatum, opts)
	if err != nil {
		return nil, err
	}

	return outDatum.(*compute.RecordDatum).Value, nil
}

func (f *FilterKernelWithRecordBatch) assertFilter(sc *arrow.Schema, batchJSON, selection string, opts compute.FilterOptions, expectedBatch string) {
	actual, err := f.doFilter(sc, batchJSON, selection, opts)
	f.Require().NoError(err)
	defer actual.Release()

	expected, _, err := array.RecordFromJSON(f.mem, sc, strings.NewReader(expectedBatch))
	f.Require().NoError(err)
	defer expected.Release()

	f.Truef(array.RecordEqual(expected, actual), "expected: %s\ngot: %s", expected, actual)
}

func (f *FilterKernelWithRecordBatch) TestFilterRecord() {
	fields := []arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}
	sc := arrow.NewSchema(fields, nil)

	batchJSON := `[
		{"a": null, "b": "yo"},
		{"a": 1, "b": ""},
		{"a": 2, "b": "hello"},
		{"a": 4, "b": "eh"}
	]`

	for _, opts := range []compute.FilterOptions{f.emitNulls, f.dropOpts} {
		f.assertFilter(sc, batchJSON, `[false, false, false, false]`, opts, `[]`)
		f.assertFilter(sc, batchJSON, `[true, true, true, true]`, opts, batchJSON)
		f.assertFilter(sc, batchJSON, `[true, false, true, false]`, opts, `[
			{"a": null, "b": "yo"},
			{"a": 2, "b": "hello"}
		]`)
	}

	f.assertFilter(sc, batchJSON, `[false, true, true, null]`, f.dropOpts, `[
		{"a": 1, "b": ""},
		{"a": 2, "b": "hello"}
	]`)

	f.assertFilter(sc, batchJSON, `[false, true, true, null]`, f.emitNulls, `[
		{"a": 1, "b": ""},
		{"a": 2, "b": "hello"},
		{"a": null, "b": null}
	]`)
}

type FilterKernelWithChunked struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithChunked) filterWithArray(dt arrow.DataType, values []string, filterStr string) (*arrow.Chunked, error) {
	chk, err := array.ChunkedFromJSON(f.mem, dt, values)
	f.Require().NoError(err)
	defer chk.Release()

	input := compute.NewDatum(chk)
	defer input.Release()

	filter, _, _ := array.FromJSON(f.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(filterStr))
	defer filter.Release()

	filterDatum := compute.NewDatum(filter)
	defer filterDatum.Release()

	out, err := compute.Filter(context.TODO(), input, filterDatum, *compute.DefaultFilterOptions())
	if err != nil {
		return nil, err
	}
	return out.(*compute.ChunkedDatum).Value, nil
}

func (f *FilterKernelWithChunked) filterWithChunked(dt arrow.DataType, values, filter []string) (*arrow.Chunked, error) {
	chk, err := array.ChunkedFromJSON(f.mem, dt, values)
	f.Require().NoError(err)
	defer chk.Release()

	input := compute.NewDatum(chk)
	defer input.Release()

	filtChk, err := array.ChunkedFromJSON(f.mem, arrow.FixedWidthTypes.Boolean, filter)
	f.Require().NoError(err)
	defer filtChk.Release()

	filtDatum := compute.NewDatum(filtChk)
	defer filtDatum.Release()

	out, err := compute.Filter(context.TODO(), input, filtDatum, *compute.DefaultFilterOptions())
	if err != nil {
		return nil, err
	}
	return out.(*compute.ChunkedDatum).Value, nil
}

func (f *FilterKernelWithChunked) assertFilter(dt arrow.DataType, values []string, filter string, expected []string) {
	actual, err := f.filterWithArray(dt, values, filter)
	f.Require().NoError(err)
	defer actual.Release()

	expectedResult, _ := array.ChunkedFromJSON(f.mem, dt, expected)
	defer expectedResult.Release()
	if !f.True(array.ChunkedEqual(expectedResult, actual)) {
		var s strings.Builder
		s.WriteString("expected: \n")
		for _, c := range expectedResult.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		s.WriteString("actual: \n")
		for _, c := range actual.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		f.T().Log(s.String())
	}
}

func (f *FilterKernelWithChunked) assertChunkedFilter(dt arrow.DataType, values, filter, expected []string) {
	actual, err := f.filterWithChunked(dt, values, filter)
	f.Require().NoError(err)
	defer actual.Release()

	expectedResult, _ := array.ChunkedFromJSON(f.mem, dt, expected)
	defer expectedResult.Release()
	if !f.True(array.ChunkedEqual(expectedResult, actual)) {
		var s strings.Builder
		s.WriteString("expected: \n")
		for _, c := range expectedResult.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		s.WriteString("actual: \n")
		for _, c := range actual.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		f.T().Log(s.String())
	}
}

func (f *FilterKernelWithChunked) TestFilterChunked() {
	f.assertFilter(arrow.PrimitiveTypes.Int8, []string{`[]`}, `[]`, []string{})
	f.assertChunkedFilter(arrow.PrimitiveTypes.Int8, []string{`[]`}, []string{`[]`}, []string{})

	f.assertFilter(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, `[false, true, false]`, []string{`[8]`})
	f.assertChunkedFilter(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, []string{`[false]`, `[true, false]`}, []string{`[8]`})
	f.assertChunkedFilter(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, []string{`[false, true]`, `[false]`}, []string{`[8]`})

	f.assertChunkedFilter(arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
		[]string{`[[1, 2], null]`, `[[], [3]]`}, []string{`[true]`, `[true, false, true]`}, []string{`[[1, 2], null]`, `[[3]]`})

	_, err := f.filterWithArray(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, `[false, true, false, true, true]`)
	f.ErrorIs(err, arrow.ErrInvalid)
	_, err = f.filterWithChunked(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, []string{`[ false, true, false]`, `[true, true]`})
	f.ErrorIs(err, arrow.ErrInvalid)
}

type FilterKernelWithTable struct {
	FilterKernelTestSuite
}

func (f *FilterKernelWithTable) filterWithArray(sc *arrow.Schema, values []string, filter string, opts compute.FilterOptions) (arrow.Table, error) {
	tbl, err := array.TableFromJSON(f.mem, sc, values)
	if err != nil {
		return nil, err
	}
	defer tbl.Release()

	filterArr, _, _ := array.FromJSON(f.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(filter))
	defer filterArr.Release()

	out, err := compute.Filter(compute.WithAllocator(context.TODO(), f.mem), &compute.TableDatum{Value: tbl}, &compute.ArrayDatum{Value: filterArr.Data()}, opts)
	if err != nil {
		return nil, err
	}
	return out.(*compute.TableDatum).Value, nil
}

func (f *FilterKernelWithTable) filterWithChunked(sc *arrow.Schema, values, filter []string, opts compute.FilterOptions) (arrow.Table, error) {
	tbl, err := array.TableFromJSON(f.mem, sc, values)
	if err != nil {
		return nil, err
	}
	defer tbl.Release()

	filtChk, err := array.ChunkedFromJSON(f.mem, arrow.FixedWidthTypes.Boolean, filter)
	f.Require().NoError(err)
	defer filtChk.Release()

	out, err := compute.Filter(compute.WithAllocator(context.TODO(), f.mem), &compute.TableDatum{Value: tbl}, &compute.ChunkedDatum{Value: filtChk}, opts)
	if err != nil {
		return nil, err
	}
	return out.(*compute.TableDatum).Value, nil
}

func (f *FilterKernelWithTable) assertChunkedFilter(sc *arrow.Schema, tableJSON, filter []string, opts compute.FilterOptions, expTable []string) {
	actual, err := f.filterWithChunked(sc, tableJSON, filter, opts)
	f.Require().NoError(err)
	defer actual.Release()

	expected, err := array.TableFromJSON(f.mem, sc, expTable)
	f.Require().NoError(err)
	defer expected.Release()

	f.Truef(array.TableEqual(expected, actual), "expected: %s\ngot: %s", expected, actual)
}

func (f *FilterKernelWithTable) assertFilter(sc *arrow.Schema, tableJSON []string, filter string, opts compute.FilterOptions, expectedTable []string) {
	actual, err := f.filterWithArray(sc, tableJSON, filter, opts)
	f.Require().NoError(err)
	defer actual.Release()

	expected, err := array.TableFromJSON(f.mem, sc, expectedTable)
	f.Require().NoError(err)
	defer expected.Release()

	f.Truef(array.TableEqual(expected, actual), "expected: %s\ngot: %s", expected, actual)
}

func (f *FilterKernelWithTable) TestFilterTable() {
	fields := []arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}
	sc := arrow.NewSchema(fields, nil)
	tableJSON := []string{`[
		{"a": null, "b": "yo"},
		{"a": 1, "b": ""}
	]`, `[
		{"a": 2, "b": "hello"},
		{"a": 4, "b": "eh"}
	]`}

	for _, opt := range []compute.FilterOptions{f.emitNulls, f.dropOpts} {
		f.assertFilter(sc, tableJSON, `[false, false, false, false]`, opt, []string{})
		f.assertChunkedFilter(sc, tableJSON, []string{`[false]`, `[false, false, false]`}, opt, []string{})
		f.assertFilter(sc, tableJSON, `[true, true, true, true]`, opt, tableJSON)
		f.assertChunkedFilter(sc, tableJSON, []string{`[true]`, `[true, true, true]`}, opt, tableJSON)
	}

	expectedEmitNull := []string{`[{"a": 1, "b": ""}]`, `[{"a": 2, "b": "hello"},{"a": null, "b": null}]`}
	f.assertFilter(sc, tableJSON, `[false, true, true, null]`, f.emitNulls, expectedEmitNull)
	f.assertChunkedFilter(sc, tableJSON, []string{`[false, true, true]`, `[null]`}, f.emitNulls, expectedEmitNull)

	expectedDrop := []string{`[{"a": 1, "b": ""}]`, `[{"a": 2, "b": "hello"}]`}
	f.assertFilter(sc, tableJSON, `[false, true, true, null]`, f.dropOpts, expectedDrop)
	f.assertChunkedFilter(sc, tableJSON, []string{`[false, true, true]`, `[null]`}, f.dropOpts, expectedDrop)
}

type TakeKernelTestTyped struct {
	TakeKernelTestSuite

	dt arrow.DataType
}

func (tk *TakeKernelTestTyped) assertTake(values, indices, expected string) {
	tk.checkTake(tk.dt, values, indices, expected)
}

type TakeKernelTestNumeric struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestNumeric) TestTakeNumeric() {
	tk.Run(tk.dt.String(), func() {
		tk.assertTake(`[7, 8, 9]`, `[]`, `[]`)
		tk.assertTake(`[7, 8, 9]`, `[0, 1, 0]`, `[7, 8, 7]`)
		tk.assertTake(`[null, 8, 9]`, `[0, 1, 0]`, `[null, 8, null]`)
		tk.assertTake(`[7, 8, 9]`, `[null, 1, 0]`, `[null, 8, 7]`)
		tk.assertTake(`[null, 8, 9]`, `[]`, `[]`)
		tk.assertTake(`[7, 8, 9]`, `[0, 0, 0, 0, 0, 0, 2]`, `[7, 7, 7, 7, 7, 7, 9]`)

		_, err := tk.takeJSON(tk.dt, `[7, 8, 9]`, arrow.PrimitiveTypes.Int8, `[0, 9, 0]`)
		tk.ErrorIs(err, arrow.ErrIndex)
		_, err = tk.takeJSON(tk.dt, `[7, 8, 9]`, arrow.PrimitiveTypes.Int8, `[0, -1, 0]`)
		tk.ErrorIs(err, arrow.ErrIndex)
	})
}

type TakeKernelTestExtension struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestExtension) TestTakeExtension() {
	tk.dt = types.NewSmallintType()
	arrow.RegisterExtensionType(tk.dt.(arrow.ExtensionType))
	defer arrow.UnregisterExtensionType("smallint")

	tk.assertTake(`[7, 8, 9]`, `[]`, `[]`)
	tk.assertTake(`[7, 8, 9]`, `[0, 1, 0]`, `[7, 8, 7]`)
	tk.assertTake(`[null, 8, 9]`, `[0, 1, 0]`, `[null, 8, null]`)
	tk.assertTake(`[7, 8, 9]`, `[null, 1, 0]`, `[null, 8, 7]`)
	tk.assertTake(`[null, 8, 9]`, `[]`, `[]`)
	tk.assertTake(`[7, 8, 9]`, `[0, 0, 0, 0, 0, 0, 2]`, `[7, 7, 7, 7, 7, 7, 9]`)

	_, err := tk.takeJSON(tk.dt, `[7, 8, 9]`, arrow.PrimitiveTypes.Int8, `[0, 9, 0]`)
	tk.ErrorIs(err, arrow.ErrIndex)
	_, err = tk.takeJSON(tk.dt, `[7, 8, 9]`, arrow.PrimitiveTypes.Int8, `[0, -1, 0]`)
	tk.ErrorIs(err, arrow.ErrIndex)
}

type TakeKernelTestFSB struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestFSB) SetupSuite() {
	tk.dt = &arrow.FixedSizeBinaryType{ByteWidth: 3}
}

func (tk *TakeKernelTestFSB) TestFixedSizeBinary() {
	// YWFh == base64("aaa")
	// YmJi == base64("bbb")
	// Y2Nj == base64("ccc")
	tk.assertTake(`["YWFh", "YmJi", "Y2Nj"]`, `[0, 1, 0]`, `["YWFh", "YmJi", "YWFh"]`)
	tk.assertTake(`[null, "YmJi", "Y2Nj"]`, `[0, 1, 0]`, `[null, "YmJi", null]`)
	tk.assertTake(`["YWFh", "YmJi", "Y2Nj"]`, `[null, 1, 0]`, `[null, "YmJi", "YWFh"]`)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `["YWFh", "YmJi", "Y2Nj"]`, `[0, 1, 0]`)

	_, err := tk.takeJSON(tk.dt, `["YWFh", "YmJi", "Y2Nj"]`, arrow.PrimitiveTypes.Int8, `[0, 9, 0]`)
	tk.ErrorIs(err, arrow.ErrIndex)
	_, err = tk.takeJSON(tk.dt, `["YWFh", "YmJi", "Y2Nj"]`, arrow.PrimitiveTypes.Int64, `[2, 5]`)
	tk.ErrorIs(err, arrow.ErrIndex)
}

type TakeKernelTestDecimal struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestDecimal) TestTakeDecimal() {
	tk.Run(tk.dt.String(), func() {
		tk.assertTake(`["-12.30", "0.00", "45.67"]`, `[2, 0, 2]`, `["45.67", "-12.30", "45.67"]`)
		tk.assertTake(`[null, "0.00", "45.67"]`, `[0, 1, 0]`, `[null, "0.00", null]`)
		tk.assertTake(`["-12.30", "0.00", "45.67"]`, `[null, 1, 0]`, `[null, "0.00", "-12.30"]`)

		tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `["-12.30", "0.00", "45.67"]`, `[0, 1, 0]`)

		_, err := tk.takeJSON(tk.dt, `["-12.30", "0.00", "45.67"]`, arrow.PrimitiveTypes.Int8, `[0, 9, 0]`)
		tk.ErrorIs(err, arrow.ErrIndex)
	})
}

func assertChunkedTakeJSON(t *testing.T, mem memory.Allocator, dt arrow.DataType, valChunks, idxChunks, expChunks []string) {
	t.Helper()

	buildChunks := func(typ arrow.DataType, jsonChunks []string) []arrow.Array {
		arrs := make([]arrow.Array, len(jsonChunks))
		for i, raw := range jsonChunks {
			arr, _, err := array.FromJSON(mem, typ, strings.NewReader(raw))
			require.NoError(t, err)
			arrs[i] = arr
		}
		return arrs
	}

	valArrs := buildChunks(dt, valChunks)
	defer func() {
		for _, a := range valArrs {
			a.Release()
		}
	}()
	vals := arrow.NewChunked(dt, valArrs)
	defer vals.Release()
	valsDatum := compute.NewDatum(vals)
	defer valsDatum.Release()

	idxArrs := buildChunks(arrow.PrimitiveTypes.Int32, idxChunks)
	defer func() {
		for _, a := range idxArrs {
			a.Release()
		}
	}()
	var idxDatum compute.Datum
	if len(idxArrs) == 1 {
		idxDatum = compute.NewDatum(idxArrs[0])
	} else {
		idxs := arrow.NewChunked(arrow.PrimitiveTypes.Int32, idxArrs)
		defer idxs.Release()
		idxDatum = compute.NewDatum(idxs)
	}
	defer idxDatum.Release()

	out, err := compute.Take(context.Background(), *compute.DefaultTakeOptions(), valsDatum, idxDatum)
	require.NoError(t, err)
	defer out.Release()

	got := out.(*compute.ChunkedDatum).Value
	require.Len(t, got.Chunks(), len(expChunks))

	expArrs := buildChunks(dt, expChunks)
	defer func() {
		for _, a := range expArrs {
			a.Release()
		}
	}()
	for i, exp := range expArrs {
		require.NoError(t, array.ValidateFull(got.Chunk(i)))
		assert.Truef(t, array.Equal(exp, got.Chunk(i)), "chunk %d: expected %s, got %s", i, exp, got.Chunk(i))
	}
}

func TestChunkedTake(t *testing.T) {
	cases := []struct {
		name      string
		dt        arrow.DataType
		valChunks []string
		idxChunks []string
		expChunks []string
	}{
		{
			name:      "decimal32/unchunked_indices",
			dt:        &arrow.Decimal32Type{Precision: 7, Scale: 2},
			valChunks: []string{`["-12.30", "0.00"]`, `["45.67", null]`},
			idxChunks: []string{`[2, null, 0, 3, 2]`},
			expChunks: []string{`["45.67", null, "-12.30", null, "45.67"]`},
		},
		{
			name:      "decimal64/unchunked_indices",
			dt:        &arrow.Decimal64Type{Precision: 15, Scale: 2},
			valChunks: []string{`["-12.30", "0.00"]`, `["45.67", null]`},
			idxChunks: []string{`[2, null, 0, 3, 2]`},
			expChunks: []string{`["45.67", null, "-12.30", null, "45.67"]`},
		},
		{
			name:      "decimal32/mixed_null_index_chunks",
			dt:        &arrow.Decimal32Type{Precision: 7, Scale: 2},
			valChunks: []string{`["-12.30", "0.00"]`, `["45.67"]`},
			idxChunks: []string{`[0]`, `[null, 2]`},
			expChunks: []string{`["-12.30"]`, `[null, "45.67"]`},
		},
		{
			name:      "decimal64/mixed_null_index_chunks",
			dt:        &arrow.Decimal64Type{Precision: 15, Scale: 2},
			valChunks: []string{`["-12.30", "0.00"]`, `["45.67"]`},
			idxChunks: []string{`[0]`, `[null, 2]`},
			expChunks: []string{`["-12.30"]`, `[null, "45.67"]`},
		},
		{
			name:      "int64/mixed_null_index_chunks",
			dt:        arrow.PrimitiveTypes.Int64,
			valChunks: []string{`[1, 2]`, `[3]`},
			idxChunks: []string{`[0]`, `[null, 2]`},
			expChunks: []string{`[1]`, `[null, 3]`},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			assertChunkedTakeJSON(t, mem, tc.dt, tc.valChunks, tc.idxChunks, tc.expChunks)
		})
	}
}

type TakeKernelTestString struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestString) TestTakeString() {
	tk.Run(tk.dt.String(), func() {
		// base64 encoded so the binary non-utf8 arrays work
		// YQ== -> "a"
		// Yg== -> "b"
		// Yw== -> "c"
		tk.assertTake(`["YQ==", "Yg==", "Yw=="]`, `[0, 1, 0]`, `["YQ==", "Yg==", "YQ=="]`)
		tk.assertTake(`[null, "Yg==", "Yw=="]`, `[0, 1, 0]`, `[null, "Yg==", null]`)
		tk.assertTake(`["YQ==", "Yg==", "Yw=="]`, `[null, 1, 0]`, `[null, "Yg==", "YQ=="]`)

		tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `["YQ==", "Yg==", "Yw=="]`, `[0, 1, 0]`)

		_, err := tk.takeJSON(tk.dt, `["YQ==", "Yg==", "Yw=="]`, arrow.PrimitiveTypes.Int8, `[0, 9, 0]`)
		tk.ErrorIs(err, arrow.ErrIndex)
		_, err = tk.takeJSON(tk.dt, `["YQ==", "Yg==", "Yw=="]`, arrow.PrimitiveTypes.Int64, `[2, 5]`)
		tk.ErrorIs(err, arrow.ErrIndex)
	})
}

type TakeKernelLists struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelLists) TestListInt32() {
	tk.dt = arrow.ListOf(arrow.PrimitiveTypes.Int32)

	listJSON := `[[], [1, 2], null, [3]]`
	tk.checkTake(tk.dt, listJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, listJSON, `[3, 2, 1]`, `[[3], null, [1,2]]`)
	tk.checkTake(tk.dt, listJSON, `[null, 3, 0]`, `[null, [3], []]`)
	tk.checkTake(tk.dt, listJSON, `[null, null]`, `[null, null]`)
	tk.checkTake(tk.dt, listJSON, `[3, 0, 0, 3]`, `[[3], [], [], [3]]`)
	tk.checkTake(tk.dt, listJSON, `[0, 1, 2, 3]`, listJSON)
	tk.checkTake(tk.dt, listJSON, `[0, 0, 0, 0, 0, 0, 1]`, `[[], [], [], [], [], [], [1, 2]]`)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `[[], [1, 2], [3]]`, `[0, 1, 0]`)
}

func (tk *TakeKernelLists) TestListListInt32() {
	tk.dt = arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int32))

	listJSON := `[
		[],
		[[1], [2, null, 2], []],
		null,
		[[3, null], null]
	]`
	tk.checkTake(tk.dt, listJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, listJSON, `[3, 2, 1]`, `[
		[[3, null], null],
		null,
		[[1], [2, null, 2], []]
	]`)
	tk.checkTake(tk.dt, listJSON, `[null, 3, 0]`, `[
		null,
		[[3, null], null],
		[]
	]`)
	tk.checkTake(tk.dt, listJSON, `[null, null]`, `[null, null]`)
	tk.checkTake(tk.dt, listJSON, `[3, 0, 0, 3]`, `[[[3, null], null], [], [], [[3, null], null]]`)
	tk.checkTake(tk.dt, listJSON, `[0, 1, 2, 3]`, listJSON)
	tk.checkTake(tk.dt, listJSON, `[0, 0, 0, 0, 0, 0, 1]`,
		`[[], [], [], [], [], [], [[1], [2, null, 2], []]]`)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `[[[1], [2, null, 2], []], [[3, null]]]`, `[0, 1, 0]`)
}

func (tk *TakeKernelLists) TestLargeListInt32() {
	tk.dt = arrow.LargeListOf(arrow.PrimitiveTypes.Int32)
	listJSON := `[[], [1, 2], null, [3]]`
	tk.checkTake(tk.dt, listJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, listJSON, `[null, 1, 2, 0]`, `[null, [1, 2], null, []]`)
}

func (tk *TakeKernelLists) TestListViewInt32() {
	for _, dt := range []arrow.DataType{
		arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32),
	} {
		tk.Run(dt.String(), func() {
			listJSON := `[[], [1, 2], null, [3]]`
			tk.checkTake(dt, `[]`, `[]`, `[]`)
			tk.checkTake(dt, `[]`, `[null, null]`, `[null, null]`)
			tk.checkTake(dt, listJSON, `[]`, `[]`)
			tk.checkTake(dt, listJSON, `[3, 2, 1]`, `[[3], null, [1, 2]]`)
			tk.checkTake(dt, listJSON, `[null, 3, 0]`, `[null, [3], []]`)
			tk.checkTake(dt, listJSON, `[null, null]`, `[null, null]`)
			tk.checkTake(dt, listJSON, `[3, 0, 0, 3]`, `[[3], [], [], [3]]`)
			tk.checkTake(dt, listJSON, `[0, 1, 2, 3]`, listJSON)

			tk.assertNoValidityBitmapUnknownNullCountJSON(dt, `[[], [1, 2], [3]]`, `[0, 1, 0]`)

			_, err := tk.takeJSON(dt, listJSON, arrow.PrimitiveTypes.Int8, `[0, 4]`)
			tk.ErrorIs(err, arrow.ErrIndex)
			_, err = tk.takeJSON(dt, listJSON, arrow.PrimitiveTypes.Int8, `[0, -1]`)
			tk.ErrorIs(err, arrow.ErrIndex)
		})
	}
}

func (tk *TakeKernelLists) TestFixedSizeListInt32() {
	tk.dt = arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Int32)
	listJSON := `[null, [1, null, 3], [4, 5, 6], [7, 8, null]]`
	tk.checkTake(tk.dt, listJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, listJSON, `[3, 2, 1]`, `[[7, 8, null], [4, 5, 6], [1, null, 3]]`)
	tk.checkTake(tk.dt, listJSON, `[null, 2, 0]`, `[null, [4, 5, 6], null]`)
	tk.checkTake(tk.dt, listJSON, `[null, null]`, `[null, null]`)
	tk.checkTake(tk.dt, listJSON, `[3, 0, 0, 3]`, `[[7, 8, null], null, null, [7, 8, null]]`)
	tk.checkTake(tk.dt, listJSON, `[0, 1, 2, 3]`, listJSON)
	tk.checkTake(tk.dt, listJSON, `[2, 2, 2, 2, 2, 2, 1]`,
		`[[4, 5, 6], [4, 5, 6], [4, 5, 6], [4, 5, 6], [4, 5, 6], [4, 5, 6], [1, null, 3]]`)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `[[1, null, 3], [4, 5, 6], [7, 8, null]]`, `[0, 1, 0]`)
}

type TakeKernelMap struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelMap) TestMapStringInt32() {
	tk.dt = arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)

	mapJSON := `[
		{},
		{"a": 1},
		{"a": 2, "b": 3, "c": 4},
		{"w": 5, "x": 6, "y": 7, "z": null}
	]`
	tk.checkTake(tk.dt, mapJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, mapJSON, `[3, 1, 3, 1, 3]`, `[
		{"w": 5, "x": 6, "y": 7, "z": null}
		{"a": 1},
		{"w": 5, "x": 6, "y": 7, "z": null}
		{"a": 1},
		{"w": 5, "x": 6, "y": 7, "z": null}
	]`)
	tk.checkTake(tk.dt, mapJSON, `[4, 2, 1, 6]`, `[
		{"a": 2, "b": 3, "c": 4},
		{"a": 1},
		{"a": 2, "b": 3, "c": 4},
		{"w": 5, "x": 6, "y": 7, "z": null}
	]`)
	tk.checkTake(tk.dt, mapJSON, `[0, 1, 2, 3]`, mapJSON)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `[{"a": 1, "b": 2}, {"a": 2, "b": 3}]`, `[0, 1, 0]`)
}

func (tk *TakeKernelMap) TestMapStringLargeString() {
	tk.dt = arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString)

	mapJSON := `[
		{},
		{"a": "b"},
		{"a": "c", "d": "e", "f": "g"},
		{"w": "x", "y": "z", "m": "n", "o": null}
	]`

	tk.checkTake(tk.dt, mapJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, mapJSON, `[3, 1, 3, 1, 3]`, `[
		{"w": "x", "y": "z", "m": "n", "o": null},
		{"a": "b"},
		{"w": "x", "y": "z", "m": "n", "o": null},
		{"a": "b"},
		{"w": "x", "y": "z", "m": "n", "o": null},
	]`)
	tk.checkTake(tk.dt, mapJSON, `[4, 2, 1, 6]`, `[
		{"a": "e", "c": "f"},
		{"w": "x", "y": "z", "m": "n", "o": null},
		{"a": "b"},
		{"w": "x", "y": "z", "m": "n", "o": null}
	]`)
	tk.checkTake(tk.dt, mapJSON, `[0, 1, 2, 3]`, mapJSON)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `[{"a": "b", "c": "d"}, {"a": "e", "c": "f"}]`, `[0, 1, 0]`)
}

func (tk *TakeKernelMap) TestMapIntListString() {
	tk.dt = arrow.MapOf(arrow.PrimitiveTypes.Int32, arrow.ListOf(arrow.BinaryTypes.String))

	mapJSON := `[
		{},
		{1: ["a"]},
		{1: ["b", "c"], 2: ["d"], 3: ["e", "f", "g"]},
		{1: ["h"], 2: ["i", "j"], 3: [null], 4: ["k", "l", "m", "n"]}
	]`

	tk.checkTake(tk.dt, mapJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, mapJSON, `[3, 1, 3, 1, 3]`, `[
		{1: ["h"], 2: ["i", "j"], 3: [null], 4: ["k", "l", "m", "n"]},
		{1: ["a", "b"], 2: ["c", "d"]},
		{1: ["h"], 2: ["i", "j"], 3: [null], 4: ["k", "l", "m", "n"]},
		{1: ["a", "b"], 2: ["c", "d"]},
		{1: ["h"], 2: ["i", "j"], 3: [null], 4: ["k", "l", "m", "n"]},
	]`)
	tk.checkTake(tk.dt, mapJSON, `[4, 2, 1, 6]`, `[
		{1: ["h"], 2: ["i", "j"], 3: [null], 4: ["k", "l", "m", "n"]},
		{1: ["a", "b"], 2: ["c", "d"]},
		{1: ["h"], 2: ["i", "j"], 3: [null], 4: ["k", "l", "m", "n"]},
		{1: ["h"], 2: ["i", "j"], 3: [null], 4: ["k", "l", "m", "n"]}
	]`)
	tk.checkTake(tk.dt, mapJSON, `[0, 1, 2, 3]`, mapJSON)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `[{1: ["a", "b"], 2: ["c", "d"]}, {1: [3, 4], 2: ["e", "f"]}]`, `[0, 1, 0]`)
}

type TakeKernelDenseUnion struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelDenseUnion) TestTakeUnion() {
	tk.dt = arrow.DenseUnionOf([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}, []arrow.UnionTypeCode{2, 5})

	unionJSON := `[
		[2, null],
		[2, 222],
		[5, "hello"],
		[5, "eh"],
		[2, null],
		[2, 111],
		[5, null]
	]`
	tk.checkTake(tk.dt, unionJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, unionJSON, `[3, 1, 3, 1, 3]`, `[
		[5, "eh"],
		[2, 222],
		[5, "eh"],
		[2, 222],
		[5, "eh"]
	]`)
	tk.checkTake(tk.dt, unionJSON, `[4, 2, 1, 6]`, `[
		[2, null],
		[5, "hello"],
		[2, 222],
		[5, null]
	]`)
	tk.checkTake(tk.dt, unionJSON, `[0, 1, 2, 3, 4, 5, 6]`, unionJSON)
	tk.checkTake(tk.dt, unionJSON, `[0, 2, 2, 2, 2, 2, 2]`, `[
		[2, null],
		[5, "hello"],
		[5, "hello"],
		[5, "hello"],
		[5, "hello"],
		[5, "hello"],
		[5, "hello"]
	]`)
}

type TakeKernelStruct struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelStruct) TestStruct() {
	tk.dt = arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true})

	structJSON := `[
		null,
		{"a": 1, "b": ""},
		{"a": 2, "b": "hello"},
		{"a": 4, "b": "eh"}
	]`

	tk.checkTake(tk.dt, structJSON, `[]`, `[]`)
	tk.checkTake(tk.dt, structJSON, `[3, 1, 3, 1, 3]`, `[
		{"a": 4, "b": "eh"},
		{"a": 1, "b": ""},
		{"a": 4, "b": "eh"},
		{"a": 1, "b": ""},
		{"a": 4, "b": "eh"}
	]`)
	tk.checkTake(tk.dt, structJSON, `[3, 1, 0]`, `[
		{"a": 4, "b": "eh"},
		{"a": 1, "b": ""},
		null
	]`)
	tk.checkTake(tk.dt, structJSON, `[0, 1, 2, 3]`, structJSON)
	tk.checkTake(tk.dt, structJSON, `[0, 2, 2, 2, 2, 2, 2]`, `[
		null,
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"}
	]`)

	tk.assertNoValidityBitmapUnknownNullCountJSON(tk.dt, `[{"a": 1}, {"a": 2, "b": "hello"}]`, `[0, 1, 0]`)
}

func (tk *TakeKernelStruct) TestNestedStruct() {
	// Define nested struct type: struct<a: int32, b: struct<x: int32, y: string>>
	innerStruct := arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "y", Type: arrow.BinaryTypes.String, Nullable: true},
	)
	outerStruct := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "b", Type: innerStruct, Nullable: true},
	)

	nestedJSON := `[
		{"a": 1, "b": {"x": 10, "y": "hello"}},
		{"a": 2, "b": {"x": 20, "y": "world"}},
		null,
		{"a": 4, "b": null}
	]`

	// Test basic reordering
	tk.checkTake(outerStruct, nestedJSON, `[1, 0, 3]`, `[
		{"a": 2, "b": {"x": 20, "y": "world"}},
		{"a": 1, "b": {"x": 10, "y": "hello"}},
		{"a": 4, "b": null}
	]`)

	// Test with nulls at different levels
	tk.checkTake(outerStruct, nestedJSON, `[2, 3, 0]`, `[
		null,
		{"a": 4, "b": null},
		{"a": 1, "b": {"x": 10, "y": "hello"}}
	]`)

	// Test with duplicates
	tk.checkTake(outerStruct, nestedJSON, `[0, 0, 1, 1]`, `[
		{"a": 1, "b": {"x": 10, "y": "hello"}},
		{"a": 1, "b": {"x": 10, "y": "hello"}},
		{"a": 2, "b": {"x": 20, "y": "world"}},
		{"a": 2, "b": {"x": 20, "y": "world"}}
	]`)
}

func (tk *TakeKernelStruct) TestDeeplyNestedStruct() {
	// struct<a: int32, b: struct<x: int32, y: struct<z: string>>>
	innermostStruct := arrow.StructOf(
		arrow.Field{Name: "z", Type: arrow.BinaryTypes.String, Nullable: true},
	)
	middleStruct := arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "y", Type: innermostStruct, Nullable: true},
	)
	outerStruct := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "b", Type: middleStruct, Nullable: true},
	)

	deeplyNestedJSON := `[
		{"a": 1, "b": {"x": 10, "y": {"z": "deep"}}},
		{"a": 2, "b": {"x": 20, "y": {"z": "deeper"}}}
	]`

	tk.checkTake(outerStruct, deeplyNestedJSON, `[1, 0, 1]`, `[
		{"a": 2, "b": {"x": 20, "y": {"z": "deeper"}}},
		{"a": 1, "b": {"x": 10, "y": {"z": "deep"}}},
		{"a": 2, "b": {"x": 20, "y": {"z": "deeper"}}}
	]`)
}

type TakeKernelTestChunked struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestChunked) assertTake(dt arrow.DataType, values []string, indices string, expected []string) {
	actual, err := tk.takeWithArray(dt, values, indices)
	tk.Require().NoError(err)
	defer actual.Release()

	exp, err := array.ChunkedFromJSON(tk.mem, dt, expected)
	tk.Require().NoError(err)
	defer exp.Release()

	if !tk.True(array.ChunkedEqual(exp, actual)) {
		var s strings.Builder
		s.WriteString("expected: \n")
		for _, c := range exp.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		s.WriteString("actual: \n")
		for _, c := range actual.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		tk.T().Log(s.String())
	}
}

func (tk *TakeKernelTestChunked) assertChunkedTake(dt arrow.DataType, values, indices, expected []string) {
	actual, err := tk.takeWithChunked(dt, values, indices)
	tk.Require().NoError(err)
	defer actual.Release()

	exp, err := array.ChunkedFromJSON(tk.mem, dt, expected)
	tk.Require().NoError(err)
	defer exp.Release()

	if !tk.True(array.ChunkedEqual(exp, actual)) {
		var s strings.Builder
		s.WriteString("expected: \n")
		for _, c := range exp.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		s.WriteString("actual: \n")
		for _, c := range actual.Chunks() {
			fmt.Fprintf(&s, "%s\n", c)
		}
		tk.T().Log(s.String())
	}
}

func (tk *TakeKernelTestChunked) takeWithArray(dt arrow.DataType, values []string, indices string) (*arrow.Chunked, error) {
	chunked, err := array.ChunkedFromJSON(tk.mem, dt, values)
	tk.Require().NoError(err)
	defer chunked.Release()

	indicesArr, _, err := array.FromJSON(tk.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(indices))
	tk.Require().NoError(err)
	defer indicesArr.Release()

	result, err := compute.Take(context.TODO(), *compute.DefaultTakeOptions(), &compute.ChunkedDatum{Value: chunked}, &compute.ArrayDatum{Value: indicesArr.Data()})
	if err != nil {
		return nil, err
	}
	return result.(*compute.ChunkedDatum).Value, nil

}

func (tk *TakeKernelTestChunked) takeWithChunked(dt arrow.DataType, values, indices []string) (*arrow.Chunked, error) {
	chunked, err := array.ChunkedFromJSON(tk.mem, dt, values)
	tk.Require().NoError(err)
	defer chunked.Release()

	chunkedIndices, err := array.ChunkedFromJSON(tk.mem, arrow.PrimitiveTypes.Int8, indices)
	tk.Require().NoError(err)
	defer chunkedIndices.Release()

	result, err := compute.Take(context.TODO(), *compute.DefaultTakeOptions(), &compute.ChunkedDatum{Value: chunked}, &compute.ChunkedDatum{Value: chunkedIndices})
	if err != nil {
		return nil, err
	}
	return result.(*compute.ChunkedDatum).Value, nil
}

func (tk *TakeKernelTestChunked) TestChunkedArray() {
	tk.assertTake(arrow.PrimitiveTypes.Int8, []string{`[]`}, `[]`, []string{`[]`})
	tk.assertChunkedTake(arrow.PrimitiveTypes.Int8, []string{}, []string{}, []string{})
	tk.assertChunkedTake(arrow.PrimitiveTypes.Int8, []string{}, []string{`[]`}, []string{`[]`})
	tk.assertChunkedTake(arrow.PrimitiveTypes.Int8, []string{}, []string{`[null]`}, []string{`[null]`})
	tk.assertChunkedTake(arrow.PrimitiveTypes.Int8, []string{`[]`}, []string{}, []string{})
	tk.assertChunkedTake(arrow.PrimitiveTypes.Int8, []string{`[]`}, []string{`[]`}, []string{`[]`})
	tk.assertChunkedTake(arrow.PrimitiveTypes.Int8, []string{`[]`}, []string{`[null]`}, []string{`[null]`})

	tk.assertTake(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, `[0, 1, 0, 2]`, []string{`[7, 8, 7, 9]`})
	tk.assertChunkedTake(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, []string{`[0, 1, 0]`, `[]`, `[2]`}, []string{`[7, 8, 7]`, `[]`, `[9]`})
	tk.assertTake(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, `[2, 1]`, []string{`[9, 8]`})

	tk.assertChunkedTake(arrow.FixedWidthTypes.Boolean, []string{`[true]`, `[false, true]`}, []string{`[0, 1, 0]`, `[]`, `[2]`},
		[]string{`[true, false, true]`, `[]`, `[true]`})

	tk.assertChunkedTake(arrow.PrimitiveTypes.Int32,
		[]string{`[7, null]`, `[8, 9, 10]`, `[21, null, 42]`}, []string{`[2, 1]`, `[7, 6, 6, 4]`},
		[]string{`[8, null]`, `[42, null, null, 10]`})

	tk.assertTake(arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
		[]string{`[[1, 2], null]`, `[[], [3]]`}, `[3, 1, 0, null]`, []string{`[[3], null, [1, 2], null]`})
	tk.assertChunkedTake(arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32),
		[]string{`[[1, 2], null]`, `[[], [3]]`}, []string{`[3, 1]`, `[]`, `[0]`}, []string{`[[3], null]`, `[]`, `[[1, 2]]`})

	tk.assertChunkedTake(arrow.BinaryTypes.String,
		[]string{`["hello", "world", null]`, `["foo", "bar", "baz"]`},
		[]string{`[3]`, `[null, 2]`, `[0, 1]`, `[4, 5]`},
		[]string{`["foo"]`, `[null, null]`, `["hello", "world"]`, `["bar", "baz"]`})

	_, err := tk.takeWithArray(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, `[0, 5]`)
	tk.ErrorIs(err, arrow.ErrIndex)
	_, err = tk.takeWithChunked(arrow.PrimitiveTypes.Int8, []string{`[7]`, `[8, 9]`}, []string{`[0, 1, 0]`, `[5, 1]`})
	tk.ErrorIs(err, arrow.ErrIndex)
	_, err = tk.takeWithChunked(arrow.PrimitiveTypes.Int8, []string{}, []string{`[0]`})
	tk.ErrorIs(err, arrow.ErrIndex)
	_, err = tk.takeWithChunked(arrow.PrimitiveTypes.Int8, []string{`[]`}, []string{`[0]`})
	tk.ErrorIs(err, arrow.ErrIndex)
}

type TakeKernelTestRecord struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestRecord) takeJSON(schm *arrow.Schema, batchJSON string, indexType arrow.DataType, indices string) (arrow.RecordBatch, error) {
	batch, _, err := array.RecordFromJSON(tk.mem, schm, strings.NewReader(batchJSON))
	tk.Require().NoError(err)
	defer batch.Release()
	indexArr, _, err := array.FromJSON(tk.mem, indexType, strings.NewReader(indices))
	tk.Require().NoError(err)
	defer indexArr.Release()
	result, err := compute.Take(context.TODO(), *compute.DefaultTakeOptions(),
		&compute.RecordDatum{Value: batch}, &compute.ArrayDatum{Value: indexArr.Data()})
	if err != nil {
		return nil, err
	}
	return result.(*compute.RecordDatum).Value, nil
}

func (tk *TakeKernelTestRecord) assertTake(schm *arrow.Schema, batchJSON, indices, exp string) {
	expected, _, err := array.RecordFromJSON(tk.mem, schm, strings.NewReader(exp))
	tk.Require().NoError(err)
	defer expected.Release()

	for _, idxType := range []arrow.DataType{arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint32} {
		result, err := tk.takeJSON(schm, batchJSON, idxType, indices)
		tk.NoError(err)
		defer result.Release()
		tk.Truef(array.RecordEqual(expected, result), "expected: %s\ngot: %s", expected, result)
	}
}

func (tk *TakeKernelTestRecord) TestTakeRecordBatch() {
	fields := []arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}

	schm := arrow.NewSchema(fields, nil)
	batchJSON := `[
		{"a": null, "b": "yo"},
		{"a": 1, "b": ""},
		{"a": 2, "b": "hello"},
		{"a": 4, "b": "eh"}
	]`

	tk.assertTake(schm, batchJSON, `[]`, `[]`)
	tk.assertTake(schm, batchJSON, `[3, 1, 3, 1, 3]`, `[
		{"a": 4, "b": "eh"},
		{"a": 1, "b": ""},
		{"a": 4, "b": "eh"},
		{"a": 1, "b": ""},
		{"a": 4, "b": "eh"}
	]`)
	tk.assertTake(schm, batchJSON, `[3, 1, 0]`, `[
		{"a": 4, "b": "eh"},
		{"a": 1, "b": ""},
		{"a": null, "b": "yo"}
	]`)
	tk.assertTake(schm, batchJSON, `[0, 1, 2, 3]`, batchJSON)
	tk.assertTake(schm, batchJSON, `[0, 2, 2, 2, 2, 2, 2]`, `[
		{"a": null, "b": "yo"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"},
		{"a": 2, "b": "hello"}
	]`)
}

type TakeKernelTestTable struct {
	TakeKernelTestTyped
}

func (tk *TakeKernelTestTable) assertTake(schm *arrow.Schema, tableJSON []string, filter string, exptable []string) {
	tbl, err := tk.takeWithArray(schm, tableJSON, filter)
	tk.Require().NoError(err)
	defer tbl.Release()

	exptbl, err := array.TableFromJSON(tk.mem, schm, exptable)
	tk.Require().NoError(err)
	defer exptbl.Release()

	tk.Truef(array.TableEqual(exptbl, tbl), "expected: %s\ngot: %s", exptbl, tbl)
}

func (tk *TakeKernelTestTable) assertChunkedTake(schm *arrow.Schema, tableJSON, filter, expTable []string) {
	tbl, err := tk.takeWithChunked(schm, tableJSON, filter)
	tk.Require().NoError(err)
	defer tbl.Release()

	exptbl, err := array.TableFromJSON(tk.mem, schm, expTable)
	tk.Require().NoError(err)
	defer exptbl.Release()

	tk.Truef(array.TableEqual(exptbl, tbl), "expected: %s\ngot: %s", exptbl, tbl)
}

func (tk *TakeKernelTestTable) takeWithArray(schm *arrow.Schema, values []string, indices string) (arrow.Table, error) {
	tbl, err := array.TableFromJSON(tk.mem, schm, values)
	tk.NoError(err)
	defer tbl.Release()

	indicesArr, _, err := array.FromJSON(tk.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(indices))
	tk.NoError(err)
	defer indicesArr.Release()

	result, err := compute.Take(context.TODO(), *compute.DefaultTakeOptions(), &compute.TableDatum{Value: tbl},
		&compute.ArrayDatum{Value: indicesArr.Data()})
	if err != nil {
		return nil, err
	}
	return result.(*compute.TableDatum).Value, nil
}

func (tk *TakeKernelTestTable) takeWithChunked(schm *arrow.Schema, values, indices []string) (arrow.Table, error) {
	tbl, err := array.TableFromJSON(tk.mem, schm, values)
	tk.NoError(err)
	defer tbl.Release()

	chunkedIndices, err := array.ChunkedFromJSON(tk.mem, arrow.PrimitiveTypes.Int8, indices)
	tk.NoError(err)
	defer chunkedIndices.Release()

	result, err := compute.Take(context.TODO(), *compute.DefaultTakeOptions(), &compute.TableDatum{Value: tbl},
		&compute.ChunkedDatum{Value: chunkedIndices})
	if err != nil {
		return nil, err
	}
	return result.(*compute.TableDatum).Value, nil
}

func (tk *TakeKernelTestTable) TestTakeTable() {
	fields := []arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}
	schm := arrow.NewSchema(fields, nil)

	tblJSON := []string{
		`[{"a": null, "b": "yo"}, {"a": 1, "b": ""}]`,
		`[{"a": 2, "b": "hello"}, {"a": 4, "b": "eh"}]`}

	tk.assertTake(schm, tblJSON, `[]`, []string{`[]`})
	expected310 := []string{
		`[{"a": 4, "b": "eh"}, {"a": 1, "b": ""}, {"a": null, "b": "yo"}]`}

	tk.assertTake(schm, tblJSON, `[3, 1, 0]`, expected310)
	tk.assertChunkedTake(schm, tblJSON, []string{`[0, 1]`, `[2, 3]`}, tblJSON)
}

// TestMapPreservesValueNullable verifies that Take preserves the Map's struct
// child type exactly.  arrow.MapOf marks the value field Nullable: true; a
// buggy selectMapImpl reconstructs the struct child via arrow.StructOf field
// literals whose Nullable defaults to false, silently dropping the flag.
// The outer MapType is always preserved by the kernel framework, so the
// mismatch must be checked on the struct child directly.
func TestMapPreservesValueNullable(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.TODO(), mem)

	dt := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)
	values, _, _ := array.FromJSON(mem, dt, strings.NewReader(`[[{"key": "a", "value": 1}]]`))
	defer values.Release()
	indices, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0]`))
	defer indices.Release()

	actual, err := compute.TakeArray(ctx, values, indices)
	require.NoError(t, err)
	defer actual.Release()

	wantChildType := values.Data().Children()[0].DataType()
	gotChildType := actual.Data().Children()[0].DataType()
	assert.Truef(t, arrow.TypeEqual(wantChildType, gotChildType),
		"Map struct child type not preserved:\nwant: %s\n got: %s", wantChildType, gotChildType)
}

// TestDictionarySelectionTypeCoverage exercises Take and Filter on dictionary arrays
//
// It uses varied index types and value types.
func TestDictionarySelectionTypeCoverage(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.TODO(), mem)

	type tc struct {
		name         string
		dt           *arrow.DictionaryType
		lookupValues string // distinct dictionary lookup values
		inputIdx     string // indices of the input array
		takeSel      string // selection indices for Take
		wantTakeIdx  string // expected indices after Take
		filter       string // boolean mask for Filter
		wantFiltIdx  string // expected indices after Filter
	}
	cases := []tc{
		{
			name:         "int32_index_utf8_value",
			dt:           &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String},
			lookupValues: `["a", "b", "c"]`,
			inputIdx:     `[2, 0, 1, 2, 1, 0]`,
			takeSel:      `[5, 0, 3, 1]`, wantTakeIdx: `[0, 2, 2, 0]`,
			filter: `[true, false, true, false, true, true]`, wantFiltIdx: `[2, 1, 1, 0]`,
		},
		{
			name:         "int8_index_int64_value",
			dt:           &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Int64},
			lookupValues: `[10, 20, 30, 40]`,
			inputIdx:     `[3, 0, 2]`,
			takeSel:      `[2, 0]`, wantTakeIdx: `[2, 3]`,
			filter: `[false, true, true]`, wantFiltIdx: `[0, 2]`,
		},
		{
			// null index in the input that must survive both Take and Filter.
			name:         "uint16_index_float64_value",
			dt:           &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint16, ValueType: arrow.PrimitiveTypes.Float64},
			lookupValues: `[1.5, 2.5, 4.0]`,
			inputIdx:     `[2, null, 0]`,
			takeSel:      `[1, 2, 0]`, wantTakeIdx: `[null, 0, 2]`,
			filter: `[true, true, false]`, wantFiltIdx: `[2, null]`,
		},
		{
			name: "int8_index_struct_value",
			dt: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.StructOf(
				arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
				arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
			)},
			lookupValues: `[{"a": 1, "b": "x"}, {"a": null, "b": null}, {"a": 3, "b": "z"}]`,
			inputIdx:     `[2, 0, 1]`,
			takeSel:      `[2, 0]`, wantTakeIdx: `[1, 2]`,
			filter: `[true, false, true]`, wantFiltIdx: `[2, 1]`,
		},
		{
			name:         "uint16_index_list_int32_value",
			dt:           &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint16, ValueType: arrow.ListOf(arrow.PrimitiveTypes.Int32)},
			lookupValues: `[[], [1, 2], [3]]`,
			inputIdx:     `[1, 0, 2]`,
			takeSel:      `[2, 0]`, wantTakeIdx: `[2, 1]`,
			filter: `[true, false, true]`, wantFiltIdx: `[1, 2]`,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			input, err := array.DictArrayFromJSON(mem, c.dt, c.inputIdx, c.lookupValues)
			require.NoError(t, err)
			defer input.Release()

			// assertDict asserts that the dictionary indices equal wantIdxJSON and
			// that the dictionary lookup values are left unchanged.
			assertDict := func(wantIdxJSON string, got arrow.Array) {
				gotDict, ok := got.(*array.Dictionary)
				require.Truef(t, ok, "expected *array.Dictionary, got %T", got)

				wantIdx, _, err := array.FromJSON(mem, c.dt.IndexType, strings.NewReader(wantIdxJSON))
				require.NoError(t, err)
				defer wantIdx.Release()

				// Build a fresh, independent copy of the expected lookup values from
				// the source JSON.
				originalLookupValues, _, err := array.FromJSON(mem, c.dt.ValueType, strings.NewReader(c.lookupValues))
				require.NoError(t, err)
				defer originalLookupValues.Release()

				assert.Truef(t, array.Equal(wantIdx, gotDict.Indices()),
					"indices mismatch\nwant: %s\n got: %s", wantIdx, gotDict.Indices())
				assert.Truef(t, array.Equal(originalLookupValues, gotDict.Dictionary()),
					"lookup values mismatch\nwant: %s\n got: %s", originalLookupValues, gotDict.Dictionary())
			}

			takeSel, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(c.takeSel))
			require.NoError(t, err)
			defer takeSel.Release()

			gotTake, err := compute.TakeArray(ctx, input, takeSel)
			require.NoError(t, err)
			defer gotTake.Release()
			assertDict(c.wantTakeIdx, gotTake)

			filter, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(c.filter))
			require.NoError(t, err)
			defer filter.Release()

			gotFilter, err := compute.FilterArray(ctx, input, filter, *compute.DefaultFilterOptions())
			require.NoError(t, err)
			defer gotFilter.Release()
			assertDict(c.wantFiltIdx, gotFilter)
		})
	}
}

// TestDictionarySelectionLengthAndBounds checks the error paths of Filter and
// Take on a dictionary array (int8 index -> utf8 value):
//   - Filter requires the boolean mask to be the same length as the values;
//     both a too-short and a too-long mask must fail with arrow.ErrInvalid.
//   - Take must reject out-of-range selection indices with arrow.ErrIndex,
//     both an index past the end and a negative index.
func TestDictionarySelectionLengthAndBounds(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.TODO(), mem)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}

	// values has 4 elements; valid indices are 0..3.
	values, err := array.DictArrayFromJSON(mem, dt, `[2, 0, 1, 0]`, `["a", "b", "c"]`)
	require.NoError(t, err)
	defer values.Release()

	t.Run("filter_length_mismatch", func(t *testing.T) {
		for _, c := range []struct {
			name string
			mask string
		}{
			{"too_short", `[true, false]`},
			{"too_long", `[true, false, true, false, true]`},
		} {
			t.Run(c.name, func(t *testing.T) {
				filter, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(c.mask))
				require.NoError(t, err)
				defer filter.Release()

				_, err = compute.FilterArray(ctx, values, filter, *compute.DefaultFilterOptions())
				assert.ErrorIs(t, err, arrow.ErrInvalid)
			})
		}
	})

	t.Run("take_out_of_bounds", func(t *testing.T) {
		for _, c := range []struct {
			name string
			sel  string
		}{
			{"too_big", `[0, 4]`},    // 4 is past the last valid index (3)
			{"too_small", `[0, -1]`}, // negative index
		} {
			t.Run(c.name, func(t *testing.T) {
				sel, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(c.sel))
				require.NoError(t, err)
				defer sel.Release()

				_, err = compute.TakeArray(ctx, values, sel)
				assert.ErrorIs(t, err, arrow.ErrIndex)
			})
		}
	})
}

func TestTakeChecksDenseSlicedIndices(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	builder := array.NewInt32Builder(mem)
	defer builder.Release()

	const count = 128
	values := make([]int32, count)
	for i := range values {
		values[i] = int32(i)
	}
	builder.AppendValues(values, nil)
	input := builder.NewInt32Array()
	defer input.Release()

	indices := append([]int32{-1}, values...)
	builder.AppendValues(indices, nil)
	whole := builder.NewInt32Array()
	defer whole.Release()
	sliced := array.NewSlice(whole, 1, count+1)
	defer sliced.Release()
	out, err := compute.TakeArray(context.Background(), input, sliced)
	require.NoError(t, err)
	defer out.Release()
	require.True(t, array.Equal(input, out))

	for _, invalid := range []int32{-2, count} {
		indices[65] = invalid
		builder.AppendValues(indices, nil)
		whole := builder.NewInt32Array()
		sliced := array.NewSlice(whole, 1, count+1)
		_, err := compute.TakeArray(context.Background(), input, sliced)
		sliced.Release()
		whole.Release()
		require.ErrorIs(t, err, arrow.ErrIndex)
		require.ErrorContains(t, err, fmt.Sprintf("%d out of bounds", invalid))
	}
}

func TestSelectionMonthDayNanoInterval(t *testing.T) {
	dt := arrow.FixedWidthTypes.MonthDayNanoInterval
	values := `[{"months": 1, "days": 2, "nanoseconds": 3}, null,
		{"months": -4, "days": 5, "nanoseconds": -6}, {"months": 7, "days": -8, "nanoseconds": 9}]`

	fromJSON := func(t *testing.T, mem memory.Allocator, dt arrow.DataType, str string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(str))
		require.NoError(t, err)
		return arr
	}

	t.Run("take", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		vals := fromJSON(t, mem, dt, values)
		defer vals.Release()
		indices := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[3, null, 1, 0, 0]`)
		defer indices.Release()
		expected := fromJSON(t, mem, dt, `[{"months": 7, "days": -8, "nanoseconds": 9}, null, null,
			{"months": 1, "days": 2, "nanoseconds": 3}, {"months": 1, "days": 2, "nanoseconds": 3}]`)
		defer expected.Release()

		out, err := compute.TakeArray(ctx, vals, indices)
		require.NoError(t, err)
		defer out.Release()
		assertArraysEqual(t, expected, out)

		// sliced values
		sliced := array.NewSlice(vals, 2, 4)
		defer sliced.Release()
		indices2 := fromJSON(t, mem, arrow.PrimitiveTypes.Int8, `[1, 0]`)
		defer indices2.Release()
		expected2 := fromJSON(t, mem, dt, `[{"months": 7, "days": -8, "nanoseconds": 9},
			{"months": -4, "days": 5, "nanoseconds": -6}]`)
		defer expected2.Release()
		out2, err := compute.TakeArray(ctx, sliced, indices2)
		require.NoError(t, err)
		defer out2.Release()
		assertArraysEqual(t, expected2, out2)

		badIndices := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0, 4]`)
		defer badIndices.Release()
		_, err = compute.TakeArray(ctx, vals, badIndices)
		assert.ErrorIs(t, err, arrow.ErrIndex)
	})

	t.Run("filter", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		vals := fromJSON(t, mem, dt, values)
		defer vals.Release()
		filter := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, true, null, false]`)
		defer filter.Release()

		out, err := compute.FilterArray(ctx, vals, filter, *compute.DefaultFilterOptions())
		require.NoError(t, err)
		defer out.Release()
		expected := fromJSON(t, mem, dt, `[{"months": 1, "days": 2, "nanoseconds": 3}, null]`)
		defer expected.Release()
		assertArraysEqual(t, expected, out)

		out2, err := compute.FilterArray(ctx, vals, filter, compute.FilterOptions{NullSelection: compute.SelectionEmitNulls})
		require.NoError(t, err)
		defer out2.Release()
		expected2 := fromJSON(t, mem, dt, `[{"months": 1, "days": 2, "nanoseconds": 3}, null, null]`)
		defer expected2.Release()
		assertArraysEqual(t, expected2, out2)
	})

	t.Run("chunked", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		chunked, err := array.ChunkedFromJSON(mem, dt, []string{
			`[{"months": 1, "days": 2, "nanoseconds": 3}, null]`,
			`[{"months": 7, "days": -8, "nanoseconds": 9}]`})
		require.NoError(t, err)
		defer chunked.Release()
		indices, err := array.ChunkedFromJSON(mem, arrow.PrimitiveTypes.Int8, []string{`[2, 0]`, `[1]`})
		require.NoError(t, err)
		defer indices.Release()

		result, err := compute.Take(ctx, *compute.DefaultTakeOptions(),
			&compute.ChunkedDatum{Value: chunked}, &compute.ChunkedDatum{Value: indices})
		require.NoError(t, err)
		defer result.Release()

		out := result.(*compute.ChunkedDatum).Value
		expected, err := array.ChunkedFromJSON(mem, dt, []string{
			`[{"months": 7, "days": -8, "nanoseconds": 9}, {"months": 1, "days": 2, "nanoseconds": 3}]`, `[null]`})
		require.NoError(t, err)
		defer expected.Release()
		assert.Truef(t, array.ChunkedEqual(expected, out), "expected %s, got %s", expected, out)
	})

	t.Run("struct", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		st := arrow.StructOf(arrow.Field{Name: "a", Type: dt, Nullable: true})
		vals := fromJSON(t, mem, st, `[{"a": {"months": 1, "days": 2, "nanoseconds": 3}}, null,
			{"a": null}, {"a": {"months": 7, "days": -8, "nanoseconds": 9}}]`)
		defer vals.Release()
		indices := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[3, 2, 1, 0]`)
		defer indices.Release()
		expected := fromJSON(t, mem, st, `[{"a": {"months": 7, "days": -8, "nanoseconds": 9}}, {"a": null},
			null, {"a": {"months": 1, "days": 2, "nanoseconds": 3}}]`)
		defer expected.Release()

		out, err := compute.TakeArray(ctx, vals, indices)
		require.NoError(t, err)
		defer out.Release()
		assertArraysEqual(t, expected, out)
	})
}

func TestTakeKernels(t *testing.T) {
	suite.Run(t, new(TakeKernelTest))
	for _, dt := range numericTypes {
		suite.Run(t, &TakeKernelTestNumeric{TakeKernelTestTyped: TakeKernelTestTyped{dt: dt}})
	}
	suite.Run(t, new(TakeKernelTestFSB))
	for _, dt := range []arrow.DataType{
		&arrow.Decimal32Type{Precision: 7, Scale: 2},
		&arrow.Decimal64Type{Precision: 15, Scale: 2},
	} {
		suite.Run(t, &TakeKernelTestDecimal{TakeKernelTestTyped: TakeKernelTestTyped{dt: dt}})
	}
	for _, dt := range baseBinaryTypes {
		suite.Run(t, &TakeKernelTestString{TakeKernelTestTyped: TakeKernelTestTyped{dt: dt}})
	}
	suite.Run(t, &TakeKernelTestString{TakeKernelTestTyped: TakeKernelTestTyped{dt: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}}})
	suite.Run(t, new(TakeKernelLists))
	suite.Run(t, new(TakeKernelDenseUnion))
	suite.Run(t, new(TakeKernelTestExtension))
	suite.Run(t, new(TakeKernelStruct))
	suite.Run(t, new(TakeKernelTestRecord))
	suite.Run(t, new(TakeKernelTestChunked))
	suite.Run(t, new(TakeKernelTestTable))
}

func TestFilterKernels(t *testing.T) {
	suite.Run(t, new(FilterKernelWithNull))
	suite.Run(t, new(FilterKernelWithBoolean))
	for _, dt := range numericTypes {
		suite.Run(t, &FilterKernelNumeric{dt: dt})
	}
	for _, dt := range []arrow.DataType{
		&arrow.Decimal32Type{Precision: 3, Scale: 2},
		&arrow.Decimal32Type{Precision: 9, Scale: 2},
		&arrow.Decimal64Type{Precision: 3, Scale: 2},
		&arrow.Decimal64Type{Precision: 18, Scale: 2},
		&arrow.Decimal128Type{Precision: 3, Scale: 2},
		&arrow.Decimal256Type{Precision: 3, Scale: 2},
	} {
		suite.Run(t, &FilterKernelWithDecimal{dt: dt})
	}
	for _, dt := range baseBinaryTypes {
		suite.Run(t, &FilterKernelWithString{dt: dt})
	}
	suite.Run(t, &FilterKernelWithString{dt: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}})
	suite.Run(t, new(FilterKernelWithList))
	suite.Run(t, new(FilterKernelWithUnion))
	suite.Run(t, new(FilterKernelExtension))
	suite.Run(t, new(FilterKernelWithStruct))
	suite.Run(t, new(FilterKernelWithMap))
	suite.Run(t, new(FilterKernelWithRecordBatch))
	suite.Run(t, new(FilterKernelWithChunked))
	suite.Run(t, new(FilterKernelWithTable))
}

func TestFilterInt32MixedMaskOffsets(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const length = 128
	for _, offset := range []int64{0, 3, 8} {
		t.Run(fmt.Sprintf("offset=%d", offset), func(t *testing.T) {
			valuesBuilder := array.NewInt32Builder(mem)
			valuesBuilder.Reserve(int(offset) + length)
			for i := int64(0); i < offset+length; i++ {
				valuesBuilder.Append(int32(i))
			}
			valuesBase := valuesBuilder.NewInt32Array()
			valuesBuilder.Release()
			values := array.NewSlice(valuesBase, offset, offset+length)
			valuesBase.Release()
			defer values.Release()

			filterBuilder := array.NewBooleanBuilder(mem)
			filterBuilder.Reserve(int(offset) + length)
			for i := int64(0); i < offset+length; i++ {
				filterBuilder.Append(i%2 == 0)
			}
			filterBase := filterBuilder.NewBooleanArray()
			filterBuilder.Release()
			filter := array.NewSlice(filterBase, offset, offset+length)
			filterBase.Release()
			defer filter.Release()

			expectedBuilder := array.NewInt32Builder(mem)
			for i := offset; i < offset+length; i++ {
				if i%2 == 0 {
					expectedBuilder.Append(int32(i))
				}
			}
			expected := expectedBuilder.NewInt32Array()
			expectedBuilder.Release()
			defer expected.Release()

			actual, err := compute.FilterArray(context.Background(), values, filter, *compute.DefaultFilterOptions())
			require.NoError(t, err)
			defer actual.Release()
			assertArraysEqual(t, expected, actual)
		})
	}
}

func TestFilterInt16MixedMaskOffsets(t *testing.T) {
	testFilterMixedMaskOffsets(
		t,
		func(mem memory.Allocator) array.Builder { return array.NewInt16Builder(mem) },
		func(builder array.Builder, i int64) {
			builder.(*array.Int16Builder).Append(int16(uint16(i*977 + 0x8011)))
		},
	)
}

func TestFilterInt8MixedMaskOffsets(t *testing.T) {
	testFilterMixedMaskOffsets(
		t,
		func(mem memory.Allocator) array.Builder { return array.NewInt8Builder(mem) },
		func(builder array.Builder, i int64) {
			builder.(*array.Int8Builder).Append(int8(uint8(i*37 + 0x91)))
		},
	)
}

func TestFilterUint8MixedMaskOffsets(t *testing.T) {
	testFilterMixedMaskOffsets(
		t,
		func(mem memory.Allocator) array.Builder { return array.NewUint8Builder(mem) },
		func(builder array.Builder, i int64) {
			builder.(*array.Uint8Builder).Append(uint8(i*37 + 0x91))
		},
	)
}

func testFilterMixedMaskOffsets(
	t *testing.T,
	newValueBuilder func(memory.Allocator) array.Builder,
	appendValue func(array.Builder, int64),
) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const length = 128
	for _, offset := range []int64{0, 3, 8} {
		t.Run(fmt.Sprintf("offset=%d", offset), func(t *testing.T) {
			valuesBuilder := newValueBuilder(mem)
			valuesBuilder.Reserve(int(offset) + length)
			for i := int64(0); i < offset+length; i++ {
				appendValue(valuesBuilder, i)
			}
			valuesBase := valuesBuilder.NewArray()
			valuesBuilder.Release()
			values := array.NewSlice(valuesBase, offset, offset+length)
			valuesBase.Release()
			defer values.Release()

			filterBuilder := array.NewBooleanBuilder(mem)
			filterBuilder.Reserve(int(offset) + length)
			for i := int64(0); i < offset+length; i++ {
				filterBuilder.Append(i%5 == 0 || i%5 == 2)
			}
			filterBase := filterBuilder.NewBooleanArray()
			filterBuilder.Release()
			filter := array.NewSlice(filterBase, offset, offset+length)
			filterBase.Release()
			defer filter.Release()

			expectedBuilder := newValueBuilder(mem)
			for i := offset; i < offset+length; i++ {
				if i%5 == 0 || i%5 == 2 {
					appendValue(expectedBuilder, i)
				}
			}
			expected := expectedBuilder.NewArray()
			expectedBuilder.Release()
			defer expected.Release()

			actual, err := compute.FilterArray(context.Background(), values, filter, *compute.DefaultFilterOptions())
			require.NoError(t, err)
			defer actual.Release()
			assertArraysEqual(t, expected, actual)
		})
	}
}

// withoutValidityBitmap returns arr, which must not have nulls, as an array that
// has no validity bitmap. An array without nulls need not carry one, and
// array.Concatenate for one returns such arrays.
func withoutValidityBitmap(t *testing.T, arr arrow.Array) arrow.Array {
	t.Helper()
	require.Zero(t, arr.NullN())
	data := arr.Data()
	buffers := append([]*memory.Buffer{nil}, data.Buffers()[1:]...)
	bare := array.NewData(data.DataType(), data.Len(), buffers, data.Children(), 0, data.Offset())
	defer bare.Release()
	return array.MakeFromData(bare)
}

func TestFilterWithoutValidityBitmap(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	fromJSON := func(t *testing.T, dt arrow.DataType, json string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(json))
		require.NoError(t, err)
		return arr
	}
	assertFilter := func(t *testing.T, values, filter arrow.Array, selection compute.NullSelectionBehavior, expectedJSON string) {
		expected := fromJSON(t, values.DataType(), expectedJSON)
		defer expected.Release()
		actual, err := compute.FilterArray(ctx, values, filter, compute.FilterOptions{NullSelection: selection})
		require.NoError(t, err)
		defer actual.Release()
		assertArraysEqual(t, expected, actual)
	}

	// a filter that starts a byte or more into its buffer and has no validity
	// bitmap, over values that have nulls
	for _, offset := range []int64{8, 13, 64} {
		t.Run(fmt.Sprintf("values with nulls, filter at offset %d", offset), func(t *testing.T) {
			values := fromJSON(t, arrow.PrimitiveTypes.Int32, `[1, null, 3, 4]`)
			defer values.Release()

			bldr := array.NewBooleanBuilder(mem)
			defer bldr.Release()
			for i := int64(0); i < offset; i++ {
				bldr.Append(false)
			}
			bldr.AppendValues([]bool{true, true, false, true}, nil)
			withBitmap := bldr.NewArray()
			defer withBitmap.Release()
			whole := withoutValidityBitmap(t, withBitmap)
			defer whole.Release()
			filter := array.NewSlice(whole, offset, offset+4)
			defer filter.Release()

			assertFilter(t, values, filter, compute.SelectionDropNulls, `[1, null, 4]`)
			assertFilter(t, values, filter, compute.SelectionEmitNulls, `[1, null, 4]`)
		})
	}

	// values that have no validity bitmap, under a filter that has nulls
	for _, dt := range baseBinaryTypes {
		t.Run(fmt.Sprintf("%s values, filter with nulls", dt), func(t *testing.T) {
			withBitmap := fromJSON(t, dt, `["YQ==", "Yg==", "Yw==", "ZA=="]`)
			defer withBitmap.Release()
			values := withoutValidityBitmap(t, withBitmap)
			defer values.Release()
			filter := fromJSON(t, arrow.FixedWidthTypes.Boolean, `[true, null, false, true]`)
			defer filter.Release()

			assertFilter(t, values, filter, compute.SelectionDropNulls, `["YQ==", "ZA=="]`)
			assertFilter(t, values, filter, compute.SelectionEmitNulls, `["YQ==", null, "ZA=="]`)
		})
	}
}

// TestFilterValidityBitmapsAtOffsets filters values and filters that have no
// validity bitmap, a bitmap without nulls or nulls, at offsets within and
// past the first byte and the first word of their buffers, and expects what
// taking the selected rows gives.
func TestFilterValidityBitmapsAtOffsets(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	const length, maxOffset = 150, 70
	binaryValue := func(i int) string {
		return `"` + base64.StdEncoding.EncodeToString(fmt.Appendf(nil, "%04d", i)) + `"`
	}
	kinds := []struct {
		dt    arrow.DataType
		value func(i int) string
	}{
		{arrow.FixedWidthTypes.Boolean, func(i int) string { return fmt.Sprint(i%3 == 1 || i%8 == 0) }},
		{arrow.PrimitiveTypes.Int32, func(i int) string { return fmt.Sprint(i) }},
		{arrow.BinaryTypes.String, func(i int) string { return fmt.Sprintf(`"v%d"`, i) }},
		{arrow.BinaryTypes.LargeBinary, binaryValue},
		{&arrow.FixedSizeBinaryType{ByteWidth: 4}, binaryValue},
		{arrow.ListOf(arrow.PrimitiveTypes.Int32), func(i int) string { return fmt.Sprintf(`[%d, %d]`, i, i+1) }},
		{arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}),
			func(i int) string { return fmt.Sprintf(`{"a": %d}`, i) }},
	}
	// the filter keeps whole words, a third of the rows and a fifth of the rows in turn
	filterValue := func(i int) string {
		switch (i / 40) % 3 {
		case 0:
			return "true"
		case 1:
			return fmt.Sprint(i%3 == 0)
		default:
			return fmt.Sprint(i%5 == 0)
		}
	}
	validities := []string{"no bitmap", "a bitmap without nulls", "nulls"}
	build := func(t *testing.T, dt arrow.DataType, validity string, value func(i int) string) arrow.Array {
		elems := make([]string, length+maxOffset)
		for i := range elems {
			if validity == "nulls" && (i%7 == 2 || i%11 == 5) {
				elems[i] = "null"
			} else {
				elems[i] = value(i)
			}
		}
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader("["+strings.Join(elems, ",")+"]"))
		require.NoError(t, err)
		if validity != "no bitmap" {
			return arr
		}
		defer arr.Release()
		return withoutValidityBitmap(t, arr)
	}

	for _, kind := range kinds {
		for _, valuesValidity := range validities {
			for _, filterValidity := range validities {
				t.Run(fmt.Sprintf("%s values with %s, filter with %s", kind.dt, valuesValidity, filterValidity), func(t *testing.T) {
					allValues := build(t, kind.dt, valuesValidity, kind.value)
					defer allValues.Release()
					allFilter := build(t, arrow.FixedWidthTypes.Boolean, filterValidity, filterValue)
					defer allFilter.Release()

					for _, valuesOffset := range []int64{0, 9} {
						for _, filterOffset := range []int64{0, 3, 8, 13, maxOffset} {
							values := array.NewSlice(allValues, valuesOffset, valuesOffset+length)
							filter := array.NewSlice(allFilter, filterOffset, filterOffset+length).(*array.Boolean)
							for _, selection := range []compute.NullSelectionBehavior{compute.SelectionDropNulls, compute.SelectionEmitNulls} {
								selected := array.NewInt64Builder(mem)
								for i := 0; i < length; i++ {
									switch {
									case filter.IsNull(i):
										if selection == compute.SelectionEmitNulls {
											selected.AppendNull()
										}
									case filter.Value(i):
										selected.Append(int64(i))
									}
								}
								indices := selected.NewArray()
								selected.Release()
								expected, err := compute.TakeArray(ctx, values, indices)
								indices.Release()
								require.NoError(t, err)

								actual, err := compute.FilterArray(ctx, values, filter, compute.FilterOptions{NullSelection: selection})
								require.NoError(t, err)
								assert.Truef(t, array.Equal(expected, actual),
									"values at offset %d, filter at offset %d, null selection %d\nexpected: %s\ngot: %s",
									valuesOffset, filterOffset, selection, expected, actual)
								expected.Release()
								actual.Release()
							}
							values.Release()
							filter.Release()
						}
					}
				})
			}
		}
	}
}

// Benchmark tests for Take operation with variable-length data
// These benchmarks test the performance improvements from buffer pre-allocation
// in VarBinaryImpl for string/binary data reorganization (e.g., partitioning).

// BenchmarkTakePrimitive benchmarks Take on primitive types (int64)
func BenchmarkTakePrimitive(b *testing.B) {
	benchmarks := []struct {
		name      string
		numRows   int64
		indexType string
	}{
		{"SmallBatch_1K", 1000, "random"},
		{"MediumBatch_10K", 10000, "random"},
		{"LargeBatch_50K", 50000, "random"},
		{"XLargeBatch_100K", 100000, "random"},
		{"SmallBatch_1K_Sorted", 1000, "sorted"},
		{"MediumBatch_10K_Sorted", 10000, "sorted"},
		{"LargeBatch_50K_Sorted", 50000, "sorted"},
		{"XLargeBatch_100K_Sorted", 100000, "sorted"},
		{"SmallBatch_1K_Reverse", 1000, "reverse"},
		{"MediumBatch_10K_Reverse", 10000, "reverse"},
		{"LargeBatch_50K_Reverse", 50000, "reverse"},
		{"XLargeBatch_100K_Reverse", 100000, "reverse"},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			mem := memory.DefaultAllocator
			ctx := compute.WithAllocator(context.Background(), mem)

			// Create source array with int64 values
			bldr := array.NewInt64Builder(mem)
			defer bldr.Release()

			for i := int64(0); i < bm.numRows; i++ {
				bldr.Append(i * 2)
			}
			values := bldr.NewArray()
			defer values.Release()

			// Create indices based on type
			indicesBldr := array.NewInt64Builder(mem)
			defer indicesBldr.Release()

			switch bm.indexType {
			case "sorted":
				// Monotonically increasing indices
				for i := int64(0); i < bm.numRows; i++ {
					indicesBldr.Append(i)
				}
			case "reverse":
				// Reverse sorted indices
				for i := bm.numRows - 1; i >= 0; i-- {
					indicesBldr.Append(i)
				}
			default: // "random"
				// Random indices
				rng := rand.New(rand.NewPCG(randomSeed, 0))
				for i := int64(0); i < bm.numRows; i++ {
					indicesBldr.Append(rng.Int64N(bm.numRows))
				}
			}
			indices := indicesBldr.NewArray()
			defer indices.Release()

			opts := *compute.DefaultTakeOptions()
			valuesDatum := &compute.ArrayDatum{Value: values.Data()}
			indicesDatum := &compute.ArrayDatum{Value: indices.Data()}
			b.ReportAllocs()
			for b.Loop() {
				result, err := compute.Take(ctx, opts, valuesDatum, indicesDatum)
				if err != nil {
					b.Fatal(err)
				}
				result.Release()
			}
			b.ReportMetric(float64(bm.numRows), "rows/op")
		})
	}
}

// BenchmarkTakePrimitiveWithNulls benchmarks Take on primitive types with sparse nulls
func BenchmarkTakePrimitiveWithNulls(b *testing.B) {
	benchmarks := []struct {
		name      string
		numRows   int64
		nullRate  float64
		indexType string
	}{
		{"LargeBatch_SparseNulls_Random", 50000, 0.05, "random"},
		{"LargeBatch_SparseNulls_Sorted", 50000, 0.05, "sorted"},
		{"LargeBatch_DenseNulls_Random", 50000, 0.30, "random"},
		{"LargeBatch_DenseNulls_Sorted", 50000, 0.30, "sorted"},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			mem := memory.DefaultAllocator
			ctx := compute.WithAllocator(context.Background(), mem)

			// Create source array with int64 values and nulls
			bldr := array.NewInt64Builder(mem)
			defer bldr.Release()

			for i := int64(0); i < bm.numRows; i++ {
				if float64(i%100)/100.0 < bm.nullRate {
					bldr.AppendNull()
				} else {
					bldr.Append(i * 2)
				}
			}
			values := bldr.NewArray()
			defer values.Release()

			// Create indices based on type
			indicesBldr := array.NewInt64Builder(mem)
			defer indicesBldr.Release()

			switch bm.indexType {
			case "sorted":
				for i := int64(0); i < bm.numRows; i++ {
					indicesBldr.Append(i)
				}
			default: // "random"
				rng := rand.New(rand.NewPCG(randomSeed, 0))
				for i := int64(0); i < bm.numRows; i++ {
					indicesBldr.Append(rng.Int64N(bm.numRows))
				}
			}
			indices := indicesBldr.NewArray()
			defer indices.Release()

			opts := *compute.DefaultTakeOptions()
			valuesDatum := &compute.ArrayDatum{Value: values.Data()}
			indicesDatum := &compute.ArrayDatum{Value: indices.Data()}
			b.ReportAllocs()
			for b.Loop() {
				result, err := compute.Take(ctx, opts, valuesDatum, indicesDatum)
				if err != nil {
					b.Fatal(err)
				}
				result.Release()
			}
			b.ReportMetric(float64(bm.numRows), "rows/op")
		})
	}
}

// BenchmarkTakeDictionary benchmarks Take on dictionary-encoded arrays
func BenchmarkTakeDictionary(b *testing.B) {
	benchmarks := []struct {
		name      string
		numRows   int64
		dictSize  int
		indexType string
	}{
		{"LargeBatch_SmallDict_Random", 50000, 100, "random"},
		{"LargeBatch_SmallDict_Sorted", 50000, 100, "sorted"},
		{"LargeBatch_LargeDict_Random", 50000, 10000, "random"},
		{"LargeBatch_LargeDict_Sorted", 50000, 10000, "sorted"},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			mem := memory.DefaultAllocator
			ctx := compute.WithAllocator(context.Background(), mem)

			// Create dictionary values
			dictBldr := array.NewInt64Builder(mem)
			defer dictBldr.Release()
			for i := 0; i < bm.dictSize; i++ {
				dictBldr.Append(int64(i * 1000))
			}
			dict := dictBldr.NewArray()
			defer dict.Release()

			// Create indices into dictionary
			indicesBldr := array.NewInt32Builder(mem)
			defer indicesBldr.Release()
			for i := int64(0); i < bm.numRows; i++ {
				indicesBldr.Append(int32(i % int64(bm.dictSize)))
			}
			dictIndices := indicesBldr.NewArray()
			defer dictIndices.Release()

			// Create dictionary array
			dictType := &arrow.DictionaryType{
				IndexType: arrow.PrimitiveTypes.Int32,
				ValueType: arrow.PrimitiveTypes.Int64,
			}
			values := array.NewDictionaryArray(dictType, dictIndices, dict)
			defer values.Release()

			// Create take indices based on type
			takeIndicesBldr := array.NewInt64Builder(mem)
			defer takeIndicesBldr.Release()

			switch bm.indexType {
			case "sorted":
				for i := int64(0); i < bm.numRows; i++ {
					takeIndicesBldr.Append(i)
				}
			default: // "random"
				for i := int64(0); i < bm.numRows; i++ {
					takeIndicesBldr.Append((i * 1103515245) % bm.numRows)
				}
			}
			takeIndices := takeIndicesBldr.NewArray()
			defer takeIndices.Release()

			b.ReportMetric(float64(bm.numRows), "rows/sec")
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result, err := compute.Take(ctx, *compute.DefaultTakeOptions(), &compute.ArrayDatum{Value: values.Data()}, &compute.ArrayDatum{Value: takeIndices.Data()})
				if err != nil {
					b.Fatal(err)
				}
				result.Release()
			}
		})
	}
}

func BenchmarkTakeString(b *testing.B) {
	// Test various batch sizes and string lengths
	benchmarks := []struct {
		name       string
		numRows    int64
		avgStrLen  int
		stringType arrow.DataType
	}{
		{"SmallBatch_ShortStrings", 1000, 10, arrow.BinaryTypes.String},
		{"MediumBatch_ShortStrings", 10000, 10, arrow.BinaryTypes.String},
		{"LargeBatch_ShortStrings", 50000, 10, arrow.BinaryTypes.String},
		{"XLargeBatch_ShortStrings", 100000, 10, arrow.BinaryTypes.String},
		{"SmallBatch_MediumStrings", 1000, 50, arrow.BinaryTypes.String},
		{"MediumBatch_MediumStrings", 10000, 50, arrow.BinaryTypes.String},
		{"LargeBatch_MediumStrings", 50000, 50, arrow.BinaryTypes.String},
		{"XLargeBatch_MediumStrings", 100000, 50, arrow.BinaryTypes.String},
		{"LargeBatch_ShortStrings_Large", 50000, 10, arrow.BinaryTypes.LargeString},
		{"XLargeBatch_MediumStrings_Large", 100000, 50, arrow.BinaryTypes.LargeString},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			mem := memory.DefaultAllocator
			ctx := compute.WithAllocator(context.Background(), mem)

			// Create source array with strings of specified average length
			bldr := array.NewBuilder(mem, bm.stringType)
			defer bldr.Release()

			// Generate test data
			for i := int64(0); i < bm.numRows; i++ {
				// Create varied string content
				str := fmt.Sprintf("value_%d_%s", i, strings.Repeat("x", bm.avgStrLen-10))
				switch b := bldr.(type) {
				case *array.StringBuilder:
					b.Append(str)
				case *array.LargeStringBuilder:
					b.Append(str)
				}
			}
			values := bldr.NewArray()
			defer values.Release()

			// Create indices that simulate partitioning/reorganization
			// Use a pattern that would be common in partitioned writes:
			// reverse order to maximize data movement
			indicesBldr := array.NewInt64Builder(mem)
			defer indicesBldr.Release()
			for i := bm.numRows - 1; i >= 0; i-- {
				indicesBldr.Append(i)
			}
			indices := indicesBldr.NewArray()
			defer indices.Release()

			// Reset timer after setup
			b.ResetTimer()
			b.ReportAllocs()

			// Run benchmark
			for i := 0; i < b.N; i++ {
				result, err := compute.TakeArray(ctx, values, indices)
				if err != nil {
					b.Fatal(err)
				}
				result.Release()
			}

			// Report throughput
			b.ReportMetric(float64(bm.numRows*int64(b.N))/b.Elapsed().Seconds(), "rows/sec")
		})
	}
}

func BenchmarkTakeStringPartitionPattern(b *testing.B) {
	// Simulate real-world partitioning workload where data is reorganized
	// into multiple partitions (e.g., by timestamp month + host)
	mem := memory.DefaultAllocator
	ctx := compute.WithAllocator(context.Background(), mem)

	const numRows = 50000
	const numPartitions = 8
	const avgStrLen = 20

	// Create source data
	bldr := array.NewLargeStringBuilder(mem)
	defer bldr.Release()
	for i := 0; i < numRows; i++ {
		str := fmt.Sprintf("host_%d_path_%s", i%100, strings.Repeat("x", avgStrLen-15))
		bldr.Append(str)
	}
	values := bldr.NewArray()
	defer values.Release()

	// Create indices that simulate partitioning by interleaving
	// (every Nth row goes to partition N)
	indicesBldr := array.NewInt64Builder(mem)
	defer indicesBldr.Release()
	for partition := 0; partition < numPartitions; partition++ {
		for i := partition; i < numRows; i += numPartitions {
			indicesBldr.Append(int64(i))
		}
	}
	indices := indicesBldr.NewArray()
	defer indices.Release()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := compute.TakeArray(ctx, values, indices)
		if err != nil {
			b.Fatal(err)
		}
		result.Release()
	}

	b.ReportMetric(float64(numRows*b.N)/b.Elapsed().Seconds(), "rows/sec")
}

func TestFilterRejectsNonArrayLikeFilters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	values, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader("[1]"))
	require.NoError(t, err)
	defer values.Release()

	valuesDatum := compute.NewDatum(values)
	defer valuesDatum.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "filter", Type: arrow.PrimitiveTypes.Int32}}, nil)
	filterRecord := array.NewRecordBatch(
		schema,
		[]arrow.Array{values},
		1,
	)
	defer filterRecord.Release()
	filterTable := array.NewTableFromRecords(schema, []arrow.RecordBatch{filterRecord})
	defer filterTable.Release()

	for _, tt := range []struct {
		name   string
		filter interface{}
	}{
		{"record batch", filterRecord},
		{"table", filterTable},
	} {
		t.Run(tt.name, func(t *testing.T) {
			filterDatum := compute.NewDatum(tt.filter)
			defer filterDatum.Release()

			_, err := compute.Filter(context.Background(), valuesDatum, filterDatum, compute.FilterOptions{})
			require.ErrorIs(t, err, arrow.ErrNotImplemented)
		})
	}
}

func TestFilterAcceptsScalarBooleanFilter(t *testing.T) {
	valuesDatum := compute.NewDatum(int32(1))
	defer valuesDatum.Release()
	filterDatum := compute.NewDatum(true)
	defer filterDatum.Release()

	result, err := compute.Filter(context.Background(), valuesDatum, filterDatum, compute.FilterOptions{})
	require.NoError(t, err)
	defer result.Release()

	expected, _, err := array.FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, strings.NewReader("[1]"))
	require.NoError(t, err)
	defer expected.Release()
	actual := result.(*compute.ArrayDatum).MakeArray()
	defer actual.Release()

	require.True(t, array.Equal(expected, actual))
}

func TestFilterRejectsScalarFilterForArrayValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for _, tt := range []struct{ name, values string }{{"no nulls", "[1, 2, 3]"}, {"with nulls", "[1, null, 3]"}} {
		values, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(tt.values))
		require.NoError(t, err)
		chunked := arrow.NewChunked(values.DataType(), []arrow.Array{values, values})

		for _, filter := range []scalar.Scalar{
			scalar.NewBooleanScalar(true),
			scalar.NewBooleanScalar(false),
			scalar.MakeNullScalar(arrow.FixedWidthTypes.Boolean),
		} {
			for _, nullSelection := range []compute.NullSelectionBehavior{compute.SelectionDropNulls, compute.SelectionEmitNulls} {
				opts := compute.FilterOptions{NullSelection: nullSelection}
				name := fmt.Sprintf("%s/filter %s/drop nulls %t", tt.name, filter, nullSelection == compute.SelectionDropNulls)
				t.Run(name, func(t *testing.T) {
					_, err := compute.Filter(context.Background(), &compute.ArrayDatum{Value: values.Data()},
						compute.NewDatum(filter), opts)
					require.ErrorIs(t, err, arrow.ErrNotImplemented)

					_, err = compute.Filter(context.Background(), &compute.ChunkedDatum{Value: chunked},
						compute.NewDatum(filter), opts)
					require.ErrorIs(t, err, arrow.ErrNotImplemented)
				})
			}
		}
		chunked.Release()
		values.Release()
	}
}

func BenchmarkTakeMultiColumn(b *testing.B) {
	// Benchmark Take on a record batch with multiple string columns
	// to simulate real-world use cases (e.g., CloudFront logs with 20+ string columns)
	mem := memory.DefaultAllocator
	ctx := compute.WithAllocator(context.Background(), mem)

	const numRows = 50000
	const numStringCols = 20
	const avgStrLen = 15

	// Build schema with multiple string columns
	fields := make([]arrow.Field, numStringCols+3)
	for i := 0; i < numStringCols; i++ {
		fields[i] = arrow.Field{
			Name: fmt.Sprintf("string_col_%d", i),
			Type: arrow.BinaryTypes.LargeString,
		}
	}
	fields[numStringCols] = arrow.Field{Name: "int_col", Type: arrow.PrimitiveTypes.Int64}
	fields[numStringCols+1] = arrow.Field{Name: "float_col", Type: arrow.PrimitiveTypes.Float64}
	fields[numStringCols+2] = arrow.Field{Name: "timestamp_col", Type: arrow.FixedWidthTypes.Timestamp_us}
	schema := arrow.NewSchema(fields, nil)

	// Build arrays
	arrays := make([]arrow.Array, len(fields))
	defer func() {
		for _, arr := range arrays {
			if arr != nil {
				arr.Release()
			}
		}
	}()

	// Create string columns
	for col := 0; col < numStringCols; col++ {
		bldr := array.NewLargeStringBuilder(mem)
		for i := 0; i < numRows; i++ {
			str := fmt.Sprintf("col%d_val%d_%s", col, i, strings.Repeat("x", avgStrLen-15))
			bldr.Append(str)
		}
		arrays[col] = bldr.NewArray()
		bldr.Release()
	}

	// Create numeric columns
	intBldr := array.NewInt64Builder(mem)
	floatBldr := array.NewFloat64Builder(mem)
	tsBldr := array.NewTimestampBuilder(mem, arrow.FixedWidthTypes.Timestamp_us.(*arrow.TimestampType))
	for i := 0; i < numRows; i++ {
		intBldr.Append(int64(i))
		floatBldr.Append(float64(i) * 1.5)
		tsBldr.Append(arrow.Timestamp(1700000000000000 + int64(i)*1000000))
	}
	arrays[numStringCols] = intBldr.NewArray()
	arrays[numStringCols+1] = floatBldr.NewArray()
	arrays[numStringCols+2] = tsBldr.NewArray()
	intBldr.Release()
	floatBldr.Release()
	tsBldr.Release()

	// Create record batch
	batch := array.NewRecordBatch(schema, arrays, numRows)
	defer batch.Release()

	// Create indices for partitioning pattern
	indicesBldr := array.NewInt64Builder(mem)
	defer indicesBldr.Release()
	// Reverse order to maximize data movement
	for i := numRows - 1; i >= 0; i-- {
		indicesBldr.Append(int64(i))
	}
	indices := indicesBldr.NewArray()
	defer indices.Release()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		batchDatum := compute.NewDatum(batch)
		indicesDatum := compute.NewDatum(indices)
		result, err := compute.Take(ctx, *compute.DefaultTakeOptions(), batchDatum, indicesDatum)
		if err != nil {
			b.Fatal(err)
		}
		result.Release()
		batchDatum.Release()
		indicesDatum.Release()
	}

	b.ReportMetric(float64(numRows*b.N)/b.Elapsed().Seconds(), "rows/sec")
}

// Benchmark tests for Take operation with list types
// These benchmarks test the performance improvements from buffer pre-allocation
// and exponential growth in ListImpl for nested data reorganization.

func BenchmarkTakeList(b *testing.B) {
	// Test various batch sizes and list lengths
	benchmarks := []struct {
		name       string
		numRows    int64
		avgListLen int
		listType   arrow.DataType
	}{
		{"SmallBatch_ShortLists", 1000, 5, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"MediumBatch_ShortLists", 10000, 5, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"LargeBatch_ShortLists", 50000, 5, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"XLargeBatch_ShortLists", 100000, 5, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"SmallBatch_MediumLists", 1000, 20, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"MediumBatch_MediumLists", 10000, 20, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"LargeBatch_MediumLists", 50000, 20, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"XLargeBatch_MediumLists", 100000, 20, arrow.ListOf(arrow.PrimitiveTypes.Int32)},
		{"LargeBatch_ShortLists_Large", 50000, 5, arrow.LargeListOf(arrow.PrimitiveTypes.Int32)},
		{"XLargeBatch_MediumLists_Large", 100000, 20, arrow.LargeListOf(arrow.PrimitiveTypes.Int32)},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			mem := memory.DefaultAllocator
			ctx := compute.WithAllocator(context.Background(), mem)

			// Create source array with lists of specified average length
			bldr := array.NewBuilder(mem, bm.listType)
			defer bldr.Release()

			// Generate test data with varying list lengths
			for i := int64(0); i < bm.numRows; i++ {
				// Vary list length around the average
				listLen := bm.avgListLen + int(i%5) - 2
				if listLen < 0 {
					listLen = 0
				}

				switch b := bldr.(type) {
				case *array.ListBuilder:
					b.Append(true)
					valBldr := b.ValueBuilder().(*array.Int32Builder)
					for j := 0; j < listLen; j++ {
						valBldr.Append(int32(i*100 + int64(j)))
					}
				case *array.LargeListBuilder:
					b.Append(true)
					valBldr := b.ValueBuilder().(*array.Int32Builder)
					for j := 0; j < listLen; j++ {
						valBldr.Append(int32(i*100 + int64(j)))
					}
				}
			}
			values := bldr.NewArray()
			defer values.Release()

			// Create indices that simulate partitioning/reorganization
			// Use a pattern that would be common in partitioned writes:
			// reverse order to maximize data movement
			indicesBldr := array.NewInt64Builder(mem)
			defer indicesBldr.Release()
			for i := bm.numRows - 1; i >= 0; i-- {
				indicesBldr.Append(i)
			}
			indices := indicesBldr.NewArray()
			defer indices.Release()

			// Reset timer after setup
			b.ResetTimer()
			b.ReportAllocs()

			// Run benchmark
			for i := 0; i < b.N; i++ {
				result, err := compute.TakeArray(ctx, values, indices)
				if err != nil {
					b.Fatal(err)
				}
				result.Release()
			}

			// Report throughput
			b.ReportMetric(float64(bm.numRows*int64(b.N))/b.Elapsed().Seconds(), "rows/sec")
		})
	}
}

func BenchmarkTakeNestedList(b *testing.B) {
	// Test nested list types (list<list<int32>>)
	// This is particularly relevant for complex schemas like usage events with resources
	mem := memory.DefaultAllocator
	ctx := compute.WithAllocator(context.Background(), mem)

	const numRows = 50000
	const avgOuterListLen = 3
	const avgInnerListLen = 4

	// Create source data
	dt := arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int32))
	bldr := array.NewBuilder(mem, dt).(*array.ListBuilder)
	defer bldr.Release()

	for i := 0; i < numRows; i++ {
		bldr.Append(true)
		innerListBldr := bldr.ValueBuilder().(*array.ListBuilder)
		innerValBldr := innerListBldr.ValueBuilder().(*array.Int32Builder)

		numInnerLists := avgOuterListLen + (i % 3) - 1
		for j := 0; j < numInnerLists; j++ {
			innerListBldr.Append(true)
			numVals := avgInnerListLen + (j % 3) - 1
			for k := 0; k < numVals; k++ {
				innerValBldr.Append(int32(i*1000 + j*10 + k))
			}
		}
	}
	values := bldr.NewArray()
	defer values.Release()

	// Create indices for partitioning pattern
	indicesBldr := array.NewInt64Builder(mem)
	defer indicesBldr.Release()
	for i := numRows - 1; i >= 0; i-- {
		indicesBldr.Append(int64(i))
	}
	indices := indicesBldr.NewArray()
	defer indices.Release()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := compute.TakeArray(ctx, values, indices)
		if err != nil {
			b.Fatal(err)
		}
		result.Release()
	}

	b.ReportMetric(float64(numRows*b.N)/b.Elapsed().Seconds(), "rows/sec")
}

func BenchmarkTakeListPartitionPattern(b *testing.B) {
	// Simulate real-world partitioning workload where list data is reorganized
	// into multiple partitions (e.g., usage events with resources by timestamp + source)
	mem := memory.DefaultAllocator
	ctx := compute.WithAllocator(context.Background(), mem)

	const numRows = 50000
	const numPartitions = 8
	const avgListLen = 15

	// Create source data
	dt := arrow.ListOf(arrow.BinaryTypes.String)
	bldr := array.NewBuilder(mem, dt).(*array.ListBuilder)
	defer bldr.Release()

	valBldr := bldr.ValueBuilder().(*array.StringBuilder)
	for i := 0; i < numRows; i++ {
		bldr.Append(true)
		listLen := avgListLen + (i % 5) - 2
		if listLen < 0 {
			listLen = 0
		}
		for j := 0; j < listLen; j++ {
			valBldr.Append(fmt.Sprintf("resource_%d_%d", i, j))
		}
	}
	values := bldr.NewArray()
	defer values.Release()

	// Create indices that simulate partitioning by interleaving
	// (every Nth row goes to partition N)
	indicesBldr := array.NewInt64Builder(mem)
	defer indicesBldr.Release()
	for partition := 0; partition < numPartitions; partition++ {
		for i := partition; i < numRows; i += numPartitions {
			indicesBldr.Append(int64(i))
		}
	}
	indices := indicesBldr.NewArray()
	defer indices.Release()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		result, err := compute.TakeArray(ctx, values, indices)
		if err != nil {
			b.Fatal(err)
		}
		result.Release()
	}

	b.ReportMetric(float64(numRows*b.N)/b.Elapsed().Seconds(), "rows/sec")
}

// makeOverlappingListView returns a slice of a list view whose views overlap
// and are out of order. Its values are [[3, 4, 5], [1, 2, 3], null, [], [2, 3]],
// the null slot covers [4, 5], and the child array is a slice as well.
func makeOverlappingListView(mem memory.Allocator, dt arrow.DataType) arrow.Array {
	childBldr := array.NewInt32Builder(mem)
	defer childBldr.Release()
	childBldr.AppendValues([]int32{-1, 1, 2, 3, 4, 5, -1}, nil)
	fullChild := childBldr.NewArray()
	defer fullChild.Release()
	child := array.NewSlice(fullChild, 1, 6)
	defer child.Release()

	offsets, sizes := []int32{1, 2, 0, 3, 5, 1, 0}, []int32{1, 3, 3, 2, 0, 2, 5}
	buffers := []*memory.Buffer{memory.NewBufferBytes([]byte{0b1110111}), nil, nil}
	if dt.ID() == arrow.LARGE_LIST_VIEW {
		largeOffsets, largeSizes := make([]int64, len(offsets)), make([]int64, len(sizes))
		for i := range offsets {
			largeOffsets[i], largeSizes[i] = int64(offsets[i]), int64(sizes[i])
		}
		buffers[1] = memory.NewBufferBytes(arrow.Int64Traits.CastToBytes(largeOffsets))
		buffers[2] = memory.NewBufferBytes(arrow.Int64Traits.CastToBytes(largeSizes))
	} else {
		buffers[1] = memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))
		buffers[2] = memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(sizes))
	}

	data := array.NewData(dt, 5, buffers, []arrow.ArrayData{child.Data()}, array.UnknownNullCount, 1)
	defer data.Release()
	return array.MakeFromData(data)
}

func TestSelectionListViewOverlapping(t *testing.T) {
	for _, dt := range []arrow.DataType{
		arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32),
	} {
		t.Run(dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			values := makeOverlappingListView(mem, dt)
			defer values.Release()
			require.NoError(t, array.ValidateFull(values))

			check := func(t *testing.T, out arrow.Array, expJSON string) {
				expected, _, err := array.FromJSON(mem, dt, strings.NewReader(expJSON))
				require.NoError(t, err)
				defer expected.Release()
				require.NoError(t, array.ValidateFull(out))
				assertArraysEqual(t, expected, out)

				// the child array is shared and null slots are empty views
				views := out.(array.ListLike)
				assert.Same(t, values.Data().Children()[0].Buffers()[1], out.Data().Children()[0].Buffers()[1])
				for i := 0; i < out.Len(); i++ {
					if out.IsNull(i) {
						start, end := views.ValueOffsets(i)
						assert.Zero(t, start)
						assert.Zero(t, end)
					}
				}
			}

			t.Run("take", func(t *testing.T) {
				indices, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[4, 2, null, 1, 0, 3, 1]`))
				require.NoError(t, err)
				defer indices.Release()
				out, err := compute.TakeArray(ctx, values, indices)
				require.NoError(t, err)
				defer out.Release()
				check(t, out, `[[2, 3], null, null, [1, 2, 3], [3, 4, 5], [], [1, 2, 3]]`)
			})

			for _, tt := range []struct {
				name     string
				opts     compute.FilterOptions
				expected string
			}{
				{"filter drop nulls", compute.FilterOptions{NullSelection: compute.SelectionDropNulls}, `[[3, 4, 5], null, [2, 3]]`},
				{"filter emit nulls", compute.FilterOptions{NullSelection: compute.SelectionEmitNulls}, `[[3, 4, 5], null, null, [2, 3]]`},
			} {
				t.Run(tt.name, func(t *testing.T) {
					filter, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(`[true, null, true, false, true]`))
					require.NoError(t, err)
					defer filter.Release()
					out, err := compute.FilterArray(ctx, values, filter, tt.opts)
					require.NoError(t, err)
					defer out.Release()
					check(t, out, tt.expected)
				})
			}
		})
	}
}

func TestSelectionListViewNested(t *testing.T) {
	i32 := arrow.PrimitiveTypes.Int32
	for _, tt := range []struct {
		dt                      arrow.DataType
		values, taken, filtered string
	}{
		{
			dt:       arrow.StructOf(arrow.Field{Name: "a", Type: arrow.ListViewOf(i32), Nullable: true}),
			values:   `[{"a": [1, 2]}, null, {"a": null}, {"a": [3]}]`,
			taken:    `[{"a": [3]}, null, {"a": [1, 2]}, null]`,
			filtered: `[{"a": [1, 2]}, null, {"a": [3]}]`,
		},
		{
			dt:       arrow.ListOf(arrow.LargeListViewOf(i32)),
			values:   `[[[1, 2], null], null, [], [[], [3]]]`,
			taken:    `[[[], [3]], null, [[1, 2], null], null]`,
			filtered: `[[[1, 2], null], null, [[], [3]]]`,
		},
		{
			dt:       arrow.FixedSizeListOf(2, arrow.ListViewOf(i32)),
			values:   `[[[1, 2], null], null, [[], []], [[], [3]]]`,
			taken:    `[[[], [3]], null, [[1, 2], null], null]`,
			filtered: `[[[1, 2], null], null, [[], [3]]]`,
		},
		{
			dt:       arrow.ListViewOf(arrow.ListOf(arrow.BinaryTypes.String)),
			values:   `[[["a", "b"], null], null, [], [[], ["c"]]]`,
			taken:    `[[[], ["c"]], null, [["a", "b"], null], null]`,
			filtered: `[[["a", "b"], null], null, [[], ["c"]]]`,
		},
		{
			dt:       arrow.LargeListViewOf(arrow.StructOf(arrow.Field{Name: "a", Type: arrow.ListViewOf(i32), Nullable: true})),
			values:   `[[{"a": [1, 2]}, null], null, [], [{"a": null}, {"a": [3]}]]`,
			taken:    `[[{"a": null}, {"a": [3]}], null, [{"a": [1, 2]}, null], null]`,
			filtered: `[[{"a": [1, 2]}, null], null, [{"a": null}, {"a": [3]}]]`,
		},
	} {
		t.Run(tt.dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			fromJSON := func(dt arrow.DataType, data string) arrow.Array {
				arr, _, err := array.FromJSON(mem, dt, strings.NewReader(data))
				require.NoError(t, err)
				return arr
			}
			check := func(out arrow.Array, err error, expJSON string) {
				require.NoError(t, err)
				defer out.Release()
				expected := fromJSON(tt.dt, expJSON)
				defer expected.Release()
				require.NoError(t, array.ValidateFull(out))
				assertArraysEqual(t, expected, out)
			}

			values := fromJSON(tt.dt, tt.values)
			defer values.Release()
			indices := fromJSON(arrow.PrimitiveTypes.Int8, `[3, null, 0, 1]`)
			defer indices.Release()
			filter := fromJSON(arrow.FixedWidthTypes.Boolean, `[true, null, false, true]`)
			defer filter.Release()

			out, err := compute.TakeArray(ctx, values, indices)
			check(out, err, tt.taken)
			out, err = compute.FilterArray(ctx, values, filter, compute.FilterOptions{NullSelection: compute.SelectionEmitNulls})
			check(out, err, tt.filtered)
		})
	}
}

func TestTakeEmptyOffsetsBuffer(t *testing.T) {
	// zero-length arrays may have no offsets buffer (e.g. read from IPC)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString,
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary,
		arrow.ListOf(arrow.PrimitiveTypes.Int32), arrow.LargeListOf(arrow.PrimitiveTypes.Int32),
	} {
		t.Run(dt.String(), func(t *testing.T) {
			var data arrow.ArrayData
			if lt, ok := dt.(arrow.ListLikeType); ok {
				child := array.NewData(lt.Elem(), 0, make([]*memory.Buffer, 2), nil, 0, 0)
				defer child.Release()
				data = array.NewData(dt, 0, make([]*memory.Buffer, 2), []arrow.ArrayData{child}, 0, 0)
			} else {
				data = array.NewData(dt, 0, make([]*memory.Buffer, 3), nil, 0, 0)
			}
			defer data.Release()
			values := array.MakeFromData(data)
			defer values.Release()
			require.NoError(t, array.ValidateFull(values))

			indices := array.NewInt32Builder(mem).NewArray()
			defer indices.Release()

			ctx := compute.WithAllocator(context.Background(), mem)
			out, err := compute.TakeArray(ctx, values, indices)
			require.NoError(t, err)
			defer out.Release()
			assert.Zero(t, out.Len())
			assert.Truef(t, arrow.TypeEqual(dt, out.DataType()), "got type %s", out.DataType())
		})
	}
}
