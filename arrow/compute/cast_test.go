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

//go:build go1.18

package compute_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/apache/arrow-go/v18/internal/testing/gen"
	"github.com/apache/arrow-go/v18/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

func getScalars(inputs []compute.Datum, idx int) []scalar.Scalar {
	out := make([]scalar.Scalar, len(inputs))
	for i, in := range inputs {
		if in.Kind() == compute.KindArray {
			arr := in.(*compute.ArrayDatum).MakeArray()
			defer arr.Release()
			out[i], _ = scalar.GetScalar(arr, idx)
		} else {
			out[i] = in.(*compute.ScalarDatum).Value
		}
	}
	return out
}

func getDatums[T any](inputs []T) []compute.Datum {
	out := make([]compute.Datum, len(inputs))
	for i, in := range inputs {
		out[i] = compute.NewDatum(in)
	}
	return out
}

func assertArraysEqual(t *testing.T, expected, actual arrow.Array, opts ...array.EqualOption) bool {
	return assert.Truef(t, array.ApproxEqual(expected, actual, opts...), "expected: %s\ngot: %s", expected, actual)
}

func assertDatumsEqual(t *testing.T, expected, actual compute.Datum, opts []array.EqualOption, scalarOpts []scalar.EqualOption) {
	require.Equal(t, expected.Kind(), actual.Kind())

	switch expected.Kind() {
	case compute.KindScalar:
		want := expected.(*compute.ScalarDatum).Value
		got := actual.(*compute.ScalarDatum).Value
		assert.Truef(t, scalar.ApproxEquals(want, got, scalarOpts...), "expected: %s\ngot: %s", want, got)
	case compute.KindArray:
		want := expected.(*compute.ArrayDatum).MakeArray()
		got := actual.(*compute.ArrayDatum).MakeArray()
		assertArraysEqual(t, want, got, opts...)
		want.Release()
		got.Release()
	case compute.KindChunked:
		want := expected.(*compute.ChunkedDatum).Value
		got := actual.(*compute.ChunkedDatum).Value
		assert.Truef(t, array.ChunkedEqual(want, got), "expected: %s\ngot: %s", want, got)
	default:
		assert.Truef(t, actual.Equals(expected), "expected: %s\ngot: %s", expected, actual)
	}
}

func checkScalarNonRecursive(t *testing.T, funcName string, inputs []compute.Datum, expected compute.Datum, opts compute.FunctionOptions) {
	out, err := compute.CallFunction(context.Background(), funcName, opts, inputs...)
	assert.NoError(t, err)
	defer out.Release()
	assertDatumsEqual(t, expected, out, nil, nil)
}

func checkScalarWithScalars(t *testing.T, funcName string, inputs []scalar.Scalar, expected scalar.Scalar, opts compute.FunctionOptions) {
	datums := getDatums(inputs)
	defer func() {
		for _, s := range inputs {
			if r, ok := s.(scalar.Releasable); ok {
				r.Release()
			}
		}
		for _, d := range datums {
			d.Release()
		}
	}()
	out, err := compute.CallFunction(context.Background(), funcName, opts, datums...)
	assert.NoError(t, err)
	defer out.Release()
	if !scalar.Equals(out.(*compute.ScalarDatum).Value, expected) {
		var b strings.Builder
		b.WriteString(funcName + "(")
		for i, in := range inputs {
			if i != 0 {
				b.WriteByte(',')
			}
			b.WriteString(in.String())
		}
		b.WriteByte(')')
		b.WriteString(" = " + out.(*compute.ScalarDatum).Value.String())
		b.WriteString(" != " + expected.String())

		if !arrow.TypeEqual(out.(*compute.ScalarDatum).Type(), expected.DataType()) {
			fmt.Fprintf(&b, " (types differed: %s vs %s)",
				out.(*compute.ScalarDatum).Type(), expected.DataType())
		}
		t.Fatal(b.String())
	}
}

func checkScalar(t *testing.T, funcName string, inputs []compute.Datum, expected compute.Datum, opts compute.FunctionOptions) {
	checkScalarNonRecursive(t, funcName, inputs, expected, opts)

	if expected.Kind() == compute.KindScalar {
		return
	}

	exp := expected.(*compute.ArrayDatum).MakeArray()
	defer exp.Release()

	// check for at least 1 array, and make sure the others are of equal len
	hasArray := false
	for _, in := range inputs {
		if in.Kind() == compute.KindArray {
			assert.EqualValues(t, exp.Len(), in.(*compute.ArrayDatum).Len())
			hasArray = true
		}
	}

	require.True(t, hasArray)

	// check all the input scalars
	for i := 0; i < exp.Len(); i++ {
		e, _ := scalar.GetScalar(exp, i)
		checkScalarWithScalars(t, funcName, getScalars(inputs, i), e, opts)
		if r, ok := e.(scalar.Releasable); ok {
			r.Release()
		}
	}
}

func assertBufferSame(t *testing.T, left, right arrow.Array, idx int) {
	assert.Same(t, left.Data().Buffers()[idx], right.Data().Buffers()[idx])
}

func checkScalarUnary(t *testing.T, funcName string, input compute.Datum, exp compute.Datum, opt compute.FunctionOptions) {
	checkScalar(t, funcName, []compute.Datum{input}, exp, opt)
}

func checkCast(t *testing.T, input arrow.Array, exp arrow.Array, opts compute.CastOptions) {
	opts.ToType = exp.DataType()
	in, out := compute.NewDatum(input), compute.NewDatum(exp)
	defer in.Release()
	defer out.Release()
	checkScalarUnary(t, "cast", in, out, &opts)
}

func checkCastFails(t *testing.T, input arrow.Array, opt compute.CastOptions) {
	_, err := compute.CastArray(context.Background(), input, &opt)
	assert.ErrorIs(t, err, arrow.ErrInvalid)

	// for scalars, check that at least one of the input fails
	// since many of the tests contain a mix of passing and failing values.
	// in some cases we will want to check more precisely
	nfail := 0
	for i := 0; i < input.Len(); i++ {
		sc, _ := scalar.GetScalar(input, i)
		if r, ok := sc.(scalar.Releasable); ok {
			defer r.Release()
		}
		d := compute.NewDatum(sc)
		defer d.Release()
		out, err := compute.CastDatum(context.Background(), d, &opt)
		if err != nil {
			nfail++
		} else {
			out.Release()
		}
	}
	assert.Greater(t, nfail, 0)
}

func checkCastZeroCopy(t *testing.T, input arrow.Array, toType arrow.DataType, opts *compute.CastOptions) {
	opts.ToType = toType
	out, err := compute.CastArray(context.Background(), input, opts)
	assert.NoError(t, err)
	defer out.Release()

	assert.Len(t, out.Data().Buffers(), len(input.Data().Buffers()))
	for i := range out.Data().Buffers() {
		assertBufferSame(t, out, input, i)
	}
}

var (
	signedIntTypes = []arrow.DataType{
		arrow.PrimitiveTypes.Int8,
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Int64,
	}
	unsignedIntTypes = []arrow.DataType{
		arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Uint64,
	}
	integerTypes  = append(signedIntTypes, unsignedIntTypes...)
	floatingTypes = []arrow.DataType{
		arrow.PrimitiveTypes.Float32,
		arrow.PrimitiveTypes.Float64,
	}
	numericTypes    = append(integerTypes, floatingTypes...)
	baseBinaryTypes = []arrow.DataType{
		arrow.BinaryTypes.Binary,
		arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeString,
	}
	dictIndexTypes = integerTypes
)

type CastSuite struct {
	suite.Suite

	mem *memory.CheckedAllocator
}

func (c *CastSuite) allocateEmptyBitmap(len int) *memory.Buffer {
	buf := memory.NewResizableBuffer(c.mem)
	buf.Resize(int(bitutil.BytesForBits(int64(len))))
	return buf
}

func (c *CastSuite) maskArrayWithNullsAt(input arrow.Array, toMask []int) arrow.Array {
	masked := input.Data().(*array.Data).Copy()
	defer masked.Release()
	if masked.Buffers()[0] != nil {
		masked.Buffers()[0].Release()
	}
	masked.Buffers()[0] = c.allocateEmptyBitmap(input.Len())
	masked.SetNullN(array.UnknownNullCount)

	if original := input.NullBitmapBytes(); len(original) > 0 {
		bitutil.CopyBitmap(original, input.Data().Offset(), input.Len(), masked.Buffers()[0].Bytes(), 0)
	} else {
		bitutil.SetBitsTo(masked.Buffers()[0].Bytes(), 0, int64(input.Len()), true)
	}

	for _, i := range toMask {
		bitutil.SetBitTo(masked.Buffers()[0].Bytes(), i, false)
	}

	return array.MakeFromData(masked)
}

func (c *CastSuite) invalidUtf8Arr(dt arrow.DataType) arrow.Array {
	bldr := array.NewBinaryBuilder(c.mem, dt.(arrow.BinaryDataType))
	defer bldr.Release()

	bldr.AppendValues([][]byte{
		[]byte("Hi"),
		[]byte("olá mundo"),
		[]byte("你好世界"),
		[]byte(""),
		[]byte("\xa0\xa1"), // invalid utf8!
	}, nil)

	return bldr.NewArray()
}

type binaryBuilderAppend interface {
	array.Builder
	AppendValues([][]byte, []bool)
}

func (c *CastSuite) fixedSizeInvalidUtf8(dt arrow.DataType) arrow.Array {
	var bldr binaryBuilderAppend
	if dt.ID() == arrow.FIXED_SIZE_BINARY {
		c.Require().Equal(3, dt.(*arrow.FixedSizeBinaryType).ByteWidth)
		bldr = array.NewFixedSizeBinaryBuilder(c.mem, dt.(*arrow.FixedSizeBinaryType))
	} else {
		bldr = array.NewBinaryBuilder(c.mem, dt.(arrow.BinaryDataType))
	}

	defer bldr.Release()

	bldr.AppendValues([][]byte{
		[]byte("Hi!"),
		[]byte("lá"),
		[]byte("你"),
		[]byte("   "),
		[]byte("\xa0\xa1\xa2"), // invalid utf8!
	}, nil)

	return bldr.NewArray()
}

func (c *CastSuite) SetupTest() {
	c.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
}

func (c *CastSuite) TearDownTest() {
	c.mem.AssertSize(c.T(), 0)
}

func (c *CastSuite) TestCanCast() {
	expectCanCast := func(from arrow.DataType, toSet []arrow.DataType, expected bool) {
		for _, to := range toSet {
			c.Equalf(expected, compute.CanCast(from, to), "CanCast from: %s, to: %s, expected: %t",
				from, to, expected)
		}
	}

	canCast := func(from arrow.DataType, toSet []arrow.DataType) {
		expectCanCast(from, toSet, true)
	}

	cannotCast := func(from arrow.DataType, toSet []arrow.DataType) {
		expectCanCast(from, toSet, false)
	}

	canCast(arrow.Null, []arrow.DataType{arrow.FixedWidthTypes.Boolean})
	canCast(arrow.Null, numericTypes)
	canCast(arrow.Null, baseBinaryTypes)
	canCast(arrow.Null, []arrow.DataType{
		arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date64, arrow.FixedWidthTypes.Time32ms, arrow.FixedWidthTypes.Timestamp_s,
	})
	cannotCast(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint16, ValueType: arrow.Null}, []arrow.DataType{arrow.Null})

	canCast(arrow.FixedWidthTypes.Boolean, []arrow.DataType{arrow.FixedWidthTypes.Boolean})
	canCast(arrow.FixedWidthTypes.Boolean, numericTypes)
	canCast(arrow.FixedWidthTypes.Boolean, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
	canCast(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.FixedWidthTypes.Boolean}, []arrow.DataType{arrow.FixedWidthTypes.Boolean})

	cannotCast(arrow.FixedWidthTypes.Boolean, []arrow.DataType{arrow.Null})
	cannotCast(arrow.FixedWidthTypes.Boolean, []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary})
	cannotCast(arrow.FixedWidthTypes.Boolean, []arrow.DataType{
		arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date64, arrow.FixedWidthTypes.Time32ms, arrow.FixedWidthTypes.Timestamp_s})

	for _, from := range numericTypes {
		canCast(from, []arrow.DataType{arrow.FixedWidthTypes.Boolean})
		canCast(from, numericTypes)
		canCast(from, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
		canCast(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: from}, []arrow.DataType{from})

		cannotCast(from, []arrow.DataType{arrow.Null})
	}

	for _, from := range baseBinaryTypes {
		canCast(from, []arrow.DataType{arrow.FixedWidthTypes.Boolean})
		canCast(from, numericTypes)
		canCast(from, baseBinaryTypes)
		canCast(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int64, ValueType: from}, []arrow.DataType{from})

		// any cast which is valid for the dictionary is valid for the dictionary array
		canCast(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint32, ValueType: from}, baseBinaryTypes)
		canCast(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: from}, baseBinaryTypes)

		cannotCast(from, []arrow.DataType{arrow.Null})
	}

	for _, from := range baseBinaryTypes {
		canCast(from, []arrow.DataType{
			&arrow.Decimal32Type{Precision: 5, Scale: 2}, &arrow.Decimal64Type{Precision: 5, Scale: 2},
			&arrow.Decimal128Type{Precision: 5, Scale: 2}, &arrow.Decimal256Type{Precision: 5, Scale: 2}})
	}

	canCast(arrow.BinaryTypes.String, []arrow.DataType{arrow.FixedWidthTypes.Timestamp_ms})
	canCast(arrow.BinaryTypes.LargeString, []arrow.DataType{arrow.FixedWidthTypes.Timestamp_ns})
	// no formatting supported
	cannotCast(arrow.FixedWidthTypes.Timestamp_us, []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary})

	canCast(&arrow.FixedSizeBinaryType{ByteWidth: 3}, []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString,
		&arrow.FixedSizeBinaryType{ByteWidth: 3}})

	arrow.RegisterExtensionType(types.NewSmallintType())
	defer arrow.UnregisterExtensionType("smallint")
	canCast(types.NewSmallintType(), []arrow.DataType{arrow.PrimitiveTypes.Int16})
	canCast(types.NewSmallintType(), numericTypes) // any cast which is valid for storage is supported
	canCast(arrow.Null, []arrow.DataType{types.NewSmallintType()})

	canCast(arrow.FixedWidthTypes.Float16, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView})
	for _, from := range append([]arrow.DataType{arrow.FixedWidthTypes.Boolean,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString,
		&arrow.Decimal32Type{Precision: 5, Scale: 2}, &arrow.Decimal64Type{Precision: 5, Scale: 2},
		&arrow.Decimal128Type{Precision: 5, Scale: 2}, &arrow.Decimal256Type{Precision: 5, Scale: 2}}, numericTypes...) {
		canCast(from, []arrow.DataType{arrow.FixedWidthTypes.Float16})
	}
	canCast(arrow.FixedWidthTypes.Date32, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
	canCast(arrow.FixedWidthTypes.Date64, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
	canCast(arrow.FixedWidthTypes.Timestamp_ns, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
	canCast(arrow.FixedWidthTypes.Timestamp_us, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
	canCast(arrow.FixedWidthTypes.Time32ms, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
	canCast(arrow.FixedWidthTypes.Time64ns, []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString})
}

func (c *CastSuite) checkCastFails(dt arrow.DataType, input string, opts *compute.CastOptions) {
	inArr, _, err := array.FromJSON(c.mem, dt, strings.NewReader(input))
	require.NoError(c.T(), err)
	defer inArr.Release()

	checkCastFails(c.T(), inArr, *opts)
}

func (c *CastSuite) checkInvalidTimezoneCastFails(dt *arrow.TimestampType, opts *compute.CastOptions) {
	bldr := array.NewTimestampBuilder(c.mem, dt)
	defer bldr.Release()
	bldr.Append(0)

	inArr := bldr.NewArray()
	defer inArr.Release()
	checkCastFails(c.T(), inArr, *opts)
}

func (c *CastSuite) checkCastOpts(dtIn, dtOut arrow.DataType, inJSON, outJSON string, opts compute.CastOptions) {
	inArr, _, _ := array.FromJSON(c.mem, dtIn, strings.NewReader(inJSON))
	outArr, _, _ := array.FromJSON(c.mem, dtOut, strings.NewReader(outJSON))
	defer inArr.Release()
	defer outArr.Release()

	checkCast(c.T(), inArr, outArr, opts)
}

func (c *CastSuite) checkCast(dtIn, dtOut arrow.DataType, inJSON, outJSON string) {
	c.checkCastOpts(dtIn, dtOut, inJSON, outJSON, *compute.DefaultCastOptions(true))
}

func (c *CastSuite) checkCastArr(in arrow.Array, dtOut arrow.DataType, json string, opts compute.CastOptions) {
	outArr, _, _ := array.FromJSON(c.mem, dtOut, strings.NewReader(json))
	defer outArr.Release()
	checkCast(c.T(), in, outArr, opts)
}

func (c *CastSuite) checkCastExp(dtIn arrow.DataType, inJSON string, exp arrow.Array) {
	inArr, _, _ := array.FromJSON(c.mem, dtIn, strings.NewReader(inJSON))
	defer inArr.Release()
	checkCast(c.T(), inArr, exp, *compute.DefaultCastOptions(true))
}

func (c *CastSuite) TestNumericToBool() {
	for _, dt := range numericTypes {
		c.checkCast(dt, arrow.FixedWidthTypes.Boolean,
			`[0, null, 127, 1, 0]`, `[false, null, true, true, false]`)
	}

	// check negative numbers
	for _, dt := range []arrow.DataType{arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Float64} {
		c.checkCast(dt, arrow.FixedWidthTypes.Boolean,
			`[0, null, 127, -1, 0]`, `[false, null, true, true, false]`)
	}
}

func (c *CastSuite) TestNumericToBoolSIMDBoundaries() {
	types := []arrow.DataType{
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint64,
		arrow.PrimitiveTypes.Float32,
		arrow.PrimitiveTypes.Float64,
	}
	for _, dt := range types {
		for _, size := range []int{0, 7, 8, 9, 15, 16, 17, 31, 32, 33} {
			c.Run(fmt.Sprintf("%s/size=%d", dt, size), func() {
				builder := array.NewBuilder(c.mem, dt)
				builder.Reserve(size + 1)
				for i := 0; i <= size; i++ {
					if i%11 == 5 {
						builder.AppendNull()
						continue
					}
					value := "0"
					if i%3 != 0 {
						value = "1"
					}
					if err := builder.AppendValueFromString(value); err != nil {
						c.T().Fatal(err)
					}
				}
				base := builder.NewArray()
				builder.Release()
				input := array.NewSlice(base, 1, int64(size+1))
				base.Release()
				defer input.Release()

				expectedBuilder := array.NewBooleanBuilder(c.mem)
				for i := 1; i <= size; i++ {
					if i%11 == 5 {
						expectedBuilder.AppendNull()
					} else {
						expectedBuilder.Append(i%3 != 0)
					}
				}
				expected := expectedBuilder.NewArray()
				expectedBuilder.Release()
				defer expected.Release()

				checkCast(c.T(), input, expected, *compute.DefaultCastOptions(true))
			})
		}
	}
}

func (c *CastSuite) TestNumericToBoolSpecialValues() {
	builder := array.NewFloat64Builder(c.mem)
	builder.AppendValues([]float64{
		1,
		math.Copysign(0, -1),
		0,
		math.NaN(),
		math.Inf(1),
		math.Inf(-1),
		1,
		-1,
		0,
		1,
		math.Copysign(0, -1),
		math.NaN(),
		math.Inf(1),
		math.Inf(-1),
		0,
		-1,
		1,
	}, nil)
	input := builder.NewArray()
	builder.Release()
	defer input.Release()

	sliced := array.NewSlice(input, 1, 16)
	defer sliced.Release()

	expectedBuilder := array.NewBooleanBuilder(c.mem)
	expectedBuilder.AppendValues([]bool{
		false, false, true, true, true, true, true, false,
		true, false, true, true, true, false, true,
	}, nil)
	expected := expectedBuilder.NewArray()
	expectedBuilder.Release()
	defer expected.Release()

	checkCast(c.T(), sliced, expected, *compute.DefaultCastOptions(true))
}

func (c *CastSuite) TestNumericToBoolFloat32SpecialValues() {
	builder := array.NewFloat32Builder(c.mem)
	builder.AppendValues([]float32{
		1,
		float32(math.Copysign(0, -1)),
		0,
		float32(math.NaN()),
		float32(math.Inf(1)),
		float32(math.Inf(-1)),
		1,
		-1,
		0,
		1,
		float32(math.Copysign(0, -1)),
		float32(math.NaN()),
		float32(math.Inf(1)),
		float32(math.Inf(-1)),
		0,
		-1,
		1,
	}, nil)
	input := builder.NewArray()
	builder.Release()
	defer input.Release()

	sliced := array.NewSlice(input, 1, 16)
	defer sliced.Release()

	expectedBuilder := array.NewBooleanBuilder(c.mem)
	expectedBuilder.AppendValues([]bool{
		false, false, true, true, true, true, true, false,
		true, false, true, true, true, false, true,
	}, nil)
	expected := expectedBuilder.NewArray()
	expectedBuilder.Release()
	defer expected.Release()

	checkCast(c.T(), sliced, expected, *compute.DefaultCastOptions(true))
}

func (c *CastSuite) TestNumericToBoolChunked() {
	// The executor writes all chunks into one preallocated output, so each
	// chunk after the first starts at a non-zero output offset. The chunk
	// lengths put those offsets at bits 3, 8 and 19, and the last chunk is
	// long enough to take the SIMD path at a non-byte-aligned offset.
	chunks := []string{
		`[1, 0, 2]`,
		`[0, null, 5, 5, 0]`,
		`[1, 1, 0, null, 1, 0, 1, 1, 1, 0, 1]`,
		`[0, 1, 1, 1, 0, 0, 1, null, 1, 0]`,
	}
	expected, _, _ := array.FromJSON(c.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(`[
		true, false, true,
		false, null, true, true, false,
		true, true, false, null, true, false, true, true, true, false, true,
		false, true, true, true, false, false, true, null, true, false]`))
	defer expected.Release()
	expChunked := arrow.NewChunked(arrow.FixedWidthTypes.Boolean, []arrow.Array{expected})
	defer expChunked.Release()

	for _, dt := range numericTypes {
		c.Run(dt.String(), func() {
			arrs := make([]arrow.Array, len(chunks))
			for i, chunk := range chunks {
				arr, _, err := array.FromJSON(c.mem, dt, strings.NewReader(chunk))
				c.Require().NoError(err)
				defer arr.Release()
				arrs[i] = arr
			}
			chunked := arrow.NewChunked(dt, arrs)
			defer chunked.Release()

			in := compute.NewDatum(chunked)
			defer in.Release()
			out, err := compute.CastDatum(context.Background(), in,
				compute.SafeCastOptions(arrow.FixedWidthTypes.Boolean))
			c.Require().NoError(err)
			defer out.Release()
			assertDatumsEqual(c.T(), &compute.ChunkedDatum{Value: expChunked}, out, nil, nil)
		})
	}
}

func (c *CastSuite) StringToBool() {
	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.checkCast(dt, arrow.FixedWidthTypes.Boolean,
			`["False", null, "true", "True", "false"]`, `[false, null, true, true, false]`)

		c.checkCast(dt, arrow.FixedWidthTypes.Boolean,
			`["0", null, "1", "1", "0"]`, `[false, null, true, true, false]`)

		opts := compute.NewCastOptions(arrow.FixedWidthTypes.Boolean, true)
		c.checkCastFails(dt, `["false "]`, opts)
		c.checkCastFails(dt, `["T"]`, opts)
	}
}

func (c *CastSuite) TestToIntUpcast() {
	c.checkCast(arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int32,
		`[0, null, 127, -1, 0]`, `[0, null, 127, -1, 0]`)

	c.checkCast(arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Int16,
		`[0, 100, 200, 255, 0]`, `[0, 100, 200, 255, 0]`)
}

func (c *CastSuite) TestToIntDowncastSafe() {
	// int16 to uint8 no overflow/underflow
	c.checkCast(arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint8,
		`[0, null, 200, 1, 2]`, `[0, null, 200, 1, 2]`)

	// int16 to uint8, overflow
	c.checkCastFails(arrow.PrimitiveTypes.Int16, `[0, null, 256, 0, 0]`,
		compute.NewCastOptions(arrow.PrimitiveTypes.Uint8, true))
	// and underflow
	c.checkCastFails(arrow.PrimitiveTypes.Int16, `[0, null, -1, 0, 0]`,
		compute.NewCastOptions(arrow.PrimitiveTypes.Uint8, true))

	// int32 to int16, no overflow/underflow
	c.checkCast(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int16,
		`[0, null, 2000, 1, 2]`, `[0, null, 2000, 1, 2]`)

	// int32 to int16, overflow
	c.checkCastFails(arrow.PrimitiveTypes.Int32, `[0, null, 2000, 70000, 2]`,
		compute.NewCastOptions(arrow.PrimitiveTypes.Int16, true))

	// and underflow
	c.checkCastFails(arrow.PrimitiveTypes.Int32, `[0, null, 2000, -70000, 2]`,
		compute.NewCastOptions(arrow.PrimitiveTypes.Int16, true))

	c.checkCastFails(arrow.PrimitiveTypes.Int32, `[0, null, 2000, -70000, 2]`,
		compute.NewCastOptions(arrow.PrimitiveTypes.Uint8, true))

}

func (c *CastSuite) TestIntegerSignedToUnsigned() {
	i32s, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[-2147483648, null, -1, 65535, 2147483647]`))
	defer i32s.Release()

	// same width
	checkCastFails(c.T(), i32s, *compute.NewCastOptions(arrow.PrimitiveTypes.Uint32, true))
	// wider
	checkCastFails(c.T(), i32s, *compute.NewCastOptions(arrow.PrimitiveTypes.Uint64, true))
	// narrower
	checkCastFails(c.T(), i32s, *compute.NewCastOptions(arrow.PrimitiveTypes.Uint16, true))

	var options compute.CastOptions
	options.AllowIntOverflow = true

	u32s, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Uint32,
		strings.NewReader(`[2147483648, null, 4294967295, 65535, 2147483647]`))
	defer u32s.Release()
	checkCast(c.T(), i32s, u32s, options)

	u64s, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Uint64,
		strings.NewReader(`[18446744071562067968, null, 18446744073709551615, 65535, 2147483647]`))
	defer u64s.Release()
	checkCast(c.T(), i32s, u64s, options)

	// fail because of overflow, instead of underflow
	i32s, _, _ = array.FromJSON(c.mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, null, 0, 65536, 2147483647]`))
	defer i32s.Release()
	checkCastFails(c.T(), i32s, *compute.NewCastOptions(arrow.PrimitiveTypes.Uint16, true))

	u16s, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Uint16, strings.NewReader(`[0, null, 0, 0, 65535]`))
	defer u16s.Release()
	checkCast(c.T(), i32s, u16s, options)
}

func (c *CastSuite) TestIntegerUnsignedToSigned() {
	u32s, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Uint32, strings.NewReader(`[4294967295, null, 0, 32768]`))
	defer u32s.Release()
	// same width
	checkCastFails(c.T(), u32s, *compute.SafeCastOptions(arrow.PrimitiveTypes.Int32))

	// narrower
	checkCastFails(c.T(), u32s, *compute.SafeCastOptions(arrow.PrimitiveTypes.Int16))
	sl := array.NewSlice(u32s, 1, int64(u32s.Len()))
	defer sl.Release()
	checkCastFails(c.T(), sl, *compute.SafeCastOptions(arrow.PrimitiveTypes.Int16))

	var opts compute.CastOptions
	opts.AllowIntOverflow = true
	c.checkCastArr(u32s, arrow.PrimitiveTypes.Int32, `[-1, null, 0, 32768]`, opts)
	c.checkCastArr(u32s, arrow.PrimitiveTypes.Int64, `[4294967295, null, 0, 32768]`, opts)
	c.checkCastArr(u32s, arrow.PrimitiveTypes.Int16, `[-1, null, 0, -32768]`, opts)
}

func (c *CastSuite) TestToIntDowncastUnsafe() {
	opts := compute.CastOptions{AllowIntOverflow: true}
	c.checkCastOpts(arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint8,
		`[0, null, 200, 1, 2]`, `[0, null, 200, 1, 2]`, opts)

	c.checkCastOpts(arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint8,
		`[0, null, 256, 1, 2, -1]`, `[0, null, 0, 1, 2, 255]`, opts)

	c.checkCastOpts(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int16,
		`[0, null, 2000, 1, 2, -1]`, `[0, null, 2000, 1, 2, -1]`, opts)

	c.checkCastOpts(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int16,
		`[0, null, 2000, 70000, -70000]`, `[0, null, 2000, 4464, -4464]`, opts)
}

func (c *CastSuite) TestFloatingToInt() {
	for _, from := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64, arrow.FixedWidthTypes.Float16} {
		for _, to := range []arrow.DataType{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64} {
			// float to int no truncation
			c.checkCast(from, to, `[1.0, null, 0.0, -1.0, 5.0]`, `[1, null, 0, -1, 5]`)

			// float to int truncate error
			opts := compute.SafeCastOptions(to)
			c.checkCastFails(from, `[1.5, 0.0, null, 0.5, -1.5, 5.5]`, opts)

			// float to int truncate allowed
			opts.AllowFloatTruncate = true
			c.checkCastOpts(from, to, `[1.5, 0.0, null, 0.5, -1.5, 5.5]`, `[1, 0, null, 0, -1, 5]`, *opts)
		}
	}
}

func (c *CastSuite) TestFloatingToIntSliced() {
	// The padding starts with a null so that reading the validity bitmap from
	// bit 0 instead of the slice offset picks different slots.
	for _, pad := range []int{0, 64} {
		c.Run(fmt.Sprintf("offset=%d", pad), func() {
			build := func(vals []float64, valid []bool) arrow.Array {
				bldr := array.NewFloat64Builder(c.mem)
				defer bldr.Release()
				if pad > 0 {
					padValid := make([]bool, pad)
					for i := 1; i < pad; i++ {
						padValid[i] = true
					}
					bldr.AppendValues(make([]float64, pad), padValid)
				}
				bldr.AppendValues(vals, valid)
				return bldr.NewArray()
			}
			opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int32)

			// [1.5, 2, null] must fail like the unsliced array
			arr := build([]float64{0, 1.5, 2, 0}, []bool{false, true, true, false})
			defer arr.Release()
			sliced := array.NewSlice(arr, int64(pad+1), int64(pad+4))
			defer sliced.Release()
			checkCastFails(c.T(), sliced, *opts)

			// [2, null] with 9.5 stored under the null must not fail
			arr = build([]float64{0, 2, 9.5}, []bool{false, true, false})
			defer arr.Release()
			sliced = array.NewSlice(arr, int64(pad+1), int64(pad+3))
			defer sliced.Release()
			c.checkCastArr(sliced, arrow.PrimitiveTypes.Int32, `[2, null]`, *opts)
		})
	}
}

func (c *CastSuite) TestFloatingToIntOutOfRange() {
	// tooLarge is the smallest power of two the target can't hold. Out-of-range
	// conversions saturate on arm64, and for 32- and 64-bit targets the saturated
	// maximum rounds back to that power of two. The narrower targets are controls:
	// their maximum is exact in the input type.
	tests := []struct {
		from     arrow.DataType
		to       arrow.DataType
		tooLarge string
		inRange  string
		expected string
	}{
		{arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Int8, `128`, `[127, -128]`, `[127, -128]`},
		{arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Uint8, `256`, `[255]`, `[255]`},
		{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Int32, `2147483648`,
			`[2147483520, -2147483648]`, `[2147483520, -2147483648]`},
		{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Uint32, `4294967296`, `[4294967040]`, `[4294967040]`},
		{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Int64, `9223372036854775808`,
			`[9223371487098961920, -9223372036854775808]`, `[9223371487098961920, -9223372036854775808]`},
		{arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Int64, `9223372036854775808`,
			`[9223372036854774784, -9223372036854775808]`, `[9223372036854774784, -9223372036854775808]`},
		{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Uint64, `18446744073709551616`,
			`[18446742974197923840]`, `[18446742974197923840]`},
		{arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Uint64, `18446744073709551616`,
			`[18446744073709549568]`, `[18446744073709549568]`},
		{arrow.FixedWidthTypes.Float16, arrow.PrimitiveTypes.Int16, `32768`, `[32752, -32768]`, `[32752, -32768]`},
	}

	for _, tt := range tests {
		c.Run(tt.from.String()+" to "+tt.to.String(), func() {
			c.checkCastFails(tt.from, `[`+tt.tooLarge+`]`, compute.SafeCastOptions(tt.to))
			c.checkCastFails(tt.from, `[1, null, `+tt.tooLarge+`]`, compute.SafeCastOptions(tt.to))
			c.checkCast(tt.from, tt.to, tt.inRange, tt.expected)
		})
	}

	// float16 is compared as a float, so -0.0 casts to 0 as it does for float32 and float64.
	c.checkCast(arrow.FixedWidthTypes.Float16, arrow.PrimitiveTypes.Int32, `[-0.0]`, `[0]`)
}

func (c *CastSuite) TestFloatingToIntUnsafeSaturates() {
	targets := []struct {
		to       arrow.DataType
		min, max string
	}{
		{arrow.PrimitiveTypes.Int8, "-128", "127"},
		{arrow.PrimitiveTypes.Uint8, "0", "255"},
		{arrow.PrimitiveTypes.Int16, "-32768", "32767"},
		{arrow.PrimitiveTypes.Uint16, "0", "65535"},
		{arrow.PrimitiveTypes.Int32, "-2147483648", "2147483647"},
		{arrow.PrimitiveTypes.Uint32, "0", "4294967295"},
		{arrow.PrimitiveTypes.Int64, "-9223372036854775808", "9223372036854775807"},
		{arrow.PrimitiveTypes.Uint64, "0", "18446744073709551615"},
	}
	values := []float64{math.NaN(), math.Inf(1), math.Inf(-1), 1e300, -1e300, 7.5}

	// The array is long enough to cover vectorized blocks as well as the tail,
	// which must agree with each other.
	const n = 37
	for _, from := range []arrow.DataType{arrow.FixedWidthTypes.Float16, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64} {
		bldr := array.NewBuilder(c.mem, from)
		for i := 0; i < n; i++ {
			v := values[i%len(values)]
			switch b := bldr.(type) {
			case *array.Float16Builder:
				b.Append(float16.New(float32(v)))
			case *array.Float32Builder:
				b.Append(float32(v))
			case *array.Float64Builder:
				b.Append(v)
			}
		}
		in := bldr.NewArray()
		bldr.Release()

		for _, tt := range targets {
			c.Run(from.String()+" to "+tt.to.String(), func() {
				expected := make([]string, n)
				for i := 0; i < n; i++ {
					expected[i] = []string{"0", tt.max, tt.min, tt.max, tt.min, "7"}[i%len(values)]
				}
				c.checkCastArr(in, tt.to, "["+strings.Join(expected, ",")+"]", *compute.UnsafeCastOptions(tt.to))
			})
		}
		in.Release()
	}
}

func (c *CastSuite) TestFloat16ToFloating() {
	for _, to := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64} {
		c.checkCast(arrow.FixedWidthTypes.Float16, to, `[1.5, null, 0.0, -1.5, 5.5]`, `[1.5, null, 0.0, -1.5, 5.5]`)
	}
}

func (c *CastSuite) TestCastToFloat16() {
	f16 := arrow.FixedWidthTypes.Float16

	for _, from := range integerTypes {
		c.checkCast(from, f16, `[0, null, 1, 127]`, `[0, null, 1, 127]`)
	}
	for _, from := range []arrow.DataType{arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64} {
		c.checkCast(from, f16, `[-2048, 2048]`, `[-2048, 2048]`)
	}
	// integers past 2^11 aren't all exactly representable in float16
	for _, from := range []arrow.DataType{
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64,
	} {
		c.checkCastFails(from, `[1, null, 2049]`, compute.SafeCastOptions(f16))
		opts := compute.SafeCastOptions(f16)
		opts.AllowFloatTruncate = true
		c.checkCastOpts(from, f16, `[1, null, 2049]`, `[1, null, 2048]`, *opts)
	}

	for _, from := range floatingTypes {
		c.checkCast(from, f16, `[1.5, null, 0.0, -1.5, 5.5]`, `[1.5, null, 0.0, -1.5, 5.5]`)
	}
	c.checkCast(arrow.FixedWidthTypes.Boolean, f16, `[true, null, false]`, `[1, null, 0]`)
	for _, from := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.checkCast(from, f16, `["1.5", null, "-2", "0.25"]`, `[1.5, null, -2, 0.25]`)
		c.checkCastFails(from, `["1.5", "abc"]`, compute.SafeCastOptions(f16))
	}
	for _, from := range []arrow.DataType{
		&arrow.Decimal32Type{Precision: 5, Scale: 2}, &arrow.Decimal64Type{Precision: 5, Scale: 2},
		&arrow.Decimal128Type{Precision: 5, Scale: 2}, &arrow.Decimal256Type{Precision: 5, Scale: 2},
	} {
		c.checkCast(from, f16, `["1.50", null, "-3.25"]`, `[1.5, null, -3.25]`)
	}
}

func (c *CastSuite) TestIntToFloating() {
	for _, from := range []arrow.DataType{arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Int32} {
		two24 := `[16777216, 16777217]`
		c.checkCastFails(from, two24, compute.SafeCastOptions(arrow.PrimitiveTypes.Float32))
		one24 := `[16777216]`
		c.checkCast(from, arrow.PrimitiveTypes.Float32, one24, one24)
	}

	i64s, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int64,
		strings.NewReader(`[-9223372036854775808, -9223372036854775807, 0, 9223372036854775806,  9223372036854775807]`))
	defer i64s.Release()

	checkCastFails(c.T(), i64s, *compute.SafeCastOptions(arrow.PrimitiveTypes.Float64))
	masked := c.maskArrayWithNullsAt(i64s, []int{0, 1, 3, 4})
	defer masked.Release()
	c.checkCastArr(masked, arrow.PrimitiveTypes.Float64, `[null, null, 0, null, null]`, *compute.DefaultCastOptions(true))

	c.checkCastFails(arrow.PrimitiveTypes.Uint64, `[9007199254740992, 9007199254740993]`, compute.SafeCastOptions(arrow.PrimitiveTypes.Float64))
}

func (c *CastSuite) TestDecimal128ToInt() {
	opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int64)

	c.Run("no overflow no truncate", func() {
		for _, allowIntOverflow := range []bool{false, true} {
			c.Run(fmt.Sprintf("int_overflow=%t", allowIntOverflow), func() {
				for _, allowDecTruncate := range []bool{false, true} {
					c.Run(fmt.Sprintf("dec_truncate=%t", allowDecTruncate), func() {
						opts.AllowIntOverflow = allowIntOverflow
						opts.AllowDecimalTruncate = allowDecTruncate

						noOverflowNoTrunc, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
							strings.NewReader(`["02.0000000000", "-11.0000000000", "22.0000000000", "-121.000000000", null]`))

						c.checkCastArr(noOverflowNoTrunc, arrow.PrimitiveTypes.Int64, `[2, -11, 22, -121, null]`, *opts)
						noOverflowNoTrunc.Release()
					})
				}
			})
		}
	})

	c.Run("truncate no overflow", func() {
		for _, allowIntOverflow := range []bool{false, true} {
			c.Run("allow overflow"+strconv.FormatBool(allowIntOverflow), func() {
				opts.AllowIntOverflow = allowIntOverflow
				truncNoOverflow, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
					strings.NewReader(`["02.1000000000", "-11.0000004500", "22.0000004500", "-121.1210000000", null]`))

				opts.AllowDecimalTruncate = true
				c.checkCastArr(truncNoOverflow, arrow.PrimitiveTypes.Int64, `[2, -11, 22, -121, null]`, *opts)

				opts.AllowDecimalTruncate = false
				checkCastFails(c.T(), truncNoOverflow, *opts)
				truncNoOverflow.Release()
			})
		}
	})

	c.Run("overflow no truncate", func() {
		for _, allowDecTruncate := range []bool{false, true} {
			c.Run("allow truncate "+strconv.FormatBool(allowDecTruncate), func() {
				opts.AllowDecimalTruncate = allowDecTruncate

				overflowNoTrunc, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
					strings.NewReader(`[
						"12345678901234567890000.0000000000",
						"99999999999999999999999.0000000000",
						null]`))
				defer overflowNoTrunc.Release()
				opts.AllowIntOverflow = true
				c.checkCastArr(overflowNoTrunc, arrow.PrimitiveTypes.Int64,
					// 12345678901234567890000 % 2**64, 99999999999999999999999 % 2**64
					`[4807115922877858896, 200376420520689663, null]`, *opts)

				opts.AllowIntOverflow = false
				checkCastFails(c.T(), overflowNoTrunc, *opts)
			})
		}
	})

	c.Run("overflow and truncate", func() {
		for _, allowIntOverFlow := range []bool{false, true} {
			c.Run("allow overflow = "+strconv.FormatBool(allowIntOverFlow), func() {
				for _, allowDecTruncate := range []bool{false, true} {
					c.Run("allow truncate = "+strconv.FormatBool(allowDecTruncate), func() {
						opts.AllowIntOverflow = allowIntOverFlow
						opts.AllowDecimalTruncate = allowDecTruncate

						overflowAndTruncate, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
							strings.NewReader(`[
							"12345678901234567890000.0045345000",
							"99999999999999999999999.0000344300",
							null]`))
						defer overflowAndTruncate.Release()
						if opts.AllowIntOverflow && opts.AllowDecimalTruncate {
							c.checkCastArr(overflowAndTruncate, arrow.PrimitiveTypes.Int64,
								// 12345678901234567890000 % 2**64, 99999999999999999999999 % 2**64
								`[4807115922877858896, 200376420520689663, null]`, *opts)
						} else {
							checkCastFails(c.T(), overflowAndTruncate, *opts)
						}
					})
				}
			})
		}
	})

	c.Run("negative scale", func() {
		bldr := array.NewDecimal128Builder(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: -4})
		defer bldr.Release()

		var err error
		for _, d := range []decimal128.Num{decimal128.FromU64(1234567890000), decimal128.FromI64(-120000)} {
			d, err = d.Rescale(0, -4)
			c.Require().NoError(err)
			bldr.Append(d)
		}
		negScale := bldr.NewArray()
		defer negScale.Release()

		opts.AllowIntOverflow = true
		opts.AllowDecimalTruncate = true
		c.checkCastArr(negScale, arrow.PrimitiveTypes.Int64, `[1234567890000, -120000]`, *opts)

		pastTable := array.NewDecimal128Builder(c.mem, &arrow.Decimal128Type{Precision: 1, Scale: -39})
		defer pastTable.Release()
		pastTable.Append(decimal128.FromI64(1))
		pastTableArr := pastTable.NewArray()
		defer pastTableArr.Release()

		opts.AllowDecimalTruncate = false
		_, err = compute.CastArray(context.Background(), pastTableArr, opts)
		c.EqualError(err, "invalid: rescale data loss")
	})

	c.Run("int64 bounds inclusive", func() {
		opts.AllowIntOverflow = false
		opts.AllowDecimalTruncate = false

		atBounds, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 0},
			strings.NewReader(`["9223372036854775807", "-9223372036854775808", null]`))
		defer atBounds.Release()
		c.checkCastArr(atBounds, arrow.PrimitiveTypes.Int64,
			`[9223372036854775807, -9223372036854775808, null]`, *opts)

		beyondBounds, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 0},
			strings.NewReader(`["9223372036854775808", "-9223372036854775809"]`))
		defer beyondBounds.Release()
		checkCastFails(c.T(), beyondBounds, *opts)
	})

	c.Run("int16", func() {
		opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int16)
		dt := &arrow.Decimal128Type{Precision: 10, Scale: 0}

		c.checkCastOpts(dt, arrow.PrimitiveTypes.Int16,
			`["200", "-300", "32767", "-32768", null]`, `[200, -300, 32767, -32768, null]`, *opts)
		c.checkCastFails(dt, `["32768", "-32769"]`, opts)
	})
}

func (c *CastSuite) TestDecimal256ToInt() {
	opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int64)

	c.Run("no overflow no truncate", func() {
		for _, allowIntOverflow := range []bool{false, true} {
			c.Run(fmt.Sprintf("int_overflow=%t", allowIntOverflow), func() {
				for _, allowDecTruncate := range []bool{false, true} {
					c.Run(fmt.Sprintf("dec_truncate=%t", allowDecTruncate), func() {
						opts.AllowIntOverflow = allowIntOverflow
						opts.AllowDecimalTruncate = allowDecTruncate

						noOverflowNoTrunc, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: 10},
							strings.NewReader(`["02.0000000000", "-11.0000000000", "22.0000000000", "-121.000000000", null]`))

						c.checkCastArr(noOverflowNoTrunc, arrow.PrimitiveTypes.Int64, `[2, -11, 22, -121, null]`, *opts)
						noOverflowNoTrunc.Release()
					})
				}
			})
		}
	})

	c.Run("truncate no overflow", func() {
		for _, allowIntOverflow := range []bool{false, true} {
			c.Run("allow overflow"+strconv.FormatBool(allowIntOverflow), func() {
				opts.AllowIntOverflow = allowIntOverflow
				truncNoOverflow, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: 10},
					strings.NewReader(`["02.1000000000", "-11.0000004500", "22.0000004500", "-121.1210000000", null]`))

				opts.AllowDecimalTruncate = true
				c.checkCastArr(truncNoOverflow, arrow.PrimitiveTypes.Int64, `[2, -11, 22, -121, null]`, *opts)

				opts.AllowDecimalTruncate = false
				checkCastFails(c.T(), truncNoOverflow, *opts)
				truncNoOverflow.Release()
			})
		}
	})

	c.Run("overflow no truncate", func() {
		for _, allowDecTruncate := range []bool{false, true} {
			c.Run("allow truncate "+strconv.FormatBool(allowDecTruncate), func() {
				opts.AllowDecimalTruncate = allowDecTruncate

				overflowNoTrunc, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: 10},
					strings.NewReader(`[
						"1234567890123456789000000.0000000000",
						"9999999999999999999999999.0000000000",
						null]`))
				defer overflowNoTrunc.Release()
				opts.AllowIntOverflow = true
				c.checkCastArr(overflowNoTrunc, arrow.PrimitiveTypes.Int64,
					// 1234567890123456789000000 % 2**64, 9999999999999999999999999 % 2**64
					`[1096246371337547584, 1590897978359414783, null]`, *opts)

				opts.AllowIntOverflow = false
				checkCastFails(c.T(), overflowNoTrunc, *opts)
			})
		}
	})

	c.Run("overflow and truncate", func() {
		for _, allowIntOverFlow := range []bool{false, true} {
			c.Run("allow overflow = "+strconv.FormatBool(allowIntOverFlow), func() {
				for _, allowDecTruncate := range []bool{false, true} {
					c.Run("allow truncate = "+strconv.FormatBool(allowDecTruncate), func() {
						opts.AllowIntOverflow = allowIntOverFlow
						opts.AllowDecimalTruncate = allowDecTruncate

						overflowAndTruncate, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: 10},
							strings.NewReader(`[
							"1234567890123456789000000.0045345000",
							"9999999999999999999999999.0000344300",
							null]`))
						defer overflowAndTruncate.Release()
						if opts.AllowIntOverflow && opts.AllowDecimalTruncate {
							c.checkCastArr(overflowAndTruncate, arrow.PrimitiveTypes.Int64,
								// 1234567890123456789000000 % 2**64, 9999999999999999999999999 % 2**64
								`[1096246371337547584, 1590897978359414783, null]`, *opts)
						} else {
							checkCastFails(c.T(), overflowAndTruncate, *opts)
						}
					})
				}
			})
		}
	})

	c.Run("negative scale", func() {
		bldr := array.NewDecimal256Builder(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: -4})
		defer bldr.Release()

		var err error
		for _, d := range []decimal256.Num{decimal256.FromU64(1234567890000), decimal256.FromI64(-120000)} {
			d, err = d.Rescale(0, -4)
			c.Require().NoError(err)
			bldr.Append(d)
		}
		negScale := bldr.NewArray()
		defer negScale.Release()

		opts.AllowIntOverflow = true
		opts.AllowDecimalTruncate = true
		c.checkCastArr(negScale, arrow.PrimitiveTypes.Int64, `[1234567890000, -120000]`, *opts)
	})

	c.Run("int64 bounds inclusive", func() {
		opts.AllowIntOverflow = false
		opts.AllowDecimalTruncate = false

		atBounds, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: 0},
			strings.NewReader(`["9223372036854775807", "-9223372036854775808", null]`))
		defer atBounds.Release()
		c.checkCastArr(atBounds, arrow.PrimitiveTypes.Int64,
			`[9223372036854775807, -9223372036854775808, null]`, *opts)

		beyondBounds, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: 0},
			strings.NewReader(`["9223372036854775808", "-9223372036854775809"]`))
		defer beyondBounds.Release()
		checkCastFails(c.T(), beyondBounds, *opts)
	})

	c.Run("int16", func() {
		opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int16)
		dt := &arrow.Decimal256Type{Precision: 10, Scale: 0}

		c.checkCastOpts(dt, arrow.PrimitiveTypes.Int16,
			`["200", "-300", "32767", "-32768", null]`, `[200, -300, 32767, -32768, null]`, *opts)
		c.checkCastFails(dt, `["32768", "-32769"]`, opts)
	})
}

func (c *CastSuite) TestDecimalToIntTruncateTowardZero() {
	for _, decType := range []arrow.DataType{&arrow.Decimal128Type{Precision: 2, Scale: 1}, &arrow.Decimal256Type{Precision: 2, Scale: 1}} {
		c.Run(decType.String(), func() {
			const input = `["1.9", "-1.9", "1.5", "-1.5", "0.9", "-0.9", "1.1", "-1.1", "0.0", null]`
			c.checkCastFails(decType, input, compute.SafeCastOptions(arrow.PrimitiveTypes.Int64))
			for _, safe := range []bool{true, false} {
				c.Run("safe="+strconv.FormatBool(safe), func() {
					opts := compute.NewCastOptions(arrow.PrimitiveTypes.Int64, safe)
					opts.AllowDecimalTruncate = true
					c.checkCastOpts(decType, arrow.PrimitiveTypes.Int64, input, `[1, -1, 1, -1, 0, 0, 1, -1, 0, null]`, *opts)
				})
			}
		})
	}
}

func (c *CastSuite) TestIntegerToDecimal() {
	for _, decType := range []arrow.DataType{&arrow.Decimal128Type{Precision: 22, Scale: 2}, &arrow.Decimal256Type{Precision: 22, Scale: 2}} {
		c.Run(decType.String(), func() {
			for _, intType := range integerTypes {
				c.Run(intType.String(), func() {
					c.checkCast(intType, decType, `[0, 7, null, 100, 99]`, `["0.00", "7.00", null, "100.00", "99.00"]`)
				})
			}
		})
	}

	c.Run("extreme value", func() {
		for _, dt := range []arrow.DataType{&arrow.Decimal128Type{Precision: 19, Scale: 0}, &arrow.Decimal256Type{Precision: 19, Scale: 0}} {
			c.Run(dt.String(), func() {
				c.checkCast(arrow.PrimitiveTypes.Int64, dt,
					`[-9223372036854775808, 9223372036854775807]`, `["-9223372036854775808", "9223372036854775807"]`)
			})
		}
		for _, dt := range []arrow.DataType{&arrow.Decimal128Type{Precision: 20, Scale: 0}, &arrow.Decimal256Type{Precision: 20, Scale: 0}} {
			c.Run(dt.String(), func() {
				c.checkCast(arrow.PrimitiveTypes.Uint64, dt,
					`[0, 18446744073709551615]`, `["0", "18446744073709551615"]`)
			})
		}
	})

	c.Run("insufficient output precision", func() {
		var opts compute.CastOptions
		opts.ToType = &arrow.Decimal128Type{Precision: 5, Scale: 3}
		c.checkCastFails(arrow.PrimitiveTypes.Int8, `[0]`, &opts)

		opts.ToType = &arrow.Decimal256Type{Precision: 76, Scale: 67}
		c.checkCastFails(arrow.PrimitiveTypes.Int32, `[0]`, &opts)
	})
}

func (c *CastSuite) TestDecimal128ToDecimal128() {
	var opts compute.CastOptions

	for _, allowDecTruncate := range []bool{false, true} {
		c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
			opts.AllowDecimalTruncate = allowDecTruncate

			noTruncate, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
				strings.NewReader(`["02.0000000000", "30.0000000000", "22.0000000000", "-121.0000000000", null]`))
			expected, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 28, Scale: 10},
				strings.NewReader(`["02.", "30.", "22.", "-121.", null]`))

			defer noTruncate.Release()
			defer expected.Release()

			checkCast(c.T(), noTruncate, expected, opts)
			checkCast(c.T(), expected, noTruncate, opts)
		})
	}

	c.Run("same scale diff precision", func() {
		for _, allowDecTruncate := range []bool{false, true} {
			c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
				opts.AllowDecimalTruncate = allowDecTruncate

				d52, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 5, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))
				d42, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 4, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))

				defer d52.Release()
				defer d42.Release()

				checkCast(c.T(), d52, d42, opts)
				checkCast(c.T(), d42, d52, opts)
			})
		}
	})

	c.Run("rescale leads to trunc", func() {
		dP38S10, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
			strings.NewReader(`["-02.1234567890", "30.1234567890", null]`))
		dP28S0, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 28, Scale: 0},
			strings.NewReader(`["-02.", "30.", null]`))
		dP38S10RoundTripped, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
			strings.NewReader(`["-02.0000000000", "30.0000000000", null]`))
		defer func() {
			dP38S10.Release()
			dP28S0.Release()
			dP38S10RoundTripped.Release()
		}()

		opts.AllowDecimalTruncate = true
		checkCast(c.T(), dP38S10, dP28S0, opts)
		checkCast(c.T(), dP28S0, dP38S10RoundTripped, opts)

		opts.AllowDecimalTruncate = false
		opts.ToType = dP28S0.DataType()
		checkCastFails(c.T(), dP38S10, opts)
		_, err := compute.CastArray(context.Background(), dP38S10, &opts)
		c.EqualError(err, "invalid: rescale data loss")
		checkCast(c.T(), dP28S0, dP38S10RoundTripped, opts)
	})

	c.Run("precision loss without rescale = trunc", func() {
		d42, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 4, Scale: 2},
			strings.NewReader(`["12.34"]`))
		defer d42.Release()
		for _, dt := range []arrow.DataType{
			&arrow.Decimal128Type{Precision: 3, Scale: 2},
			&arrow.Decimal128Type{Precision: 4, Scale: 3},
			&arrow.Decimal128Type{Precision: 2, Scale: 1}} {

			opts.AllowDecimalTruncate = true
			opts.ToType = dt
			out, err := compute.CastArray(context.Background(), d42, &opts)
			out.Release()
			c.NoError(err)

			opts.AllowDecimalTruncate = false
			opts.ToType = dt
			checkCastFails(c.T(), d42, opts)
		}
	})

	c.Run("rescale overflow", func() {
		d20, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 2, Scale: 0},
			strings.NewReader(`["12", null]`))
		defer d20.Release()

		opts.AllowDecimalTruncate = false
		opts.ToType = &arrow.Decimal128Type{Precision: 38, Scale: 38}
		checkCastFails(c.T(), d20, opts)
		_, err := compute.CastArray(context.Background(), d20, &opts)
		c.EqualError(err, "invalid: rescale data loss")
	})
}

func (c *CastSuite) TestDecimal256ToDecimal256() {
	var opts compute.CastOptions

	for _, allowDecTruncate := range []bool{false, true} {
		c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
			opts.AllowDecimalTruncate = allowDecTruncate

			noTruncate, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 38, Scale: 10},
				strings.NewReader(`["02.0000000000", "30.0000000000", "22.0000000000", "-121.0000000000", null]`))
			expected, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 28, Scale: 10},
				strings.NewReader(`["02.", "30.", "22.", "-121.", null]`))

			defer noTruncate.Release()
			defer expected.Release()

			checkCast(c.T(), noTruncate, expected, opts)
			checkCast(c.T(), expected, noTruncate, opts)
		})
	}

	c.Run("same scale diff precision", func() {
		for _, allowDecTruncate := range []bool{false, true} {
			c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
				opts.AllowDecimalTruncate = allowDecTruncate

				d52, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 5, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))
				d42, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 4, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))

				defer d52.Release()
				defer d42.Release()

				checkCast(c.T(), d52, d42, opts)
				checkCast(c.T(), d42, d52, opts)
			})
		}
	})

	c.Run("rescale leads to trunc", func() {
		dP38S10, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 38, Scale: 10},
			strings.NewReader(`["-02.1234567890", "30.1234567890", null]`))
		dP28S0, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 28, Scale: 0},
			strings.NewReader(`["-02.", "30.", null]`))
		dP38S10RoundTripped, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 38, Scale: 10},
			strings.NewReader(`["-02.0000000000", "30.0000000000", null]`))
		defer func() {
			dP38S10.Release()
			dP28S0.Release()
			dP38S10RoundTripped.Release()
		}()

		opts.AllowDecimalTruncate = true
		checkCast(c.T(), dP38S10, dP28S0, opts)
		checkCast(c.T(), dP28S0, dP38S10RoundTripped, opts)

		opts.AllowDecimalTruncate = false
		opts.ToType = dP28S0.DataType()
		checkCastFails(c.T(), dP38S10, opts)
		_, err := compute.CastArray(context.Background(), dP38S10, &opts)
		c.EqualError(err, "invalid: rescale data loss")
		checkCast(c.T(), dP28S0, dP38S10RoundTripped, opts)
	})

	c.Run("precision loss without rescale = trunc", func() {
		d42, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 4, Scale: 2},
			strings.NewReader(`["12.34"]`))
		defer d42.Release()
		for _, dt := range []arrow.DataType{
			&arrow.Decimal256Type{Precision: 3, Scale: 2},
			&arrow.Decimal256Type{Precision: 4, Scale: 3},
			&arrow.Decimal256Type{Precision: 2, Scale: 1}} {

			opts.AllowDecimalTruncate = true
			opts.ToType = dt
			out, err := compute.CastArray(context.Background(), d42, &opts)
			out.Release()
			c.NoError(err)

			opts.AllowDecimalTruncate = false
			opts.ToType = dt
			checkCastFails(c.T(), d42, opts)
		}
	})
}

func (c *CastSuite) TestDecimal128ToDecimal256() {
	var opts compute.CastOptions

	for _, allowDecTruncate := range []bool{false, true} {
		c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
			opts.AllowDecimalTruncate = allowDecTruncate

			noTruncate, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
				strings.NewReader(`["02.0000000000", "30.0000000000", "22.0000000000", "-121.0000000000", null]`))
			expected, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 28, Scale: 10},
				strings.NewReader(`["02.", "30.", "22.", "-121.", null]`))

			defer noTruncate.Release()
			defer expected.Release()

			checkCast(c.T(), noTruncate, expected, opts)
		})
	}

	c.Run("same scale diff precision", func() {
		for _, allowDecTruncate := range []bool{false, true} {
			c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
				opts.AllowDecimalTruncate = allowDecTruncate

				d52, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 5, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))
				d42, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 4, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))
				d402, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 40, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))

				defer d52.Release()
				defer d42.Release()
				defer d402.Release()

				checkCast(c.T(), d52, d42, opts)
				checkCast(c.T(), d52, d402, opts)
			})
		}
	})

	c.Run("rescale leads to trunc", func() {
		d128P38S10, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 38, Scale: 10},
			strings.NewReader(`["-02.1234567890", "30.1234567890", null]`))
		d128P28S0, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 28, Scale: 0},
			strings.NewReader(`["-02.", "30.", null]`))
		d256P28S0, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 28, Scale: 0},
			strings.NewReader(`["-02.", "30.", null]`))
		d256P38S10RoundTripped, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 38, Scale: 10},
			strings.NewReader(`["-02.0000000000", "30.0000000000", null]`))
		defer func() {
			d128P38S10.Release()
			d128P28S0.Release()
			d256P28S0.Release()
			d256P38S10RoundTripped.Release()
		}()

		opts.AllowDecimalTruncate = true
		checkCast(c.T(), d128P38S10, d256P28S0, opts)
		checkCast(c.T(), d128P28S0, d256P38S10RoundTripped, opts)

		opts.AllowDecimalTruncate = false
		opts.ToType = d256P28S0.DataType()
		checkCastFails(c.T(), d128P38S10, opts)
		_, err := compute.CastArray(context.Background(), d128P38S10, &opts)
		c.EqualError(err, "invalid: rescale data loss")
		checkCast(c.T(), d128P28S0, d256P38S10RoundTripped, opts)
	})

	c.Run("precision loss without rescale = trunc", func() {
		d128P4S2, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 4, Scale: 2},
			strings.NewReader(`["12.34"]`))
		defer d128P4S2.Release()
		for _, dt := range []arrow.DataType{
			&arrow.Decimal256Type{Precision: 3, Scale: 2},
			&arrow.Decimal256Type{Precision: 4, Scale: 3},
			&arrow.Decimal256Type{Precision: 2, Scale: 1}} {

			opts.AllowDecimalTruncate = true
			opts.ToType = dt
			out, err := compute.CastArray(context.Background(), d128P4S2, &opts)
			out.Release()
			c.NoError(err)

			opts.AllowDecimalTruncate = false
			opts.ToType = dt
			checkCastFails(c.T(), d128P4S2, opts)
		}
	})
}

func (c *CastSuite) TestDecimal256ToDecimal128() {
	var opts compute.CastOptions

	for _, allowDecTruncate := range []bool{false, true} {
		c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
			opts.AllowDecimalTruncate = allowDecTruncate

			noTruncate, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 42, Scale: 10},
				strings.NewReader(`["02.0000000000", "30.0000000000", "22.0000000000", "-121.0000000000", null]`))
			expected, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 28, Scale: 0},
				strings.NewReader(`["02.", "30.", "22.", "-121.", null]`))

			defer noTruncate.Release()
			defer expected.Release()

			checkCast(c.T(), noTruncate, expected, opts)
			checkCast(c.T(), expected, noTruncate, opts)
		})
	}

	c.Run("same scale diff precision", func() {
		for _, allowDecTruncate := range []bool{false, true} {
			c.Run("decTruncate="+strconv.FormatBool(allowDecTruncate), func() {
				opts.AllowDecimalTruncate = allowDecTruncate

				dP42S2, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 42, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))
				d42, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 4, Scale: 2},
					strings.NewReader(`["12.34", "0.56"]`))

				defer dP42S2.Release()
				defer d42.Release()

				checkCast(c.T(), dP42S2, d42, opts)
				checkCast(c.T(), d42, dP42S2, opts)
			})
		}
	})

	c.Run("rescale leads to trunc", func() {
		d256P52S10, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 52, Scale: 10},
			strings.NewReader(`["-02.1234567890", "30.1234567890", null]`))
		d256P42S0, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 42, Scale: 0},
			strings.NewReader(`["-02.", "30.", null]`))
		d128P28S0, _, _ := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 28, Scale: 0},
			strings.NewReader(`["-02.", "30.", null]`))
		d128P38S10RoundTripped, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 38, Scale: 10},
			strings.NewReader(`["-02.0000000000", "30.0000000000", null]`))
		defer func() {
			d256P52S10.Release()
			d256P42S0.Release()
			d128P28S0.Release()
			d128P38S10RoundTripped.Release()
		}()

		opts.AllowDecimalTruncate = true
		checkCast(c.T(), d256P52S10, d128P28S0, opts)
		checkCast(c.T(), d256P42S0, d128P38S10RoundTripped, opts)

		opts.AllowDecimalTruncate = false
		opts.ToType = d128P28S0.DataType()
		checkCastFails(c.T(), d256P52S10, opts)
		_, err := compute.CastArray(context.Background(), d256P52S10, &opts)
		c.EqualError(err, "invalid: rescale data loss")
		checkCast(c.T(), d256P42S0, d128P38S10RoundTripped, opts)
	})

	c.Run("precision loss without rescale = trunc", func() {
		d42, _, _ := array.FromJSON(c.mem, &arrow.Decimal256Type{Precision: 4, Scale: 2},
			strings.NewReader(`["12.34"]`))
		defer d42.Release()
		for _, dt := range []arrow.DataType{
			&arrow.Decimal128Type{Precision: 3, Scale: 2},
			&arrow.Decimal128Type{Precision: 4, Scale: 3},
			&arrow.Decimal128Type{Precision: 2, Scale: 1}} {

			opts.AllowDecimalTruncate = true
			opts.ToType = dt
			out, err := compute.CastArray(context.Background(), d42, &opts)
			out.Release()
			c.NoError(err)

			opts.AllowDecimalTruncate = false
			opts.ToType = dt
			checkCastFails(c.T(), d42, opts)
		}
	})
}

func (c *CastSuite) TestNarrowDecimalToDecimal128And256() {
	inputs := []struct {
		name  string
		dt    arrow.DataType
		json  string
		want  map[int32]string
		trunc string
	}{
		{
			name: "decimal32",
			dt:   &arrow.Decimal32Type{Precision: 7, Scale: 2},
			json: `["-123.45", "0.00", "456.78", null]`,
			want: map[int32]string{
				2: `["-123.45", "0.00", "456.78", null]`,
				4: `["-123.4500", "0.0000", "456.7800", null]`,
			},
			trunc: `["-123.4", "0.0", "456.7", null]`,
		},
		{
			name: "decimal64",
			dt:   &arrow.Decimal64Type{Precision: 15, Scale: 2},
			json: `["-1234567890.12", "0.00", "9876543210.34", null]`,
			want: map[int32]string{
				2: `["-1234567890.12", "0.00", "9876543210.34", null]`,
				4: `["-1234567890.1200", "0.0000", "9876543210.3400", null]`,
			},
			trunc: `["-1234567890.1", "0.0", "9876543210.3", null]`,
		},
	}

	for _, in := range inputs {
		for _, target := range []struct {
			name    string
			newType func(p, s int32) arrow.DataType
		}{
			{"decimal128", func(p, s int32) arrow.DataType { return &arrow.Decimal128Type{Precision: p, Scale: s} }},
			{"decimal256", func(p, s int32) arrow.DataType { return &arrow.Decimal256Type{Precision: p, Scale: s} }},
		} {
			c.Run(in.name+"_to_"+target.name, func() {
				src, _, err := array.FromJSON(c.mem, in.dt, strings.NewReader(in.json))
				c.Require().NoError(err)
				defer src.Release()

				for _, scale := range []int32{2, 4} {
					toType := target.newType(20, scale)
					exp, _, err := array.FromJSON(c.mem, toType, strings.NewReader(in.want[scale]))
					c.Require().NoError(err)
					defer exp.Release()
					checkCast(c.T(), src, exp, compute.CastOptions{ToType: toType})
				}

				// Safe downscale with fractional digits fails.
				truncType := target.newType(20, 1)
				checkCastFails(c.T(), src, compute.CastOptions{ToType: truncType})

				// AllowDecimalTruncate allows downscale.
				truncExp, _, err := array.FromJSON(c.mem, truncType, strings.NewReader(in.trunc))
				c.Require().NoError(err)
				defer truncExp.Release()
				checkCast(c.T(), src, truncExp, compute.CastOptions{
					ToType:               truncType,
					AllowDecimalTruncate: true,
				})

				// Precision overflow fails when AllowDecimalTruncate is false.
				overflowType := target.newType(3, 2)
				checkCastFails(c.T(), src, compute.CastOptions{ToType: overflowType})
			})
		}
	}
}

func (c *CastSuite) TestDecimalToNarrowDecimal() {
	inputs := []struct {
		name  string
		dt    arrow.DataType
		json  string
		want  map[int32]string
		trunc string
	}{
		{
			name: "decimal32",
			dt:   &arrow.Decimal32Type{Precision: 7, Scale: 2},
			json: `["-123.45", "0.00", "456.78", null]`,
			want: map[int32]string{
				2: `["-123.45", "0.00", "456.78", null]`,
				4: `["-123.4500", "0.0000", "456.7800", null]`,
			},
			trunc: `["-123.4", "0.0", "456.7", null]`,
		},
		{
			name: "decimal64",
			dt:   &arrow.Decimal64Type{Precision: 15, Scale: 2},
			json: `["-123.45", "0.00", "456.78", null]`,
			want: map[int32]string{
				2: `["-123.45", "0.00", "456.78", null]`,
				4: `["-123.4500", "0.0000", "456.7800", null]`,
			},
			trunc: `["-123.4", "0.0", "456.7", null]`,
		},
		{
			name: "decimal128",
			dt:   &arrow.Decimal128Type{Precision: 20, Scale: 2},
			json: `["-123.45", "0.00", "456.78", null]`,
			want: map[int32]string{
				2: `["-123.45", "0.00", "456.78", null]`,
				4: `["-123.4500", "0.0000", "456.7800", null]`,
			},
			trunc: `["-123.4", "0.0", "456.7", null]`,
		},
		{
			name: "decimal256",
			dt:   &arrow.Decimal256Type{Precision: 40, Scale: 2},
			json: `["-123.45", "0.00", "456.78", null]`,
			want: map[int32]string{
				2: `["-123.45", "0.00", "456.78", null]`,
				4: `["-123.4500", "0.0000", "456.7800", null]`,
			},
			trunc: `["-123.4", "0.0", "456.7", null]`,
		},
	}

	for _, in := range inputs {
		for _, target := range []struct {
			name    string
			prec    int32
			newType func(p, s int32) arrow.DataType
		}{
			{"decimal32", 9, func(p, s int32) arrow.DataType { return &arrow.Decimal32Type{Precision: p, Scale: s} }},
			{"decimal64", 15, func(p, s int32) arrow.DataType { return &arrow.Decimal64Type{Precision: p, Scale: s} }},
		} {
			c.Run(in.name+"_to_"+target.name, func() {
				src, _, err := array.FromJSON(c.mem, in.dt, strings.NewReader(in.json))
				c.Require().NoError(err)
				defer src.Release()

				for _, scale := range []int32{2, 4} {
					toType := target.newType(target.prec, scale)
					exp, _, err := array.FromJSON(c.mem, toType, strings.NewReader(in.want[scale]))
					c.Require().NoError(err)
					defer exp.Release()
					checkCast(c.T(), src, exp, compute.CastOptions{ToType: toType})
					if scale > 2 {
						checkCast(c.T(), src, exp, compute.CastOptions{
							ToType:               toType,
							AllowDecimalTruncate: true,
						})
					}
				}

				// Safe downscale with fractional digits fails.
				truncType := target.newType(target.prec, 1)
				checkCastFails(c.T(), src, compute.CastOptions{ToType: truncType})

				// AllowDecimalTruncate allows downscale.
				truncExp, _, err := array.FromJSON(c.mem, truncType, strings.NewReader(in.trunc))
				c.Require().NoError(err)
				defer truncExp.Release()
				checkCast(c.T(), src, truncExp, compute.CastOptions{
					ToType:               truncType,
					AllowDecimalTruncate: true,
				})

				// Precision overflow fails when AllowDecimalTruncate is false.
				overflowType := target.newType(3, 2)
				checkCastFails(c.T(), src, compute.CastOptions{ToType: overflowType})
			})
		}
	}

	c.Run("downscale_into_narrow_width", func() {
		src64, _, err := array.FromJSON(c.mem, &arrow.Decimal64Type{Precision: 15, Scale: 2}, strings.NewReader(`["10000000.00", "-10000000.00"]`))
		c.Require().NoError(err)
		defer src64.Release()

		dst32 := &arrow.Decimal32Type{Precision: 9, Scale: 0}
		exp32, _, err := array.FromJSON(c.mem, dst32, strings.NewReader(`["10000000", "-10000000"]`))
		c.Require().NoError(err)
		defer exp32.Release()
		checkCast(c.T(), src64, exp32, compute.CastOptions{ToType: dst32})

		src128, _, err := array.FromJSON(c.mem, &arrow.Decimal128Type{Precision: 20, Scale: 2}, strings.NewReader(`["100000000.00", "-100000000.00"]`))
		c.Require().NoError(err)
		defer src128.Release()

		exp128To32, _, err := array.FromJSON(c.mem, dst32, strings.NewReader(`["100000000", "-100000000"]`))
		c.Require().NoError(err)
		defer exp128To32.Release()
		checkCast(c.T(), src128, exp128To32, compute.CastOptions{ToType: dst32})
	})

	c.Run("width_overflow", func() {
		cases := []struct {
			name string
			src  arrow.DataType
			json string
			dst  arrow.DataType
		}{
			{"decimal64_to_decimal32", &arrow.Decimal64Type{Precision: 15, Scale: 2}, `["10000000.00"]`, &arrow.Decimal32Type{Precision: 9, Scale: 2}},
			{"decimal64_to_decimal32_neg", &arrow.Decimal64Type{Precision: 15, Scale: 2}, `["-10000000.00"]`, &arrow.Decimal32Type{Precision: 9, Scale: 2}},
			{"decimal128_to_decimal32", &arrow.Decimal128Type{Precision: 20, Scale: 2}, `["10000000.00"]`, &arrow.Decimal32Type{Precision: 9, Scale: 2}},
			{"decimal256_to_decimal32", &arrow.Decimal256Type{Precision: 40, Scale: 2}, `["10000000.00"]`, &arrow.Decimal32Type{Precision: 9, Scale: 2}},
			{"decimal128_to_decimal64", &arrow.Decimal128Type{Precision: 25, Scale: 2}, `["10000000000000000.00"]`, &arrow.Decimal64Type{Precision: 18, Scale: 2}},
			{"decimal128_to_decimal64_neg", &arrow.Decimal128Type{Precision: 25, Scale: 2}, `["-10000000000000000.00"]`, &arrow.Decimal64Type{Precision: 18, Scale: 2}},
			{"decimal256_to_decimal64", &arrow.Decimal256Type{Precision: 40, Scale: 2}, `["10000000000000000.00"]`, &arrow.Decimal64Type{Precision: 18, Scale: 2}},
		}
		for _, tc := range cases {
			c.Run(tc.name, func() {
				src, _, err := array.FromJSON(c.mem, tc.src, strings.NewReader(tc.json))
				c.Require().NoError(err)
				defer src.Release()
				checkCastFails(c.T(), src, compute.CastOptions{ToType: tc.dst})
			})
		}
	})

	c.Run("large_scale_delta_truncate", func() {
		// Build Decimal32 with scale=9 and Decimal64 with scale=18 directly to avoid JSON formatting quirks with negative scales.
		b32 := array.NewDecimal32Builder(c.mem, &arrow.Decimal32Type{Precision: 9, Scale: 9})
		defer b32.Release()
		b32.Append(123456789)
		b32.Append(0)
		b32.AppendNull()
		src32 := b32.NewArray()
		defer src32.Release()

		// Downscale delta = 11 (> 9) -> all digits truncated to 0.
		dst32Neg := &arrow.Decimal32Type{Precision: 9, Scale: -2}
		exp32B := array.NewDecimal32Builder(c.mem, dst32Neg)
		defer exp32B.Release()
		exp32B.Append(0)
		exp32B.Append(0)
		exp32B.AppendNull()
		exp32 := exp32B.NewArray()
		defer exp32.Release()
		checkCast(c.T(), src32, exp32, compute.CastOptions{ToType: dst32Neg, AllowDecimalTruncate: true})

		// Upscale delta = 11 (> 9) with nonzero value fails cleanly.
		b32Neg := array.NewDecimal32Builder(c.mem, dst32Neg)
		defer b32Neg.Release()
		b32Neg.Append(1)
		src32Neg := b32Neg.NewArray()
		defer src32Neg.Release()
		checkCastFails(c.T(), src32Neg, compute.CastOptions{
			ToType:               &arrow.Decimal32Type{Precision: 9, Scale: 9},
			AllowDecimalTruncate: true,
		})

		// Upscale delta = 11 (> 9) with zero value succeeds.
		b32NegZero := array.NewDecimal32Builder(c.mem, dst32Neg)
		defer b32NegZero.Release()
		b32NegZero.Append(0)
		src32NegZero := b32NegZero.NewArray()
		defer src32NegZero.Release()
		exp32ZeroB := array.NewDecimal32Builder(c.mem, &arrow.Decimal32Type{Precision: 9, Scale: 9})
		defer exp32ZeroB.Release()
		exp32ZeroB.Append(0)
		exp32Zero := exp32ZeroB.NewArray()
		defer exp32Zero.Release()
		checkCast(c.T(), src32NegZero, exp32Zero, compute.CastOptions{
			ToType:               &arrow.Decimal32Type{Precision: 9, Scale: 9},
			AllowDecimalTruncate: true,
		})

		// Decimal64 downscale delta = 20 (> 18) -> 0.
		b64 := array.NewDecimal64Builder(c.mem, &arrow.Decimal64Type{Precision: 18, Scale: 18})
		defer b64.Release()
		b64.Append(123456789012345678)
		b64.Append(0)
		b64.AppendNull()
		src64 := b64.NewArray()
		defer src64.Release()

		dst64Neg := &arrow.Decimal64Type{Precision: 18, Scale: -2}
		exp64B := array.NewDecimal64Builder(c.mem, dst64Neg)
		defer exp64B.Release()
		exp64B.Append(0)
		exp64B.Append(0)
		exp64B.AppendNull()
		exp64 := exp64B.NewArray()
		defer exp64.Release()
		checkCast(c.T(), src64, exp64, compute.CastOptions{ToType: dst64Neg, AllowDecimalTruncate: true})

		// Decimal64 upscale delta = 20 (> 18) with nonzero value fails cleanly.
		b64Neg := array.NewDecimal64Builder(c.mem, dst64Neg)
		defer b64Neg.Release()
		b64Neg.Append(1)
		src64Neg := b64Neg.NewArray()
		defer src64Neg.Release()
		checkCastFails(c.T(), src64Neg, compute.CastOptions{
			ToType:               &arrow.Decimal64Type{Precision: 18, Scale: 18},
			AllowDecimalTruncate: true,
		})
	})
}

func (c *CastSuite) TestDecimalUnsafeUpscaleOverflow() {
	cases := []struct {
		name  string
		build func() arrow.Array
		to    arrow.DataType
	}{
		{
			name: "decimal32",
			build: func() arrow.Array {
				b := array.NewDecimal32Builder(c.mem, &arrow.Decimal32Type{Precision: 9, Scale: 9})
				defer b.Release()
				b.Append(1_000_000)
				return b.NewArray()
			},
			to: &arrow.Decimal32Type{Precision: 9, Scale: 13},
		},
		{
			name: "decimal64",
			build: func() arrow.Array {
				b := array.NewDecimal64Builder(c.mem, &arrow.Decimal64Type{Precision: 18, Scale: 18})
				defer b.Release()
				b.Append(100_000_000_000_000)
				return b.NewArray()
			},
			to: &arrow.Decimal64Type{Precision: 18, Scale: 24},
		},
		{
			name: "decimal128",
			build: func() arrow.Array {
				v, err := decimal128.FromString("6512884991416719738266362345", 37, 0)
				c.Require().NoError(err)
				b := array.NewDecimal128Builder(c.mem, &arrow.Decimal128Type{Precision: 37, Scale: 37})
				defer b.Release()
				b.Append(v)
				return b.NewArray()
			},
			to: &arrow.Decimal128Type{Precision: 7, Scale: 65},
		},
		{
			name: "decimal256",
			build: func() arrow.Array {
				v, err := decimal256.FromString("65128849914167197382663623456512884991416719738266362345", 76, 0)
				c.Require().NoError(err)
				b := array.NewDecimal256Builder(c.mem, &arrow.Decimal256Type{Precision: 76, Scale: 76})
				defer b.Release()
				b.Append(v)
				return b.NewArray()
			},
			to: &arrow.Decimal256Type{Precision: 76, Scale: 120},
		},
	}

	for _, tc := range cases {
		c.Run(tc.name, func() {
			src := tc.build()
			defer src.Release()

			_, err := compute.CastArray(context.Background(), src, &compute.CastOptions{
				ToType:               tc.to,
				AllowDecimalTruncate: true,
			})
			c.ErrorIs(err, arrow.ErrInvalid)
			c.Contains(err.Error(), "rescale data loss")
		})
	}
}

func (c *CastSuite) TestFloatingToDecimal() {
	for _, fltType := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64} {
		c.Run("from "+fltType.String(), func() {
			for _, decType := range []arrow.DataType{
				&arrow.Decimal32Type{Precision: 5, Scale: 2},
				&arrow.Decimal64Type{Precision: 5, Scale: 2},
				&arrow.Decimal128Type{Precision: 5, Scale: 2},
				&arrow.Decimal256Type{Precision: 5, Scale: 2},
			} {
				c.Run("to "+decType.String(), func() {
					c.checkCast(fltType, decType,
						`[0.0, null, 123.45, 123.456, 999.994]`, `["0.00", null, "123.45", "123.46", "999.99"]`)

					c.Run("overflow", func() {
						opts := compute.CastOptions{ToType: decType}
						c.checkCastFails(fltType, `[999.996]`, &opts)

						opts.AllowDecimalTruncate = true
						c.checkCastOpts(fltType, decType, `[0.0, null, 999.996, 123.45, 999.994]`,
							`["0.00", null, "0.00", "123.45", "999.99"]`, opts)
					})
				})
			}
		})
	}

	dec128 := func(prec, scale int32) arrow.DataType {
		return &arrow.Decimal128Type{Precision: prec, Scale: scale}
	}
	dec256 := func(prec, scale int32) arrow.DataType {
		return &arrow.Decimal256Type{Precision: prec, Scale: scale}
	}

	type decFunc func(int32, int32) arrow.DataType

	for _, decType := range []decFunc{dec128, dec256} {
		c.checkCast(arrow.PrimitiveTypes.Float64, decType(24, 23),
			`[1, -1, null]`, `["1.00000000000000000000000", "-1.00000000000000000000000", null]`)

		c.checkCast(arrow.PrimitiveTypes.Float64, decType(26, 18),
			`[12345678, -12345678]`, `["12345678.000000000000000000", "-12345678.000000000000000000"]`)

		// 2**64 + 2**41 (exactly representable as a float)
		c.checkCast(arrow.PrimitiveTypes.Float32, decType(20, 0),
			`[1.8446746e+19, -1.8446746e+19]`,
			`[18446746272732807168, -18446746272732807168]`)

		c.checkCast(arrow.PrimitiveTypes.Float64, decType(20, 0),
			`[1.8446744073709556e+19, -1.8446744073709556e+19]`,
			`[18446744073709555712, -18446744073709555712]`)

		c.checkCast(arrow.PrimitiveTypes.Float32, decType(20, 4),
			`[1.8446746e+15, -1.8446746e+15]`,
			`[1844674629206016.0000, -1844674629206016.0000]`)

		c.checkCast(arrow.PrimitiveTypes.Float32, decType(38, 10),
			`[1.5, -1.5, 0.1, 1e10, null]`,
			`["1.5000000000", "-1.5000000000", "0.1000000015", "10000000000.0000000000", null]`)

		c.checkCast(arrow.PrimitiveTypes.Float64, decType(20, 4),
			`[1.8446744073709556e+15, -1.8446744073709556e+15]`,
			`[1844674407370955.5000, -1844674407370955.5000]`)
	}

	c.Run("non-finite", func() {
		nonFinite := []float64{math.NaN(), math.Inf(1), math.Inf(-1)}
		inputs := make([]arrow.Array, 0, len(nonFinite)*2)
		for _, v := range nonFinite {
			b32 := array.NewFloat32Builder(c.mem)
			b32.Append(float32(v))
			arr32 := b32.NewArray()
			b32.Release()
			defer arr32.Release()
			inputs = append(inputs, arr32)

			b64 := array.NewFloat64Builder(c.mem)
			b64.Append(v)
			arr64 := b64.NewArray()
			b64.Release()
			defer arr64.Release()
			inputs = append(inputs, arr64)
		}

		for _, scale := range []int32{2, -2} {
			for _, decType := range []arrow.DataType{
				&arrow.Decimal32Type{Precision: 5, Scale: scale},
				&arrow.Decimal64Type{Precision: 5, Scale: scale},
				dec128(5, scale),
				dec256(5, scale),
			} {
				opts := *compute.SafeCastOptions(decType)
				for _, arr := range inputs {
					checkCastFails(c.T(), arr, opts)
				}
			}
		}
	})
}

func (c *CastSuite) TestDecimalToFloating() {
	for _, flt := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64} {
		c.Run(flt.String(), func() {
			for _, dec := range []arrow.DataType{
				&arrow.Decimal32Type{Precision: 5, Scale: 2},
				&arrow.Decimal64Type{Precision: 5, Scale: 2},
				&arrow.Decimal128Type{Precision: 5, Scale: 2},
				&arrow.Decimal256Type{Precision: 5, Scale: 2},
			} {
				c.Run(dec.String(), func() {
					c.checkCast(dec, flt, `["0.00", null, "123.45", "999.99"]`,
						`[0.0, null, 123.45, 999.99]`)
				})
			}
		})
	}
}

func (c *CastSuite) TestDateToString() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.checkCast(arrow.FixedWidthTypes.Date32, stype,
			`[0, null]`, `["1970-01-01", null]`)
		c.checkCast(arrow.FixedWidthTypes.Date64, stype,
			`[86400000, null]`, `["1970-01-02", null]`)
	}
}

func (c *CastSuite) TestTimeToString() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.checkCast(arrow.FixedWidthTypes.Time32s, stype, `[1, 62]`, `["00:00:01", "00:01:02"]`)
		c.checkCast(arrow.FixedWidthTypes.Time64ns, stype, `[0, 1]`, `["00:00:00.000000000", "00:00:00.000000001"]`)
	}
}

func (c *CastSuite) TestTimestampToString() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.checkCast(&arrow.TimestampType{Unit: arrow.Second}, stype,
			`[-30610224000, -5364662400]`, `["1000-01-01 00:00:00", "1800-01-01 00:00:00"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Millisecond}, stype,
			`[-30610224000000, -5364662400000]`, `["1000-01-01 00:00:00.000", "1800-01-01 00:00:00.000"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Microsecond}, stype,
			`[-30610224000000000, -5364662400000000]`, `["1000-01-01 00:00:00.000000", "1800-01-01 00:00:00.000000"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Nanosecond}, stype,
			`[-596933876543210988, 349837323456789012]`, `["1951-02-01 01:02:03.456789012", "1981-02-01 01:02:03.456789012"]`)

		for _, unit := range []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond} {
			c.checkCast(&arrow.TimestampType{Unit: unit}, stype,
				fmt.Sprintf(`[%d, %d]`, int64(math.MinInt64), int64(math.MaxInt64)),
				fmt.Sprintf(`["%d", "%d"]`, int64(math.MinInt64), int64(math.MaxInt64)))
		}
	}
}

func (c *CastSuite) TestTimestampWithZoneToString() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.checkCast(arrow.FixedWidthTypes.Timestamp_s, stype,
			`[-30610224000, -5364662400]`, `["1000-01-01 00:00:00Z", "1800-01-01 00:00:00Z"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/Phoenix"}, stype,
			`[-34226955, 1456767743]`, `["1968-11-30 13:30:45-0700", "2016-02-29 10:42:23-0700"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "America/Phoenix"}, stype,
			`[-34226955877, 1456767743456]`, `["1968-11-30 13:30:44.123-0700", "2016-02-29 10:42:23.456-0700"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "America/Phoenix"}, stype,
			`[-34226955877000, 1456767743456789]`, `["1968-11-30 13:30:44.123000-0700", "2016-02-29 10:42:23.456789-0700"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "America/Phoenix"}, stype,
			`[-34226955876543211, 1456767743456789246]`, `["1968-11-30 13:30:44.123456789-0700", "2016-02-29 10:42:23.456789246-0700"]`)

		c.checkCast(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"}, stype,
			`[-62167219200]`, `["0000-01-01 00:53:28+005328"]`)
	}
}

func (c *CastSuite) assertBinaryZeroCopy(lhs, rhs arrow.Array) {
	// null bitmap and data buffers are always zero-copied
	assertBufferSame(c.T(), lhs, rhs, 0)
	assertBufferSame(c.T(), lhs, rhs, 2)

	lOffsetByteWidth := lhs.DataType().Layout().Buffers[1].ByteWidth
	rOffsetByteWidth := rhs.DataType().Layout().Buffers[1].ByteWidth
	if lOffsetByteWidth == rOffsetByteWidth {
		assertBufferSame(c.T(), lhs, rhs, 1)
		return
	}

	offsets := make([]arrow.Array, 0, 2)
	for _, arr := range []arrow.Array{lhs, rhs} {
		length := arr.Len()
		buffer := arr.Data().Buffers()[1]

		byteWidth := arr.DataType().Layout().Buffers[1].ByteWidth
		switch byteWidth {
		case 4:
			data := array.NewData(arrow.PrimitiveTypes.Int32, length, []*memory.Buffer{nil, buffer}, nil, 0, 0)
			defer data.Release()
			i32 := array.NewInt32Data(data)
			i64, err := compute.CastArray(context.Background(), i32, compute.SafeCastOptions(arrow.PrimitiveTypes.Int64))
			c.Require().NoError(err)
			i32.Release()
			defer i64.Release()
			offsets = append(offsets, i64)
		default:
			data := array.NewData(arrow.PrimitiveTypes.Int64, length, []*memory.Buffer{nil, buffer}, nil, 0, 0)
			defer data.Release()
			i64 := array.NewInt64Data(data)
			defer i64.Release()
			offsets = append(offsets, i64)
		}
	}
	c.Truef(array.Equal(offsets[0], offsets[1]), "lhs: %s\nrhs: %s", offsets[0], offsets[1])
}

func (c *CastSuite) TestBinaryToString() {
	for _, btype := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
		c.Run(btype.String(), func() {
			for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
				c.Run(stype.String(), func() {
					// empty -> empty always works
					c.checkCast(btype, stype, `[]`, `[]`)

					invalidUtf8 := c.invalidUtf8Arr(btype)
					defer invalidUtf8.Release()

					invalidutf8Str := c.invalidUtf8Arr(stype)
					defer invalidutf8Str.Release()

					// invalid utf8 masked by a null bit is not an error
					masked := c.maskArrayWithNullsAt(invalidUtf8, []int{4})
					expMasked := c.maskArrayWithNullsAt(invalidutf8Str, []int{4})
					defer masked.Release()
					defer expMasked.Release()

					checkCast(c.T(), masked, expMasked, *compute.SafeCastOptions(stype))

					opts := compute.SafeCastOptions(stype)
					checkCastFails(c.T(), invalidUtf8, *opts)

					// override utf8 check
					opts.AllowInvalidUtf8 = true
					strs, err := compute.CastArray(context.Background(), invalidUtf8, opts)
					c.NoError(err)
					defer strs.Release()
					c.assertBinaryZeroCopy(invalidUtf8, strs)
				})
			}
		})
	}

	c.Run("fixed size binary", func() {
		fromType := &arrow.FixedSizeBinaryType{ByteWidth: 3}
		invalidUtf8Arr := c.fixedSizeInvalidUtf8(fromType)
		defer invalidUtf8Arr.Release()
		for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
			c.Run(stype.String(), func() {
				c.checkCast(fromType, stype, `[]`, `[]`)

				// invalid utf-8 masked by a null bit is not an error
				strInvalidUtf8 := c.fixedSizeInvalidUtf8(stype)
				defer strInvalidUtf8.Release()

				masked := c.maskArrayWithNullsAt(invalidUtf8Arr, []int{4})
				expMasked := c.maskArrayWithNullsAt(strInvalidUtf8, []int{4})
				defer masked.Release()
				defer expMasked.Release()

				checkCast(c.T(), masked, expMasked, *compute.SafeCastOptions(stype))

				opts := compute.SafeCastOptions(stype)
				checkCastFails(c.T(), invalidUtf8Arr, *opts)

				// override utf8 check
				opts.AllowInvalidUtf8 = true
				strs, err := compute.CastArray(context.Background(), invalidUtf8Arr, opts)
				c.NoError(err)
				defer strs.Release()

				// null buffer is not always the same if input is sliced
				assertBufferSame(c.T(), invalidUtf8Arr, strs, 0)

				c.Same(invalidUtf8Arr.Data().Buffers()[1], strs.Data().Buffers()[2])
			})
		}
	})
}

func (c *CastSuite) TestBinaryOrStringToBinary() {
	for _, fromType := range baseBinaryTypes {
		c.Run(fromType.String(), func() {
			for _, toType := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
				c.Run(toType.String(), func() {
					// empty -> empty always works
					c.checkCast(fromType, toType, `[]`, `[]`)

					invalidUtf8 := c.invalidUtf8Arr(fromType)
					defer invalidUtf8.Release()

					// invalid utf-8 is not an error for binary
					out, err := compute.CastToType(context.Background(), invalidUtf8, toType)
					c.NoError(err)
					defer out.Release()
					c.assertBinaryZeroCopy(invalidUtf8, out)

					// invalid utf-8 masked by a null is also not an erro
					invalidutf8Bin := c.invalidUtf8Arr(toType)
					defer invalidutf8Bin.Release()

					// invalid utf8 masked by a null bit is not an error
					masked := c.maskArrayWithNullsAt(invalidUtf8, []int{4})
					expMasked := c.maskArrayWithNullsAt(invalidutf8Bin, []int{4})
					defer masked.Release()
					defer expMasked.Release()

					checkCast(c.T(), masked, expMasked, *compute.SafeCastOptions(toType))
				})
			}
		})
	}

	c.Run("fixed size binary", func() {
		fromType := &arrow.FixedSizeBinaryType{ByteWidth: 3}
		invalidUtf8Arr := c.fixedSizeInvalidUtf8(fromType)
		defer invalidUtf8Arr.Release()

		checkCast(c.T(), invalidUtf8Arr, invalidUtf8Arr, *compute.DefaultCastOptions(true))
		checkCastFails(c.T(), invalidUtf8Arr, *compute.SafeCastOptions(&arrow.FixedSizeBinaryType{ByteWidth: 5}))
		for _, toType := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
			c.Run(toType.String(), func() {
				c.checkCast(fromType, toType, `[]`, `[]`)

				out, err := compute.CastToType(context.Background(), invalidUtf8Arr, toType)
				c.NoError(err)
				defer out.Release()
				assertBufferSame(c.T(), invalidUtf8Arr, out, 0)

				c.Same(invalidUtf8Arr.Data().Buffers()[1], out.Data().Buffers()[2])
			})
		}
	})
}

func (c *CastSuite) TestStringToString() {
	for _, fromType := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.Run("from "+fromType.String(), func() {
			for _, toType := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
				c.Run("to "+toType.String(), func() {
					c.checkCast(fromType, toType, `[]`, `[]`)

					invalidUtf8 := c.invalidUtf8Arr(fromType)
					defer invalidUtf8.Release()

					invalidutf8Str := c.invalidUtf8Arr(toType)
					defer invalidutf8Str.Release()

					// invalid utf8 masked by a null bit is not an error
					masked := c.maskArrayWithNullsAt(invalidUtf8, []int{4})
					expMasked := c.maskArrayWithNullsAt(invalidutf8Str, []int{4})
					defer masked.Release()
					defer expMasked.Release()

					checkCast(c.T(), masked, expMasked, *compute.SafeCastOptions(toType))

					opts := compute.SafeCastOptions(toType)
					// override utf8 check
					opts.AllowInvalidUtf8 = true
					// utf-8 is not checked by cast when the origin (utf-8) guarantees utf-8
					strs, err := compute.CastArray(context.Background(), invalidUtf8, opts)
					c.NoError(err)
					defer strs.Release()
					c.assertBinaryZeroCopy(invalidUtf8, strs)
				})
			}
		})
	}
}

// TestBinaryLikeToBinaryView covers GH-184: casting between base-binary
// (binary, large_binary, string, large_string, fixed_size_binary) and the
// view variants (binary_view, string_view). It verifies round-trip fidelity
// for both short (<=12 byte, inline) and long (out-of-line) values, across
// null bitmaps, and exercises UTF-8 validation semantics.
func (c *CastSuite) TestBinaryLikeToBinaryView() {
	const strInJSON = `["a", "short", "this is a string well over twelve bytes", "", null]`

	for _, from := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.Run("from "+from.String(), func() {
			c.Run("to string_view", func() {
				c.checkCast(from, arrow.BinaryTypes.StringView, strInJSON, strInJSON)
				c.checkCast(from, arrow.BinaryTypes.StringView, `[]`, `[]`)
			})
			c.Run("to binary_view", func() {
				exp := c.buildBinaryViewArray([][]byte{
					[]byte("a"), []byte("short"),
					[]byte("this is a string well over twelve bytes"),
					[]byte(""), nil,
				})
				defer exp.Release()

				c.checkCastExp(from, strInJSON, exp)
			})
		})
	}

	c.Run("null utf8 scalar to string_view", func() {
		in := compute.NewDatum(scalar.MakeNullScalar(arrow.BinaryTypes.String))
		defer in.Release()
		out, err := compute.CastDatum(context.Background(), in, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer out.Release()
		result := out.(*compute.ScalarDatum).Value
		c.False(result.IsValid())
		c.True(arrow.TypeEqual(arrow.BinaryTypes.StringView, result.DataType()))
	})

	const binJSON = `["aGk=", "dGhpcyBpcyBieXRlcyBiZXlvbmQgdHdlbHZlIGNoYXJz", "//4=", null]`
	for _, from := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
		c.Run("from "+from.String(), func() {
			c.Run("to binary_view", func() {
				c.checkCast(from, arrow.BinaryTypes.BinaryView, binJSON, binJSON)
			})
			c.Run("to string_view rejects invalid utf8", func() {
				invalid := c.invalidUtf8Arr(from)
				defer invalid.Release()
				_, err := compute.CastArray(context.Background(), invalid,
					compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				c.ErrorIs(err, arrow.ErrInvalid)
			})
			c.Run("to string_view allows invalid utf8 when opted in", func() {
				invalid := c.invalidUtf8Arr(from)
				defer invalid.Release()
				opts := compute.SafeCastOptions(arrow.BinaryTypes.StringView)
				opts.AllowInvalidUtf8 = true
				out, err := compute.CastArray(context.Background(), invalid, opts)
				c.NoError(err)
				defer out.Release()
				c.Equal(invalid.Len(), out.Len())
			})
		})
	}

	c.Run("from fixed_size_binary", func() {
		exp := c.buildBinaryViewArray([][]byte{[]byte("abc"), []byte("def"), nil})
		defer exp.Release()

		c.checkCastExp(&arrow.FixedSizeBinaryType{ByteWidth: 3}, `["YWJj", "ZGVm", null]`, exp)
	})
}

// TestBinaryViewToBinaryLike covers the reverse direction of GH-184:
// materializing view arrays back into contiguous binary/string arrays.
func (c *CastSuite) TestBinaryViewToBinaryLike() {
	const strJSON = `["a", "short", "this is a string well over twelve bytes", "", null]`

	for _, to := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.Run("string_view to "+to.String(), func() {
			c.checkCast(arrow.BinaryTypes.StringView, to, strJSON, strJSON)
			c.checkCast(arrow.BinaryTypes.StringView, to, `[]`, `[]`)
		})
	}

	const binJSON = `["aGk=", "dGhpcyBpcyBieXRlcyBiZXlvbmQgdHdlbHZlIGNoYXJz", "//4=", null]`
	for _, to := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
		c.Run("binary_view to "+to.String(), func() {
			c.checkCast(arrow.BinaryTypes.BinaryView, to, binJSON, binJSON)
		})
	}

	c.Run("binary_view to string rejects invalid utf8", func() {
		invalid := c.buildBinaryViewArray([][]byte{[]byte("ok"), {0xff, 0xfe}})
		defer invalid.Release()

		_, err := compute.CastArray(context.Background(), invalid,
			compute.SafeCastOptions(arrow.BinaryTypes.String))
		c.ErrorIs(err, arrow.ErrInvalid)
	})
}

func (c *CastSuite) TestBinaryToBinaryViewReleasesTemporaryResult() {
	in, _, err := array.FromJSON(c.mem, arrow.BinaryTypes.Binary, strings.NewReader(`["aGk=", "dGhpcyBpcyB0aGUgZmlyc3QgdGVzdCE=", null]`))
	c.Require().NoError(err)

	scope := memory.NewCheckedAllocatorScope(c.mem)
	ctx := exec.WithAllocator(context.Background(), c.mem)

	out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	c.Require().NoError(err)
	out.Release()
	scope.CheckSize(c.T())
	in.Release()
}

func (c *CastSuite) TestBinaryViewToBinaryReleasesTemporaryResult() {
	in := c.buildStringViewArray([]string{"a", "short", "this is a longer cast value"}, nil)

	scope := memory.NewCheckedAllocatorScope(c.mem)
	ctx := exec.WithAllocator(context.Background(), c.mem)

	out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(arrow.BinaryTypes.LargeBinary))
	c.Require().NoError(err)
	out.Release()
	scope.CheckSize(c.T())
	in.Release()
}

// TestBinaryViewToBinaryView covers cross-view casts (binary_view <->
// string_view) and identity casts. These are zero-copy except for UTF-8
// validation in the binary_view -> string_view direction.
func (c *CastSuite) TestBinaryViewToBinaryView() {
	values := [][]byte{
		[]byte("a"), []byte("short"),
		[]byte("this is a string well over twelve bytes"),
		[]byte(""), nil,
	}

	c.Run("string_view to binary_view", func() {
		in := c.buildStringViewArray([]string{"a", "short", "this is a string well over twelve bytes", "", ""}, []bool{true, true, true, true, false})
		defer in.Release()
		exp := c.buildBinaryViewArray(values)
		defer exp.Release()

		checkCast(c.T(), in, exp, *compute.DefaultCastOptions(true))
	})

	c.Run("binary_view to string_view valid utf8", func() {
		in := c.buildBinaryViewArray(values)
		defer in.Release()
		exp := c.buildStringViewArray([]string{"a", "short", "this is a string well over twelve bytes", "", ""},
			[]bool{true, true, true, true, false})
		defer exp.Release()

		checkCast(c.T(), in, exp, *compute.DefaultCastOptions(true))
	})

	c.Run("binary_view to string_view rejects invalid utf8", func() {
		invalid := c.buildBinaryViewArray([][]byte{[]byte("ok"), {0x80, 0x81}})
		defer invalid.Release()

		_, err := compute.CastArray(context.Background(), invalid,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.ErrorIs(err, arrow.ErrInvalid)
	})
}

// TestCanCastViewTypes verifies CanCast advertises the new view cast paths
// registered for GH-184.
func (c *CastSuite) TestCanCastViewTypes() {
	baseBinary := []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString,
	}
	viewTypes := []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView}

	for _, from := range baseBinary {
		for _, to := range viewTypes {
			c.Truef(compute.CanCast(from, to), "expected CanCast %s -> %s", from, to)
			c.Truef(compute.CanCast(to, from), "expected CanCast %s -> %s", to, from)
		}
	}

	for _, from := range viewTypes {
		for _, to := range viewTypes {
			c.Truef(compute.CanCast(from, to), "expected CanCast %s -> %s", from, to)
		}
	}

	c.True(compute.CanCast(&arrow.FixedSizeBinaryType{ByteWidth: 3}, arrow.BinaryTypes.BinaryView))
	c.True(compute.CanCast(&arrow.FixedSizeBinaryType{ByteWidth: 3}, arrow.BinaryTypes.StringView))
}

// TestBinaryLikeToBinaryViewLargePayload verifies that when the cast
// output's out-of-line payload would exceed the builder's default 32KB
// block size, the kernel still produces a single-data-buffer view.
func (c *CastSuite) TestBinaryLikeToBinaryViewLargePayload() {
	const (
		perValue = 200
		count    = 500 // total out-of-line = 100_000 bytes, comfortably over the 32KB block default
	)

	longStr := strings.Repeat("x", perValue)

	sb := array.NewStringBuilder(c.mem)
	defer sb.Release()
	for i := 0; i < count; i++ {
		sb.Append(longStr)
	}
	in := sb.NewArray()
	defer in.Release()

	for _, to := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView} {
		c.Run("to "+to.String(), func() {
			got, err := compute.CastArray(context.Background(), in,
				compute.SafeCastOptions(to))
			c.Require().NoError(err)
			defer got.Release()

			c.Equal(count, got.Len())
			c.LessOrEqualf(len(got.Data().Buffers()), 3,
				"expected <=3 buffers (bitmap + view headers + 1 data), got %d",
				len(got.Data().Buffers()))

			switch v := got.(type) {
			case *array.StringView:
				for i := 0; i < v.Len(); i++ {
					c.Equalf(longStr, v.Value(i), "row %d mismatch", i)
				}
			case *array.BinaryView:
				for i := 0; i < v.Len(); i++ {
					c.Equalf(longStr, string(v.Value(i)), "row %d mismatch", i)
				}
			}
		})
	}
}

// TestMultiBufferViewInput verifies casting BinaryView/StringView inputs whose
// payload spans multiple builder blocks (>32KB). View-to-binary casts
// materialize directly from all variadic data buffers, while
// BinaryView<->StringView preserves the multi-buffer layout zero-copy.
func (c *CastSuite) TestMultiBufferViewInput() {
	const (
		perValue = 200
		count    = 500 // ~100KB of non-inline payload, forces multi-buffer view
	)
	longStr := strings.Repeat("y", perValue)

	buildMultiBufferBinaryView := func() arrow.Array {
		bldr := array.NewBinaryViewBuilder(c.mem)
		defer bldr.Release()
		for i := 0; i < count; i++ {
			bldr.Append([]byte(longStr))
		}
		return bldr.NewArray()
	}

	buildMultiBufferStringView := func() arrow.Array {
		bldr := array.NewStringViewBuilder(c.mem)
		defer bldr.Release()
		for i := 0; i < count; i++ {
			bldr.Append(longStr)
		}
		return bldr.NewArray()
	}

	c.Run("binary_view input has multiple data buffers", func() {
		in := buildMultiBufferBinaryView()
		defer in.Release()
		c.Greater(len(in.Data().Buffers()), 3,
			"test precondition: input must be multi-buffer")
	})

	c.Run("string_view to utf8", func() {
		in := buildMultiBufferStringView()
		defer in.Release()

		got, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.String))
		c.Require().NoError(err)
		defer got.Release()

		sv := got.(*array.String)
		c.Equal(count, sv.Len())
		for i := 0; i < sv.Len(); i++ {
			c.Equalf(longStr, sv.Value(i), "row %d mismatch", i)
		}
	})

	c.Run("binary_view to binary", func() {
		in := buildMultiBufferBinaryView()
		defer in.Release()

		got, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.Binary))
		c.Require().NoError(err)
		defer got.Release()

		bv := got.(*array.Binary)
		c.Equal(count, bv.Len())
		for i := 0; i < bv.Len(); i++ {
			c.Equalf(longStr, string(bv.Value(i)), "row %d mismatch", i)
		}
	})

	c.Run("binary_view to string_view", func() {
		in := buildMultiBufferBinaryView()
		defer in.Release()

		got, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer got.Release()

		sv := got.(*array.StringView)
		c.Equal(count, sv.Len())
		c.Equal(len(in.Data().Buffers()), len(got.Data().Buffers()))
		c.Greater(len(got.Data().Buffers()), 3)
		for i := range in.Data().Buffers() {
			c.Same(in.Data().Buffers()[i], got.Data().Buffers()[i])
		}
		for i := 0; i < sv.Len(); i++ {
			c.Equalf(longStr, sv.Value(i), "row %d mismatch", i)
		}
	})
}

// TestNumericToStringViewLargePayload verifies that casting a
// numeric/temporal column with enough values to produce >32KB of
// non-inline formatted output must still produce a single-buffer
// string_view rather than spilling into a second overflow block.
func (c *CastSuite) TestNumericToStringViewLargePayload() {
	const count = 5000

	c.Run("int64 to string_view", func() {
		bldr := array.NewInt64Builder(c.mem)
		defer bldr.Release()
		for i := 0; i < count; i++ {
			// use large magnitudes so formatted strings are 19-20 bytes (non-inline)
			bldr.Append(int64(-9223372036854775000 + int64(i)))
		}
		in := bldr.NewArray()
		defer in.Release()

		got, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer got.Release()

		c.Equal(count, got.Len())
		c.LessOrEqualf(len(got.Data().Buffers()), 3,
			"expected <=3 buffers for string_view output, got %d",
			len(got.Data().Buffers()))
	})

	c.Run("timestamp to string_view", func() {
		tsType := &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}
		bldr := array.NewTimestampBuilder(c.mem, tsType)
		defer bldr.Release()
		for i := 0; i < count; i++ {
			bldr.Append(arrow.Timestamp(int64(1e18) + int64(i)))
		}
		in := bldr.NewArray()
		defer in.Release()

		got, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer got.Release()

		c.Equal(count, got.Len())
		c.LessOrEqualf(len(got.Data().Buffers()), 3,
			"expected <=3 buffers for string_view output, got %d",
			len(got.Data().Buffers()))
	})

	c.Run("time64 to string_view", func() {
		t64Type := &arrow.Time64Type{Unit: arrow.Nanosecond}
		bldr := array.NewTime64Builder(c.mem, t64Type)
		defer bldr.Release()
		for i := 0; i < count; i++ {
			bldr.Append(arrow.Time64(int64(86400e9-1) - int64(i)))
		}
		in := bldr.NewArray()
		defer in.Release()

		got, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer got.Release()

		c.Equal(count, got.Len())
		c.LessOrEqualf(len(got.Data().Buffers()), 3,
			"expected <=3 buffers for string_view output, got %d",
			len(got.Data().Buffers()))
	})

	// time32[ms] formats to exactly 12 bytes ("HH:MM:SS.sss") which
	// ViewHeader stores inline (size <= 12), so the inline-skip in
	// reserveFormattedData must treat 12 as inline. This is the
	// cast-level smoke test verifying the end-to-end path; the boundary
	// itself is exercised in TestReserveFormattedDataInlineViewSkip.
	// We additionally assert the output has no overflow data buffer, i.e.
	// all values stayed inline in view headers.
	c.Run("time32[ms] to string_view stays inline", func() {
		t32Type := &arrow.Time32Type{Unit: arrow.Millisecond}
		bldr := array.NewTime32Builder(c.mem, t32Type)
		defer bldr.Release()
		for i := 0; i < count; i++ {
			bldr.Append(arrow.Time32(int32(i)))
		}
		in := bldr.NewArray()
		defer in.Release()

		got, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer got.Release()

		c.Equal(count, got.Len())
		bufs := got.Data().Buffers()
		c.LessOrEqualf(len(bufs), 3,
			"expected <=3 buffers for string_view output, got %d", len(bufs))
		// All values must be inline; overflow buffer (index 2) should be
		// absent or empty.
		if len(bufs) >= 3 && bufs[2] != nil {
			c.Equalf(0, bufs[2].Len(),
				"time32[ms] values are <=12 bytes and must stay inline; "+
					"found %d bytes in overflow buffer", bufs[2].Len())
		}
	})
}

// TestChunkedMultiBufferViewInput verifies casting a *ChunkedDatum whose
// chunks are multi-buffer view arrays directly into String without coalescing.
func (c *CastSuite) TestChunkedMultiBufferViewInput() {
	const (
		perValue = 200
		count    = 500 // ~100KB non-inline payload per chunk
	)
	chunkStr1 := strings.Repeat("a", perValue)
	chunkStr2 := strings.Repeat("b", perValue)

	buildChunk := func(s string) arrow.Array {
		b := array.NewStringViewBuilder(c.mem)
		defer b.Release()
		for i := 0; i < count; i++ {
			b.Append(s)
		}
		return b.NewArray()
	}

	chunk1 := buildChunk(chunkStr1)
	defer chunk1.Release()
	chunk2 := buildChunk(chunkStr2)
	defer chunk2.Release()

	c.Greater(len(chunk1.Data().Buffers()), 3,
		"test precondition: chunk1 must be multi-buffer")
	c.Greater(len(chunk2.Data().Buffers()), 3,
		"test precondition: chunk2 must be multi-buffer")

	chunked := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{chunk1, chunk2})
	defer chunked.Release()

	in := compute.NewDatum(chunked)
	defer in.Release()

	out, err := compute.CallFunction(context.Background(), "cast",
		compute.SafeCastOptions(arrow.BinaryTypes.String), in)
	c.Require().NoError(err)
	defer out.Release()

	chunks := out.(compute.ArrayLikeDatum).Chunks()
	total := 0
	for idx, ch := range chunks {
		sv := ch.(*array.String)
		for i := 0; i < sv.Len(); i++ {
			want := chunkStr1
			if idx == 1 {
				want = chunkStr2
			}
			c.Equalf(want, sv.Value(i), "chunk %d row %d mismatch", idx, i)
		}
		total += sv.Len()
	}
	c.Equal(count*2, total)
}

// buildInt32Dictionary builds an int32-indexed *array.Dictionary from the
// given values array, indices slice, and optional per-index validity. Used
// by view-dictionary cast regression tests. Indices must be valid against
// values; the helper handles retain/release bookkeeping internally.
func (c *CastSuite) buildInt32Dictionary(values arrow.Array, indices []int32, valid []bool) *array.Dictionary {
	ibldr := array.NewInt32Builder(c.mem)
	defer ibldr.Release()
	ibldr.AppendValues(indices, valid)
	idx := ibldr.NewArray()
	defer idx.Release()

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: values.DataType(),
	}
	d := array.NewData(dictType, idx.Len(), idx.Data().Buffers(), nil,
		idx.NullN(), 0)
	d.SetDictionary(values.Data())
	da := array.NewDictionaryData(d)
	d.Release()
	return da
}

func (c *CastSuite) TestCastListOfDictionaryToStringView() {
	ctx := compute.WithAllocator(context.Background(), c.mem)
	a, b := strings.Repeat("a", 96), strings.Repeat("b", 96)
	builder := array.NewStringViewBuilder(c.mem)
	defer builder.Release()
	builder.SetBlockSize(128)
	builder.Append(a)
	builder.Append(b)
	values := builder.NewArray()
	defer values.Release()
	c.Require().Len(values.Data().Buffers(), 4)

	// The dictionary has two buffers, but its unpacked views need four.
	// Slice off the first list so the cast must also shift the offsets.
	dict := c.buildInt32Dictionary(values, []int32{0, 1, 0}, nil)
	defer dict.Release()
	offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 3}))
	defer offsets.Release()
	data := array.NewData(arrow.ListOf(dict.DataType()), 1, []*memory.Buffer{nil, offsets},
		[]arrow.ArrayData{dict.Data()}, 0, 1)
	defer data.Release()
	in := array.NewListData(data)
	defer in.Release()

	out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(arrow.ListOf(arrow.BinaryTypes.StringView)))
	c.Require().NoError(err)
	defer out.Release()
	list := out.(*array.List)
	c.Equal([]int32{0, 2}, list.Offsets())
	child := list.ListValues().(*array.StringView)
	c.Require().Len(child.Data().Buffers(), 4)
	c.Same(values.Data().Buffers()[2], child.Data().Buffers()[2])
	c.Same(values.Data().Buffers()[3], child.Data().Buffers()[3])
	c.Equal(b, child.Value(0))
	c.Equal(a, child.Value(1))
}

// TestViewDictionaryUnpackCast verifies that a cast whose input is a
// dictionary with string_view or binary_view values is handled directly
// by the view-aware unpacker rather than unpackDictionary's TakeArray
// path, which has no view kernel and would error out. Covers
// dict<string_view> -> utf8, dict<string_view> -> string_view (dict
// removal), dict<binary_view> -> binary, and null/empty preservation.
func (c *CastSuite) TestViewDictionaryUnpackCast() {

	c.Run("string_view dict to utf8", func() {
		vals := c.buildStringViewArray([]string{"foo", "bar", "baz"}, nil)
		defer vals.Release()
		dict := c.buildInt32Dictionary(vals, []int32{0, 1, 0, 2}, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.String))
		c.Require().NoError(err)
		defer out.Release()

		sv := out.(*array.String)
		c.Equal(4, sv.Len())
		c.Equal("foo", sv.Value(0))
		c.Equal("bar", sv.Value(1))
		c.Equal("foo", sv.Value(2))
		c.Equal("baz", sv.Value(3))
	})

	c.Run("string_view dict to string_view", func() {
		vals := c.buildStringViewArray([]string{"alpha", "beta"}, nil)
		defer vals.Release()
		dict := c.buildInt32Dictionary(vals, []int32{1, 0, 1}, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer out.Release()

		sv := out.(*array.StringView)
		c.Equal(3, sv.Len())
		c.Equal("beta", sv.Value(0))
		c.Equal("alpha", sv.Value(1))
		c.Equal("beta", sv.Value(2))
	})

	c.Run("binary_view dict to binary", func() {
		vals := c.buildBinaryViewArray([][]byte{[]byte("\x01\x02"), []byte("\x03")})
		defer vals.Release()
		dict := c.buildInt32Dictionary(vals, []int32{0, 1, 0}, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.Binary))
		c.Require().NoError(err)
		defer out.Release()

		bv := out.(*array.Binary)
		c.Equal(3, bv.Len())
		c.Equal([]byte("\x01\x02"), bv.Value(0))
		c.Equal([]byte("\x03"), bv.Value(1))
		c.Equal([]byte("\x01\x02"), bv.Value(2))
	})

	c.Run("string_view dict with nulls", func() {
		vals := c.buildStringViewArray([]string{"x", "y"}, nil)
		defer vals.Release()
		dict := c.buildInt32Dictionary(vals, []int32{0, 0, 1}, []bool{true, false, true})
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.String))
		c.Require().NoError(err)
		defer out.Release()

		sv := out.(*array.String)
		c.Equal(3, sv.Len())
		c.Equal(1, sv.NullN())
		c.False(sv.IsNull(0))
		c.True(sv.IsNull(1))
		c.False(sv.IsNull(2))
		c.Equal("x", sv.Value(0))
		c.Equal("y", sv.Value(2))
	})

	c.Run("string_view dict with null in values array", func() {
		vals := c.buildStringViewArray([]string{"a", "", "c"}, []bool{true, false, true})
		defer vals.Release()
		dict := c.buildInt32Dictionary(vals, []int32{0, 1, 2, 1}, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.String))
		c.Require().NoError(err)
		defer out.Release()

		sv := out.(*array.String)
		c.Equal(4, sv.Len())
		c.Equal(2, sv.NullN())
		c.Equal("a", sv.Value(0))
		c.True(sv.IsNull(1))
		c.Equal("c", sv.Value(2))
		c.True(sv.IsNull(3))
	})

	c.Run("binary_view dict with null in values array", func() {
		bldr := array.NewBinaryViewBuilder(c.mem)
		defer bldr.Release()
		bldr.Append([]byte{0x01, 0x02})
		bldr.AppendNull()
		bldr.Append([]byte{0x03})
		vals := bldr.NewArray()
		defer vals.Release()

		dict := c.buildInt32Dictionary(vals, []int32{0, 1, 2, 1}, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.Binary))
		c.Require().NoError(err)
		defer out.Release()

		bv := out.(*array.Binary)
		c.Equal(4, bv.Len())
		c.Equal(2, bv.NullN())
		c.Equal([]byte{0x01, 0x02}, bv.Value(0))
		c.True(bv.IsNull(1))
		c.Equal([]byte{0x03}, bv.Value(2))
		c.True(bv.IsNull(3))
	})

	// Two 20,000-byte entries span multiple default 32KB data buffers.
	c.Run("dict<string_view multi-buffer values> to utf8", func() {
		const valBytes = 20000
		a := strings.Repeat("a", valBytes)
		b := strings.Repeat("b", valBytes)
		vbldr := array.NewStringViewBuilder(c.mem)
		defer vbldr.Release()
		// Force two separate overflow buffers by appending values individually
		// through the default builder (no pre-reservation).
		vbldr.Append(a)
		vbldr.Append(b)
		vals := vbldr.NewArray()
		defer vals.Release()
		c.Greaterf(len(vals.Data().Buffers()), 3,
			"test precondition: dictionary values must be multi-buffer; got %d",
			len(vals.Data().Buffers()))

		dict := c.buildInt32Dictionary(vals, []int32{0, 1, 0, 1}, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.String))
		c.Require().NoError(err)
		defer out.Release()

		sv := out.(*array.String)
		c.Equal(4, sv.Len())
		c.Equal(a, sv.Value(0))
		c.Equal(b, sv.Value(1))
		c.Equal(a, sv.Value(2))
		c.Equal(b, sv.Value(3))
	})

	c.Run("list<string_view multi-buffer child> to list<utf8>", func() {
		const valBytes = 20000
		a := strings.Repeat("a", valBytes)
		b := strings.Repeat("b", valBytes)
		vbldr := array.NewStringViewBuilder(c.mem)
		defer vbldr.Release()
		vbldr.Append(a)
		vbldr.Append(b)
		vbldr.Append(a)
		vbldr.Append(b)
		values := vbldr.NewArray()
		defer values.Release()
		c.Greaterf(len(values.Data().Buffers()), 3,
			"test precondition: list values must be multi-buffer; got %d",
			len(values.Data().Buffers()))

		// Build list<string_view> with two rows: [a, b] and [a, b].
		listType := arrow.ListOf(arrow.BinaryTypes.StringView)
		offsetsBuf := memory.NewBufferBytes([]byte{
			0x00, 0x00, 0x00, 0x00,
			0x02, 0x00, 0x00, 0x00,
			0x04, 0x00, 0x00, 0x00,
		})
		listData := array.NewData(listType, 2,
			[]*memory.Buffer{nil, offsetsBuf},
			[]arrow.ArrayData{values.Data()}, 0, 0)
		defer listData.Release()
		listArr := array.MakeFromData(listData)
		defer listArr.Release()

		out, err := compute.CastArray(context.Background(), listArr,
			compute.SafeCastOptions(arrow.ListOf(arrow.BinaryTypes.String)))
		c.Require().NoError(err)
		defer out.Release()

		got := out.(*array.List)
		c.Equal(2, got.Len())
		child := got.ListValues().(*array.String)
		c.Equal(4, child.Len())
		c.Equal(a, child.Value(0))
		c.Equal(b, child.Value(1))
		c.Equal(a, child.Value(2))
		c.Equal(b, child.Value(3))
	})

	c.Run("extension<string_view multi-buffer> to utf8", func() {
		extType := types.NewStringViewExtType()
		arrow.RegisterExtensionType(extType)
		defer arrow.UnregisterExtensionType("string_view_ext")

		const valBytes = 20000
		a := strings.Repeat("a", valBytes)
		b := strings.Repeat("b", valBytes)
		vbldr := array.NewStringViewBuilder(c.mem)
		defer vbldr.Release()
		vbldr.Append(a)
		vbldr.Append(b)
		vbldr.Append(a)
		storage := vbldr.NewArray()
		defer storage.Release()
		c.Greaterf(len(storage.Data().Buffers()), 3,
			"test precondition: extension storage must be multi-buffer; got %d",
			len(storage.Data().Buffers()))

		extData := array.NewData(extType, storage.Len(), storage.Data().Buffers(),
			storage.Data().Children(), storage.NullN(), storage.Data().Offset())
		defer extData.Release()
		extArr := array.MakeFromData(extData)
		defer extArr.Release()

		out, err := compute.CastArray(context.Background(), extArr,
			compute.SafeCastOptions(arrow.BinaryTypes.String))
		c.Require().NoError(err)
		defer out.Release()

		sv := out.(*array.String)
		c.Equal(3, sv.Len())
		c.Equal(a, sv.Value(0))
		c.Equal(b, sv.Value(1))
		c.Equal(a, sv.Value(2))
	})

	c.Run("string_view dict to string_view with large non-inline payload", func() {
		const (
			valBytes = 200
			count    = 500
		)
		a := strings.Repeat("a", valBytes)
		b := strings.Repeat("b", valBytes)
		vals := c.buildStringViewArray([]string{a, b}, nil)
		defer vals.Release()

		indices := make([]int32, count)
		for i := range indices {
			indices[i] = int32(i & 1)
		}
		dict := c.buildInt32Dictionary(vals, indices, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer out.Release()

		c.LessOrEqualf(len(out.Data().Buffers()), 3,
			"expected <=3 buffers for unpacked view dictionary, got %d",
			len(out.Data().Buffers()))

		sv := out.(*array.StringView)
		c.Equal(count, sv.Len())
		c.Equal(a, sv.Value(0))
		c.Equal(b, sv.Value(1))
		c.Equal(a, sv.Value(count-2))
		c.Equal(b, sv.Value(count-1))
	})

	c.Run("binary_view dict to binary_view with large non-inline payload", func() {
		const (
			valBytes = 200
			count    = 500
		)
		a := bytes.Repeat([]byte{0xAA}, valBytes)
		b := bytes.Repeat([]byte{0xBB}, valBytes)
		vals := c.buildBinaryViewArray([][]byte{a, b})
		defer vals.Release()

		indices := make([]int32, count)
		for i := range indices {
			indices[i] = int32(i & 1)
		}
		dict := c.buildInt32Dictionary(vals, indices, nil)
		defer dict.Release()

		out, err := compute.CastArray(context.Background(), dict,
			compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
		c.Require().NoError(err)
		defer out.Release()

		c.LessOrEqualf(len(out.Data().Buffers()), 3,
			"expected <=3 buffers for unpacked binary_view dictionary, got %d",
			len(out.Data().Buffers()))

		bv := out.(*array.BinaryView)
		c.Equal(count, bv.Len())
		c.Equal(a, bv.Value(0))
		c.Equal(b, bv.Value(1))
		c.Equal(a, bv.Value(count-2))
		c.Equal(b, bv.Value(count-1))
	})
}

// TestBoolToStringViewStaysSingleBuffer verifies that boolToStringCastExec
// (which joined the numeric/temporal-to-string kernels) carries the
// matching pre-reservation path: large bool -> string_view casts must
// not allocate multiple overflow data buffers. The kernel counts exact
// formatted bytes ("true"=4, "false"=5) and pre-reserves that amount on
// the builder, so the output always has <= 3 buffers and all-true casts
// near the int32 limit are not over-rejected relative to the tight bound.
func (c *CastSuite) TestBoolToStringViewStaysSingleBuffer() {
	const count = 1 << 14

	check := func(name string, pick func(i int) bool, wantBytes int64) {
		c.Run(name, func() {
			bldr := array.NewBooleanBuilder(c.mem)
			defer bldr.Release()
			for i := 0; i < count; i++ {
				bldr.Append(pick(i))
			}
			in := bldr.NewArray()
			defer in.Release()

			out, err := compute.CastArray(context.Background(), in,
				compute.SafeCastOptions(arrow.BinaryTypes.String))
			c.Require().NoError(err)
			defer out.Release()

			c.Equal(count, out.Len())
			// Data buffer (index 2 for string) holds exactly the formatted
			// bytes, validating the exact-count payload logic.
			dataBuf := out.Data().Buffers()[2]
			c.Require().NotNil(dataBuf)
			c.Equalf(wantBytes, int64(dataBuf.Len()),
				"%s: data buffer size should equal exact formatted payload",
				name)
		})
	}
	check("all true", func(int) bool { return true }, 4*count)
	check("all false", func(int) bool { return false }, 5*count)
	check("alternating", func(i int) bool { return i%2 == 0 }, 4*(count/2)+5*(count/2))

	c.Run("string_view stays within 3 buffers", func() {
		bldr := array.NewBooleanBuilder(c.mem)
		defer bldr.Release()
		for i := 0; i < count; i++ {
			bldr.Append(i%2 == 0)
		}
		in := bldr.NewArray()
		defer in.Release()

		out, err := compute.CastArray(context.Background(), in,
			compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		c.Require().NoError(err)
		defer out.Release()

		c.LessOrEqualf(len(out.Data().Buffers()), 3,
			"expected <=3 buffers for bool->string_view, got %d",
			len(out.Data().Buffers()))
		c.Equal(count, out.Len())
	})
}

func (c *CastSuite) buildBinaryViewArray(values [][]byte) arrow.Array {
	bldr := array.NewBinaryViewBuilder(c.mem)
	defer bldr.Release()
	for _, v := range values {
		if v == nil {
			bldr.AppendNull()
			continue
		}
		bldr.Append(v)
	}
	return bldr.NewArray()
}

func (c *CastSuite) buildStringViewArray(values []string, valid []bool) arrow.Array {
	bldr := array.NewStringViewBuilder(c.mem)
	defer bldr.Release()
	bldr.AppendValues(values, valid)
	return bldr.NewArray()
}

func (c *CastSuite) TestStringToInt() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		for _, dt := range signedIntTypes {
			c.checkCast(stype, dt,
				`["0", null, "127", "-1", "0", "0x0", "0x7F"]`,
				`[0, null, 127, -1, 0, 0, 127]`)
		}

		c.checkCast(stype, arrow.PrimitiveTypes.Int32,
			`["2147483647", null, "-2147483648", "0", "0X0", "0x7FFFFFFF", "-0X1", "-0x10000000"]`,
			`[2147483647, null, -2147483648, 0, 0, 2147483647, -1, -268435456]`)

		c.checkCast(stype, arrow.PrimitiveTypes.Int64,
			`["9223372036854775807", null, "-9223372036854775808", "0", "0x0", "0x7FFFFFFFFFFFFFFf", "-0x0FFFFFFFFFFFFFFF"]`,
			`[9223372036854775807, null, -9223372036854775808, 0, 0, 9223372036854775807, -1152921504606846975]`)

		for _, dt := range unsignedIntTypes {
			c.checkCast(stype, dt, `["0", null, "127", "255", "0", "0x0", "0xff", "0X7f"]`,
				`[0, null, 127, 255, 0, 0, 255, 127]`)
		}

		c.checkCast(stype, arrow.PrimitiveTypes.Uint32,
			`["2147483647", null, "4294967295", "0", "0x0", "0x7FFFFFFf", "0xFFFFFFFF"]`,
			`[2147483647, null, 4294967295, 0, 0, 2147483647, 4294967295]`)

		c.checkCast(stype, arrow.PrimitiveTypes.Uint64,
			`["9223372036854775807", null, "18446744073709551615", "0", "0x0", "0x7FFFFFFFFFFFFFFf", "0xfFFFFFFFFFFFFFFf"]`,
			`[9223372036854775807, null, 18446744073709551615, 0, 0, 9223372036854775807, 18446744073709551615]`)

		for _, notInt8 := range []string{"z", "12 z", "128", "-129", "0.5", "0x", "0xfff", "-0xf0"} {
			c.checkCastFails(stype, `["`+notInt8+`"]`, compute.SafeCastOptions(arrow.PrimitiveTypes.Int8))
		}

		for _, notUint8 := range []string{"256", "-1", "0.5", "0x", "0x3wa", "0x123"} {
			c.checkCastFails(stype, `["`+notUint8+`"]`, compute.SafeCastOptions(arrow.PrimitiveTypes.Uint8))
		}
	}
}

func (c *CastSuite) TestStringToFloating() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		for _, dt := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64} {
			c.checkCast(stype, dt, `["0.1", null, "127.3", "1e3", "200.4", "0.5"]`,
				`[0.1, null, 127.3, 1000, 200.4, 0.5]`)

			for _, notFloat := range []string{"z"} {
				c.checkCastFails(stype, `["`+notFloat+`"]`, compute.SafeCastOptions(dt))
			}
		}
	}
}

func (c *CastSuite) TestStringToDecimal() {
	decimalType := func(id arrow.Type, prec, scale int32) arrow.DataType {
		dt, err := arrow.NewDecimalType(id, prec, scale)
		c.Require().NoError(err)
		return dt
	}
	unsafeOpts := compute.CastOptions{AllowDecimalTruncate: true}
	maxPrecision := map[arrow.Type]int32{
		arrow.DECIMAL32: 9, arrow.DECIMAL64: 18, arrow.DECIMAL128: 38, arrow.DECIMAL256: 76,
	}
	// the stored integers, to compare them without parsing or formatting a scale
	unscaled := func(arr arrow.Array) []string {
		id := arr.DataType().ID()
		data := array.NewData(decimalType(id, maxPrecision[id], 0), arr.Len(), arr.Data().Buffers(), nil, 0, 0)
		defer data.Release()
		ints := array.MakeFromData(data)
		defer ints.Release()
		out := make([]string, ints.Len())
		for i := range out {
			out[i] = ints.ValueStr(i)
		}
		return out
	}

	for _, stype := range baseBinaryTypes {
		// JSON holds binary values as base64, so build them from strings instead
		input := func(values string) arrow.Array {
			arr, _, err := array.FromJSON(c.mem, arrow.BinaryTypes.String, strings.NewReader(values))
			c.Require().NoError(err)
			defer arr.Release()
			out, err := compute.CastArray(context.Background(), arr, compute.SafeCastOptions(stype))
			c.Require().NoError(err)
			return out
		}
		check := func(dt arrow.DataType, values, expected string, opts compute.CastOptions) {
			in := input(values)
			defer in.Release()
			c.checkCastArr(in, dt, expected, opts)
		}
		checkFails := func(dt arrow.DataType, value, message string, allowTruncate bool) {
			in := input(`["1", null, "` + value + `"]`)
			defer in.Release()
			opts := compute.CastOptions{ToType: dt, AllowDecimalTruncate: allowTruncate}
			checkCastFails(c.T(), in, opts)
			_, err := compute.CastArray(context.Background(), in, &opts)
			c.ErrorContains(err, strconv.Quote(value))
			c.ErrorContains(err, message)
		}

		for _, id := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256} {
			c.Run(stype.String()+" to "+id.String(), func() {
				dt := decimalType(id, 5, 2)
				safeOpts := *compute.DefaultCastOptions(true)

				check(dt, `[]`, `[]`, safeOpts)
				check(dt, `[null, null]`, `[null, null]`, safeOpts)
				check(dt, `["0", null, "1.25", "-1.25", "+1.2", "007", "5.", ".5", "-.5", "-0", "999.99", "-999.99"]`,
					`["0.00", null, "1.25", "-1.25", "1.20", "7.00", "5.00", "0.50", "-0.50", "0.00", "999.99", "-999.99"]`, safeOpts)
				check(dt, `["1e2", "1E+2", "125e-2", "-0.0125e2", "1.50000000000000000000", "0e99", "0.000e-99"]`,
					`["100.00", "100.00", "1.25", "-1.25", "1.50", "0.00", "0.00"]`, safeOpts)

				// negative scale
				check(decimalType(id, 5, -2), `["12300", "-1.23e4", "100", "0", "9999900"]`,
					`["12300", "-12300", "100", "0", "9999900"]`, safeOpts)
				checkFails(decimalType(id, 5, -2), "12345", "would lose data", false)
				check(decimalType(id, 5, -2), `["12345", "-12399", "99"]`, `["12300", "-12300", "0"]`, unsafeOpts)

				for _, notDecimal := range []string{"", " ", " 1", "1 ", "z", "-", "+", ".", "-.", "1.2.3", "1,5", "--1",
					"e5", "1e", "1e+", "1e1.5", "1_000", "0x1", "0x1p3", "1p3", "Inf", "-inf", "NaN", "\u0661"} {
					checkFails(dt, notDecimal, "is not a valid decimal number", false)
					checkFails(dt, notDecimal, "is not a valid decimal number", true)
				}

				for _, tooPrecise := range []string{"1.255", "-0.001", "1e-3", "1e-99", "123456e-3"} {
					checkFails(dt, tooPrecise, "would lose data", false)
				}
				// extra decimals are cut off, not rounded
				check(dt, `["1.255", "-1.259", "999.999", "0.005", "-0.009", "1e-99", "123456e-3", null]`,
					`["1.25", "-1.25", "999.99", "0.00", "0.00", "0.00", "123.45", null]`, unsafeOpts)

				for _, tooLarge := range []string{"1000", "-1000", "1e3", "12345.67"} {
					checkFails(dt, tooLarge, "does not fit in "+dt.String(), false)
				}
				// without the precision check they are kept as long as the type has room
				in := input(`["12345.678", "-1e3"]`)
				defer in.Release()
				wide, err := compute.CastArray(context.Background(), in, &compute.CastOptions{ToType: dt, AllowDecimalTruncate: true})
				c.Require().NoError(err)
				defer wide.Release()
				c.Equal([]string{"1234567", "-100000"}, unscaled(wide))

				for _, noRoom := range []string{"1e80", "-1e80", "1e999999999", "1e9223372036854775807", strings.Repeat("9", 80)} {
					checkFails(dt, noRoom, "does not fit in "+dt.String(), false)
					checkFails(dt, noRoom, "does not fit in "+dt.String(), true)
				}
			})
		}

		// every digit has to survive at the largest precision
		for _, tc := range []struct {
			id      arrow.Type
			tooWide string // one more than the type can store
		}{
			{arrow.DECIMAL32, "2147483648"},
			{arrow.DECIMAL64, "9223372036854775808"},
			{arrow.DECIMAL128, "170141183460469231731687303715884105728"},
			{arrow.DECIMAL256, "57896044618658097711785492504343953926634992332820282019728792003956564819968"},
		} {
			c.Run(stype.String()+" to widest "+tc.id.String(), func() {
				prec := maxPrecision[tc.id]
				digits := strings.Repeat("1234567890", 8)[:prec-1] + "7"
				nines := strings.Repeat("9", int(prec))
				for _, scale := range []int32{0, 1, prec / 2, prec} {
					dt := decimalType(tc.id, prec, scale)
					split := prec - scale
					in := input(`["` + digits[:split] + "." + digits[split:] + `", "-` + nines + "e-" + strconv.Itoa(int(scale)) + `"]`)
					defer in.Release()
					out, err := compute.CastArray(context.Background(), in, compute.SafeCastOptions(dt))
					c.Require().NoError(err)
					defer out.Release()

					c.Equal([]string{digits, "-" + nines}, unscaled(out))
				}

				dt := decimalType(tc.id, prec, 0)
				checkFails(dt, "1"+strings.Repeat("0", int(prec)), "does not fit in "+dt.String(), false)
				checkFails(dt, tc.tooWide, "does not fit in "+dt.String(), true)
				checkFails(dt, "-"+tc.tooWide, "does not fit in "+dt.String(), true)
			})
		}
	}

	c.Run("dictionary", func() {
		dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
		c.checkCast(dt, &arrow.Decimal128Type{Precision: 5, Scale: 2}, `["1.25", null, "-3", "1.25"]`, `["1.25", null, "-3.00", "1.25"]`)
	})
}

func (c *CastSuite) TestUnsupportedInputType() {
	// casting to a supported target type, but with an unsupported
	// input for that target type.
	arr, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2, 3]`))
	defer arr.Release()

	toType := arrow.ListOf(arrow.BinaryTypes.String)
	_, err := compute.CastToType(context.Background(), arr, toType)
	c.ErrorIs(err, arrow.ErrNotImplemented)
	c.ErrorContains(err, "function 'cast_list' has no kernel matching input types (int32)")

	// test calling through the generic kernel API
	datum := compute.NewDatum(arr)
	defer datum.Release()
	_, err = compute.CallFunction(context.Background(), "cast", compute.SafeCastOptions(toType), datum)
	c.ErrorIs(err, arrow.ErrNotImplemented)
	c.ErrorContains(err, "function 'cast_list' has no kernel matching input types (int32)")
}

func (c *CastSuite) TestUnsupportedTargetType() {
	arr, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2, 3]`))
	defer arr.Release()

	toType := arrow.DenseUnionOf([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32}}, []arrow.UnionTypeCode{0})
	_, err := compute.CastToType(context.Background(), arr, toType)
	c.ErrorIs(err, arrow.ErrNotImplemented)
	c.ErrorContains(err, "unsupported cast to dense_union<a: type=int32=0> from int32")

	// test calling through the generic kernel API
	datum := compute.NewDatum(arr)
	defer datum.Release()
	_, err = compute.CallFunction(context.Background(), "cast", compute.SafeCastOptions(toType), datum)
	c.ErrorIs(err, arrow.ErrNotImplemented)
	c.ErrorContains(err, "unsupported cast to dense_union<a: type=int32=0> from int32")
}

func (c *CastSuite) checkCastSelfZeroCopy(dt arrow.DataType, json string) {
	arr, _, _ := array.FromJSON(c.mem, dt, strings.NewReader(json))
	defer arr.Release()

	checkCastZeroCopy(c.T(), arr, dt, compute.NewCastOptions(dt, true))
}

func (c *CastSuite) checkCastZeroCopy(from arrow.DataType, json string, to arrow.DataType) {
	arr, _, _ := array.FromJSON(c.mem, from, strings.NewReader(json))
	defer arr.Release()
	checkCastZeroCopy(c.T(), arr, to, compute.NewCastOptions(to, true))
}

func (c *CastSuite) TestTimestampToTimestampSimpleTimezone() {
	c.checkCast(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Etc/UTC"},
		arrow.FixedWidthTypes.Timestamp_us,
		`["2023-01-01T19:25:00.123456+00:00", null, "2023-01-01T19:25:00.123456+00:00"]`,
		`["2023-01-01T19:25:00.123456+00:00", null, "2023-01-01T19:25:00.123456+00:00"]`)
}

func (c *CastSuite) TestTimestampToTimestampTimezoneSlicedAndChunked() {
	to := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	opts := compute.SafeCastOptions(to)

	arr, _, _ := array.FromJSON(c.mem, &arrow.TimestampType{Unit: arrow.Microsecond}, strings.NewReader(`[1, 2, null, 4]`))
	defer arr.Release()
	sliced := array.NewSlice(arr, 1, 4)
	defer sliced.Release()
	c.checkCastArr(sliced, to, `[2, null, 4]`, *opts)

	chunked := arrow.NewChunked(arr.DataType(), []arrow.Array{arr, sliced})
	defer chunked.Release()
	exp, _, _ := array.FromJSON(c.mem, to, strings.NewReader(`[1, 2, null, 4, 2, null, 4]`))
	defer exp.Release()
	expChunked := arrow.NewChunked(to, []arrow.Array{exp})
	defer expChunked.Release()

	in := compute.NewDatum(chunked)
	defer in.Release()
	out, err := compute.CastDatum(context.Background(), in, opts)
	c.Require().NoError(err)
	defer out.Release()
	assertDatumsEqual(c.T(), &compute.ChunkedDatum{Value: expChunked}, out, nil, nil)
}

func (c *CastSuite) TestTimestampToTimestamp() {
	tests := []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Timestamp_ms},
		{arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Timestamp_us},
		{arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Timestamp_ns},
	}

	var opts compute.CastOptions
	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			c.checkCast(tt.coarse, tt.fine, `[0, null, 200, 1, 2]`, `[0, null, 200000, 1000, 2000]`)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, `[0, null, 200456, 1123, 2456]`, &opts)

			// with truncation allowed, divide/truncate
			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, `[0, null, 200456, 1123, 2456]`, `[0, null, 200, 1, 2]`, opts)
		})
	}

	tests = []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Timestamp_ns},
	}

	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			c.checkCast(tt.coarse, tt.fine, `[0, null, 200, 1, 2]`, `[0, null, 200000000000, 1000000000, 2000000000]`)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, `[0, null, 200456000000, 1123000000, 2456000000]`, &opts)

			// with truncation allowed, divide/truncate
			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, `[0, null, 200456000000, 1123000000, 2456000000]`, `[0, null, 200, 1, 2]`, opts)
		})
	}
}

func (c *CastSuite) TestTimestampZeroCopy() {
	for _, dt := range []arrow.DataType{arrow.FixedWidthTypes.Timestamp_s /*,  arrow.PrimitiveTypes.Int64*/} {
		c.checkCastZeroCopy(arrow.FixedWidthTypes.Timestamp_s, `[0, null, 2000, 1000, 0]`, dt)
	}

	c.checkCastZeroCopy(arrow.PrimitiveTypes.Int64, `[0, null, 2000, 1000, 0]`, arrow.FixedWidthTypes.Timestamp_s)
}

func (c *CastSuite) TestTimestampToTimestampMultiplyOverflow() {
	opts := compute.CastOptions{ToType: arrow.FixedWidthTypes.Timestamp_ns}
	// 1000-01-01, 1800-01-01, 2000-01-01, 2300-01-01, 3000-01-01
	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_s, `[-30610224000, -5364662400, 946684800, 10413792000, 32503680000]`, &opts)
}

var (
	timestampJSON = `["1970-01-01T00:00:59.123456789Z","2000-02-29T23:23:23.999999999Z",
		"1899-01-01T00:59:20.001001001Z","2033-05-18T03:33:20.000000000Z",
		"2020-01-01T01:05:05.001Z", "2019-12-31T02:10:10.002Z",
		"2019-12-30T03:15:15.003Z", "2009-12-31T04:20:20.004132Z",
		"2010-01-01T05:25:25.005321Z", "2010-01-03T06:30:30.006163Z",
		"2010-01-04T07:35:35Z", "2006-01-01T08:40:40Z", "2005-12-31T09:45:45Z",
		"2008-12-28T00:00:00Z", "2008-12-29T00:00:00Z", "2012-01-01T01:02:03Z", null]`
	timestampSecondsJSON = `["1970-01-01T00:00:59Z","2000-02-29T23:23:23Z",
		"1899-01-01T00:59:20Z","2033-05-18T03:33:20Z",
		"2020-01-01T01:05:05Z", "2019-12-31T02:10:10Z",
		"2019-12-30T03:15:15Z", "2009-12-31T04:20:20Z",
		"2010-01-01T05:25:25Z", "2010-01-03T06:30:30Z",
		"2010-01-04T07:35:35Z", "2006-01-01T08:40:40Z",
		"2005-12-31T09:45:45Z", "2008-12-28T00:00:00Z", "2008-12-29T00:00:00Z",
		"2012-01-01T01:02:03Z", null]`
	timestampSecondsNaiveJSON = `["1970-01-01T00:00:59","2000-02-29T23:23:23",
		"1899-01-01T00:59:20","2033-05-18T03:33:20",
		"2020-01-01T01:05:05", "2019-12-31T02:10:10",
		"2019-12-30T03:15:15", "2009-12-31T04:20:20",
		"2010-01-01T05:25:25", "2010-01-03T06:30:30",
		"2010-01-04T07:35:35", "2006-01-01T08:40:40",
		"2005-12-31T09:45:45", "2008-12-28", "2008-12-29",
		"2012-01-01 01:02:03", null]`
	timestampExtremeJSON = `["1677-09-20T00:00:59.123456Z", "2262-04-13T23:23:23.999999Z"]`
)

func (c *CastSuite) TestTimestampToDate() {
	stamps, _, _ := array.FromJSON(c.mem, arrow.FixedWidthTypes.Timestamp_ns, strings.NewReader(timestampJSON))
	defer stamps.Release()
	date32, _, _ := array.FromJSON(c.mem, arrow.FixedWidthTypes.Date32,
		strings.NewReader(`[
			0, 11016, -25932, 23148,
			18262, 18261, 18260, 14609,
			14610, 14612, 14613, 13149,
			13148, 14241, 14242, 15340, null
		]`))
	defer date32.Release()
	date64, _, _ := array.FromJSON(c.mem, arrow.FixedWidthTypes.Date64,
		strings.NewReader(`[
		0, 951782400000, -2240524800000, 1999987200000,
		1577836800000, 1577750400000, 1577664000000, 1262217600000,
		1262304000000, 1262476800000, 1262563200000, 1136073600000,
		1135987200000, 1230422400000, 1230508800000, 1325376000000, null]`))
	defer date64.Release()

	checkCast(c.T(), stamps, date32, *compute.DefaultCastOptions(true))
	checkCast(c.T(), stamps, date64, *compute.DefaultCastOptions(true))
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Date32,
		timestampExtremeJSON, `[-106753, 106753]`)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Date64,
		timestampExtremeJSON, `[-9223459200000, 9223459200000]`)
	for _, u := range []arrow.TimeUnit{arrow.Second, arrow.Microsecond, arrow.Millisecond, arrow.Nanosecond} {
		dt := &arrow.TimestampType{Unit: u}
		c.checkCastExp(dt, timestampSecondsNaiveJSON, date32)
		c.checkCastExp(dt, timestampSecondsNaiveJSON, date64)
	}
}

func (c *CastSuite) TestZonedTimestampToDate() {
	c.Run("Pacific/Marquesas", func() {
		dt := &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "Pacific/Marquesas"}
		c.checkCast(dt, arrow.FixedWidthTypes.Date32,
			timestampJSON, `[-1, 11016, -25933, 23147,
				18261, 18260, 18259, 14608,
				14609, 14611, 14612, 13148,
				13148, 14240, 14241, 15339, null]`)
		c.checkCast(dt, arrow.FixedWidthTypes.Date64, timestampJSON,
			`[-86400000, 951782400000, -2240611200000, 1999900800000,
			1577750400000, 1577664000000, 1577577600000, 1262131200000,
			1262217600000, 1262390400000, 1262476800000, 1135987200000,
			1135987200000, 1230336000000, 1230422400000, 1325289600000, null]`)
	})

	for _, u := range []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond} {
		dt := &arrow.TimestampType{Unit: u, TimeZone: "Australia/Broken_Hill"}
		c.checkCast(dt, arrow.FixedWidthTypes.Date32, timestampSecondsJSON, `[
			0, 11017, -25932, 23148,
			18262, 18261, 18260, 14609,
			14610, 14612, 14613, 13149,
			13148, 14241, 14242, 15340, null]`)
		c.checkCast(dt, arrow.FixedWidthTypes.Date64, timestampSecondsJSON, `[
			0, 951868800000, -2240524800000, 1999987200000, 1577836800000,
			1577750400000, 1577664000000, 1262217600000, 1262304000000,
			1262476800000, 1262563200000, 1136073600000, 1135987200000,
			1230422400000, 1230508800000, 1325376000000, null]`)
	}

	// invalid timezones
	for _, u := range []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond} {
		dt := &arrow.TimestampType{Unit: u, TimeZone: "Mars/Mariner_Valley"}
		c.checkInvalidTimezoneCastFails(dt, compute.NewCastOptions(arrow.FixedWidthTypes.Date32, false))
		c.checkInvalidTimezoneCastFails(dt, compute.NewCastOptions(arrow.FixedWidthTypes.Date64, false))
	}
}

func (c *CastSuite) TestTimestampToTime() {
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time64ns,
		timestampJSON, `[
			59123456789, 84203999999999, 3560001001001, 12800000000000,
			3905001000000, 7810002000000, 11715003000000, 15620004132000,
			19525005321000, 23430006163000, 27335000000000, 31240000000000,
			35145000000000, 0, 0, 3723000000000, null]`)
	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_ns, timestampJSON, compute.NewCastOptions(arrow.FixedWidthTypes.Time64us, true))
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time64us,
		timestampExtremeJSON, `[59123456, 84203999999]`)

	timesSec := `[59, 84203, 3560, 12800,
				3905, 7810, 11715, 15620,
				19525, 23430, 27335, 31240,
				35145, 0, 0, 3723, null]`
	timesMs := `[59000, 84203000, 3560000, 12800000,
				3905000, 7810000, 11715000, 15620000,
				19525000, 23430000, 27335000, 31240000,
				35145000, 0, 0, 3723000, null]`
	timesUs := `[59000000, 84203000000, 3560000000, 12800000000,
				3905000000, 7810000000, 11715000000, 15620000000,
				19525000000, 23430000000, 27335000000, 31240000000,
				35145000000, 0, 0, 3723000000, null]`
	timesNs := `[59000000000, 84203000000000, 3560000000000, 12800000000000,
				3905000000000, 7810000000000, 11715000000000, 15620000000000,
				19525000000000, 23430000000000, 27335000000000, 31240000000000,
				35145000000000, 0, 0, 3723000000000, null]`

	c.checkCast(arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Time32s,
		timestampSecondsJSON, timesSec)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Time32ms,
		timestampSecondsJSON, timesMs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Time32s,
		timestampSecondsJSON, timesSec)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Time32ms,
		timestampSecondsJSON, timesMs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time64us,
		timestampSecondsJSON, timesUs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time64ns,
		timestampSecondsJSON, timesNs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time32ms,
		timestampSecondsJSON, timesMs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time32s,
		timestampSecondsJSON, timesSec)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time64us,
		timestampSecondsJSON, timesUs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time64ns,
		timestampSecondsJSON, timesNs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time32ms,
		timestampSecondsJSON, timesMs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time32s,
		timestampSecondsJSON, timesSec)

	trunc := compute.CastOptions{AllowTimeTruncate: true}

	timestampsUS := `["1970-01-01T00:00:59.123456Z","2000-02-29T23:23:23.999999Z",
					"1899-01-01T00:59:20.001001Z","2033-05-18T03:33:20.000000Z",
					"2020-01-01T01:05:05.001Z", "2019-12-31T02:10:10.002Z",
					"2019-12-30T03:15:15.003Z", "2009-12-31T04:20:20.004132Z",
					"2010-01-01T05:25:25.005321Z", "2010-01-03T06:30:30.006163Z",
					"2010-01-04T07:35:35Z", "2006-01-01T08:40:40Z", "2005-12-31T09:45:45Z",
					"2008-12-28T00:00:00Z", "2008-12-29T00:00:00Z", "2012-01-01T01:02:03Z", null]`
	timestampsMS := `["1970-01-01T00:00:59.123Z","2000-02-29T23:23:23.999Z",
					"1899-01-01T00:59:20.001Z","2033-05-18T03:33:20.000Z",
					"2020-01-01T01:05:05.001Z", "2019-12-31T02:10:10.002Z",
					"2019-12-30T03:15:15.003Z", "2009-12-31T04:20:20.004Z",
					"2010-01-01T05:25:25.005Z", "2010-01-03T06:30:30.006Z",
					"2010-01-04T07:35:35Z", "2006-01-01T08:40:40Z", "2005-12-31T09:45:45Z",
					"2008-12-28T00:00:00Z", "2008-12-29T00:00:00Z", "2012-01-01T01:02:03Z", null]`

	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_ns, timestampJSON, compute.NewCastOptions(arrow.FixedWidthTypes.Time64us, true))
	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_ns, timestampJSON, compute.NewCastOptions(arrow.FixedWidthTypes.Time32ms, true))
	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_ns, timestampJSON, compute.NewCastOptions(arrow.FixedWidthTypes.Time32s, true))
	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_us, timestampsUS, compute.NewCastOptions(arrow.FixedWidthTypes.Time32ms, true))
	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_us, timestampsUS, compute.NewCastOptions(arrow.FixedWidthTypes.Time32s, true))
	c.checkCastFails(arrow.FixedWidthTypes.Timestamp_ms, timestampsMS, compute.NewCastOptions(arrow.FixedWidthTypes.Time32s, true))

	timesNsUs := `[59123456, 84203999999, 3560001001, 12800000000,
				3905001000, 7810002000, 11715003000, 15620004132,
				19525005321, 23430006163, 27335000000, 31240000000,
				35145000000, 0, 0, 3723000000, null]`
	timesNsMs := `[59123, 84203999, 3560001, 12800000,
				3905001, 7810002, 11715003, 15620004,
				19525005, 23430006, 27335000, 31240000,
				35145000, 0, 0, 3723000, null]`
	timesUsNs := `[59123456000, 84203999999000, 3560001001000, 12800000000000,
				3905001000000, 7810002000000, 11715003000000, 15620004132000,
				19525005321000, 23430006163000, 27335000000000, 31240000000000,
				35145000000000, 0, 0, 3723000000000, null]`
	timesMsNs := `[59123000000, 84203999000000, 3560001000000, 12800000000000,
				3905001000000, 7810002000000, 11715003000000, 15620004000000,
				19525005000000, 23430006000000, 27335000000000, 31240000000000,
				35145000000000, 0, 0, 3723000000000, null]`
	timesMsUs := `[59123000, 84203999000, 3560001000, 12800000000,
				3905001000, 7810002000, 11715003000, 15620004000,
				19525005000, 23430006000, 27335000000, 31240000000,
				35145000000, 0, 0, 3723000000, null]`

	c.checkCastOpts(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time64us, timestampJSON, timesNsUs, trunc)
	c.checkCastOpts(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time32ms, timestampJSON, timesNsMs, trunc)
	c.checkCastOpts(arrow.FixedWidthTypes.Timestamp_ns, arrow.FixedWidthTypes.Time32s, timestampJSON, timesSec, trunc)
	c.checkCastOpts(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time32ms, timestampsUS, timesNsMs, trunc)
	c.checkCastOpts(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time32s, timestampsUS, timesSec, trunc)
	c.checkCastOpts(arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Time32s, timestampsMS, timesSec, trunc)

	// upscaling tests
	c.checkCast(arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Time64ns, timestampsUS, timesUsNs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Time64ns, timestampsMS, timesMsNs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Time64us, timestampsMS, timesMsUs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Time64ns, timestampSecondsJSON, timesNs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Time64us, timestampSecondsJSON, timesUs)
	c.checkCast(arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Time32ms, timestampSecondsJSON, timesMs)

	// invalid timezones
	for _, u := range []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond} {
		dt := &arrow.TimestampType{Unit: u, TimeZone: "Mars/Mariner_Valley"}
		switch u {
		case arrow.Second, arrow.Millisecond:
			c.checkInvalidTimezoneCastFails(dt, compute.NewCastOptions(&arrow.Time32Type{Unit: u}, false))
		default:
			c.checkInvalidTimezoneCastFails(dt, compute.NewCastOptions(&arrow.Time64Type{Unit: u}, false))
		}
	}
}

func (c *CastSuite) TestZonedTimestampToTime() {
	c.checkCast(&arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "Pacific/Marquesas"},
		arrow.FixedWidthTypes.Time64ns, timestampJSON, `[52259123456789, 50003999999999, 56480001001001, 65000000000000,
			56105001000000, 60010002000000, 63915003000000, 67820004132000,
			71725005321000, 75630006163000, 79535000000000, 83440000000000,
			945000000000, 52200000000000, 52200000000000, 55923000000000, null]`)

	timesSec := `[
		34259, 35603, 35960, 47000,
		41705, 45610, 49515, 53420,
		57325, 61230, 65135, 69040,
		72945, 37800, 37800, 41523, null
	]`
	timesMs := `[
		34259000, 35603000, 35960000, 47000000,
		41705000, 45610000, 49515000, 53420000,
		57325000, 61230000, 65135000, 69040000,
		72945000, 37800000, 37800000, 41523000, null
	]`
	timesUs := `[
		34259000000, 35603000000, 35960000000, 47000000000,
		41705000000, 45610000000, 49515000000, 53420000000,
		57325000000, 61230000000, 65135000000, 69040000000,
		72945000000, 37800000000, 37800000000, 41523000000, null
	]`
	timesNs := `[
		34259000000000, 35603000000000, 35960000000000, 47000000000000,
		41705000000000, 45610000000000, 49515000000000, 53420000000000,
		57325000000000, 61230000000000, 65135000000000, 69040000000000,
		72945000000000, 37800000000000, 37800000000000, 41523000000000, null
	]`

	c.checkCast(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "Australia/Broken_Hill"},
		arrow.FixedWidthTypes.Time32s, timestampSecondsJSON, timesSec)
	c.checkCast(&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "Australia/Broken_Hill"},
		arrow.FixedWidthTypes.Time32ms, timestampSecondsJSON, timesMs)
	c.checkCast(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Australia/Broken_Hill"},
		arrow.FixedWidthTypes.Time64us, timestampSecondsJSON, timesUs)
	c.checkCast(&arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "Australia/Broken_Hill"},
		arrow.FixedWidthTypes.Time64ns, timestampSecondsJSON, timesNs)
}

func (c *CastSuite) TestTimeToTime() {
	var opts compute.CastOptions

	tests := []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Time32s, arrow.FixedWidthTypes.Time32ms},
		{arrow.FixedWidthTypes.Time32ms, arrow.FixedWidthTypes.Time64us},
		{arrow.FixedWidthTypes.Time64us, arrow.FixedWidthTypes.Time64ns},
	}

	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			coarse := `[0, null, 200, 1, 2]`
			promoted := `[0, null, 200000, 1000, 2000]`
			willBeTruncated := `[0, null, 200456, 1123, 2456]`

			c.checkCast(tt.coarse, tt.fine, coarse, promoted)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, willBeTruncated, &opts)

			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, willBeTruncated, coarse, opts)
		})
	}

	tests = []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Time32s, arrow.FixedWidthTypes.Time64us},
		{arrow.FixedWidthTypes.Time32ms, arrow.FixedWidthTypes.Time64ns},
	}

	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			coarse := `[0, null, 200, 1, 2]`
			promoted := `[0, null, 200000000, 1000000, 2000000]`
			willBeTruncated := `[0, null, 200456000, 1123000, 2456000]`

			c.checkCast(tt.coarse, tt.fine, coarse, promoted)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, willBeTruncated, &opts)

			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, willBeTruncated, coarse, opts)
		})
	}

	tests = []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Time32s, arrow.FixedWidthTypes.Time64ns},
	}

	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			coarse := `[0, null, 200, 1, 2]`
			promoted := `[0, null, 200000000000, 1000000000, 2000000000]`
			willBeTruncated := `[0, null, 200456000000, 1123000000, 2456000000]`

			c.checkCast(tt.coarse, tt.fine, coarse, promoted)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, willBeTruncated, &opts)

			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, willBeTruncated, coarse, opts)
		})
	}
}

func (c *CastSuite) TestTimeZeroCopy() {
	for _, dt := range []arrow.DataType{arrow.FixedWidthTypes.Time32s /*, arrow.PrimitiveTypes.Int32*/} {
		c.checkCastZeroCopy(arrow.FixedWidthTypes.Time32s, `[0, null, 2000, 1000, 0]`, dt)
	}
	c.checkCastZeroCopy(arrow.PrimitiveTypes.Int32, `[0, null, 2000, 1000, 0]`, arrow.FixedWidthTypes.Time32s)

	for _, dt := range []arrow.DataType{arrow.FixedWidthTypes.Time64us /*, arrow.PrimitiveTypes.Int64*/} {
		c.checkCastZeroCopy(arrow.FixedWidthTypes.Time64us, `[0, null, 2000, 1000, 0]`, dt)
	}
	c.checkCastZeroCopy(arrow.PrimitiveTypes.Int64, `[0, null, 2000, 1000, 0]`, arrow.FixedWidthTypes.Time64us)
}

func (c *CastSuite) TestDateToDate() {
	day32 := `[0, null, 100, 1, 10]`
	day64 := `[0, null,  8640000000, 86400000, 864000000]`

	// multiply promotion
	c.checkCast(arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date64, day32, day64)
	// no truncation
	c.checkCast(arrow.FixedWidthTypes.Date64, arrow.FixedWidthTypes.Date32, day64, day32)

	day64WillBeTruncated := `[0, null, 8640000123, 86400456, 864000789]`

	opts := compute.CastOptions{ToType: arrow.FixedWidthTypes.Date32}
	c.checkCastFails(arrow.FixedWidthTypes.Date64, day64WillBeTruncated, &opts)

	opts.AllowTimeTruncate = true
	c.checkCastOpts(arrow.FixedWidthTypes.Date64, arrow.FixedWidthTypes.Date32,
		day64WillBeTruncated, day32, opts)
}

func (c *CastSuite) TestDateZeroCopy() {
	for _, dt := range []arrow.DataType{arrow.FixedWidthTypes.Date32 /*, arrow.PrimitiveTypes.Int32*/} {
		c.checkCastZeroCopy(arrow.FixedWidthTypes.Date32, `[0, null, 2000, 1000, 0]`, dt)
	}
	c.checkCastZeroCopy(arrow.PrimitiveTypes.Int32, `[0, null, 2000, 1000, 0]`, arrow.FixedWidthTypes.Date32)

	for _, dt := range []arrow.DataType{arrow.FixedWidthTypes.Date64 /*, arrow.PrimitiveTypes.Int64*/} {
		c.checkCastZeroCopy(arrow.FixedWidthTypes.Date64, `[0, null, 172800000, 86400000, 0]`, dt)
	}
	c.checkCastZeroCopy(arrow.PrimitiveTypes.Int64, `[0, null, 172800000, 86400000, 0]`, arrow.FixedWidthTypes.Date64)
}

func (c *CastSuite) TestDurationToDuration() {
	var opts compute.CastOptions

	tests := []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Duration_s, arrow.FixedWidthTypes.Duration_ms},
		{arrow.FixedWidthTypes.Duration_ms, arrow.FixedWidthTypes.Duration_us},
		{arrow.FixedWidthTypes.Duration_us, arrow.FixedWidthTypes.Duration_ns},
	}

	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			coarse := `[0, null, 200, 1, 2]`
			promoted := `[0, null, 200000, 1000, 2000]`
			willBeTruncated := `[0, null, 200456, 1123, 2456]`

			c.checkCast(tt.coarse, tt.fine, coarse, promoted)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, willBeTruncated, &opts)

			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, willBeTruncated, coarse, opts)
		})
	}

	tests = []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Duration_s, arrow.FixedWidthTypes.Duration_us},
		{arrow.FixedWidthTypes.Duration_ms, arrow.FixedWidthTypes.Duration_ns},
	}

	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			coarse := `[0, null, 200, 1, 2]`
			promoted := `[0, null, 200000000, 1000000, 2000000]`
			willBeTruncated := `[0, null, 200456000, 1123000, 2456000]`

			c.checkCast(tt.coarse, tt.fine, coarse, promoted)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, willBeTruncated, &opts)

			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, willBeTruncated, coarse, opts)
		})
	}

	tests = []struct {
		coarse, fine arrow.DataType
	}{
		{arrow.FixedWidthTypes.Duration_s, arrow.FixedWidthTypes.Duration_ns},
	}

	for _, tt := range tests {
		c.Run("coarse "+tt.coarse.String()+" fine "+tt.fine.String(), func() {
			coarse := `[0, null, 200, 1, 2]`
			promoted := `[0, null, 200000000000, 1000000000, 2000000000]`
			willBeTruncated := `[0, null, 200456000000, 1123000000, 2456000000]`

			c.checkCast(tt.coarse, tt.fine, coarse, promoted)

			opts.AllowTimeTruncate = false
			opts.ToType = tt.coarse
			c.checkCastFails(tt.fine, willBeTruncated, &opts)

			opts.AllowTimeTruncate = true
			c.checkCastOpts(tt.fine, tt.coarse, willBeTruncated, coarse, opts)
		})
	}
}

func (c *CastSuite) TestDurationZeroCopy() {
	for _, dt := range []arrow.DataType{arrow.FixedWidthTypes.Duration_s /*, arrow.PrimitiveTypes.Int64*/} {
		c.checkCastZeroCopy(arrow.FixedWidthTypes.Duration_s, `[0, null, 2000, 1000, 0]`, dt)
	}
	c.checkCastZeroCopy(arrow.PrimitiveTypes.Int64, `[0, null, 2000, 1000, 0]`, arrow.FixedWidthTypes.Duration_s)
}

func (c *CastSuite) TestDurationToDurationMultiplyOverflow() {
	opts := compute.CastOptions{ToType: arrow.FixedWidthTypes.Duration_ns}
	c.checkCastFails(arrow.FixedWidthTypes.Duration_s, `[10000000000, 1, 2, 3, 10000000000]`, &opts)
}

func (c *CastSuite) TestStringToTimestamp() {
	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.checkCast(dt, &arrow.TimestampType{Unit: arrow.Second}, `["1970-01-01", null, "2000-02-29"]`, `[0, null, 951782400]`)
		c.checkCast(dt, &arrow.TimestampType{Unit: arrow.Microsecond}, `["1970-01-01", null, "2000-02-29"]`, `[0, null, 951782400000000]`)

		for _, u := range []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond} {
			for _, notTS := range []string{"", "xxx"} {
				opts := compute.NewCastOptions(&arrow.TimestampType{Unit: u}, true)
				c.checkCastFails(dt, `["`+notTS+`"]`, opts)
			}
		}

		zoned, _, _ := array.FromJSON(c.mem, dt, strings.NewReader(`["2020-02-29T00:00:00Z", "2020-03-02T10:11:12+0102"]`))
		defer zoned.Release()
		mixed, _, _ := array.FromJSON(c.mem, dt, strings.NewReader(`["2020-03-02T10:11:12+0102", "2020-02-29T00:00:00"]`))
		defer mixed.Release()

		c.checkCastArr(zoned, &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"}, `[1582934400, 1583140152]`, *compute.DefaultCastOptions(true))

		// timestamp with zone offset should not parse as naive
		checkCastFails(c.T(), zoned, *compute.NewCastOptions(&arrow.TimestampType{Unit: arrow.Second}, true))

		// mixed zoned/unzoned should not parse as naive
		checkCastFails(c.T(), mixed, *compute.NewCastOptions(&arrow.TimestampType{Unit: arrow.Second}, true))

		// timestamp with zone offset can parse as any time zone (since they're unambiguous)
		c.checkCastArr(zoned, arrow.FixedWidthTypes.Timestamp_s, `[1582934400, 1583140152]`, *compute.DefaultCastOptions(true))
		c.checkCastArr(zoned, &arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/Phoenix"}, `[1582934400, 1583140152]`, *compute.DefaultCastOptions(true))

		for _, timezone := range []string{"", "UTC"} {
			c.checkCast(dt, &arrow.TimestampType{Unit: arrow.Second, TimeZone: timezone},
				`["-9223372036854775808", "9223372036854775807"]`,
				`[-9223372036854775808, 9223372036854775807]`)
		}
	}
}

func (c *CastSuite) TestStringToTimestampPreservesParseErrors() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		input, _, err := array.FromJSON(c.mem, stype, strings.NewReader(`["x"]`))
		c.Require().NoError(err)

		_, err = compute.CastArray(context.Background(), input,
			compute.SafeCastOptions(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"}))
		input.Release()

		c.Require().ErrorIs(err, arrow.ErrInvalid)
		c.ErrorContains(err, "invalid timestamp string")
	}
}

func (c *CastSuite) TestIntToString() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.Run(stype.String(), func() {
			c.checkCast(arrow.PrimitiveTypes.Int8, stype,
				`[0, 1, 127, -128, null]`, `["0", "1", "127", "-128", null]`)

			c.checkCast(arrow.PrimitiveTypes.Uint8, stype,
				`[0, 1, 255, null]`, `["0", "1", "255", null]`)

			c.checkCast(arrow.PrimitiveTypes.Int16, stype,
				`[0, 1, 32767, -32768, null]`, `["0", "1", "32767", "-32768", null]`)

			c.checkCast(arrow.PrimitiveTypes.Uint16, stype,
				`[0, 1, 65535, null]`, `["0", "1", "65535", null]`)

			c.checkCast(arrow.PrimitiveTypes.Int32, stype,
				`[0, 1, 2147483647, -2147483648, null]`,
				`["0", "1", "2147483647", "-2147483648", null]`)

			c.checkCast(arrow.PrimitiveTypes.Uint32, stype,
				`[0, 1, 4294967295, null]`, `["0", "1", "4294967295", null]`)

			c.checkCast(arrow.PrimitiveTypes.Int64, stype,
				`[0, 1, 9223372036854775807, -9223372036854775808, null]`,
				`["0", "1", "9223372036854775807", "-9223372036854775808", null]`)

			c.checkCast(arrow.PrimitiveTypes.Uint64, stype,
				`[0, 1, 18446744073709551615, null]`, `["0", "1", "18446744073709551615", null]`)
		})
	}
}

func (c *CastSuite) TestFloatingToString() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.Run(stype.String(), func() {
			bldr := array.NewFloat32Builder(c.mem)
			defer bldr.Release()
			bldr.AppendValues([]float32{
				0, float32(math.Copysign(0, -1)), 1.5, float32(math.Inf(-1)),
				float32(math.Inf(0)), float32(math.NaN())}, nil)
			bldr.AppendNull()
			arr := bldr.NewArray()
			defer arr.Release()

			bldr64 := array.NewFloat64Builder(c.mem)
			defer bldr64.Release()
			bldr64.AppendValues([]float64{
				0, math.Copysign(0, -1), 1.5, math.Inf(-1), math.Inf(0), math.NaN()}, nil)
			bldr64.AppendNull()
			arr64 := bldr64.NewArray()
			defer arr64.Release()

			c.checkCastArr(arr, stype, `["0", "-0", "1.5", "-Inf", "+Inf", "NaN", null]`, *compute.DefaultCastOptions(true))

			c.checkCastArr(arr64, stype, `["0", "-0", "1.5", "-Inf", "+Inf", "NaN", null]`, *compute.DefaultCastOptions(true))
		})
	}
}

func (c *CastSuite) TestFloat16ToString() {
	bldr := array.NewFloat16Builder(c.mem)
	defer bldr.Release()
	bldr.AppendValues([]float16.Num{
		float16.New(0), float16.New(0).Negate(), float16.New(1.5), float16.New(-2.25),
		float16.New(65504), float16.Inf().Negate(), float16.Inf(), float16.NaN()}, nil)
	bldr.AppendNull()
	arr := bldr.NewArray()
	defer arr.Release()

	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView} {
		c.Run(stype.String(), func() {
			c.checkCastArr(arr, stype,
				`["0", "-0", "1.5", "-2.25", "65504", "-Inf", "+Inf", "NaN", null]`,
				*compute.DefaultCastOptions(true))
		})
	}
}

func (c *CastSuite) TestBooleanToString() {
	for _, stype := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		c.Run(stype.String(), func() {
			c.checkCast(arrow.FixedWidthTypes.Boolean, stype,
				`[true, true, false, null]`, `["true", "true", "false", null]`)
		})
	}
}

func (c *CastSuite) TestBooleanToNumber() {
	for _, dt := range numericTypes {
		c.Run(dt.String(), func() {
			c.checkCast(arrow.FixedWidthTypes.Boolean, dt,
				`[true, false, null, true, true]`, `[1, 0, null, 1, 1]`)
		})
	}
}

func (c *CastSuite) TestBooleanSliced() {
	// Every value before the slices is true, so a cast which reads the value
	// bitmap from bit 0 instead of from the slice offset turns the false
	// value at index 9 into a true one. Offset 9 starts the slice in the
	// second byte of the bitmap.
	arr, _, _ := array.FromJSON(c.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(
		`[true, true, true, true, true, true, true, true, true, false, null, true]`))
	defer arr.Release()

	tests := []struct {
		offset  int64
		numbers string
		text    string
	}{
		{3, `[1, 1, 1, 1, 1, 1, 0, null, 1]`,
			`["true", "true", "true", "true", "true", "true", "false", null, "true"]`},
		{9, `[0, null, 1]`, `["false", null, "true"]`},
	}
	for _, tt := range tests {
		sliced := array.NewSlice(arr, tt.offset, int64(arr.Len()))
		defer sliced.Release()

		for _, dt := range numericTypes {
			c.Run(fmt.Sprintf("%s/offset=%d", dt, tt.offset), func() {
				c.checkCastArr(sliced, dt, tt.numbers, *compute.DefaultCastOptions(true))
			})
		}
		for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView} {
			c.Run(fmt.Sprintf("%s/offset=%d", dt, tt.offset), func() {
				c.checkCastArr(sliced, dt, tt.text, *compute.DefaultCastOptions(true))
			})
		}
	}
}

func (c *CastSuite) TestIdentityCasts() {
	c.checkCastSelfZeroCopy(arrow.FixedWidthTypes.Boolean, `[false, true, null, false]`)

	c.checkCastSelfZeroCopy(arrow.Null, `[null, null, null]`)
	for _, typ := range numericTypes {
		c.checkCastSelfZeroCopy(typ, `[1, 2, null, 4]`)
	}

	// ["foo", "bar"] base64 encoded for binary
	c.checkCastSelfZeroCopy(arrow.BinaryTypes.Binary, `["Zm9v", "YmFy"]`)
	c.checkCastSelfZeroCopy(arrow.BinaryTypes.String, `["foo", "bar"]`)
	c.checkCastSelfZeroCopy(&arrow.FixedSizeBinaryType{ByteWidth: 3}, `["Zm9v", "YmFy"]`)

	c.checkCastSelfZeroCopy(arrow.FixedWidthTypes.Time32ms, `[1, 2, 3, 4]`)
	c.checkCastSelfZeroCopy(arrow.FixedWidthTypes.Time64us, `[1, 2, 3, 4]`)
	c.checkCastSelfZeroCopy(arrow.FixedWidthTypes.Date32, `[1, 2, 3, 4]`)
	c.checkCastSelfZeroCopy(arrow.FixedWidthTypes.Date64, `[86400000, 0]`)
	c.checkCastSelfZeroCopy(arrow.FixedWidthTypes.Timestamp_s, `[1, 2, 3, 4]`)

	c.checkCastSelfZeroCopy(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Int8},
		`[1, 2, 3, 1, null, 3]`)
}

func (c *CastSuite) TestListToPrimitive() {
	arr, _, _ := array.FromJSON(c.mem, arrow.ListOf(arrow.PrimitiveTypes.Int8), strings.NewReader(`[[1, 2], [3, 4]]`))
	defer arr.Release()

	_, err := compute.CastToType(context.Background(), arr, arrow.PrimitiveTypes.Uint8)
	c.ErrorIs(err, arrow.ErrNotImplemented)
}

type makeList func(arrow.DataType) arrow.DataType

var listFactories = []makeList{
	func(dt arrow.DataType) arrow.DataType { return arrow.ListOf(dt) },
	func(dt arrow.DataType) arrow.DataType { return arrow.LargeListOf(dt) },
}

func (c *CastSuite) checkListToList(valTypes []arrow.DataType, jsonData string) {
	for _, makeSrc := range listFactories {
		for _, makeDest := range listFactories {
			for _, srcValueType := range valTypes {
				for _, dstValueType := range valTypes {
					srcType := makeSrc(srcValueType)
					dstType := makeDest(dstValueType)
					c.Run(fmt.Sprintf("from %s to %s", srcType, dstType), func() {
						c.checkCast(srcType, dstType, jsonData, jsonData)
					})
				}
			}
		}
	}
}

func (c *CastSuite) TestListToList() {
	c.checkListToList([]arrow.DataType{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Int64},
		`[[0], [1], null, [2, 3, 4], [5, 6], null, [], [7], [8, 9]]`)
}

func (c *CastSuite) TestListToListNoNulls() {
	c.checkListToList([]arrow.DataType{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Int64},
		`[[0], [1], [2, 3, 4], [5, 6], [], [7], [8, 9]]`)
}

func (c *CastSuite) TestListToListOptionsPassthru() {
	for _, makeSrc := range listFactories {
		for _, makeDest := range listFactories {
			opts := compute.SafeCastOptions(makeDest(arrow.PrimitiveTypes.Int16))
			c.checkCastFails(makeSrc(arrow.PrimitiveTypes.Int32), `[[87654321]]`, opts)

			opts.AllowIntOverflow = true
			c.checkCastOpts(makeSrc(arrow.PrimitiveTypes.Int32), makeDest(arrow.PrimitiveTypes.Int16),
				`[[87654321]]`, `[[32689]]`, *opts)
		}
	}
}

func (c *CastSuite) checkStructToStruct(types []arrow.DataType) {
	for _, srcType := range types {
		c.Run(srcType.String(), func() {
			for _, destType := range types {
				c.Run(destType.String(), func() {
					fieldNames := []string{"a", "b"}
					a1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[1, 2, 3, 4, null]`))
					b1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[null, 7, 8, 9, 0]`))
					a2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[1, 2, 3, 4, null]`))
					b2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[null, 7, 8, 9, 0]`))
					src, _ := array.NewStructArray([]arrow.Array{a1, b1}, fieldNames)
					dest, _ := array.NewStructArray([]arrow.Array{a2, b2}, fieldNames)
					defer func() {
						a1.Release()
						b1.Release()
						a2.Release()
						b2.Release()
						src.Release()
						dest.Release()
					}()

					checkCast(c.T(), src, dest, *compute.DefaultCastOptions(true))
					c.Run("with nulls", func() {
						nullBitmap := memory.NewBufferBytes([]byte{10})
						srcNullData := src.Data().(*array.Data).Copy()
						srcNullData.Buffers()[0] = nullBitmap
						srcNullData.SetNullN(3)
						defer srcNullData.Release()
						destNullData := dest.Data().(*array.Data).Copy()
						destNullData.Buffers()[0] = nullBitmap
						destNullData.SetNullN(3)
						defer destNullData.Release()

						srcNulls := array.NewStructData(srcNullData)
						destNulls := array.NewStructData(destNullData)
						defer srcNulls.Release()
						defer destNulls.Release()

						checkCast(c.T(), srcNulls, destNulls, *compute.DefaultCastOptions(true))
					})
				})
			}
		})
	}
}

func (c *CastSuite) checkStructToStructSubset(types []arrow.DataType) {
	for _, srcType := range types {
		c.Run(srcType.String(), func() {
			for _, destType := range types {
				c.Run(destType.String(), func() {
					fieldNames := []string{"a", "b", "c", "d", "e"}

					a1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[1, 2, 5]`))
					defer a1.Release()
					b1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[3, 4, 7]`))
					defer b1.Release()
					c1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[9, 11, 44]`))
					defer c1.Release()
					d1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[6, 51, 49]`))
					defer d1.Release()
					e1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[19, 17, 74]`))
					defer e1.Release()

					a2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[1, 2, 5]`))
					defer a2.Release()
					b2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[3, 4, 7]`))
					defer b2.Release()
					c2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[9, 11, 44]`))
					defer c2.Release()
					d2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[6, 51, 49]`))
					defer d2.Release()
					e2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[19, 17, 74]`))
					defer e2.Release()

					src, _ := array.NewStructArray([]arrow.Array{a1, b1, c1, d1, e1}, fieldNames)
					defer src.Release()
					dest1, _ := array.NewStructArray([]arrow.Array{a2}, []string{"a"})
					defer dest1.Release()

					opts := *compute.DefaultCastOptions(true)
					checkCast(c.T(), src, dest1, opts)

					dest2, _ := array.NewStructArray([]arrow.Array{b2, c2}, []string{"b", "c"})
					defer dest2.Release()
					checkCast(c.T(), src, dest2, opts)

					dest3, _ := array.NewStructArray([]arrow.Array{c2, d2, e2}, []string{"c", "d", "e"})
					defer dest3.Release()
					checkCast(c.T(), src, dest3, opts)

					dest4, _ := array.NewStructArray([]arrow.Array{a2, b2, c2, e2}, []string{"a", "b", "c", "e"})
					defer dest4.Release()
					checkCast(c.T(), src, dest4, opts)

					dest5, _ := array.NewStructArray([]arrow.Array{a2, b2, c2, d2, e2}, []string{"a", "b", "c", "d", "e"})
					defer dest5.Release()
					checkCast(c.T(), src, dest5, opts)

					// field does not exist
					dest6 := arrow.StructOf(
						arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
						arrow.Field{Name: "d", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
						arrow.Field{Name: "f", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
					)
					options6 := compute.SafeCastOptions(dest6)
					_, err := compute.CastArray(context.TODO(), src, options6)
					c.ErrorIs(err, arrow.ErrType)
					c.ErrorContains(err, "struct fields don't match or are in the wrong order")

					// fields in wrong order
					dest7 := arrow.StructOf(
						arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
						arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
						arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
					)
					options7 := compute.SafeCastOptions(dest7)
					_, err = compute.CastArray(context.TODO(), src, options7)
					c.ErrorIs(err, arrow.ErrType)
					c.ErrorContains(err, "struct fields don't match or are in the wrong order")
				})
			}
		})
	}
}

func (c *CastSuite) checkStructToStructSubsetWithNulls(types []arrow.DataType) {
	for _, srcType := range types {
		c.Run(srcType.String(), func() {
			for _, destType := range types {
				c.Run(destType.String(), func() {
					fieldNames := []string{"a", "b", "c", "d", "e"}

					a1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[1, 2, 5]`))
					defer a1.Release()
					b1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[3, null, 7]`))
					defer b1.Release()
					c1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[9, 11, 44]`))
					defer c1.Release()
					d1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[6, 51, null]`))
					defer d1.Release()
					e1, _, _ := array.FromJSON(c.mem, srcType, strings.NewReader(`[null, 17, 74]`))
					defer e1.Release()

					a2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[1, 2, 5]`))
					defer a2.Release()
					b2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[3, null, 7]`))
					defer b2.Release()
					c2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[9, 11, 44]`))
					defer c2.Release()
					d2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[6, 51, null]`))
					defer d2.Release()
					e2, _, _ := array.FromJSON(c.mem, destType, strings.NewReader(`[null, 17, 74]`))
					defer e2.Release()

					// 0, 1, 0
					nullBitmap := memory.NewBufferBytes([]byte{2})
					srcNull, _ := array.NewStructArrayWithNulls([]arrow.Array{a1, b1, c1, d1, e1}, fieldNames, nullBitmap, 2, 0)
					defer srcNull.Release()

					dest1Null, _ := array.NewStructArrayWithNulls([]arrow.Array{a2}, []string{"a"}, nullBitmap, -1, 0)
					defer dest1Null.Release()
					opts := compute.DefaultCastOptions(true)
					checkCast(c.T(), srcNull, dest1Null, *opts)

					dest2Null, _ := array.NewStructArrayWithNulls([]arrow.Array{b2, c2}, []string{"b", "c"}, nullBitmap, -1, 0)
					defer dest2Null.Release()
					checkCast(c.T(), srcNull, dest2Null, *opts)

					dest3Null, _ := array.NewStructArrayWithNulls([]arrow.Array{a2, d2, e2}, []string{"a", "d", "e"}, nullBitmap, -1, 0)
					defer dest3Null.Release()
					checkCast(c.T(), srcNull, dest3Null, *opts)

					dest4Null, _ := array.NewStructArrayWithNulls([]arrow.Array{a2, b2, c2, e2}, []string{"a", "b", "c", "e"}, nullBitmap, -1, 0)
					defer dest4Null.Release()
					checkCast(c.T(), srcNull, dest4Null, *opts)

					dest5Null, _ := array.NewStructArrayWithNulls([]arrow.Array{a2, b2, c2, d2, e2}, []string{"a", "b", "c", "d", "e"}, nullBitmap, -1, 0)
					defer dest5Null.Release()
					checkCast(c.T(), srcNull, dest5Null, *opts)

					// field does not exist
					dest6Null := arrow.StructOf(
						arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
						arrow.Field{Name: "d", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
						arrow.Field{Name: "f", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
					)
					options6Null := compute.SafeCastOptions(dest6Null)
					_, err := compute.CastArray(context.TODO(), srcNull, options6Null)
					c.ErrorIs(err, arrow.ErrType)
					c.ErrorContains(err, "struct fields don't match or are in the wrong order")

					// fields in wrong order
					dest7Null := arrow.StructOf(
						arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
						arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
						arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
					)
					options7Null := compute.SafeCastOptions(dest7Null)
					_, err = compute.CastArray(context.TODO(), srcNull, options7Null)
					c.ErrorIs(err, arrow.ErrType)
					c.ErrorContains(err, "struct fields don't match or are in the wrong order")
				})
			}
		})
	}
}

func (c *CastSuite) TestStructToSameSizedAndNamedStruct() {
	c.checkStructToStruct(numericTypes)
}

func (c *CastSuite) TestStructToStructSubset() {
	c.checkStructToStructSubset(numericTypes)
}

func (c *CastSuite) TestStructToStructSubsetWithNulls() {
	c.checkStructToStructSubsetWithNulls(numericTypes)
}

func (c *CastSuite) TestStructToSameSizedButDifferentNamedStruct() {
	fieldNames := []string{"a", "b"}
	a, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[1, 2]`))
	defer a.Release()
	b, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[3, 4]`))
	defer b.Release()

	src, _ := array.NewStructArray([]arrow.Array{a, b}, fieldNames)
	defer src.Release()

	dest := arrow.StructOf(
		arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		arrow.Field{Name: "d", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
	)
	opts := compute.SafeCastOptions(dest)
	_, err := compute.CastArray(context.TODO(), src, opts)
	c.ErrorIs(err, arrow.ErrType)
	c.ErrorContains(err, "struct fields don't match or are in the wrong order")
}

func (c *CastSuite) TestStructToBiggerStruct() {
	fieldNames := []string{"a", "b"}
	a, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[1, 2]`))
	defer a.Release()
	b, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[3, 4]`))
	defer b.Release()

	src, _ := array.NewStructArray([]arrow.Array{a, b}, fieldNames)
	defer src.Release()

	dest := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
	)
	opts := compute.SafeCastOptions(dest)
	_, err := compute.CastArray(context.TODO(), src, opts)
	c.ErrorIs(err, arrow.ErrType)
	c.ErrorContains(err, "struct fields don't match or are in the wrong order")
}

func (c *CastSuite) TestStructToDifferentNullabilityStruct() {
	c.Run("non-nullable to nullable", func() {
		fieldsSrcNonNullable := []arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int8},
			{Name: "b", Type: arrow.PrimitiveTypes.Int8},
			{Name: "c", Type: arrow.PrimitiveTypes.Int8},
		}
		srcNonNull, _, err := array.FromJSON(c.mem, arrow.StructOf(fieldsSrcNonNullable...),
			strings.NewReader(`[
				{"a": 11, "b": 32, "c": 95},
				{"a": 23, "b": 46, "c": 11},
				{"a": 56, "b": 37, "c": 44}
			]`))
		c.Require().NoError(err)
		defer srcNonNull.Release()

		fieldsDest1Nullable := []arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "c", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}
		destNullable, _, err := array.FromJSON(c.mem, arrow.StructOf(fieldsDest1Nullable...),
			strings.NewReader(`[
				{"a": 11, "b": 32, "c": 95},
				{"a": 23, "b": 46, "c": 11},
				{"a": 56, "b": 37, "c": 44}
			]`))
		c.Require().NoError(err)
		defer destNullable.Release()

		checkCast(c.T(), srcNonNull, destNullable, *compute.DefaultCastOptions(true))

		fieldsDest2Nullable := []arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "c", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}

		data := array.NewData(arrow.StructOf(fieldsDest2Nullable...), destNullable.Len(), destNullable.Data().Buffers(),
			[]arrow.ArrayData{destNullable.Data().Children()[0], destNullable.Data().Children()[2]},
			destNullable.NullN(), 0)
		defer data.Release()
		dest2Nullable := array.NewStructData(data)
		defer dest2Nullable.Release()
		checkCast(c.T(), srcNonNull, dest2Nullable, *compute.DefaultCastOptions(true))

		fieldsDest3Nullable := []arrow.Field{
			{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}

		data = array.NewData(arrow.StructOf(fieldsDest3Nullable...), destNullable.Len(), destNullable.Data().Buffers(),
			[]arrow.ArrayData{destNullable.Data().Children()[1]}, destNullable.NullN(), 0)
		defer data.Release()
		dest3Nullable := array.NewStructData(data)
		defer dest3Nullable.Release()
		checkCast(c.T(), srcNonNull, dest3Nullable, *compute.DefaultCastOptions(true))
	})
	c.Run("nullable to non-nullable", func() {
		fieldsSrcNullable := []arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			{Name: "b", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			{Name: "c", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		}
		srcNullable, _, err := array.FromJSON(c.mem, arrow.StructOf(fieldsSrcNullable...),
			strings.NewReader(`[
				{"a": 1, "b": 3, "c": 9},
				{"a": null, "b": 4, "c": 11},
				{"a": 5, "b": null, "c": 44}
			]`))
		c.Require().NoError(err)
		defer srcNullable.Release()

		fieldsDest1NonNullable := []arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "c", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}
		dest1NonNullable := arrow.StructOf(fieldsDest1NonNullable...)
		options1NoNullable := compute.SafeCastOptions(dest1NonNullable)
		_, err = compute.CastArray(context.TODO(), srcNullable, options1NoNullable)
		c.ErrorIs(err, arrow.ErrInvalid)
		c.ErrorContains(err, "has nulls")

		fieldsDest2NonNullable := []arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "c", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}
		dest2NonNullable := arrow.StructOf(fieldsDest2NonNullable...)
		options2NoNullable := compute.SafeCastOptions(dest2NonNullable)
		_, err = compute.CastArray(context.TODO(), srcNullable, options2NoNullable)
		c.ErrorIs(err, arrow.ErrInvalid)
		c.ErrorContains(err, "has nulls")

		fieldsDest3NonNullable := []arrow.Field{
			{Name: "c", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		}
		dest3NonNullable := arrow.StructOf(fieldsDest3NonNullable...)
		options3NoNullable := compute.SafeCastOptions(dest3NonNullable)
		out3, err := compute.CastArray(context.TODO(), srcNullable, options3NoNullable)
		c.NoError(err) // column c has no nulls
		defer out3.Release()
		c.Equal(3, out3.Len())

		// slice that skips the nulls in a and b succeeds
		sliced := array.NewSlice(srcNullable, 0, 1)
		defer sliced.Release()
		out4, err := compute.CastArray(context.TODO(), sliced, options1NoNullable)
		c.NoError(err)
		defer out4.Release()
	})
}

func (c *CastSuite) TestStructToStructSliced() {
	srcType := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
	)
	destType := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	)

	src, _, err := array.FromJSON(c.mem, srcType, strings.NewReader(`[
		{"a": 1, "b": 6},
		{"a": 2, "b": null},
		null,
		{"a": 4, "b": 9},
		{"a": null, "b": 10}
	]`))
	c.Require().NoError(err)
	defer src.Release()

	dest, _, err := array.FromJSON(c.mem, destType, strings.NewReader(`[
		{"a": 1, "b": 6},
		{"a": 2, "b": null},
		null,
		{"a": 4, "b": 9},
		{"a": null, "b": 10}
	]`))
	c.Require().NoError(err)
	defer dest.Release()

	for _, bounds := range [][2]int64{{1, 4}, {2, 5}, {3, 5}, {4, 5}} {
		srcSlice := array.NewSlice(src, bounds[0], bounds[1])
		destSlice := array.NewSlice(dest, bounds[0], bounds[1])
		checkCast(c.T(), srcSlice, destSlice, *compute.DefaultCastOptions(true))
		srcSlice.Release()
		destSlice.Release()
	}
}

func (c *CastSuite) smallIntArrayFromJSON(data string) arrow.Array {
	arr, _, _ := array.FromJSON(c.mem, types.NewSmallintType(), strings.NewReader(data))
	return arr
}

func (c *CastSuite) TestExtensionTypeToIntDowncast() {
	smallint := types.NewSmallintType()
	arrow.RegisterExtensionType(smallint)
	defer arrow.UnregisterExtensionType("smallint")

	c.Run("smallint(int16) to int16", func() {
		arr := c.smallIntArrayFromJSON(`[0, 100, 200, 1, 2]`)
		defer arr.Release()

		checkCastZeroCopy(c.T(), arr, arrow.PrimitiveTypes.Int16, compute.DefaultCastOptions(true))

		c.checkCast(smallint, arrow.PrimitiveTypes.Uint8,
			`[0, 100, 200, 1, 2]`, `[0, 100, 200, 1, 2]`)
	})

	c.Run("smallint(int16) to uint8 with overflow", func() {
		opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Uint8)
		c.checkCastFails(smallint, `[0, null, 256, 1, 3]`, opts)

		opts.AllowIntOverflow = true
		c.checkCastOpts(smallint, arrow.PrimitiveTypes.Uint8,
			`[0, null, 256, 1, 3]`, `[0, null, 0, 1, 3]`, *opts)
	})

	c.Run("smallint(int16) to uint8 with underflow", func() {
		opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Uint8)
		c.checkCastFails(smallint, `[0, null, -1, 1, 3]`, opts)

		opts.AllowIntOverflow = true
		c.checkCastOpts(smallint, arrow.PrimitiveTypes.Uint8,
			`[0, null, -1, 1, 3]`, `[0, null, 255, 1, 3]`, *opts)
	})
}

func (c *CastSuite) TestNoOutBitmapIfIsAllValid() {
	a, _, _ := array.FromJSON(c.mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[1]`))
	defer a.Release()

	opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int32)
	result, err := compute.CastArray(context.Background(), a, opts)
	c.NoError(err)
	c.NotNil(a.Data().Buffers()[0])
	c.Nil(result.Data().Buffers()[0])
}

func (c *CastSuite) TestFromDictionary() {
	ctx := compute.WithAllocator(context.Background(), c.mem)

	dictionaries := []arrow.Array{}

	bools, _, err := array.FromJSON(c.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(`[true, false, true, false, null]`))
	c.Require().NoError(err)
	defer bools.Release()
	dictionaries = append(dictionaries, bools)

	dates, _, err := array.FromJSON(c.mem, arrow.FixedWidthTypes.Date32, strings.NewReader(`[0, 1, -1, 2, null]`))
	c.Require().NoError(err)
	defer dates.Release()
	dictionaries = append(dictionaries, dates)

	for _, ty := range numericTypes {
		a, _, _ := array.FromJSON(c.mem, ty, strings.NewReader(`[23, 12, 45, 12, null]`))
		defer a.Release()
		dictionaries = append(dictionaries, a)
	}

	for _, ty := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		a, _, _ := array.FromJSON(c.mem, ty, strings.NewReader(`["foo", "bar", "baz", "foo", null]`))
		defer a.Release()
		dictionaries = append(dictionaries, a)
	}

	for _, d := range dictionaries {
		for _, ty := range dictIndexTypes {
			indices, _, _ := array.FromJSON(c.mem, ty, strings.NewReader(`[4, 0, 1, 2, 0, 4, null, 2]`))

			expected, err := compute.Take(ctx, compute.TakeOptions{}, &compute.ArrayDatum{Value: d.Data()}, &compute.ArrayDatum{Value: indices.Data()})
			c.Require().NoError(err)
			exp := expected.(*compute.ArrayDatum).MakeArray()

			dictArr := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: ty, ValueType: d.DataType()}, indices, d)
			checkCast(c.T(), dictArr, exp, *compute.SafeCastOptions(d.DataType()))

			indices.Release()
			expected.Release()
			exp.Release()
			dictArr.Release()
		}
	}
}

func TestCasts(t *testing.T) {
	suite.Run(t, new(CastSuite))
}

func TestCastToStringReleasesBuilderArray(t *testing.T) {
	tests := []struct {
		dt              arrow.DataType
		inJSON, outJSON string
	}{
		{arrow.FixedWidthTypes.Boolean, `[true, null, false]`, `["true", null, "false"]`},
		{arrow.PrimitiveTypes.Int8, `[-1, null, 2]`, `["-1", null, "2"]`},
		{arrow.PrimitiveTypes.Uint8, `[1, null, 2]`, `["1", null, "2"]`},
		{arrow.PrimitiveTypes.Int16, `[-1, null, 2]`, `["-1", null, "2"]`},
		{arrow.PrimitiveTypes.Uint16, `[1, null, 2]`, `["1", null, "2"]`},
		{arrow.PrimitiveTypes.Int32, `[-1, null, 2]`, `["-1", null, "2"]`},
		{arrow.PrimitiveTypes.Uint32, `[1, null, 2]`, `["1", null, "2"]`},
		{arrow.PrimitiveTypes.Int64, `[-1, null, 2]`, `["-1", null, "2"]`},
		{arrow.PrimitiveTypes.Uint64, `[1, null, 2]`, `["1", null, "2"]`},
		{arrow.PrimitiveTypes.Float32, `[1.5, null, 2]`, `["1.5", null, "2"]`},
		{arrow.PrimitiveTypes.Float64, `[1.5, null, 2]`, `["1.5", null, "2"]`},
		{arrow.FixedWidthTypes.Date32, `[0, null, 1]`, `["1970-01-01", null, "1970-01-02"]`},
		{arrow.FixedWidthTypes.Date64, `[0, null, 86400000]`, `["1970-01-01", null, "1970-01-02"]`},
		{arrow.FixedWidthTypes.Time32s, `[1, null, 62]`, `["00:00:01", null, "00:01:02"]`},
		{arrow.FixedWidthTypes.Time64ns, `[0, null, 1]`, `["00:00:00.000000000", null, "00:00:00.000000001"]`},
		{&arrow.TimestampType{Unit: arrow.Second}, `[0, null, 1]`, `["1970-01-01 00:00:00", null, "1970-01-01 00:00:01"]`},
		{arrow.FixedWidthTypes.Timestamp_s, `[0, null, 1]`, `["1970-01-01 00:00:00Z", null, "1970-01-01 00:00:01Z"]`},
	}

	for _, outType := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView} {
		for _, tt := range tests {
			t.Run(fmt.Sprintf("%s->%s", tt.dt, outType), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				in, _, err := array.FromJSON(mem, tt.dt, strings.NewReader(tt.inJSON))
				require.NoError(t, err)
				defer in.Release()
				expected, _, err := array.FromJSON(mem, outType, strings.NewReader(tt.outJSON))
				require.NoError(t, err)
				defer expected.Release()

				out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(outType))
				require.NoError(t, err)
				defer out.Release()
				assertArraysEqual(t, expected, out)
			})
		}
	}
}

func TestCastFixedSizeBinaryToBinaryNoLeak(t *testing.T) {
	fsbt := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	tests := []struct {
		outType      arrow.DataType
		unslicedJSON string
		slicedJSON   string
	}{
		{arrow.BinaryTypes.Binary, `["YWJj", "ZGVm", null, "eHl6"]`, `["ZGVm", null, "eHl6"]`},
		{arrow.BinaryTypes.LargeBinary, `["YWJj", "ZGVm", null, "eHl6"]`, `["ZGVm", null, "eHl6"]`},
		{arrow.BinaryTypes.String, `["abc", "def", null, "xyz"]`, `["def", null, "xyz"]`},
		{arrow.BinaryTypes.LargeString, `["abc", "def", null, "xyz"]`, `["def", null, "xyz"]`},
	}

	for _, tt := range tests {
		for _, sliced := range []bool{false, true} {
			name := fmt.Sprintf("%s->%s", fsbt, tt.outType)
			if sliced {
				name += "/sliced"
			}
			t.Run(name, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				in, _, err := array.FromJSON(mem, fsbt, strings.NewReader(`["YWJj", "ZGVm", null, "eHl6"]`))
				require.NoError(t, err)
				defer in.Release()

				expJSON := tt.unslicedJSON
				if sliced {
					s := array.NewSlice(in, 1, 4)
					defer s.Release()
					in = s
					expJSON = tt.slicedJSON
				}

				expected, _, err := array.FromJSON(mem, tt.outType, strings.NewReader(expJSON))
				require.NoError(t, err)
				defer expected.Release()

				out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(tt.outType))
				require.NoError(t, err)
				defer out.Release()
				require.Equal(t, 1, out.NullN())
				assertArraysEqual(t, expected, out)
			})
		}
	}
}

const rngseed = 0x94378165

func benchmarkNumericCast(b *testing.B, fromType, toType arrow.DataType, opts compute.CastOptions, size, min, max int64, nullprob float64) {
	rng := gen.NewRandomArrayGenerator(rngseed, memory.DefaultAllocator)
	arr := rng.Numeric(fromType.ID(), size, min, max, nullprob)
	var (
		err   error
		out   compute.Datum
		ctx   = context.Background()
		input = compute.NewDatum(arr.Data())
	)

	b.Cleanup(func() {
		arr.Release()
		input.Release()
	})

	opts.ToType = toType
	b.ResetTimer()
	b.SetBytes(size * int64(fromType.(arrow.FixedWidthDataType).Bytes()))
	for i := 0; i < b.N; i++ {
		out, err = compute.CastDatum(ctx, input, &opts)
		if err != nil {
			b.Fatal(err)
		}
		out.Release()
	}
}

func benchmarkFloatingToIntegerCast(b *testing.B, fromType, toType arrow.DataType, opts compute.CastOptions, size, min, max int64, nullprob float64) {
	rng := gen.NewRandomArrayGenerator(rngseed, memory.DefaultAllocator)
	arr := rng.Numeric(toType.ID(), size, min, max, nullprob)
	asFloat, err := compute.CastToType(context.Background(), arr, fromType)
	if err != nil {
		b.Fatal(err)
	}
	arr.Release()

	var (
		out   compute.Datum
		ctx   = context.Background()
		input = compute.NewDatum(asFloat.Data())
	)

	b.Cleanup(func() {
		asFloat.Release()
		input.Release()
	})

	opts.ToType = toType
	b.ResetTimer()
	b.SetBytes(size * int64(fromType.(arrow.FixedWidthDataType).Bytes()))
	for i := 0; i < b.N; i++ {
		out, err = compute.CastDatum(ctx, input, &opts)
		if err != nil {
			b.Fatal(err)
		}
		out.Release()
	}
}

func BenchmarkCasting(b *testing.B) {
	type benchfn func(b *testing.B, fromType, toType arrow.DataType, opts compute.CastOptions, size, min, max int64, nullprob float64)

	tests := []struct {
		from, to arrow.DataType
		min, max int64
		safe     bool
		fn       benchfn
	}{
		{arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int32, math.MinInt32, math.MaxInt32, true, benchmarkNumericCast},
		{arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int32, math.MinInt32, math.MaxInt32, false, benchmarkNumericCast},
		{arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Int32, 0, math.MaxInt32, true, benchmarkNumericCast},
		{arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Float64, 0, 1000, true, benchmarkNumericCast},
		{arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Float64, 0, 1000, false, benchmarkNumericCast},
		{arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Int32, -1000, 1000, true, benchmarkFloatingToIntegerCast},
		{arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Int32, -1000, 1000, false, benchmarkFloatingToIntegerCast},
	}

	for _, tt := range tests {
		for _, sz := range []int64{int64(CpuCacheSizes[1]) /* L2 Cache Size */} {
			for _, nullProb := range []float64{0, 0.1, 0.5, 0.9, 1} {
				arraySize := sz / int64(tt.from.(arrow.FixedWidthDataType).Bytes())
				opts := compute.DefaultCastOptions(tt.safe)
				b.Run(fmt.Sprintf("sz=%d/nullprob=%.2f/from=%s/to=%s/safe=%t", arraySize, nullProb, tt.from, tt.to, tt.safe), func(b *testing.B) {
					tt.fn(b, tt.from, tt.to, *opts, arraySize, tt.min, tt.max, nullProb)
				})
			}
		}
	}
}

func TestCastArrayChunkedResult(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// int32 to utf8 can't write into one preallocated output, so a small
	// ChunkSize makes the executor return one chunk per batch.
	execCtx := compute.DefaultExecCtx()
	execCtx.ChunkSize = 2
	ctx := compute.SetExecCtx(compute.WithAllocator(context.Background(), mem), execCtx)

	arr, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, null, 3, 4, 5]`))
	require.NoError(t, err)
	defer arr.Release()
	expected, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["1", null, "3", "4", "5"]`))
	require.NoError(t, err)
	defer expected.Release()

	out, err := compute.CastToType(ctx, arr, arrow.BinaryTypes.String)
	require.NoError(t, err)
	defer out.Release()
	assertArraysEqual(t, expected, out)
}

func TestIntegerToDecimalScalarMatchesArray(t *testing.T) {
	ctx := context.Background()
	for _, from := range []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64,
	} {
		val, err := scalar.ParseScalar(from, "7")
		require.NoError(t, err)
		arr, err := scalar.MakeArrayFromScalar(val, 1, memory.DefaultAllocator)
		require.NoError(t, err)
		defer arr.Release()

		for _, scale := range []int32{-2, 0, 2} {
			for precision := int32(1); precision <= 38; precision++ {
				for _, to := range []arrow.DataType{
					&arrow.Decimal128Type{Precision: precision, Scale: scale},
					&arrow.Decimal256Type{Precision: precision, Scale: scale},
				} {
					got, scalarErr := val.CastTo(to)
					out, arrayErr := compute.CastArray(ctx, arr, compute.SafeCastOptions(to))
					if arrayErr != nil {
						assert.ErrorIs(t, scalarErr, arrow.ErrInvalid, "%s to %s", from, to)
						continue
					}
					want, err := scalar.GetScalar(out, 0)
					out.Release()
					require.NoError(t, err)
					if assert.NoError(t, scalarErr, "%s to %s", from, to) {
						assert.True(t, scalar.Equals(want, got), "%s to %s: want %s, got %s", from, to, want, got)
					}
				}
			}
		}
	}
}
