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

package scalar_test

import (
	"bytes"
	"fmt"
	"math"
	"math/bits"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/internal/utils/maphash"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/apache/arrow-go/v18/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

func assertScalarsEqual(t *testing.T, expected, actual scalar.Scalar) {
	assert.Truef(t, scalar.Equals(expected, actual), "Expected:\n%s\nActual:\n%s", expected, actual)
	seed := maphash.MakeSeed()
	assert.Equal(t, scalar.Hash(seed, expected), scalar.Hash(seed, actual))
}

func assertMakeScalarParam(t *testing.T, expected scalar.Scalar, dt arrow.DataType, val interface{}) {
	out, err := scalar.MakeScalarParam(val, dt)
	assert.NoError(t, err)
	assert.NoError(t, out.Validate())
	assert.NoError(t, out.ValidateFull())
	assertScalarsEqual(t, expected, out)
}

func assertMakeScalar(t *testing.T, expected scalar.Scalar, val interface{}) {
	out := scalar.MakeScalar(val)
	assert.NoError(t, out.Validate())
	assert.NoError(t, out.ValidateFull())
	assertScalarsEqual(t, expected, out)
}

func assertParseScalar(t *testing.T, dt arrow.DataType, str string, expected scalar.Scalar) {
	out, err := scalar.ParseScalar(dt, str)
	assert.NoError(t, err)
	assert.NoError(t, out.Validate())
	assert.NoError(t, out.ValidateFull())
	assertScalarsEqual(t, expected, out)
}

func TestMakeScalarInt(t *testing.T) {
	three := scalar.MakeScalar(int(3))
	assert.NoError(t, three.ValidateFull())

	var expected scalar.Scalar
	if bits.UintSize == 32 {
		expected = scalar.NewInt32Scalar(3)
	} else {
		expected = scalar.NewInt64Scalar(3)
	}

	assert.Equal(t, expected, three)
	assertMakeScalar(t, expected, int(3))
	assertParseScalar(t, expected.DataType(), "3", expected)
}

func checkMakeNullScalar(t *testing.T, dt arrow.DataType) scalar.Scalar {
	s := scalar.MakeNullScalar(dt)
	assert.NoError(t, s.Validate())
	assert.NoError(t, s.ValidateFull())
	assert.True(t, arrow.TypeEqual(s.DataType(), dt))
	assert.False(t, s.IsValid())
	return s
}

func TestMakeNullExtensionScalar(t *testing.T) {
	dt := types.NewSmallintType()
	sc := checkMakeNullScalar(t, dt)
	ext := sc.(*scalar.Extension)
	require.NotNil(t, ext.Value)
	assert.False(t, ext.Value.IsValid())
	assert.True(t, arrow.TypeEqual(dt.StorageType(), ext.Value.DataType()))
}

func TestNullExtensionScalarValidateRejectsNonNullStorage(t *testing.T) {
	sc := scalar.NewExtensionScalar(scalar.NewInt16Scalar(1), types.NewSmallintType())
	sc.Valid = false

	assert.ErrorContains(t, sc.Validate(), "non-null storage value")
	assert.ErrorContains(t, sc.ValidateFull(), "non-null storage value")
}

func TestExtensionScalarStringUsesStorageValue(t *testing.T) {
	sc := scalar.NewExtensionScalar(scalar.NewInt16Scalar(42), types.NewSmallintType())
	assert.Equal(t, "42", sc.String())
}

func TestMakeScalarUint(t *testing.T) {
	three := scalar.MakeScalar(uint(3))
	assert.NoError(t, three.ValidateFull())

	var expected scalar.Scalar
	if bits.UintSize == 32 {
		expected = scalar.NewUint32Scalar(3)
	} else {
		expected = scalar.NewUint64Scalar(3)
	}

	assert.Equal(t, expected, three)
	assertMakeScalar(t, expected, uint(3))
	assertParseScalar(t, expected.DataType(), "3", expected)
}

func TestBasicDecimal128(t *testing.T) {
	ty := &arrow.Decimal128Type{Precision: 3, Scale: 2}
	pi := scalar.NewDecimal128Scalar(decimal128.New(0, 314), ty)
	pi2 := scalar.NewDecimal128Scalar(decimal128.FromI64(628), ty)
	null := checkMakeNullScalar(t, ty)

	assert.NoError(t, pi.ValidateFull())
	assert.True(t, pi.IsValid())
	assert.Equal(t, decimal128.FromI64(314), pi.Value)

	assert.NoError(t, null.ValidateFull())
	assert.False(t, null.IsValid())

	assert.False(t, scalar.Equals(pi, pi2))

	_, err := pi.CastTo(&arrow.Decimal128Type{Precision: 38, Scale: 38})
	assert.EqualError(t, err, "rescale data loss")
}

func TestBasicDecimal256(t *testing.T) {
	ty := &arrow.Decimal256Type{Precision: 3, Scale: 2}
	pi := scalar.NewDecimal256Scalar(decimal256.New(0, 0, 0, 314), ty)
	pi2 := scalar.NewDecimal256Scalar(decimal256.FromI64(628), ty)
	null := checkMakeNullScalar(t, ty)

	assert.NoError(t, pi.ValidateFull())
	assert.True(t, pi.IsValid())
	assert.Equal(t, decimal256.FromI64(314), pi.Value)

	assert.NoError(t, null.ValidateFull())
	assert.False(t, null.IsValid())

	assert.False(t, scalar.Equals(pi, pi2))
}

func TestDecimalScalarStringCastUsesExactScaling(t *testing.T) {
	decimal128Type := &arrow.Decimal128Type{Precision: 38, Scale: 20}
	decimal128Value, err := decimal128.FromString("-123456789012345678.90123456789012345678", decimal128Type.Precision, decimal128Type.Scale)
	require.NoError(t, err)
	decimal128Scalar := scalar.NewDecimal128Scalar(decimal128Value, decimal128Type)
	cast128, err := decimal128Scalar.CastTo(arrow.BinaryTypes.String)
	require.NoError(t, err)
	assert.Equal(t, "-123456789012345678.90123456789012345678", cast128.String())

	decimal256Type := &arrow.Decimal256Type{Precision: 76, Scale: 76}
	decimal256Value, err := decimal256.FromString("-0.1234567812345678123456781234567812345678123456781234567812345678123456781234", decimal256Type.Precision, decimal256Type.Scale)
	require.NoError(t, err)
	decimal256Scalar := scalar.NewDecimal256Scalar(decimal256Value, decimal256Type)
	cast256, err := decimal256Scalar.CastTo(arrow.BinaryTypes.String)
	require.NoError(t, err)
	assert.Equal(t, "-0.1234567812345678123456781234567812345678123456781234567812345678123456781234", cast256.String())

	past128 := scalar.NewDecimal128Scalar(decimal128.FromI64(12345), &arrow.Decimal128Type{Precision: 38, Scale: 39})
	_, err = past128.CastTo(arrow.BinaryTypes.String)
	assert.EqualError(t, err, "scale 39 out of range for decimal128, must be between -38 and 38", "decimal128 cast at scale 39")
	assert.Equal(t, "...", past128.String(), "decimal128 String at scale 39")
	past256 := scalar.NewDecimal256Scalar(decimal256.FromI64(12345), &arrow.Decimal256Type{Precision: 76, Scale: 77})
	_, err = past256.CastTo(arrow.BinaryTypes.String)
	assert.EqualError(t, err, "scale 77 out of range for decimal256, must be between -76 and 76", "decimal256 cast at scale 77")
	assert.Equal(t, "...", past256.String(), "decimal256 String at scale 77")
}

func TestNumericScalarCastToDecimal(t *testing.T) {
	uint64MaxType := &arrow.Decimal256Type{Precision: 22, Scale: 2}
	uint64Max, err := scalar.ParseScalar(uint64MaxType, "18446744073709551615")
	require.NoError(t, err)

	casts := []struct {
		in   scalar.Scalar
		to   arrow.DataType
		want scalar.Scalar
	}{
		{scalar.NewInt64Scalar(5), &arrow.Decimal128Type{Precision: 21, Scale: 2},
			scalar.NewDecimal128Scalar(decimal128.FromI64(500), &arrow.Decimal128Type{Precision: 21, Scale: 2})},
		{scalar.NewInt8Scalar(-7), &arrow.Decimal128Type{Precision: 5, Scale: 2},
			scalar.NewDecimal128Scalar(decimal128.FromI64(-700), &arrow.Decimal128Type{Precision: 5, Scale: 2})},
		{scalar.NewInt64Scalar(5), &arrow.Decimal128Type{Precision: 19, Scale: 0},
			scalar.NewDecimal128Scalar(decimal128.FromI64(5), &arrow.Decimal128Type{Precision: 19, Scale: 0})},
		{scalar.NewInt64Scalar(5), &arrow.Decimal256Type{Precision: 21, Scale: 2},
			scalar.NewDecimal256Scalar(decimal256.FromI64(500), &arrow.Decimal256Type{Precision: 21, Scale: 2})},
		{scalar.NewUint64Scalar(math.MaxUint64), uint64MaxType, uint64Max},
	}
	for _, tc := range casts {
		got, err := tc.in.CastTo(tc.to)
		require.NoError(t, err, "%s cast to %s", tc.in.DataType(), tc.to)
		assertScalarsEqual(t, tc.want, got)
	}

	// The check is on the types, so these fail even though the values would fit.
	for _, tc := range []struct {
		in scalar.Scalar
		to arrow.DataType
	}{
		{scalar.NewInt64Scalar(5), &arrow.Decimal128Type{Precision: 10, Scale: 2}},
		{scalar.NewInt64Scalar(5), &arrow.Decimal256Type{Precision: 10, Scale: 2}},
		{scalar.NewInt8Scalar(-7), &arrow.Decimal128Type{Precision: 4, Scale: 2}},
		{scalar.NewInt64Scalar(500), &arrow.Decimal128Type{Precision: 10, Scale: -2}},
		{scalar.NewInt64Scalar(500), &arrow.Decimal256Type{Precision: 10, Scale: -2}},
	} {
		_, err := tc.in.CastTo(tc.to)
		assert.ErrorIs(t, err, arrow.ErrInvalid, "%s cast to %s", tc.in.DataType(), tc.to)
	}
}

func TestScalarCastToNarrowerDecimal(t *testing.T) {
	dec32 := &arrow.Decimal32Type{Precision: 5, Scale: 2}
	dec64 := &arrow.Decimal64Type{Precision: 12, Scale: 3}
	dec128 := &arrow.Decimal128Type{Precision: 20, Scale: 2}
	want32 := scalar.NewDecimal32Scalar(-12350, dec32)
	want64 := scalar.NewDecimal64Scalar(-123500, dec64)
	want128 := scalar.NewDecimal128Scalar(decimal128.FromI64(-12350), dec128)

	for _, tt := range []struct {
		value scalar.Scalar
		want  []scalar.Scalar
	}{
		{scalar.NewFloat32Scalar(-123.5), []scalar.Scalar{want32, want64}},
		{scalar.NewFloat64Scalar(-123.5), []scalar.Scalar{want32, want64}},
		{scalar.NewDecimal128Scalar(decimal128.FromI64(-1235), &arrow.Decimal128Type{Precision: 38, Scale: 1}),
			[]scalar.Scalar{want32, want64}},
		{scalar.NewDecimal256Scalar(decimal256.FromI64(-1235), &arrow.Decimal256Type{Precision: 76, Scale: 1}),
			[]scalar.Scalar{want32, want64, want128}},
	} {
		for _, want := range tt.want {
			t.Run(tt.value.DataType().String()+" to "+want.DataType().String(), func(t *testing.T) {
				got, err := tt.value.CastTo(want.DataType())
				require.NoError(t, err)
				assertScalarsEqual(t, want, got)
			})
		}

		_, err := tt.value.CastTo(&arrow.Decimal32Type{Precision: 4, Scale: 2})
		assert.Error(t, err, "%s does not fit in four digits", tt.value.DataType())
	}

	// a value too large for the target's storage must not wrap around
	for _, value := range []scalar.Scalar{
		scalar.NewDecimal128Scalar(decimal128.New(1, 5), &arrow.Decimal128Type{Precision: 38}),
		scalar.NewDecimal256Scalar(decimal256.New(1, 0, 0, 5), &arrow.Decimal256Type{Precision: 76}),
	} {
		for _, to := range []arrow.DataType{&arrow.Decimal32Type{Precision: 9}, &arrow.Decimal64Type{Precision: 18}} {
			_, err := value.CastTo(to)
			assert.Error(t, err, "%s to %s", value.DataType(), to)
		}
	}
	_, err := scalar.NewDecimal256Scalar(decimal256.New(1, 0, 0, 5), &arrow.Decimal256Type{Precision: 76}).CastTo(&arrow.Decimal128Type{Precision: 38})
	assert.Error(t, err)

	// dropping a nonzero digit is an error
	_, err = scalar.NewDecimal128Scalar(decimal128.FromI64(12345), &arrow.Decimal128Type{Precision: 10, Scale: 3}).CastTo(dec32)
	assert.Error(t, err)
}

func TestDecimal32And64Scalars(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	wider := []scalar.Scalar{
		scalar.NewDecimal64Scalar(-12345, &arrow.Decimal64Type{Precision: 10, Scale: 2}),
		scalar.NewDecimal128Scalar(decimal128.FromI64(-123450), &arrow.Decimal128Type{Precision: 20, Scale: 3}),
		scalar.NewDecimal256Scalar(decimal256.FromI64(-12345), &arrow.Decimal256Type{Precision: 40, Scale: 2}),
	}
	tests := []struct {
		value   scalar.Scalar
		native  any
		casts   []scalar.Scalar
		invalid []arrow.DataType
	}{
		{
			value:  scalar.NewDecimal32Scalar(-12345, &arrow.Decimal32Type{Precision: 5, Scale: 2}),
			native: decimal.Decimal32(-12345),
			casts:  append([]scalar.Scalar{scalar.NewDecimal32Scalar(-1234500, &arrow.Decimal32Type{Precision: 7, Scale: 4})}, wider...),
			invalid: []arrow.DataType{
				&arrow.Decimal32Type{Precision: 4, Scale: 2},
				&arrow.Decimal64Type{Precision: 12, Scale: 1},
				&arrow.Decimal256Type{Precision: 76, Scale: 76},
				arrow.PrimitiveTypes.Int32,
			},
		},
		{
			value:  scalar.NewDecimal64Scalar(-12345, &arrow.Decimal64Type{Precision: 12, Scale: 2}),
			native: decimal.Decimal64(-12345),
			casts:  append([]scalar.Scalar{scalar.NewDecimal32Scalar(-12345, &arrow.Decimal32Type{Precision: 9, Scale: 2})}, wider...),
			invalid: []arrow.DataType{
				&arrow.Decimal32Type{Precision: 4, Scale: 2},
				&arrow.Decimal128Type{Precision: 4, Scale: 2},
			},
		},
	}

	for _, tc := range tests {
		dt := tc.value.DataType()
		t.Run(dt.String(), func(t *testing.T) {
			assert.Equal(t, "-123.45", tc.value.String())
			assertMakeScalarParam(t, tc.value, dt, tc.native)
			assertMakeScalarParam(t, tc.value, dt, "-123.45")
			other, err := scalar.ParseScalar(dt, "123.45")
			require.NoError(t, err)
			assert.False(t, scalar.Equals(tc.value, other))
			_, err = scalar.MakeScalarParam(tc.native, arrow.PrimitiveTypes.Int32)
			assert.Error(t, err)
			_, err = scalar.ParseScalar(dt, "12345678901234.5")
			assert.Error(t, err)

			null := checkMakeNullScalar(t, dt)
			assert.Equal(t, "null", null.String())
			for _, want := range tc.casts {
				got, err := tc.value.CastTo(want.DataType())
				require.NoError(t, err, "cast to %s", want.DataType())
				assertScalarsEqual(t, want, got)

				got, err = null.CastTo(want.DataType())
				require.NoError(t, err)
				assert.False(t, got.IsValid())
				assert.True(t, arrow.TypeEqual(want.DataType(), got.DataType()))
			}
			for _, to := range tc.invalid {
				_, err := tc.value.CastTo(to)
				assert.Error(t, err, "cast to %s", to)
			}

			expected, _, err := array.FromJSON(mem, dt, strings.NewReader(`["-123.45", null]`))
			require.NoError(t, err)
			defer expected.Release()
			for i, want := range []scalar.Scalar{tc.value, null} {
				got, err := scalar.GetScalar(expected, i)
				require.NoError(t, err)
				assertScalarsEqual(t, want, got)
			}

			bldr := array.NewBuilder(mem, dt)
			defer bldr.Release()
			require.NoError(t, scalar.AppendSlice(bldr, []scalar.Scalar{tc.value, null}))
			appended := bldr.NewArray()
			defer appended.Release()
			assert.Truef(t, array.Equal(expected, appended), "expected: %s, got: %s", expected, appended)
		})
	}

	_, err := scalar.NewDecimal32Scalar(1, &arrow.Decimal32Type{Precision: 9, Scale: 10}).CastTo(&arrow.Decimal32Type{Precision: 9, Scale: 80})
	assert.Error(t, err)
	assert.Equal(t, "1e-19", scalar.NewDecimal32Scalar(1, &arrow.Decimal32Type{Precision: 1, Scale: 19}).String())
	assert.Equal(t, "1e-19", scalar.NewDecimal64Scalar(1, &arrow.Decimal64Type{Precision: 1, Scale: 19}).String())
	assert.Equal(t, "-1.2345e-999996", scalar.NewDecimal32Scalar(-12345, &arrow.Decimal32Type{Precision: 9, Scale: 1_000_000}).String())
	assert.Equal(t, "1.2345e+1000004", scalar.NewDecimal64Scalar(12345, &arrow.Decimal64Type{Precision: 18, Scale: -1_000_000}).String())
	assert.Equal(t, "0", scalar.NewDecimal32Scalar(0, &arrow.Decimal32Type{Precision: 9, Scale: 1_000_000}).String())
	assert.Equal(t, "-1.2345e-999996", scalar.NewDecimal32Scalar(-12345, &arrow.Decimal32Type{Precision: -1, Scale: 1_000_000}).String())
	b64 := array.NewDecimal64Builder(mem, &arrow.Decimal64Type{Precision: 18, Scale: 1_000_000})
	defer b64.Release()
	b64.Append(12345)
	huge := b64.NewDecimalArray()
	defer huge.Release()
	assert.Equal(t, "1.2345e-999996", huge.ValueStr(0))
}

func TestBinaryScalarBasics(t *testing.T) {
	data := "test data"
	buf := memory.NewBufferBytes([]byte(data))

	value := scalar.NewBinaryScalar(buf, arrow.BinaryTypes.Binary)
	assert.NoError(t, value.ValidateFull())
	assert.True(t, bytes.Equal(value.Value.Bytes(), buf.Bytes()))
	assert.True(t, value.IsValid())
	assert.True(t, arrow.TypeEqual(value.DataType(), arrow.BinaryTypes.Binary))

	nullValue := checkMakeNullScalar(t, arrow.BinaryTypes.Binary)
	assert.False(t, nullValue.IsValid())
	assert.Nil(t, nullValue.(*scalar.Binary).Value)
	assert.NoError(t, nullValue.ValidateFull())

	value2 := scalar.NewStringScalarFromBuffer(buf)
	assert.NoError(t, value2.ValidateFull())
	assert.True(t, bytes.Equal(value2.Value.Bytes(), buf.Bytes()))
	assert.True(t, value2.IsValid())
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.String, value2.DataType()))

	assert.NotEqual(t, value2, value)
	assert.False(t, scalar.Equals(value2, value))

	value3 := scalar.NewStringScalar(data)
	assert.True(t, scalar.Equals(value2, value3))
}

func TestBooleanScalarIdentityCast(t *testing.T) {
	for _, value := range []bool{false, true} {
		src := scalar.NewBooleanScalar(value)
		got, err := src.CastTo(arrow.FixedWidthTypes.Boolean)
		require.NoError(t, err)
		assert.Same(t, src, got)
	}

	null := scalar.MakeNullScalar(arrow.FixedWidthTypes.Boolean)
	got, err := null.CastTo(arrow.FixedWidthTypes.Boolean)
	require.NoError(t, err)
	assert.Same(t, null, got)
}

func TestBinaryScalarValidateErrors(t *testing.T) {
	sc := scalar.NewBinaryScalar(memory.NewBufferBytes([]byte("xxx")), arrow.BinaryTypes.Binary)
	sc.Valid = false
	assert.Error(t, sc.Validate())
	assert.Error(t, sc.ValidateFull())

	nullScalar := scalar.MakeNullScalar(arrow.BinaryTypes.Binary)
	nullScalar.(*scalar.Binary).Valid = true
	assert.Error(t, nullScalar.Validate())
	assert.Error(t, nullScalar.ValidateFull())
}

func TestBinaryScalarCastToBinaryUsesTargetType(t *testing.T) {
	buf := memory.NewBufferBytes([]byte("abc"))
	defer buf.Release()

	scalars := []scalar.BinaryScalar{
		scalar.NewBinaryScalar(buf, arrow.BinaryTypes.Binary),
		scalar.NewLargeBinaryScalar(buf),
		scalar.NewFixedSizeBinaryScalar(buf, &arrow.FixedSizeBinaryType{ByteWidth: 3}),
	}
	for _, src := range scalars {
		t.Run(src.DataType().Name(), func(t *testing.T) {
			defer src.Release()

			got, err := src.CastTo(arrow.BinaryTypes.Binary)
			require.NoError(t, err)
			defer got.(scalar.Releasable).Release()
			assert.IsType(t, &scalar.Binary{}, got)
			assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.Binary, got.DataType()))
			assert.Equal(t, []byte("abc"), got.(scalar.BinaryScalar).Data())
		})
	}
}

func TestStringMakeScalar(t *testing.T) {
	assertMakeScalar(t, scalar.NewStringScalar("three"), "three")
	assertParseScalar(t, arrow.BinaryTypes.String, "three", scalar.NewStringScalar("three"))
}

func TestParseLargeStringAndLargeBinary(t *testing.T) {
	assertParseScalar(t, arrow.BinaryTypes.LargeString, "three", scalar.NewLargeStringScalar("three"))
	buf := memory.NewBufferBytes([]byte("three"))
	defer buf.Release()
	assertParseScalar(t, arrow.BinaryTypes.LargeBinary, "three", scalar.NewLargeBinaryScalar(buf))

	got, err := scalar.NewStringScalar("three").CastTo(arrow.BinaryTypes.LargeString)
	require.NoError(t, err)
	assert.IsType(t, &scalar.LargeString{}, got)
	assertScalarsEqual(t, scalar.NewLargeStringScalar("three"), got)

	got, err = scalar.NewStringScalar("three").CastTo(arrow.BinaryTypes.LargeBinary)
	require.NoError(t, err)
	assert.IsType(t, &scalar.LargeBinary{}, got)

	got, err = scalar.NewLargeStringScalar("three").CastTo(arrow.BinaryTypes.LargeString)
	require.NoError(t, err)
	assertScalarsEqual(t, scalar.NewLargeStringScalar("three"), got)
}

func TestStringScalarValidateErrors(t *testing.T) {
	sc := scalar.NewStringScalar("xxx")
	sc.Valid = false
	assert.Error(t, sc.Validate())
	assert.Error(t, sc.ValidateFull())

	nullScalar := scalar.MakeNullScalar(arrow.BinaryTypes.String)
	nullScalar.(*scalar.String).Valid = true
	assert.Error(t, nullScalar.Validate())
	assert.Error(t, nullScalar.ValidateFull())

	// invalid utf8
	sc = scalar.NewStringScalarFromBuffer(memory.NewBufferBytes([]byte{0xff}))
	assert.NoError(t, sc.Validate())
	assert.Error(t, sc.ValidateFull())
}

func TestFixedSizeBinaryScalarBasics(t *testing.T) {
	data := "test data"
	buf := memory.NewBufferBytes([]byte(data))

	exType := &arrow.FixedSizeBinaryType{ByteWidth: 9}

	value := scalar.NewFixedSizeBinaryScalar(buf, exType)
	assert.NoError(t, value.ValidateFull())
	assert.True(t, bytes.Equal(value.Value.Bytes(), buf.Bytes()))
	assert.True(t, value.Valid)
	assert.True(t, arrow.TypeEqual(value.DataType(), exType))

	nullValue := scalar.MakeNullScalar(exType)
	assert.NoError(t, nullValue.ValidateFull())
	assert.False(t, nullValue.IsValid())
	assert.Nil(t, nullValue.(*scalar.FixedSizeBinary).Value)
}

func TestFixedSizeBinaryMakeScalar(t *testing.T) {
	data := "test data"
	buf := memory.NewBufferBytes([]byte(data))
	exType := &arrow.FixedSizeBinaryType{ByteWidth: 9}

	assertMakeScalarParam(t, scalar.NewFixedSizeBinaryScalar(buf, exType), exType, buf)
	assertParseScalar(t, exType, data, scalar.NewFixedSizeBinaryScalar(buf, exType))

	_, err := scalar.MakeScalarParam(buf.Bytes()[:3], exType)
	assert.Error(t, err)
	_, err = scalar.ParseScalar(exType, data[:3])
	assert.Error(t, err)
}

func TestFixedSizeBinaryScalarValidateErrors(t *testing.T) {
	data := "test data"
	buf := memory.NewBufferBytes([]byte(data))
	exType := &arrow.FixedSizeBinaryType{ByteWidth: 9}

	value := scalar.NewFixedSizeBinaryScalar(buf, exType)
	assert.NoError(t, value.ValidateFull())

	value.Value.Reset(buf.Bytes()[:1])
	assert.Error(t, value.ValidateFull())
}

func TestDateScalarBasics(t *testing.T) {
	i32Val := arrow.Date32(1)
	date32Val := scalar.NewDate32Scalar(i32Val)
	date32Null := scalar.MakeNullScalar(arrow.FixedWidthTypes.Date32)
	assert.NoError(t, date32Null.ValidateFull())
	assert.NoError(t, date32Val.ValidateFull())

	assert.True(t, arrow.TypeEqual(arrow.FixedWidthTypes.Date32, date32Val.DataType()))
	assert.True(t, date32Val.IsValid())
	assert.False(t, date32Null.IsValid())

	i64Val := arrow.Date64(2)
	date64Val := scalar.NewDate64Scalar(i64Val)
	date64Null := scalar.MakeNullScalar(arrow.FixedWidthTypes.Date64)
	assert.NoError(t, date64Null.ValidateFull())
	assert.NoError(t, date64Val.ValidateFull())

	assert.True(t, arrow.TypeEqual(arrow.FixedWidthTypes.Date64, date64Val.DataType()))
	assert.True(t, date64Val.IsValid())
	assert.False(t, date64Null.IsValid())
}

func TestDateScalarMakeScalar(t *testing.T) {
	assertMakeScalar(t, scalar.NewDate32Scalar(arrow.Date32(1)), arrow.Date32(1))
	assertParseScalar(t, arrow.FixedWidthTypes.Date32, "1454-10-22", scalar.NewDate32Scalar(arrow.Date32(-188171)))
	assert.Equal(t, "1454-10-22", scalar.NewDate32Scalar(arrow.Date32(-188171)).String())

	assertMakeScalar(t, scalar.NewDate64Scalar(arrow.Date64(1)), arrow.Date64(1))
	assertParseScalar(t, arrow.FixedWidthTypes.Date64, "1454-10-22", scalar.NewDate64Scalar(arrow.Date64(-188171*(time.Hour*24).Milliseconds())))
	assert.Equal(t, "1454-10-22", scalar.NewDate64Scalar(arrow.Date64(-188171*(time.Hour*24).Milliseconds())).String())

	d32 := scalar.NewDate32Scalar(arrow.Date32(-188171))
	d64 := scalar.NewDate64Scalar(arrow.Date64(-188171 * (time.Hour * 24).Milliseconds()))

	d32Casted, err := d32.CastTo(arrow.FixedWidthTypes.Date64)
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(d64, d32Casted))

	d64Casted, err := d64.CastTo(arrow.FixedWidthTypes.Date32)
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(d64Casted, d32))
}

func TestTimeScalarsBasics(t *testing.T) {
	typ1 := arrow.FixedWidthTypes.Time32ms
	typ2 := arrow.FixedWidthTypes.Time32s
	typ3 := arrow.FixedWidthTypes.Time64us
	typ4 := arrow.FixedWidthTypes.Time64ns

	t32val := arrow.Time32(1)
	time32Val := scalar.NewTime32Scalar(t32val, typ1)
	time32Null := scalar.MakeNullScalar(typ2)
	assert.NoError(t, time32Val.ValidateFull())
	assert.NoError(t, time32Null.ValidateFull())

	assert.Equal(t, t32val, time32Val.Value)
	assert.True(t, arrow.TypeEqual(time32Val.Type, typ1))
	assert.True(t, time32Val.IsValid())
	assert.False(t, time32Null.IsValid())
	assert.True(t, arrow.TypeEqual(time32Null.DataType(), typ2))

	t64val := arrow.Time64(1)
	time64Val := scalar.NewTime64Scalar(t64val, typ3)
	time64Null := scalar.MakeNullScalar(typ4)
	assert.NoError(t, time64Val.ValidateFull())
	assert.NoError(t, time64Null.ValidateFull())

	assert.Equal(t, t64val, time64Val.Value)
	assert.True(t, arrow.TypeEqual(time64Val.Type, typ3))
	assert.True(t, time64Val.IsValid())
	assert.False(t, time64Null.IsValid())
	assert.True(t, arrow.TypeEqual(time64Null.DataType(), typ4))
}

func TestTimeScalarsMakeScalar(t *testing.T) {
	typ1 := arrow.FixedWidthTypes.Time32s
	typ2 := arrow.FixedWidthTypes.Time32ms
	typ3 := arrow.FixedWidthTypes.Time64us
	typ4 := arrow.FixedWidthTypes.Time64ns

	assertMakeScalarParam(t, scalar.NewTime32Scalar(arrow.Time32(1), typ1), typ1, arrow.Time32(1))
	assertMakeScalarParam(t, scalar.NewTime32Scalar(arrow.Time32(1), typ2), typ2, arrow.Time32(1))
	assertMakeScalarParam(t, scalar.NewTime64Scalar(arrow.Time64(1), typ3), typ3, arrow.Time64(1))
	assertMakeScalarParam(t, scalar.NewTime64Scalar(arrow.Time64(1), typ4), typ4, arrow.Time64(1))

	tententen := int64(60*(60*(10)+10) + 10)
	assertParseScalar(t, typ1, "10:10:10", scalar.NewTime32Scalar(arrow.Time32(tententen), typ1))
	assert.Equal(t, "10:10:10", scalar.NewTime32Scalar(arrow.Time32(tententen), typ1).String())

	tententen = 1000*tententen + 123
	assertParseScalar(t, typ2, "10:10:10.123", scalar.NewTime32Scalar(arrow.Time32(tententen), typ2))
	assert.Equal(t, "10:10:10.123", scalar.NewTime32Scalar(arrow.Time32(tententen), typ2).String())

	tententen = 1000*tententen + 456
	assertParseScalar(t, typ3, "10:10:10.123456", scalar.NewTime64Scalar(arrow.Time64(tententen), typ3))
	assert.Equal(t, "10:10:10.123456", scalar.NewTime64Scalar(arrow.Time64(tententen), typ3).String())

	tententen = 1000*tententen + 789
	assertParseScalar(t, typ4, "10:10:10.123456789", scalar.NewTime64Scalar(arrow.Time64(tententen), typ4))
	assert.Equal(t, "10:10:10.123456789", scalar.NewTime64Scalar(arrow.Time64(tententen), typ4).String())
}

func TestTimeScalarUnitConversions(t *testing.T) {
	tests := []struct {
		name string
		from scalar.TimeScalar
		to   arrow.DataType
		want scalar.Scalar
	}{
		{
			name: "time32 to time32",
			from: scalar.NewTime32Scalar(2, arrow.FixedWidthTypes.Time32s),
			to:   arrow.FixedWidthTypes.Time32ms,
			want: scalar.NewTime32Scalar(2000, arrow.FixedWidthTypes.Time32ms),
		},
		{
			name: "time32 to time64",
			from: scalar.NewTime32Scalar(2, arrow.FixedWidthTypes.Time32s),
			to:   arrow.FixedWidthTypes.Time64us,
			want: scalar.NewTime64Scalar(2_000_000, arrow.FixedWidthTypes.Time64us),
		},
		{
			name: "time64 to time32",
			from: scalar.NewTime64Scalar(2_000_000, arrow.FixedWidthTypes.Time64us),
			to:   arrow.FixedWidthTypes.Time32ms,
			want: scalar.NewTime32Scalar(2000, arrow.FixedWidthTypes.Time32ms),
		},
		{
			name: "time64 to time64",
			from: scalar.NewTime64Scalar(2, arrow.FixedWidthTypes.Time64us),
			to:   arrow.FixedWidthTypes.Time64ns,
			want: scalar.NewTime64Scalar(2000, arrow.FixedWidthTypes.Time64ns),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.from.CastTo(tt.to)
			require.NoError(t, err)
			assert.True(t, scalar.Equals(tt.want, got))
		})
	}
}

func TestTimestampScalarBasics(t *testing.T) {
	typ1 := arrow.FixedWidthTypes.Timestamp_ms
	typ2 := arrow.FixedWidthTypes.Timestamp_s

	val1 := arrow.Timestamp(1)
	val2 := arrow.Timestamp(2)
	tsVal1 := scalar.NewTimestampScalar(val1, typ1)
	tsVal2 := scalar.NewTimestampScalar(val2, typ2)
	tsNull := scalar.MakeNullScalar(typ1)
	assert.NoError(t, tsVal1.ValidateFull())
	assert.NoError(t, tsVal2.ValidateFull())
	assert.NoError(t, tsNull.ValidateFull())

	assert.Equal(t, val1, tsVal1.Value)

	assert.True(t, arrow.TypeEqual(tsVal1.Type, typ1))
	assert.True(t, arrow.TypeEqual(tsVal2.DataType(), typ2))
	assert.True(t, tsVal1.Valid)
	assert.True(t, tsVal2.IsValid())
	assert.False(t, tsNull.IsValid())
	assert.True(t, arrow.TypeEqual(tsNull.DataType(), typ1))

	assert.NotEqual(t, tsVal1, tsVal2)
	assert.False(t, scalar.Equals(tsVal1, tsVal2))
	assert.NotEqual(t, tsVal1, tsNull)
	assert.False(t, scalar.Equals(tsVal1, tsNull))
	assert.NotEqual(t, tsVal2, tsNull)
	assert.False(t, scalar.Equals(tsVal2, tsNull))
}

func TestTimestampScalarsMakeScalar(t *testing.T) {
	typ1 := arrow.FixedWidthTypes.Timestamp_ms
	typ2 := arrow.FixedWidthTypes.Timestamp_s
	typ3 := arrow.FixedWidthTypes.Timestamp_us
	typ4 := arrow.FixedWidthTypes.Timestamp_ns

	epochPlus1s := "1970-01-01 00:00:01Z"

	assertMakeScalarParam(t, scalar.NewTimestampScalar(arrow.Timestamp(1), typ1), typ1, arrow.Timestamp(1))
	assertParseScalar(t, typ1, epochPlus1s, scalar.NewTimestampScalar(1000, typ1))

	assertMakeScalarParam(t, scalar.NewTimestampScalar(arrow.Timestamp(1), typ2), typ2, arrow.Timestamp(1))
	assertParseScalar(t, typ2, epochPlus1s, scalar.NewTimestampScalar(arrow.Timestamp(1), typ2))

	assertMakeScalarParam(t, scalar.NewTimestampScalar(arrow.Timestamp(1), typ3), typ3, arrow.Timestamp(1))
	assertParseScalar(t, typ3, epochPlus1s, scalar.NewTimestampScalar(arrow.Timestamp(1000*1000), typ3))

	assertMakeScalarParam(t, scalar.NewTimestampScalar(arrow.Timestamp(1), typ4), typ4, arrow.Timestamp(1))
	assertParseScalar(t, typ4, epochPlus1s, scalar.NewTimestampScalar(arrow.Timestamp(1000*1000*1000), typ4))
}

func TestTimestampScalarStringRoundTrip(t *testing.T) {
	tests := []struct {
		name  string
		typ   *arrow.TimestampType
		value arrow.Timestamp
		want  string
	}{
		{
			name:  "timezone-less",
			typ:   &arrow.TimestampType{Unit: arrow.Second},
			value: 1,
			want:  "1970-01-01 00:00:01",
		},
		{
			name:  "utc",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"},
			value: 1,
			want:  "1970-01-01 00:00:01Z",
		},
		{
			name:  "fixed offset",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+02:00"},
			value: 1,
			want:  "1970-01-01 02:00:01+0200",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			value := scalar.NewTimestampScalar(tc.value, tc.typ)
			assert.Equal(t, tc.want, value.String())

			parsed, err := scalar.ParseScalar(tc.typ, value.String())
			require.NoError(t, err)
			assert.Equal(t, tc.value, parsed.(*scalar.Timestamp).Value)
		})
	}
}

func TestTimestampScalarStringRoundTripOutsideNanosecondRange(t *testing.T) {
	for _, unit := range []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond} {
		inputs := []string{
			"0000-01-01 00:00:00", "1500-06-15 12:34:56",
			"2500-06-15 12:34:56", "9999-12-31 23:59:59",
		}
		if unit != arrow.Second {
			inputs = append(inputs, "1500-06-15 12:34:56.123", "2500-06-15 12:34:56.123")
		}
		if unit == arrow.Microsecond {
			inputs = append(inputs, "1500-06-15 12:34:56.123456", "2500-06-15 12:34:56.123456")
		}
		for _, input := range inputs {
			t.Run(unit.String()+"/"+input, func(t *testing.T) {
				typ := &arrow.TimestampType{Unit: unit}
				value, err := arrow.TimestampFromString(input, unit)
				require.NoError(t, err)
				original := scalar.NewTimestampScalar(value, typ)
				require.Equal(t, input, original.String())

				parsed, err := scalar.ParseScalar(typ, original.String())
				require.NoError(t, err)
				assertScalarsEqual(t, original, parsed)
				fromParam, err := scalar.MakeScalarParam(original.String(), typ)
				require.NoError(t, err)
				assertScalarsEqual(t, original, fromParam)
			})
		}
	}
}

func TestTimestampScalarStringRoundTripBoundaries(t *testing.T) {
	for _, unit := range arrow.TimeUnitValues {
		for _, timezone := range []string{"", "UTC", "+02:00", "Europe/Berlin"} {
			for _, value := range []arrow.Timestamp{math.MinInt64, math.MaxInt64} {
				t.Run(fmt.Sprintf("%s/%s/%d", unit, timezone, value), func(t *testing.T) {
					typ := &arrow.TimestampType{Unit: unit, TimeZone: timezone}
					original := scalar.NewTimestampScalar(value, typ)
					if unit == arrow.Second && value == math.MinInt64 {
						assert.Equal(t, "-9223372036854775808", original.String())
					}

					parsed, err := scalar.ParseScalar(typ, original.String())
					require.NoError(t, err)
					assertScalarsEqual(t, original, parsed)

					fromParam, err := scalar.MakeScalarParam(original.String(), typ)
					require.NoError(t, err)
					assertScalarsEqual(t, original, fromParam)
				})
			}
		}
	}
}

func TestTimestampScalarStringRoundTripPreservesHistoricalOffsetSeconds(t *testing.T) {
	value, err := arrow.TimestampFromString("0000-01-01 00:00:00", arrow.Second)
	require.NoError(t, err)

	typ := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"}
	scalarValue := scalar.NewTimestampScalar(value, typ)

	assert.Equal(t, "0000-01-01 00:53:28+005328", scalarValue.String())

	parsed, err := scalar.ParseScalar(typ, scalarValue.String())
	require.NoError(t, err)
	assert.Equal(t, value, parsed.(*scalar.Timestamp).Value)
}

func TestTimestampScalarsPreserveExplicitOffsetForNamedTimezone(t *testing.T) {
	typ := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"}
	value := "1970-01-01 01:00:00+05:00"

	fromParam, err := scalar.MakeScalarParam(value, typ)
	require.NoError(t, err)
	fromParse, err := scalar.ParseScalar(typ, value)
	require.NoError(t, err)

	assertScalarsEqual(t, fromParam, fromParse)
	assert.Equal(t, arrow.Timestamp(-14400), fromParse.(*scalar.Timestamp).Value)
}

func TestTimestampScalarsPreserveExplicitOffsetForFixedTimezone(t *testing.T) {
	typ := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+02:00"}
	value := "1970-01-01 01:00:00+02:00"

	fromParam, err := scalar.MakeScalarParam(value, typ)
	require.NoError(t, err)
	fromParse, err := scalar.ParseScalar(typ, value)
	require.NoError(t, err)

	assertScalarsEqual(t, fromParam, fromParse)
	assert.Equal(t, arrow.Timestamp(-3600), fromParse.(*scalar.Timestamp).Value)
}

func TestTimestampScalarsRejectTimezoneLessValuesForZonedTypes(t *testing.T) {
	value := "1970-01-01 01:00:00"
	for _, tc := range []struct {
		name string
		typ  *arrow.TimestampType
	}{
		{
			name: "named timezone",
			typ:  &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
		},
		{
			name: "fixed timezone",
			typ:  &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+02:00"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := scalar.MakeScalarParam(value, tc.typ)
			require.ErrorIs(t, err, arrow.ErrInvalid)

			_, err = scalar.ParseScalar(tc.typ, value)
			require.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestTimestampScalarsParseScalarPreservesExplicitOffset(t *testing.T) {
	tests := []struct {
		name  string
		typ   *arrow.TimestampType
		value string
		want  arrow.Timestamp
	}{
		{
			name:  "explicit offset with named type",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
			value: "1970-01-01 01:00:00+01:00",
			want:  0,
		},
		{
			name:  "explicit offset with fixed type",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+02:00"},
			value: "1970-01-01 01:00:00+02:00",
			want:  -3600,
		},
		{
			name:  "explicit utc with named type",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
			value: "1970-01-01 01:00:00Z",
			want:  3600,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := scalar.ParseScalar(tc.typ, tc.value)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.(*scalar.Timestamp).Value)
		})
	}
}

func TestTimestampScalarsRequireOffsetsForTimezoneAwareUTCRepresentations(t *testing.T) {
	value := "1970-01-01 00:00:00"
	for _, timezone := range []string{"UTC", "Utc", "Etc/UTC", "+00:00"} {
		t.Run(timezone, func(t *testing.T) {
			typ := &arrow.TimestampType{Unit: arrow.Second, TimeZone: timezone}

			_, err := scalar.MakeScalarParam(value, typ)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			_, err = scalar.ParseScalar(typ, value)
			require.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestTimestampScalarsRejectExplicitOffsetsForTimezoneLessTypes(t *testing.T) {
	typ := &arrow.TimestampType{Unit: arrow.Second}
	value := "1970-01-01 01:00:00+01:00"

	_, err := scalar.MakeScalarParam(value, typ)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	_, err = scalar.ParseScalar(typ, value)
	require.ErrorIs(t, err, arrow.ErrInvalid)
}

func TestTimestampScalarsRejectInvalidTimezone(t *testing.T) {
	typ := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "not/a_timezone"}
	value := "1970-01-01 00:00:00+01:00"

	_, err := scalar.MakeScalarParam(value, typ)
	assert.ErrorContains(t, err, "could not find timezone location")
	_, err = scalar.ParseScalar(typ, value)
	assert.ErrorContains(t, err, "could not find timezone location")
}

func TestTimestampScalarParsingMatchesTimestampBuilder(t *testing.T) {
	tests := []struct {
		name    string
		typ     *arrow.TimestampType
		value   string
		want    arrow.Timestamp
		wantErr bool
	}{
		{
			name:  "timezone-less type",
			typ:   &arrow.TimestampType{Unit: arrow.Second},
			value: "1970-01-01 01:00:00",
			want:  3600,
		},
		{
			name:  "explicit offset with named timezone",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
			value: "1970-01-01 01:00:00+01:00",
			want:  0,
		},
		{
			name:  "explicit offset with fixed timezone",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+02:00"},
			value: "1970-01-01 01:00:00+02:00",
			want:  -3600,
		},
		{
			name:  "explicit offset independent of type timezone",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
			value: "1970-01-01 01:00:00+05:00",
			want:  -14400,
		},
		{
			name:  "explicit mixed-case UTC",
			typ:   &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Utc"},
			value: "1970-01-01 00:00:00Z",
			want:  0,
		},
		{
			name:    "timezone-less value for named timezone",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
			value:   "1970-01-01 01:00:00",
			wantErr: true,
		},
		{
			name:    "timezone-less value for fixed timezone",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+02:00"},
			value:   "1970-01-01 01:00:00",
			wantErr: true,
		},
		{
			name:    "timezone-less value for mixed-case UTC",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Utc"},
			value:   "1970-01-01 00:00:00",
			wantErr: true,
		},
		{
			name:    "explicit offset for timezone-less type",
			typ:     &arrow.TimestampType{Unit: arrow.Second},
			value:   "1970-01-01 01:00:00+01:00",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fromParam, paramErr := scalar.MakeScalarParam(tc.value, tc.typ)
			fromParse, parseErr := scalar.ParseScalar(tc.typ, tc.value)
			if tc.wantErr {
				require.ErrorIs(t, paramErr, arrow.ErrInvalid)
				require.ErrorIs(t, parseErr, arrow.ErrInvalid)
			} else {
				require.NoError(t, paramErr)
				require.NoError(t, parseErr)
				assert.Equal(t, tc.want, fromParam.(*scalar.Timestamp).Value)
				assert.Equal(t, tc.want, fromParse.(*scalar.Timestamp).Value)
			}

			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			b := array.NewTimestampBuilder(mem, tc.typ)
			builderErr := b.AppendValueFromString(tc.value)
			if tc.wantErr {
				require.ErrorIs(t, builderErr, arrow.ErrInvalid)
			} else {
				require.NoError(t, builderErr)
			}
			arr := b.NewArray().(*array.Timestamp)
			if tc.wantErr {
				require.Equal(t, 1, arr.Len())
				assert.True(t, arr.IsNull(0))
			} else {
				assert.Equal(t, tc.want, arr.Value(0))
			}
			arr.Release()
			b.Release()

			jsonBuilder := array.NewTimestampBuilder(mem, tc.typ)
			jsonErr := jsonBuilder.UnmarshalJSON([]byte(`["` + tc.value + `"]`))
			if tc.wantErr {
				require.Error(t, jsonErr)
				require.Zero(t, jsonBuilder.Len())
			} else {
				require.NoError(t, jsonErr)
				jsonArr := jsonBuilder.NewArray().(*array.Timestamp)
				assert.Equal(t, tc.want, jsonArr.Value(0))
				jsonArr.Release()
			}
			jsonBuilder.Release()
			mem.AssertSize(t, 0)
		})
	}
}

func TestTimestampScalarsCasting(t *testing.T) {
	convert := func(in, out arrow.TimeUnit, val arrow.Timestamp) arrow.Timestamp {
		s, err := scalar.NewTimestampScalar(val, &arrow.TimestampType{Unit: in}).CastTo(&arrow.TimestampType{Unit: out})
		assert.NoError(t, err)
		return s.(*scalar.Timestamp).Value
	}

	assert.EqualValues(t, convert(arrow.Second, arrow.Millisecond, arrow.Timestamp(1)), 1000)
	assert.EqualValues(t, convert(arrow.Second, arrow.Nanosecond, arrow.Timestamp(1)), 1000000000)

	assert.EqualValues(t, convert(arrow.Nanosecond, arrow.Microsecond, arrow.Timestamp(1234)), 1)
	assert.EqualValues(t, convert(arrow.Microsecond, arrow.Millisecond, arrow.Timestamp(4567)), 4)

	str, err := scalar.NewTimestampScalar(arrow.Timestamp(1024), arrow.FixedWidthTypes.Timestamp_ms).CastTo(arrow.BinaryTypes.String)
	assert.NoError(t, err)
	assert.Truef(t, scalar.Equals(scalar.NewStringScalar("1970-01-01 00:00:01.024Z"), str), "expected: '1970-01-01 00:00:01.024Z', got: %s", str)

	i64, err := scalar.NewTimestampScalar(arrow.Timestamp(1024), arrow.FixedWidthTypes.Timestamp_ms).CastTo(arrow.PrimitiveTypes.Int64)
	assert.NoError(t, err)
	assert.Truef(t, scalar.Equals(scalar.NewInt64Scalar(1024), i64), "expected 1024, got %s", i64)

	const millisInDay = 86400000
	d64, err := scalar.NewTimestampScalar(arrow.Timestamp(1024*millisInDay+3), arrow.FixedWidthTypes.Timestamp_ms).CastTo(arrow.FixedWidthTypes.Date64)
	assert.NoError(t, err)

	d32, err := scalar.NewTimestampScalar(arrow.Timestamp(1024*millisInDay+3), arrow.FixedWidthTypes.Timestamp_ms).CastTo(arrow.FixedWidthTypes.Date32)
	assert.NoError(t, err)

	assert.True(t, scalar.Equals(scalar.NewDate32Scalar(arrow.Date32(1024)), d32))
	assert.Truef(t, scalar.Equals(scalar.NewDate64Scalar(arrow.Date64(1024*millisInDay)), d64), "got %s", d64)
	tms, err := scalar.NewDate64Scalar(arrow.Date64(1024 * millisInDay)).CastTo(arrow.FixedWidthTypes.Timestamp_ms)
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(tms, scalar.NewTimestampScalar(arrow.Timestamp(1024*millisInDay), arrow.FixedWidthTypes.Timestamp_ms)))

	tms, err = scalar.NewDate32Scalar(arrow.Date32(1024)).CastTo(arrow.FixedWidthTypes.Timestamp_ms)
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(tms, scalar.NewTimestampScalar(arrow.Timestamp(1024*millisInDay), arrow.FixedWidthTypes.Timestamp_ms)))

	negativeDate32, err := scalar.NewTimestampScalar(-1, arrow.FixedWidthTypes.Timestamp_ms).CastTo(arrow.FixedWidthTypes.Date32)
	assert.NoError(t, err)
	assert.Equal(t, arrow.Date32(-1), negativeDate32.(*scalar.Date32).Value)

	negativeDate64, err := scalar.NewTimestampScalar(-1, arrow.FixedWidthTypes.Timestamp_ms).CastTo(arrow.FixedWidthTypes.Date64)
	assert.NoError(t, err)
	assert.Equal(t, arrow.Date64(-millisInDay), negativeDate64.(*scalar.Date64).Value)

	localTimestamp := &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "America/Los_Angeles"}
	localDate, err := scalar.NewTimestampScalar(0, localTimestamp).CastTo(arrow.FixedWidthTypes.Date32)
	assert.NoError(t, err)
	assert.Equal(t, arrow.Date32(-1), localDate.(*scalar.Date32).Value)

	localDate64, err := scalar.NewTimestampScalar(0, localTimestamp).CastTo(arrow.FixedWidthTypes.Date64)
	assert.NoError(t, err)
	assert.Equal(t, arrow.Date64(-millisInDay), localDate64.(*scalar.Date64).Value)
}

func TestDurationScalarBasics(t *testing.T) {
	typ1 := arrow.FixedWidthTypes.Duration_ms
	typ2 := arrow.FixedWidthTypes.Duration_s

	val1 := arrow.Duration(1)
	val2 := arrow.Duration(2)
	tsVal1 := scalar.NewDurationScalar(val1, typ1)
	tsVal2 := scalar.NewDurationScalar(val2, typ2)
	tsNull := scalar.MakeNullScalar(typ1)
	assert.NoError(t, tsVal1.ValidateFull())
	assert.NoError(t, tsVal2.ValidateFull())
	assert.NoError(t, tsNull.ValidateFull())

	assert.Equal(t, val1, tsVal1.Value)

	assert.True(t, arrow.TypeEqual(tsVal1.Type, typ1))
	assert.True(t, arrow.TypeEqual(tsVal2.DataType(), typ2))
	assert.True(t, tsVal1.Valid)
	assert.False(t, tsNull.IsValid())
	assert.True(t, arrow.TypeEqual(typ1, tsNull.DataType()))

	assert.False(t, scalar.Equals(tsVal1, tsVal2))
	assert.False(t, scalar.Equals(tsVal1, tsNull))
	assert.False(t, scalar.Equals(tsNull, tsVal2))
}

func TestDurationScalarUnitConversions(t *testing.T) {
	s := scalar.NewDurationScalar(1, arrow.FixedWidthTypes.Duration_s)
	assert.Equal(t, arrow.Second, s.Unit())
	assert.Equal(t, "1s", s.String())

	converted, err := s.CastTo(arrow.FixedWidthTypes.Duration_ms)
	require.NoError(t, err)
	assert.Equal(t, arrow.Duration(1000), converted.(*scalar.Duration).Value)
}

func TestDurationScalarStringOutOfRange(t *testing.T) {
	maxSeconds := int64(math.MaxInt64 / time.Second)
	minSeconds := int64(math.MinInt64 / time.Second)

	tests := []struct {
		val  int64
		typ  arrow.DataType
		want string
	}{
		{maxSeconds, arrow.FixedWidthTypes.Duration_s, (time.Duration(maxSeconds) * time.Second).String()},
		{minSeconds, arrow.FixedWidthTypes.Duration_s, (time.Duration(minSeconds) * time.Second).String()},
		{maxSeconds + 1, arrow.FixedWidthTypes.Duration_s, fmt.Sprintf("%ds", maxSeconds+1)},
		{minSeconds - 1, arrow.FixedWidthTypes.Duration_s, fmt.Sprintf("%ds", minSeconds-1)},
		{10_000_000_000, arrow.FixedWidthTypes.Duration_s, "10000000000s"},
		{math.MaxInt64, arrow.FixedWidthTypes.Duration_ms, fmt.Sprintf("%dms", int64(math.MaxInt64))},
		{math.MinInt64, arrow.FixedWidthTypes.Duration_us, fmt.Sprintf("%dus", int64(math.MinInt64))},
		{math.MaxInt64, arrow.FixedWidthTypes.Duration_ns, time.Duration(math.MaxInt64).String()},
		{math.MinInt64, arrow.FixedWidthTypes.Duration_ns, time.Duration(math.MinInt64).String()},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d %s", tt.val, tt.typ), func(t *testing.T) {
			s := scalar.NewDurationScalar(arrow.Duration(tt.val), tt.typ)
			assert.Equal(t, tt.want, s.String())

			str, err := s.CastTo(arrow.BinaryTypes.String)
			require.NoError(t, err)
			assert.Equal(t, tt.want, str.String())
		})
	}
}

func TestMonthIntervalScalarBasics(t *testing.T) {
	typ1 := arrow.FixedWidthTypes.MonthInterval
	typ2 := arrow.FixedWidthTypes.MonthInterval

	val1 := arrow.MonthInterval(1)
	val2 := arrow.MonthInterval(2)
	tsVal1 := scalar.NewMonthIntervalScalar(val1)
	tsVal2 := scalar.NewMonthIntervalScalar(val2)
	tsNull := scalar.MakeNullScalar(typ1)
	assert.NoError(t, tsVal1.ValidateFull())
	assert.NoError(t, tsVal2.ValidateFull())
	assert.NoError(t, tsNull.ValidateFull())

	assert.Equal(t, val1, tsVal1.Value)

	assert.True(t, arrow.TypeEqual(tsVal1.Type, typ1))
	assert.True(t, arrow.TypeEqual(tsVal2.DataType(), typ2))
	assert.True(t, tsVal1.Valid)
	assert.False(t, tsNull.IsValid())
	assert.True(t, arrow.TypeEqual(typ1, tsNull.DataType()))

	assert.False(t, scalar.Equals(tsVal1, tsVal2))
	assert.False(t, scalar.Equals(tsVal1, tsNull))
	assert.False(t, scalar.Equals(tsNull, tsVal2))
	assert.Equal(t, "1", tsVal1.String())
}

func TestDayTimeIntervalScalarBasics(t *testing.T) {
	typ := arrow.FixedWidthTypes.DayTimeInterval

	val1 := arrow.DayTimeInterval{Days: 1, Milliseconds: 1}
	val2 := arrow.DayTimeInterval{Days: 2, Milliseconds: 2}
	tsVal1 := scalar.NewDayTimeIntervalScalar(val1)
	tsVal2 := scalar.NewDayTimeIntervalScalar(val2)
	tsNull := scalar.MakeNullScalar(typ)
	assert.NoError(t, tsVal1.ValidateFull())
	assert.NoError(t, tsVal2.ValidateFull())
	assert.NoError(t, tsNull.ValidateFull())

	assert.Equal(t, val1, tsVal1.Value)

	assert.True(t, arrow.TypeEqual(tsVal1.Type, typ))
	assert.True(t, arrow.TypeEqual(tsVal2.DataType(), typ))
	assert.True(t, tsVal1.Valid)
	assert.False(t, tsNull.IsValid())
	assert.True(t, arrow.TypeEqual(typ, tsNull.DataType()))

	assert.False(t, scalar.Equals(tsVal1, tsVal2))
	assert.False(t, scalar.Equals(tsVal1, tsNull))
	assert.False(t, scalar.Equals(tsNull, tsVal2))
	assert.Equal(t, "{\"days\":1,\"milliseconds\":1}", tsVal1.String())
}

func TestMonthDayNanoIntervalScalarBasics(t *testing.T) {
	typ := arrow.FixedWidthTypes.MonthDayNanoInterval

	val1 := arrow.MonthDayNanoInterval{Months: 1, Days: 2, Nanoseconds: 3000}
	val2 := arrow.MonthDayNanoInterval{Months: 2, Days: 3, Nanoseconds: 4000}
	tsVal1 := scalar.NewMonthDayNanoIntervalScalar(val1)
	tsVal2 := scalar.NewMonthDayNanoIntervalScalar(val2)
	tsNull := scalar.MakeNullScalar(typ)
	assert.NoError(t, tsVal1.ValidateFull())
	assert.NoError(t, tsVal2.ValidateFull())
	assert.NoError(t, tsNull.ValidateFull())

	assert.Equal(t, val1, tsVal1.Value)

	assert.True(t, arrow.TypeEqual(tsVal1.Type, typ))
	assert.True(t, arrow.TypeEqual(tsVal2.DataType(), typ))
	assert.True(t, tsVal1.Valid)
	assert.False(t, tsNull.IsValid())
	assert.True(t, arrow.TypeEqual(typ, tsNull.DataType()))

	assert.False(t, scalar.Equals(tsVal1, tsVal2))
	assert.False(t, scalar.Equals(tsVal1, tsNull))
	assert.False(t, scalar.Equals(tsNull, tsVal2))
}

func TestMonthDayNanoIntervalScalarString(t *testing.T) {
	s := scalar.NewMonthDayNanoIntervalScalar(arrow.MonthDayNanoInterval{Months: 1, Days: 2, Nanoseconds: 3000})
	assert.Equal(t, "{\"months\":1,\"days\":2,\"nanoseconds\":3000}", s.String())
}

func TestNumericScalarCasts(t *testing.T) {
	tests := []arrow.DataType{
		arrow.PrimitiveTypes.Int8,
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Uint64,
		arrow.PrimitiveTypes.Float32,
		arrow.PrimitiveTypes.Float64,
		arrow.FixedWidthTypes.Float16,
	}

	temporalTypes := []arrow.DataType{
		arrow.FixedWidthTypes.Date32,
		arrow.FixedWidthTypes.Date64,
		arrow.FixedWidthTypes.Date64,
		arrow.FixedWidthTypes.Time32ms,
		arrow.FixedWidthTypes.Time64us,
		arrow.FixedWidthTypes.Timestamp_ms,
		arrow.FixedWidthTypes.MonthInterval,
	}

	falseScalar := scalar.NewBooleanScalar(false)
	trueScalar := scalar.NewBooleanScalar(true)
	nullBool := scalar.MakeNullScalar(arrow.FixedWidthTypes.Boolean)

	for _, tt := range tests {
		t.Run(tt.ID().String()+"from bool", func(t *testing.T) {
			zero, _ := scalar.ParseScalar(tt, "0")
			zeroFromBool, err := falseScalar.CastTo(tt)
			assert.NoError(t, err)
			assert.True(t, scalar.Equals(zero, zeroFromBool))

			one, _ := scalar.ParseScalar(tt, "1")
			oneFromBool, err := trueScalar.CastTo(tt)
			assert.NoError(t, err)
			assert.True(t, scalar.Equals(one, oneFromBool))
		})
		t.Run(tt.ID().String(), func(t *testing.T) {
			for _, repr := range []string{"0", "1", "3"} {
				nullTest := scalar.MakeNullScalar(tt)
				assert.Equal(t, "null", nullTest.String())

				castedNull, err := nullBool.CastTo(tt)
				assert.NoError(t, err)
				assert.True(t, scalar.Equals(castedNull, nullTest))

				s, err := scalar.ParseScalar(tt, repr)
				assert.NoError(t, err)

				for _, other := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint32} {
					otherNull, err := nullTest.CastTo(other)
					assert.NoError(t, err)

					expectedNull := scalar.MakeNullScalar(other)
					assert.True(t, scalar.Equals(otherNull, expectedNull))

					otherScalar, err := scalar.ParseScalar(other, repr)
					assert.NoError(t, err)

					castToOther, err := s.CastTo(other)
					assert.NoError(t, err)
					assert.True(t, scalar.Equals(castToOther, otherScalar))

					castFromOther, err := otherScalar.CastTo(tt)
					assert.NoError(t, err)
					assert.True(t, scalar.Equals(castFromOther, s))
				}

				castToBool, err := s.CastTo(arrow.FixedWidthTypes.Boolean)
				assert.NoError(t, err)
				assert.True(t, castToBool.IsValid())
				assert.Equal(t, repr != "0", castToBool.(*scalar.Boolean).Value)

				castFromStr, err := scalar.NewStringScalar(repr).CastTo(tt)
				assert.NoError(t, err)

				assert.True(t, scalar.Equals(castFromStr, s))
				assert.Equal(t, repr, s.String())
				if tt == arrow.FixedWidthTypes.Float16 {
					continue
				}

				for _, tmtyp := range temporalTypes {
					castToTemporal, err := s.CastTo(tmtyp)
					assert.NoError(t, err)
					assert.NoError(t, castToTemporal.ValidateFull())
					assert.True(t, arrow.TypeEqual(tmtyp, castToTemporal.DataType()))
				}

				if tt == arrow.PrimitiveTypes.Float32 || tt == arrow.PrimitiveTypes.Float64 {
					continue
				}

				castToStr, err := s.CastTo(arrow.BinaryTypes.String)
				assert.NoError(t, err)
				assert.Equal(t, repr, string(castToStr.(*scalar.String).Value.Bytes()))
			}
		})
	}
}

type ListScalarSuite struct {
	suite.Suite

	typ arrow.DataType
	val arrow.Array
}

func (l *ListScalarSuite) SetupTest() {
	bld := array.NewInt16Builder(memory.DefaultAllocator)
	defer bld.Release()
	bld.AppendValues([]int16{1, 2, 0}, []bool{true, true, false})

	l.val = bld.NewInt16Array()
}

func (l *ListScalarSuite) TearDownTest() {
	l.val.Release()
}

func (l *ListScalarSuite) TestBasics() {
	s, err := scalar.MakeScalarParam(l.val, l.typ)
	l.NoError(err)

	l.NoError(s.ValidateFull())
	l.True(s.IsValid())
	l.True(arrow.TypeEqual(l.typ, s.DataType()))

	nullScalar := checkMakeNullScalar(l.T(), l.typ)
	l.NoError(nullScalar.ValidateFull())
	l.False(nullScalar.IsValid())
	l.True(arrow.TypeEqual(nullScalar.DataType(), l.typ))

	l.Equal("[1 2 (null)]", s.String())
}

func (l *ListScalarSuite) TestValidateErrors() {
	// inconsistent isvalid / value
	s, _ := scalar.MakeScalarParam(l.val, l.typ)
	switch s := s.(type) {
	case *scalar.List:
		s.Valid = false
	case *scalar.FixedSizeList:
		s.Valid = false
	case *scalar.ListView:
		s.Valid = false
	case *scalar.LargeListView:
		s.Valid = false
	}
	l.Error(s.Validate())

	s, _ = scalar.MakeScalarParam(l.val, l.typ)
	switch s := s.(type) {
	case *scalar.List:
		s.Value = nil
	case *scalar.FixedSizeList:
		s.Value = nil
	case *scalar.ListView:
		s.Value = nil
	case *scalar.LargeListView:
		s.Value = nil
	}
	l.Error(s.Validate())

	// inconsistent child type
	bld := array.NewInt32Builder(memory.DefaultAllocator)
	defer bld.Release()
	bld.AppendValues([]int32{1, 2, 0}, []bool{true, true, false})
	arr := bld.NewArray()
	defer arr.Release()

	s, _ = scalar.MakeScalarParam(l.val, l.typ)
	switch s := s.(type) {
	case *scalar.List:
		s.Value = arr
	case *scalar.FixedSizeList:
		s.Value = arr
	case *scalar.ListView:
		s.Value = arr
	case *scalar.LargeListView:
		s.Value = arr
	}
	l.Error(s.Validate())
}

func TestListScalars(t *testing.T) {
	ls := new(ListScalarSuite)
	ls.typ = arrow.ListOf(arrow.PrimitiveTypes.Int16)
	suite.Run(t, ls)
	ls.typ = arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Int16)
	suite.Run(t, ls)
	ls.typ = arrow.ListViewOf(arrow.PrimitiveTypes.Int16)
	suite.Run(t, ls)
	ls.typ = arrow.LargeListViewOf(arrow.PrimitiveTypes.Int16)
	suite.Run(t, ls)
}

func newInt32DataArray(values []int32, validity []byte, length, offset int) *array.Int32 {
	validityBuffer := memory.NewBufferBytes(validity)
	valuesBuffer := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(values))
	data := array.NewData(arrow.PrimitiveTypes.Int32, length,
		[]*memory.Buffer{validityBuffer, valuesBuffer}, nil, array.UnknownNullCount, offset)
	validityBuffer.Release()
	valuesBuffer.Release()

	arr := array.NewInt32Data(data)
	data.Release()
	return arr
}

func TestListScalarHashUsesLogicalValues(t *testing.T) {
	seed := maphash.MakeSeed()
	newArray := func(values []int32, valid []bool) *array.Int32 {
		builder := array.NewInt32Builder(memory.DefaultAllocator)
		defer builder.Release()
		builder.AppendValues(values, valid)
		return builder.NewInt32Array()
	}
	assertEqualAndSameHash := func(leftValues, rightValues arrow.Array) {
		left := scalar.NewListScalar(leftValues)
		right := scalar.NewListScalar(rightValues)
		defer left.Release()
		defer right.Release()

		assert.True(t, scalar.Equals(left, right))
		assert.Equal(t, scalar.Hash(seed, left), scalar.Hash(seed, right))
	}
	assertDifferentHash := func(leftValues, rightValues arrow.Array) {
		left := scalar.NewListScalar(leftValues)
		right := scalar.NewListScalar(rightValues)
		defer left.Release()
		defer right.Release()

		assert.False(t, scalar.Equals(left, right))
		assert.NotEqual(t, scalar.Hash(seed, left), scalar.Hash(seed, right))
	}

	t.Run("different backing values and offsets", func(t *testing.T) {
		leftValues := newInt32DataArray([]int32{1, 2, 3}, []byte{0x07}, 3, 0)
		defer leftValues.Release()
		rightValues := newInt32DataArray([]int32{9, 1, 2, 3, 8}, []byte{0xff}, 3, 1)
		defer rightValues.Release()

		assertEqualAndSameHash(leftValues, rightValues)
	})

	t.Run("different slices", func(t *testing.T) {
		leftBase := newArray([]int32{0, 1, 2, 3, 4}, nil)
		defer leftBase.Release()
		leftValues := array.NewSlice(leftBase, 1, 4)
		defer leftValues.Release()
		rightBase := newArray([]int32{1, 2, 3, 4, 5}, nil)
		defer rightBase.Release()
		rightValues := array.NewSlice(rightBase, 0, 3)
		defer rightValues.Release()

		assertEqualAndSameHash(leftValues, rightValues)
	})

	t.Run("different null bitmap padding", func(t *testing.T) {
		leftValues := newInt32DataArray([]int32{0, 1, 2, 3, 4}, []byte{0x1b}, 3, 1)
		defer leftValues.Release()
		rightValues := newInt32DataArray([]int32{1, 2, 3}, []byte{0xf5}, 3, 0)
		defer rightValues.Release()

		assertEqualAndSameHash(leftValues, rightValues)
	})

	t.Run("different element order produces different hashes", func(t *testing.T) {
		leftValues := newArray([]int32{1, 2}, nil)
		defer leftValues.Release()
		rightValues := newArray([]int32{2, 1}, nil)
		defer rightValues.Release()

		assertDifferentHash(leftValues, rightValues)
	})

	t.Run("repeated values do not cancel", func(t *testing.T) {
		leftValues := newArray([]int32{1, 1}, nil)
		defer leftValues.Release()
		rightValues := newArray([]int32{2, 2}, nil)
		defer rightValues.Release()

		assertDifferentHash(leftValues, rightValues)
	})

	t.Run("null positions affect the hash", func(t *testing.T) {
		leftValues := newArray([]int32{0, 1}, []bool{false, true})
		defer leftValues.Release()
		rightValues := newArray([]int32{1, 0}, []bool{true, false})
		defer rightValues.Release()

		assertDifferentHash(leftValues, rightValues)
	})
}

func TestListScalarHashSupportsChildListViews(t *testing.T) {
	seed := maphash.MakeSeed()
	tests := []struct {
		name      string
		newValues func() arrow.Array
	}{
		{
			name: "list view",
			newValues: func() arrow.Array {
				b := array.NewListViewBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32)
				defer b.Release()
				b.ValueBuilder().(*array.Int32Builder).AppendValues([]int32{1, 2}, nil)
				b.AppendDimensions(0, 2)
				return b.NewListViewArray()
			},
		},
		{
			name: "large list view",
			newValues: func() arrow.Array {
				b := array.NewLargeListViewBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32)
				defer b.Release()
				b.ValueBuilder().(*array.Int32Builder).AppendValues([]int32{1, 2}, nil)
				b.AppendDimensions(0, 2)
				return b.NewLargeListViewArray()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			leftValues := tt.newValues()
			defer leftValues.Release()
			rightValues := tt.newValues()
			defer rightValues.Release()

			left := scalar.NewListScalar(leftValues)
			defer left.Release()
			right := scalar.NewListScalar(rightValues)
			defer right.Release()

			assert.True(t, scalar.Equals(left, right))
			assert.NotPanics(t, func() {
				assert.Equal(t, scalar.Hash(seed, left), scalar.Hash(seed, right))
			})
		})
	}
}

func TestListViewScalars(t *testing.T) {
	i32 := arrow.PrimitiveTypes.Int32
	fromJSON := func(t *testing.T, mem memory.Allocator, dt arrow.DataType, data string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(data))
		require.NoError(t, err)
		return arr
	}
	// The offsets are out of order and two lists overlap. The last list is null.
	outOfOrder := func(mem memory.Allocator, large bool) arrow.Array {
		values := []int32{10, 11, 12, 13, 14, 15}
		valid := []bool{true, true, true, true, false}
		if large {
			b := array.NewLargeListViewBuilder(mem, i32)
			defer b.Release()
			b.ValueBuilder().(*array.Int32Builder).AppendValues(values, nil)
			b.AppendValuesWithSizes([]int64{4, 0, 2, 0, 5}, []int64{2, 1, 2, 3, 0}, valid)
			return b.NewArray()
		}
		b := array.NewListViewBuilder(mem, i32)
		defer b.Release()
		b.ValueBuilder().(*array.Int32Builder).AppendValues(values, nil)
		b.AppendValuesWithSizes([]int32{4, 0, 2, 0, 5}, []int32{2, 1, 2, 3, 0}, valid)
		return b.NewArray()
	}
	slice := func(arr arrow.Array) arrow.Array {
		defer arr.Release()
		return array.NewSlice(arr, 1, 5)
	}
	jsonView := func(dt arrow.DataType, data string) func(memory.Allocator) arrow.Array {
		return func(mem memory.Allocator) arrow.Array {
			return fromJSON(t, mem, dt, data)
		}
	}
	const nullable, nonNullable = `[[1, 2, null], null, [], [3]]`, `[[1, 2], null, [], [3]]`
	named := arrow.Field{Name: "element", Type: i32}

	tests := []struct {
		name  string
		build func(memory.Allocator) arrow.Array
		// want holds each element as the JSON of its values, or "" when it is null.
		want []string
	}{
		{"list_view", jsonView(arrow.ListViewOf(i32), nullable), []string{`[1, 2, null]`, ``, `[]`, `[3]`}},
		{"large_list_view", jsonView(arrow.LargeListViewOf(i32), nullable), []string{`[1, 2, null]`, ``, `[]`, `[3]`}},
		{"list_view with a named non-nullable element", jsonView(arrow.ListViewOfField(named), nonNullable), []string{`[1, 2]`, ``, `[]`, `[3]`}},
		{"large_list_view with a named non-nullable element", jsonView(arrow.LargeListViewOfField(named), nonNullable), []string{`[1, 2]`, ``, `[]`, `[3]`}},
		{"sliced list_view", func(mem memory.Allocator) arrow.Array { return slice(outOfOrder(mem, false)) },
			[]string{`[10]`, `[12, 13]`, `[10, 11, 12]`, ``}},
		{"sliced large_list_view", func(mem memory.Allocator) arrow.Array { return slice(outOfOrder(mem, true)) },
			[]string{`[10]`, `[12, 13]`, `[10, 11, 12]`, ``}},
	}

	scalarsOf := func(t *testing.T, arr arrow.Array) []scalar.Scalar {
		scalars := make([]scalar.Scalar, arr.Len())
		for i := range scalars {
			sc, err := scalar.GetScalar(arr, i)
			require.NoError(t, err, "index %d", i)
			scalars[i] = sc
			require.NoError(t, sc.ValidateFull(), "index %d", i)
			assert.True(t, arrow.TypeEqual(arr.DataType(), sc.DataType()))
		}
		return scalars
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("round trip", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
				defer mem.AssertSize(t, 0)
				arr := tc.build(mem)
				defer arr.Release()
				require.NoError(t, array.ValidateFull(arr))
				require.Equal(t, len(tc.want), arr.Len())
				elemType := arr.DataType().(arrow.ListLikeType).Elem()

				scalars := scalarsOf(t, arr)
				for i, sc := range scalars {
					defer releaseScalar(sc)
					if tc.want[i] == "" {
						assert.False(t, sc.IsValid(), "index %d", i)
						assertScalarsEqual(t, scalar.MakeNullScalar(arr.DataType()), sc)
						continue
					}
					require.True(t, sc.IsValid(), "index %d", i)
					expected := fromJSON(t, mem, elemType, tc.want[i])
					assert.Truef(t, array.Equal(expected, sc.(scalar.ListScalar).GetList()),
						"index %d: expected %s, got %s", i, expected, sc.(scalar.ListScalar).GetList())
					expected.Release()
				}

				for i, sc := range scalars {
					if !sc.IsValid() {
						continue
					}
					for _, length := range []int{1, 3} {
						out, err := scalar.MakeArrayFromScalar(sc, length, mem)
						require.NoError(t, err, "index %d length %d", i, length)
						require.NoError(t, array.ValidateFull(out), "index %d length %d", i, length)
						assert.Equal(t, length, out.Len())
						assert.True(t, arrow.TypeEqual(arr.DataType(), out.DataType()))
						for j := 0; j < length; j++ {
							got, err := scalar.GetScalar(out, j)
							require.NoError(t, err)
							assertScalarsEqual(t, sc, got)
							releaseScalar(got)
						}
						if length == 1 {
							expected := array.NewSlice(arr, int64(i), int64(i+1))
							assert.Truef(t, array.Equal(expected, out), "index %d: expected %s, got %s", i, expected, out)
							expected.Release()
						}

						// The array owns a copy of the scalar's values.
						for _, scalarBuf := range sc.(scalar.ListScalar).GetList().Data().Buffers() {
							for _, outBuf := range out.Data().Children()[0].Buffers() {
								assert.False(t, scalarBuf != nil && scalarBuf == outBuf, "index %d length %d", i, length)
							}
						}
						out.Release()
					}
				}
			})

			t.Run("append", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
				defer mem.AssertSize(t, 0)
				arr := tc.build(mem)
				defer arr.Release()

				scalars := scalarsOf(t, arr)
				for _, sc := range scalars {
					defer releaseScalar(sc)
				}
				bldr := array.NewBuilder(mem, arr.DataType())
				defer bldr.Release()
				require.NoError(t, scalar.AppendSlice(bldr, scalars))
				appended := bldr.NewArray()
				defer appended.Release()
				require.NoError(t, array.ValidateFull(appended))
				assert.Truef(t, array.Equal(arr, appended), "expected %s, got %s", arr, appended)
			})
		})
	}
}

func TestListViewScalarEqualsAndCastTo(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	int32Array := func(values string) arrow.Array {
		arr, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(values))
		require.NoError(t, err)
		return arr
	}
	oneTwo, oneThree := int32Array(`[1, 2]`), int32Array(`[1, 3]`)
	defer oneTwo.Release()
	defer oneThree.Release()

	named := arrow.Field{Name: "element", Type: arrow.PrimitiveTypes.Int32}
	variants := []struct {
		name      string
		newScalar func(arrow.Array) scalar.Scalar
		typ       arrow.DataType
		badType   arrow.DataType
	}{
		{"list_view", func(a arrow.Array) scalar.Scalar { return scalar.NewListViewScalar(a) },
			arrow.ListViewOfField(named), arrow.ListViewOf(arrow.PrimitiveTypes.Int16)},
		{"large_list_view", func(a arrow.Array) scalar.Scalar { return scalar.NewLargeListViewScalar(a) },
			arrow.LargeListViewOfField(named), arrow.LargeListViewOf(arrow.PrimitiveTypes.Int16)},
	}
	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			a, c := v.newScalar(oneTwo), v.newScalar(oneThree)
			defer releaseScalar(a)
			defer releaseScalar(c)
			assert.False(t, scalar.Equals(a, c))

			got, err := a.CastTo(a.DataType())
			require.NoError(t, err)
			defer releaseScalar(got)
			assert.Same(t, a, got)

			_, err = scalar.MakeScalarParam(oneTwo, v.badType)
			assert.Error(t, err)

			sc, err := scalar.MakeScalarParam(oneTwo, v.typ)
			require.NoError(t, err)
			defer releaseScalar(sc)
			assert.Truef(t, arrow.TypeEqual(v.typ, sc.DataType()), "expected %s, got %s", v.typ, sc.DataType())
		})
	}
}

func TestListViewScalarSizeLimit(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("lists above the list view size limit require 64-bit lengths")
	}
	limit := int(math.MaxInt32)
	nulls := array.NewNull(limit)
	defer nulls.Release()
	oversize := array.NewNull(limit + 1)
	defer oversize.Release()

	for _, sc := range []scalar.Scalar{scalar.NewListViewScalar(nulls), scalar.NewLargeListViewScalar(nulls), scalar.NewLargeListViewScalar(oversize)} {
		defer releaseScalar(sc)
		assert.NoError(t, sc.Validate(), sc.DataType().String())
		assert.NoError(t, sc.ValidateFull(), sc.DataType().String())
	}

	sc := scalar.NewListViewScalar(oversize)
	defer sc.Release()
	assert.ErrorIs(t, sc.Validate(), arrow.ErrInvalid)
	assert.ErrorContains(t, sc.ValidateFull(), "exceeds the list view size limit")

	arr, err := scalar.MakeArrayFromScalar(sc, 1, memory.DefaultAllocator)
	assert.ErrorIs(t, err, arrow.ErrInvalid)
	assert.ErrorContains(t, err, "exceeds the list view size limit")
	assert.Nil(t, arr)
}

func TestFixedSizeListScalarWrongNumber(t *testing.T) {
	typ := arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Int16)
	bld := array.NewInt16Builder(memory.DefaultAllocator)
	defer bld.Release()
	bld.AppendValues([]int16{1, 2, 5}, nil)
	arr := bld.NewArray()
	defer arr.Release()

	sc := scalar.NewFixedSizeListScalarWithType(arr, typ)
	assert.NoError(t, sc.ValidateFull())

	sc.Type = arrow.FixedSizeListOf(4, arrow.PrimitiveTypes.Int16)
	assert.Error(t, sc.ValidateFull())
}

func TestMapScalarBasics(t *testing.T) {
	bld := array.NewStructBuilder(memory.DefaultAllocator, arrow.StructOf(
		arrow.Field{Name: "key", Type: arrow.BinaryTypes.String, Nullable: false},
		arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int8, Nullable: true}))
	defer bld.Release()
	bld.FieldBuilder(0).(*array.StringBuilder).AppendValues([]string{"a", "b"}, nil)
	bld.FieldBuilder(1).(*array.Int8Builder).AppendValues([]int8{1, 2}, nil)
	value := bld.NewArray()
	defer value.Release()

	s := scalar.NewMapScalar(value)
	assert.NoError(t, s.ValidateFull())

	expectedScalarType := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int8)
	assert.True(t, arrow.TypeEqual(s.DataType(), expectedScalarType))
	assert.True(t, array.Equal(value, s.GetList()))

	checkMakeNullScalar(t, expectedScalarType)
}

func TestStructScalar(t *testing.T) {
	abc := scalar.NewStructScalar([]scalar.Scalar{
		scalar.MakeScalar(true),
		scalar.MakeNullScalar(arrow.PrimitiveTypes.Int32),
		scalar.MakeScalar("hello"),
		scalar.MakeNullScalar(arrow.PrimitiveTypes.Int64),
	}, arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "c", Type: arrow.BinaryTypes.String, Nullable: true},
		arrow.Field{Name: "d", Type: arrow.PrimitiveTypes.Int64, Nullable: true}))

	assert.NoError(t, abc.Validate())
	assert.NoError(t, abc.ValidateFull())

	a, err := abc.Field("a")
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(a, abc.Value[0]))

	_, err = abc.Field("f")
	assert.Error(t, err)

	d, err := abc.Field("d")
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(scalar.MakeNullScalar(arrow.PrimitiveTypes.Int64), d))
	assert.False(t, scalar.Equals(scalar.MakeScalar(int64(12)), d))

	abc2, err := scalar.NewStructScalarWithNames(abc.Value, []string{"a", "b", "c", "d"})
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(abc, abc2))

	assert.Equal(t, "{a:bool = true, b:int32 = null, c:utf8 = hello, d:int64 = null}", abc.String())
}

func TestNullStructScalar(t *testing.T) {
	ty := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "c", Type: arrow.BinaryTypes.String, Nullable: true},
		arrow.Field{Name: "d", Type: arrow.PrimitiveTypes.Int64, Nullable: true})
	nullScalar := scalar.MakeNullScalar(ty)
	assert.NoError(t, nullScalar.ValidateFull())
	assert.False(t, nullScalar.IsValid())

	sc := checkMakeNullScalar(t, ty)
	assert.True(t, scalar.Equals(nullScalar, sc))
}

func TestStructScalarValidateErrors(t *testing.T) {
	ty := arrow.StructOf(arrow.Field{Name: "a", Type: arrow.BinaryTypes.String})

	// inconsistent isvalid value
	sc := scalar.NewStructScalar([]scalar.Scalar{scalar.MakeScalar("hello")}, ty)
	sc.Valid = false
	assert.Error(t, sc.ValidateFull())

	sc = scalar.NewStructScalar(nil, ty)
	sc.Valid = true
	assert.Error(t, sc.ValidateFull())

	// inconsistent number of fields
	sc = scalar.NewStructScalar([]scalar.Scalar{}, ty)
	assert.Error(t, sc.ValidateFull())

	sc = scalar.NewStructScalar([]scalar.Scalar{scalar.MakeScalar("foo"), scalar.MakeScalar("bar")}, ty)
	assert.Error(t, sc.ValidateFull())

	// inconsistent child value type
	sc = scalar.NewStructScalar([]scalar.Scalar{scalar.MakeScalar(42)}, ty)
	assert.Error(t, sc.ValidateFull())

	// child value has invalid utf8 data
	sc = scalar.NewStructScalar([]scalar.Scalar{scalar.MakeScalar("\xff")}, ty)
	assert.NoError(t, sc.Validate())
	assert.Error(t, sc.ValidateFull())
}

func getScalars(mem memory.Allocator) []scalar.Scalar {
	hello := memory.NewBufferBytes([]byte("hello"))
	daytime := arrow.DayTimeInterval{Days: 1, Milliseconds: 100}
	monthdaynano := arrow.MonthDayNanoInterval{Months: 5, Days: 4, Nanoseconds: 100}

	int8Bldr := array.NewInt8Builder(mem)
	defer int8Bldr.Release()

	int8Bldr.AppendValues([]int8{1, 2, 3, 4}, nil)
	int8Arr := int8Bldr.NewInt8Array()
	defer int8Arr.Release()

	mapBldr := array.NewMapBuilder(mem, arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String, false)
	defer mapBldr.Release()

	kb := mapBldr.KeyBuilder().(*array.Int8Builder)
	ib := mapBldr.ItemBuilder().(*array.StringBuilder)

	mapBldr.Append(true)
	kb.AppendValues([]int8{1, 2, 3}, nil)
	ib.AppendValues([]string{"foo", "bar", "baz"}, nil)

	mapArr := mapBldr.NewMapArray()
	defer mapArr.Release()

	return []scalar.Scalar{
		scalar.NewBooleanScalar(false),
		scalar.NewInt8Scalar(3),
		scalar.NewUint16Scalar(3),
		scalar.NewInt32Scalar(3),
		scalar.NewUint64Scalar(3),
		scalar.NewFloat64Scalar(3.0),
		scalar.NewDate32Scalar(10),
		scalar.NewDate64Scalar(11),
		scalar.NewTime32Scalar(1000, arrow.FixedWidthTypes.Time32s),
		scalar.NewTime64Scalar(1111, arrow.FixedWidthTypes.Time64us),
		scalar.NewTimestampScalar(111, arrow.FixedWidthTypes.Timestamp_ms),
		scalar.NewMonthIntervalScalar(1),
		scalar.NewDayTimeIntervalScalar(daytime),
		scalar.NewMonthDayNanoIntervalScalar(monthdaynano),
		scalar.NewDurationScalar(60, arrow.FixedWidthTypes.Duration_s),
		scalar.NewBinaryScalar(hello, arrow.BinaryTypes.Binary),
		scalar.NewFixedSizeBinaryScalar(hello, &arrow.FixedSizeBinaryType{ByteWidth: hello.Len()}),
		scalar.NewDecimal32Scalar(10, &arrow.Decimal32Type{Precision: 9, Scale: 4}),
		scalar.NewDecimal64Scalar(10, &arrow.Decimal64Type{Precision: 16, Scale: 4}),
		scalar.NewDecimal128Scalar(decimal128.FromI64(10), &arrow.Decimal128Type{Precision: 16, Scale: 4}),
		scalar.NewDecimal256Scalar(decimal256.FromI64(10), &arrow.Decimal256Type{Precision: 16, Scale: 4}),
		scalar.NewStringScalarFromBuffer(hello),
		scalar.NewBinaryViewScalar(hello),
		scalar.NewBinaryScalar(hello, arrow.BinaryTypes.BinaryView),
		scalar.NewStringViewScalarFromBuffer(hello),
		scalar.NewStringViewScalar("long string; not inlined"),
		scalar.NewListScalar(int8Arr),
		scalar.NewMapScalar(mapArr.ListValues()),
		scalar.NewFixedSizeListScalar(int8Arr),
		scalar.NewStructScalar([]scalar.Scalar{scalar.NewInt32Scalar(2), scalar.NewInt32Scalar(6)},
			arrow.StructOf([]arrow.Field{{Name: "min", Type: arrow.PrimitiveTypes.Int32}, {Name: "max", Type: arrow.PrimitiveTypes.Int32}}...)),
		scalar.NewRunEndEncodedScalar(scalar.NewStringScalarFromBuffer(hello),
			arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)),
	}
}

func TestMakeArrayFromScalar(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	nullArray, err := scalar.MakeArrayFromScalar(scalar.ScalarNull, 5, mem)
	assert.NoError(t, err)
	defer nullArray.Release()

	assert.Equal(t, 5, nullArray.Len())
	assert.Equal(t, 5, nullArray.NullN())

	values, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[1, 2, 3, 4]`))
	require.NoError(t, err)
	defer values.Release()
	scalars := append(getScalars(mem), scalar.NewListViewScalar(values), scalar.NewLargeListViewScalar(values))

	for _, length := range []int{16} {
		for _, s := range scalars {
			t.Run(s.DataType().Name(), func(t *testing.T) {
				if ls, ok := s.(scalar.Releasable); ok {
					defer ls.Release()
				}

				arr, err := scalar.MakeArrayFromScalar(s, length, mem)
				assert.NoError(t, err)
				defer arr.Release()

				assert.Equal(t, length, arr.Len())
				assert.Zero(t, arr.NullN())

				for _, i := range []int{0, length / 2, length - 1} {
					scalarCompare, err := scalar.GetScalar(arr, i)
					assert.NoError(t, err)
					assert.True(t, scalar.Equals(s, scalarCompare))
					if ls, ok := scalarCompare.(scalar.Releasable); ok {
						ls.Release()
					}
				}
			})
		}
	}
}

func TestMakeArrayFromScalarStoresOneRunEnd(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const length = 4096
	for _, endType := range []arrow.DataType{arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64} {
		t.Run(endType.Name(), func(t *testing.T) {
			dt := arrow.RunEndEncodedOf(endType, arrow.PrimitiveTypes.Int64)
			sc := scalar.NewRunEndEncodedScalar(scalar.NewInt64Scalar(42), dt)
			defer sc.Release()

			arr, err := scalar.MakeArrayFromScalar(sc, length, mem)
			require.NoError(t, err)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))

			ends := arr.(*array.RunEndEncoded).RunEndsArr()
			assert.Equal(t, length, arr.Len())
			require.Equal(t, 1, ends.Len())
			assert.Equal(t, strconv.Itoa(length), ends.ValueStr(0))
			assert.Equal(t, endType.(arrow.FixedWidthDataType).Bytes(), ends.Data().Buffers()[1].Len())
		})
	}
}

func TestMakeArrayFromNullRunEndEncodedScalar(t *testing.T) {
	for _, tc := range []struct {
		endType arrow.DataType
		limit   int
	}{
		{arrow.PrimitiveTypes.Int16, math.MaxInt16},
		{arrow.PrimitiveTypes.Int32, math.MaxInt32},
	} {
		t.Run(tc.endType.Name(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			dt := arrow.RunEndEncodedOf(tc.endType, arrow.BinaryTypes.String)
			sc := scalar.MakeNullScalar(dt)
			if tc.limit < math.MaxInt {
				arr, err := scalar.MakeArrayFromScalar(sc, tc.limit+1, mem)
				require.ErrorIs(t, err, arrow.ErrInvalid)
				require.Nil(t, arr)
			}

			arr, err := scalar.MakeArrayFromScalar(sc, tc.limit, mem)
			require.NoError(t, err)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))
			ree := arr.(*array.RunEndEncoded)
			require.Equal(t, tc.limit, ree.Len())
			require.Equal(t, 1, ree.RunEndsArr().Len())
			assert.Equal(t, strconv.Itoa(tc.limit), ree.RunEndsArr().ValueStr(0))
			require.Equal(t, 1, ree.Values().Len())
			assert.True(t, ree.Values().IsNull(0))
			assert.True(t, arrow.TypeEqual(dt.Encoded(), ree.Values().DataType()))
		})
	}
}

func TestMakeArrayFromScalarUsesCorrectBinaryOffsetWidth(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	buf := memory.NewBufferBytes([]byte("abc"))
	defer buf.Release()

	tests := []struct {
		name    string
		sc      scalar.Scalar
		bytes   int
		offsets []int64
	}{
		{name: "binary", sc: scalar.NewBinaryScalar(buf, arrow.BinaryTypes.Binary), bytes: 4, offsets: []int64{0, 3, 6, 9}},
		{name: "string", sc: scalar.NewStringScalar("abc"), bytes: 4, offsets: []int64{0, 3, 6, 9}},
		{name: "large binary", sc: scalar.NewLargeBinaryScalar(buf), bytes: 8, offsets: []int64{0, 3, 6, 9}},
		{name: "large string", sc: scalar.NewLargeStringScalar("abc"), bytes: 8, offsets: []int64{0, 3, 6, 9}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if releasable, ok := tc.sc.(scalar.Releasable); ok {
				defer releasable.Release()
			}

			arr, err := scalar.MakeArrayFromScalar(tc.sc, 3, mem)
			require.NoError(t, err)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))
			require.Len(t, arr.Data().Buffers()[1].Bytes(), 4*tc.bytes)

			switch offsets := arr.(type) {
			case *array.Binary:
				assert.Equal(t, tc.offsets, slicesToInt64(offsets.ValueOffsets()))
			case *array.String:
				assert.Equal(t, tc.offsets, slicesToInt64(offsets.ValueOffsets()))
			case *array.LargeBinary:
				assert.Equal(t, tc.offsets, offsets.ValueOffsets())
			case *array.LargeString:
				assert.Equal(t, tc.offsets, offsets.ValueOffsets())
			default:
				t.Fatalf("unexpected array type %T", arr)
			}
		})
	}
}

func slicesToInt64(values []int32) []int64 {
	out := make([]int64, len(values))
	for i, value := range values {
		out[i] = int64(value)
	}
	return out
}

func TestMakeArrayFromScalarUsesCorrectBinaryOffsetWidthForNulls(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	const length = 3
	for _, dt := range []arrow.DataType{arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.LargeString} {
		t.Run(dt.Name(), func(t *testing.T) {
			sc := scalar.MakeNullScalar(dt)
			if releasable, ok := sc.(scalar.Releasable); ok {
				defer releasable.Release()
			}

			arr, err := scalar.MakeArrayFromScalar(sc, length, mem)
			require.NoError(t, err)
			defer arr.Release()

			require.NoError(t, array.ValidateFull(arr))
			assert.Equal(t, length, arr.Len())
			assert.Equal(t, length, arr.NullN())
			assert.Equal(t, arrow.Int64Traits.BytesRequired(length+1), arr.Data().Buffers()[1].Len())
		})
	}
}

func TestMakeArrayFromScalarSupportsZeroLength(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for _, s := range getScalars(mem) {
		t.Run(s.DataType().Name(), func(t *testing.T) {
			if releasable, ok := s.(scalar.Releasable); ok {
				defer releasable.Release()
			}

			arr, err := scalar.MakeArrayFromScalar(s, 0, mem)
			require.NoError(t, err)
			defer arr.Release()
			assert.Equal(t, 0, arr.Len())
			assert.Equal(t, 0, arr.NullN())
			require.NoError(t, array.ValidateFull(arr))
		})
	}

	nullArr, err := scalar.MakeArrayFromScalar(scalar.ScalarNull, 0, mem)
	require.NoError(t, err)
	defer nullArr.Release()
	assert.Equal(t, 0, nullArr.Len())
	assert.Equal(t, 0, nullArr.NullN())
	require.NoError(t, array.ValidateFull(nullArr))

	unionType := arrow.DenseUnionOf([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, []arrow.UnionTypeCode{0})
	listType := arrow.ListOf(unionType)
	unionValues := array.MakeArrayOfNull(mem, unionType, 1)
	defer unionValues.Release()
	listOfUnion := scalar.NewListScalar(unionValues)
	defer listOfUnion.Release()
	for _, s := range []scalar.Scalar{listOfUnion, scalar.MakeNullScalar(listType)} {
		arr, err := scalar.MakeArrayFromScalar(s, 0, mem)
		require.NoError(t, err)
		assert.Equal(t, 0, arr.Len())
		assert.Truef(t, arrow.TypeEqual(listType, arr.DataType()), "type %s", arr.DataType())
		assert.NoError(t, array.ValidateFull(arr), "valid scalar: %t", s.IsValid())
		arr.Release()
	}
}

func TestMakeArrayFromDictionaryScalarZeroLength(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	int32Field := arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true}
	for _, valueType := range []arrow.DataType{
		arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.StringView,
		arrow.FixedWidthTypes.Boolean,
		arrow.ListOf(arrow.PrimitiveTypes.Int32),
		arrow.StructOf(int32Field),
		arrow.SparseUnionOf([]arrow.Field{int32Field}, []arrow.UnionTypeCode{0}),
		arrow.DenseUnionOf([]arrow.Field{int32Field}, []arrow.UnionTypeCode{0}),
		arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32),
		extensions.NewUUIDType(),
	} {
		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: valueType}
		t.Run(valueType.String(), func(t *testing.T) {
			dict := array.MakeArrayOfNull(mem, valueType, 1)
			defer dict.Release()
			valid := scalar.NewDictScalar(scalar.NewInt8Scalar(0), dict)
			defer valid.Release()
			null := scalar.NewNullDictScalar(dictType)
			defer null.Release()

			for _, sc := range []*scalar.Dictionary{valid, null} {
				arr, err := scalar.MakeArrayFromScalar(sc, 0, mem)
				require.NoError(t, err)
				assert.Equal(t, 0, arr.Len())
				assert.Truef(t, arrow.TypeEqual(dictType, arr.DataType()), "type %s", arr.DataType())
				assert.NoError(t, array.ValidateFull(arr))
				arr.Release()
			}
		})
	}
}

func TestMakeArrayFromDictionaryScalar(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictValues, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[10, 20]`))
	require.NoError(t, err)
	defer dictValues.Release()
	dictIndices, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, 1]`))
	require.NoError(t, err)
	defer dictIndices.Release()
	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.PrimitiveTypes.Int64,
	}
	dictArray := array.NewDictionaryArray(dictType, dictIndices, dictValues)
	defer dictArray.Release()

	dictScalar, err := scalar.GetScalar(dictArray, 0)
	require.NoError(t, err)

	result, err := scalar.MakeArrayFromScalar(dictScalar, 2, mem)
	require.NoError(t, err)
	defer result.Release()

	actual, err := scalar.GetScalar(result, 1)
	require.NoError(t, err)
	defer actual.(scalar.Releasable).Release()
	assert.True(t, scalar.Equals(dictScalar, actual))

	structScalar, err := scalar.NewStructScalarWithNames([]scalar.Scalar{dictScalar}, []string{"value"})
	require.NoError(t, err)
	defer structScalar.Release()
	structArray, err := scalar.MakeArrayFromScalar(structScalar, 2, mem)
	require.NoError(t, err)
	defer structArray.Release()
}

func TestMakeArrayFromScalarRejectsNegativeLength(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for _, sc := range []scalar.Scalar{scalar.NewInt32Scalar(1), scalar.ScalarNull} {
		arr, err := scalar.MakeArrayFromScalar(sc, -1, mem)
		require.ErrorIs(t, err, arrow.ErrInvalid)
		assert.Nil(t, arr)
	}
}

const longViewValue = "long string; not inlined"

// viewTestValues covers the empty value, inline values up to the 12-byte
// limit and out-of-line values.
var viewTestValues = []string{"", "hello", "twelve bytes", "thirteen byte", longViewValue}

func releaseScalar(sc scalar.Scalar) {
	if r, ok := sc.(interface{ Release() }); ok {
		r.Release()
	}
}

func newAllocatedBuffer(mem memory.Allocator, value string) *memory.Buffer {
	buf := memory.NewResizableBuffer(mem)
	buf.Resize(len(value))
	copy(buf.Bytes(), value)
	return buf
}

func newViewScalar(mem memory.Allocator, dt arrow.DataType, value string) scalar.BinaryScalar {
	buf := newAllocatedBuffer(mem, value)
	defer buf.Release()
	if dt.ID() == arrow.STRING_VIEW {
		return scalar.NewStringViewScalarFromBuffer(buf)
	}
	return scalar.NewBinaryViewScalar(buf)
}

func TestViewScalarBasics(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	const value = "hello"
	binaryView := newViewScalar(mem, arrow.BinaryTypes.BinaryView, value)
	defer binaryView.Release()
	stringView := newViewScalar(mem, arrow.BinaryTypes.StringView, value)
	defer stringView.Release()
	fromString := scalar.NewStringViewScalar(value)
	defer fromString.Release()

	for _, sc := range []scalar.BinaryScalar{binaryView, stringView, fromString} {
		assert.NoError(t, sc.ValidateFull())
		assert.True(t, sc.IsValid())
		assert.Equal(t, value, string(sc.Data()))
		assert.Equal(t, value, sc.String())
	}
	assert.IsType(t, &scalar.BinaryView{}, binaryView)
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.BinaryView, binaryView.DataType()))
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.StringView, stringView.DataType()))
	assertScalarsEqual(t, stringView, fromString)

	str := scalar.NewStringScalar(value)
	defer str.Release()
	assert.False(t, scalar.Equals(stringView, binaryView))
	assert.False(t, scalar.Equals(stringView, str))

	for _, tc := range []struct {
		dt   arrow.DataType
		kind scalar.Scalar
	}{
		{arrow.BinaryTypes.BinaryView, &scalar.BinaryView{}},
		{arrow.BinaryTypes.StringView, &scalar.StringView{}},
	} {
		null := checkMakeNullScalar(t, tc.dt)
		assert.IsType(t, tc.kind, null)
		assert.Nil(t, null.(scalar.BinaryScalar).Buffer())
		assert.Equal(t, "null", null.String())

		dict := scalar.NewNullDictScalar(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: tc.dt})
		encoded, err := dict.GetEncodedValue()
		require.NoError(t, err)
		assert.IsType(t, tc.kind, encoded)
		assert.False(t, encoded.IsValid())
		dict.Release()
	}
}

func TestViewScalarValidateErrors(t *testing.T) {
	sc := scalar.NewStringViewScalar("xxx")
	defer sc.Release()
	sc.Valid = false
	assert.Error(t, sc.Validate())
	assert.Error(t, sc.ValidateFull())

	invalidUTF8 := memory.NewBufferBytes([]byte{0xff})
	stringView := scalar.NewStringViewScalarFromBuffer(invalidUTF8)
	defer stringView.Release()
	binaryView := scalar.NewBinaryViewScalar(invalidUTF8)
	defer binaryView.Release()
	invalidUTF8.Release()

	assert.NoError(t, stringView.Validate())
	assert.ErrorContains(t, stringView.ValidateFull(), "string_view scalar contains invalid utf8 data")
	assert.NoError(t, binaryView.ValidateFull())
}

func TestViewScalarMakeScalarParamAndParse(t *testing.T) {
	const value = "three"
	buf := memory.NewBufferBytes([]byte(value))
	defer buf.Release()

	for _, tc := range []struct {
		dt       arrow.DataType
		expected scalar.Scalar
	}{
		{arrow.BinaryTypes.BinaryView, scalar.NewBinaryViewScalar(buf)},
		{arrow.BinaryTypes.StringView, scalar.NewStringViewScalar(value)},
	} {
		t.Run(tc.dt.String(), func(t *testing.T) {
			defer releaseScalar(tc.expected)
			for _, in := range []any{[]byte(value), buf, value} {
				out, err := scalar.MakeScalarParam(in, tc.dt)
				require.NoError(t, err, "%T", in)
				assert.IsType(t, tc.expected, out)
				assert.NoError(t, out.ValidateFull())
				assertScalarsEqual(t, tc.expected, out)
				releaseScalar(out)
			}

			out, err := scalar.ParseScalar(tc.dt, value)
			require.NoError(t, err)
			defer releaseScalar(out)
			assert.IsType(t, tc.expected, out)
			assertScalarsEqual(t, tc.expected, out)
		})
	}
}

func TestViewScalarCastTo(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	targets := []struct {
		dt   arrow.DataType
		kind scalar.Scalar
	}{
		{arrow.BinaryTypes.Binary, &scalar.Binary{}},
		{arrow.BinaryTypes.String, &scalar.String{}},
		{arrow.BinaryTypes.BinaryView, &scalar.BinaryView{}},
		{arrow.BinaryTypes.StringView, &scalar.StringView{}},
	}

	buf := newAllocatedBuffer(mem, longViewValue)
	sources := []scalar.BinaryScalar{
		scalar.NewBinaryScalar(buf, arrow.BinaryTypes.Binary),
		scalar.NewStringScalarFromBuffer(buf),
		scalar.NewBinaryViewScalar(buf),
		scalar.NewStringViewScalarFromBuffer(buf),
	}
	buf.Release()
	for _, src := range sources {
		defer src.Release()
		for _, target := range targets {
			t.Run(fmt.Sprintf("%s to %s", src.DataType(), target.dt), func(t *testing.T) {
				got, err := src.CastTo(target.dt)
				require.NoError(t, err)
				defer releaseScalar(got)
				assert.IsType(t, target.kind, got)
				assert.True(t, arrow.TypeEqual(target.dt, got.DataType()))
				assert.NoError(t, got.ValidateFull())
				assert.Equal(t, longViewValue, string(got.(scalar.BinaryScalar).Data()))

				null, err := scalar.MakeNullScalar(src.DataType()).CastTo(target.dt)
				require.NoError(t, err)
				assert.IsType(t, target.kind, null)
				assert.False(t, null.IsValid())
			})
		}
	}
}

func makeViewArray(t *testing.T, mem memory.Allocator, dt arrow.DataType, values []*string) arrow.Array {
	t.Helper()
	bldr := array.NewBuilder(mem, dt)
	defer bldr.Release()
	// A small block size puts each out-of-line value in its own data buffer.
	bldr.(interface{ SetBlockSize(uint) }).SetBlockSize(1)
	for _, v := range values {
		switch {
		case v == nil:
			bldr.AppendNull()
		case dt.ID() == arrow.STRING_VIEW:
			bldr.(*array.StringViewBuilder).Append(*v)
		default:
			bldr.(*array.BinaryViewBuilder).Append([]byte(*v))
		}
	}
	arr := bldr.NewArray()
	require.NoError(t, array.ValidateFull(arr))
	return arr
}

func viewTestValuesWithNull() []*string {
	out := make([]*string, 0, len(viewTestValues)+1)
	for i := range viewTestValues {
		out = append(out, &viewTestValues[i])
	}
	return append(out, nil)
}

func TestGetScalarViews(t *testing.T) {
	mem := memory.NewCheckedAllocator(&zeroingAllocator{})
	defer mem.AssertSize(t, 0)

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
		t.Run(dt.String(), func(t *testing.T) {
			values := viewTestValuesWithNull()
			full := makeViewArray(t, mem, dt, append([]*string{&viewTestValues[4]}, values...))
			arr := array.NewSlice(full, 1, int64(full.Len()))
			full.Release()

			scalars := make([]scalar.Scalar, arr.Len())
			for i := range scalars {
				sc, err := scalar.GetScalar(arr, i)
				require.NoError(t, err)
				scalars[i] = sc
			}
			arr.Release()
			// Scalar values must survive zeroing the source array's memory.
			mem.AssertSize(t, 0)

			for i, sc := range scalars {
				require.NoError(t, sc.ValidateFull())
				assert.True(t, arrow.TypeEqual(dt, sc.DataType()))
				if dt.ID() == arrow.STRING_VIEW {
					assert.IsType(t, &scalar.StringView{}, sc)
				} else {
					assert.IsType(t, &scalar.BinaryView{}, sc)
				}
				if values[i] == nil {
					assert.False(t, sc.IsValid())
				} else {
					assert.True(t, sc.IsValid())
					assert.Equal(t, *values[i], string(sc.(scalar.BinaryScalar).Data()))
				}
				releaseScalar(sc)
			}
		})
	}
}

func TestMakeArrayFromViewScalar(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
		for _, value := range viewTestValuesWithNull() {
			name := "null"
			if value != nil {
				name = fmt.Sprintf("%q", *value)
			}
			for _, length := range []int{0, 1, 3} {
				t.Run(fmt.Sprintf("%s/%s/%d", dt, name, length), func(t *testing.T) {
					sc := scalar.MakeNullScalar(dt)
					if value != nil {
						sc = newViewScalar(mem, dt, *value)
					}
					defer releaseScalar(sc)

					arr, err := scalar.MakeArrayFromScalar(sc, length, mem)
					require.NoError(t, err)
					defer arr.Release()
					require.NoError(t, array.ValidateFull(arr))
					assert.True(t, arrow.TypeEqual(dt, arr.DataType()))
					assert.Equal(t, length, arr.Len())

					if value == nil || length == 0 {
						if length > 0 {
							assert.Equal(t, length, arr.NullN())
						}
						return
					}
					assert.Zero(t, arr.NullN())

					buffers := arr.Data().Buffers()
					assert.Nil(t, buffers[0])
					assert.Equal(t, length*arrow.ViewHeaderSizeBytes, buffers[1].Len())
					if len(*value) <= 12 {
						assert.Len(t, buffers, 2)
					} else {
						require.Len(t, buffers, 3)
						assert.Equal(t, *value, string(buffers[2].Bytes()))
						assert.NotSame(t, sc.(scalar.BinaryScalar).Buffer(), buffers[2])
					}

					for i := 0; i < length; i++ {
						got, err := scalar.GetScalar(arr, i)
						require.NoError(t, err)
						assertScalarsEqual(t, sc, got)
						releaseScalar(got)
					}

					if length > 1 {
						sliced := array.NewSlice(arr, 1, int64(length))
						defer sliced.Release()
						assert.NoError(t, array.ValidateFull(sliced))
						assert.Zero(t, sliced.NullN())
					}
				})
			}
		}
	}
}

func TestAppendViewScalars(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
		t.Run(dt.String(), func(t *testing.T) {
			expected := makeViewArray(t, mem, dt, viewTestValuesWithNull())
			defer expected.Release()

			scalars := make([]scalar.Scalar, expected.Len())
			for i := range scalars {
				sc, err := scalar.GetScalar(expected, i)
				require.NoError(t, err)
				defer releaseScalar(sc)
				scalars[i] = sc
			}

			bldr := array.NewBuilder(mem, dt)
			defer bldr.Release()
			require.NoError(t, scalar.AppendSlice(bldr, scalars))
			result := bldr.NewArray()
			defer result.Release()

			require.NoError(t, array.ValidateFull(result))
			assert.Truef(t, array.Equal(expected, result), "expected: %s, got: %s", expected, result)

			require.NoError(t, scalar.AppendSlice(bldr, scalars[:3]))
			inlineOnly := bldr.NewArray()
			defer inlineOnly.Release()
			assert.Len(t, inlineOnly.Data().Buffers(), 2, "inline values need no data buffer")
		})
	}
}

func TestViewScalarValidateWithoutValue(t *testing.T) {
	for _, dt := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
		plain := scalar.NewBinaryScalar(memory.NewBufferBytes(nil), dt)
		plain.Value = nil
		view := scalar.MakeNullScalar(dt)
		switch v := view.(type) {
		case *scalar.BinaryView:
			v.Valid = true
		case *scalar.StringView:
			v.Valid = true
		}
		for _, sc := range []scalar.Scalar{plain, view} {
			assert.Error(t, sc.Validate(), "%T %s", sc, dt)
		}
	}
}

// smallValueLimitBuilder stands in for the view builders' 2 GiB limit on each
// value with a limit small enough to test.
type smallValueLimitBuilder struct {
	*array.StringViewBuilder
	limit int
}

func (b smallValueLimitBuilder) ReserveData(n int) {
	if n > b.limit {
		panic(fmt.Sprintf("reserved %d bytes, more than one value's limit of %d", n, b.limit))
	}
	b.StringViewBuilder.ReserveData(n)
}

func TestAppendViewScalarsReservesEachValue(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	values := []string{"fifteen bytes 1", "short", "fifteen bytes 2", "fifteen bytes 3"}
	scalars := make([]scalar.Scalar, len(values))
	for i, v := range values {
		scalars[i] = scalar.NewStringViewScalar(v)
	}

	bldr := smallValueLimitBuilder{array.NewStringViewBuilder(mem), 20}
	defer bldr.Release()
	require.NoError(t, scalar.AppendSlice(bldr, scalars))
	result := bldr.NewArray()
	defer result.Release()

	require.NoError(t, array.ValidateFull(result))
	for i, v := range values {
		assert.Equal(t, v, result.(*array.StringView).Value(i))
	}
}

func TestViewScalarsInNestedTypes(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	sv, bv := arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView
	fromJSON := func(t *testing.T, dt arrow.DataType, data string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(data))
		require.NoError(t, err)
		return arr
	}

	tests := []struct {
		name    string
		build   func(t *testing.T) arrow.Array
		lengths []int
		// noAppend skips Append, which cannot build these rows' types.
		noAppend bool
	}{
		{name: "list<string_view>", lengths: []int{0, 1, 3}, build: func(t *testing.T) arrow.Array {
			return fromJSON(t, arrow.ListOf(sv), `[["a", "long string; not inlined", null], null, [], [""]]`)
		}},
		{name: "struct<string_view, binary_view>", lengths: []int{0, 1, 3}, build: func(t *testing.T) arrow.Array {
			return fromJSON(t, arrow.StructOf(
				arrow.Field{Name: "sv", Type: sv, Nullable: true},
				arrow.Field{Name: "bv", Type: bv, Nullable: true},
			), `[{"sv": "a", "bv": "dGhpcyBpcyBieXRlcyBiZXlvbmQgdHdlbHZlIGNoYXJz"}, null, {"sv": "long string; not inlined", "bv": null}, {"sv": "", "bv": ""}]`)
		}},
		{name: "dictionary<int8, string_view>", lengths: []int{0, 1, 3}, noAppend: true, build: func(t *testing.T) arrow.Array {
			dict := fromJSON(t, sv, `["a", "long string; not inlined", ""]`)
			defer dict.Release()
			indices := fromJSON(t, arrow.PrimitiveTypes.Int8, `[0, null, 1, 2]`)
			defer indices.Release()
			return array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: sv}, indices, dict)
		}},
		{name: "run_end_encoded<int32, string_view>", lengths: []int{0, 1, 3}, noAppend: true, build: func(t *testing.T) arrow.Array {
			runEnds := fromJSON(t, arrow.PrimitiveTypes.Int32, `[2, 3, 5]`)
			defer runEnds.Release()
			values := fromJSON(t, sv, `["long string; not inlined", null, "a"]`)
			defer values.Release()
			return array.NewRunEndEncodedArray(runEnds, values, 5, 0)
		}},
		{name: "dense_union<string_view, int32>", lengths: []int{0, 1, 3}, build: func(t *testing.T) arrow.Array {
			return fromJSON(t, arrow.DenseUnionOf([]arrow.Field{
				{Name: "sv", Type: sv, Nullable: true},
				{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			}, []arrow.UnionTypeCode{0, 1}), `[[0, "a"], [1, 5], [0, null], [0, "long string; not inlined"], [0, ""]]`)
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			arr := tc.build(t)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))

			scalars := make([]scalar.Scalar, arr.Len())
			for i := range scalars {
				sc, err := scalar.GetScalar(arr, i)
				require.NoError(t, err, "index %d", i)
				defer releaseScalar(sc)
				require.NoError(t, sc.ValidateFull(), "index %d", i)
				assert.True(t, arrow.TypeEqual(arr.DataType(), sc.DataType()))
				scalars[i] = sc
			}

			for i, sc := range scalars {
				if !sc.IsValid() {
					continue
				}
				for _, length := range tc.lengths {
					out, err := scalar.MakeArrayFromScalar(sc, length, mem)
					require.NoError(t, err, "index %d length %d", i, length)
					require.NoError(t, array.ValidateFull(out), "index %d length %d", i, length)
					assert.Equal(t, length, out.Len())
					for j := 0; j < length; j++ {
						got, err := scalar.GetScalar(out, j)
						require.NoError(t, err)
						assertScalarsEqual(t, sc, got)
						releaseScalar(got)
					}
					if length == 1 {
						expected := array.NewSlice(arr, int64(i), int64(i+1))
						assert.Truef(t, array.Equal(expected, out), "index %d: expected %s, got %s", i, expected, out)
						expected.Release()
					}
					out.Release()
				}
			}

			if tc.noAppend {
				return
			}
			bldr := array.NewBuilder(mem, arr.DataType())
			defer bldr.Release()
			require.NoError(t, scalar.AppendSlice(bldr, scalars))
			appended := bldr.NewArray()
			defer appended.Release()
			require.NoError(t, array.ValidateFull(appended))
			assert.Truef(t, array.Equal(arr, appended), "expected %s, got %s", arr, appended)
		})
	}
}

type OptionListTest struct {
	FieldNames []string          `compute:"field_names"`
	FieldNulls []bool            `compute:"field_null"`
	FieldMeta  []*arrow.Metadata `compute:"field_metadata"`
	Val8       []int8            `compute:"val8"`
	ValU8      []uint8           `compute:"u8"`
	Val16      []int16           `compute:"val16"`
	ValU16     []uint16          `compute:"u16"`
	Val32      []int32           `compute:"val32"`
	ValU32     []uint32          `compute:"u32"`
	Val64      []int64           `compute:"val64"`
	ValU64     []uint64          `compute:"u64"`
	ValInt     []int             `compute:"valint"`
	ValUint    []uint            `compute:"valuint"`
}

type MetadataScalarTest struct {
	FieldMeta []*arrow.Metadata `compute:"field_metadata"`
}

type OptionValTest struct {
	ToType arrow.DataType `compute:"type"`
	Allow  bool           `compute:"allow"`
}

func (OptionValTest) TypeName() string { return "OptionValTest" }

type scalarFieldOption struct {
	Value scalar.Scalar `compute:"value"`
}

func (scalarFieldOption) TypeName() string { return "scalarFieldOption" }

type scalarFieldWithUnsupportedSlice struct {
	Value       scalar.Scalar `compute:"value"`
	Unsupported []float64     `compute:"unsupported"`
}

type scalarFieldWithLaterListFailure struct {
	Value   scalar.Scalar `compute:"value"`
	Invalid bool          `compute:"invalid"`
}

type zeroingAllocator struct{}

func (*zeroingAllocator) Allocate(size int) []byte { return make([]byte, size) }

func (*zeroingAllocator) Reallocate(size int, old []byte) []byte {
	next := make([]byte, size)
	copy(next, old)
	clear(old)
	return next
}

func (*zeroingAllocator) Free(buf []byte) { clear(buf) }

func TestScalarFieldCloneOwnsBinaryValue(t *testing.T) {
	mem := memory.NewCheckedAllocator(&zeroingAllocator{})
	defer mem.AssertSize(t, 0)

	for _, original := range []scalar.BinaryScalar{
		scalar.NewStringScalar("10"),
		newViewScalar(mem, arrow.BinaryTypes.BinaryView, longViewValue),
		newViewScalar(mem, arrow.BinaryTypes.StringView, longViewValue),
	} {
		t.Run(original.DataType().String(), func(t *testing.T) {
			want := string(original.Data())
			encoded, err := scalar.ToScalar(scalarFieldOption{Value: original}, mem)
			require.NoError(t, err)
			original.Release()

			var decoded scalarFieldOption
			require.NoError(t, scalar.FromScalarWithAllocator(encoded.(*scalar.Struct), &decoded, mem))
			encoded.(*scalar.Struct).Release()

			assert.IsType(t, original, decoded.Value)
			value, ok := decoded.Value.(scalar.BinaryScalar)
			require.True(t, ok)
			assert.Equal(t, want, string(value.Data()))
			value.Release()
		})
	}
}

func TestToScalarReleasesFieldsWhenLaterFieldFails(t *testing.T) {
	mem := memory.NewCheckedAllocator(&zeroingAllocator{})
	defer mem.AssertSize(t, 0)

	data := mem.Allocate(2)
	copy(data, []byte("10"))
	buffer := memory.NewBufferWithAllocator(data, mem)
	original := scalar.NewBinaryScalar(buffer, arrow.BinaryTypes.Binary)
	buffer.Release()

	_, err := scalar.ToScalar(scalarFieldWithUnsupportedSlice{
		Value:       original,
		Unsupported: []float64{1},
	}, mem)
	require.Error(t, err)
	original.Release()
}

func TestFromScalarWithAllocatorReleasesFieldsWhenLaterFieldFails(t *testing.T) {
	mem := memory.NewCheckedAllocator(&zeroingAllocator{})
	defer mem.AssertSize(t, 0)

	data := mem.Allocate(2)
	copy(data, []byte("10"))
	buffer := memory.NewBufferWithAllocator(data, mem)
	value := scalar.NewBinaryScalar(buffer, arrow.BinaryTypes.Binary)
	buffer.Release()

	listValues, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1]`))
	require.NoError(t, err)
	defer listValues.Release()
	invalid := scalar.NewListScalar(listValues)
	encoded, err := scalar.NewStructScalarWithNames(
		[]scalar.Scalar{value, invalid}, []string{"value", "invalid"})
	require.NoError(t, err)
	defer encoded.Release()

	var decoded scalarFieldWithLaterListFailure
	err = scalar.FromScalarWithAllocator(encoded, &decoded, mem)
	require.Error(t, err)
	assert.Nil(t, decoded.Value)
}

func TestGetScalarBinaryValueOwnsArrayBytes(t *testing.T) {
	mem := memory.NewCheckedAllocator(&zeroingAllocator{})
	defer mem.AssertSize(t, 0)

	bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
	bldr.Append([]byte("10"))
	arr := bldr.NewArray()
	bldr.Release()

	value, err := scalar.GetScalar(arr, 0)
	require.NoError(t, err)
	arr.Release()

	binaryValue, ok := value.(scalar.BinaryScalar)
	require.True(t, ok)
	assert.Equal(t, "10", string(binaryValue.Data()))
	binaryValue.Release()
}

type typedNilFromScalar struct{}

func (s *typedNilFromScalar) FromStructScalar(*scalar.Struct) error {
	_ = *s
	return nil
}

type customFromScalarTarget int

func (v *customFromScalarTarget) FromStructScalar(*scalar.Struct) error {
	*v = 42
	return nil
}

type valueFromScalarTarget struct {
	output *int
}

func (v valueFromScalarTarget) FromStructScalar(*scalar.Struct) error {
	*v.output = 42
	return nil
}

type PartialScalarTest struct {
	Good []string
	Bad  []complex64
}

func TestGetScalarBinaryValueOwnsAllBinaryArrayBytes(t *testing.T) {
	mem := memory.NewCheckedAllocator(&zeroingAllocator{})
	defer mem.AssertSize(t, 0)

	tests := []struct {
		name  string
		build func() arrow.Array
		want  string
	}{
		{
			name: "large binary",
			build: func() arrow.Array {
				bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.LargeBinary)
				bldr.Append([]byte("large"))
				arr := bldr.NewArray()
				bldr.Release()
				return arr
			},
			want: "large",
		},
		{
			name: "fixed size binary",
			build: func() arrow.Array {
				typ := &arrow.FixedSizeBinaryType{ByteWidth: 5}
				bldr := array.NewFixedSizeBinaryBuilder(mem, typ)
				bldr.Append([]byte("fixed"))
				arr := bldr.NewArray()
				bldr.Release()
				return arr
			},
			want: "fixed",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			arr := tc.build()
			value, err := scalar.GetScalar(arr, 0)
			require.NoError(t, err)
			arr.Release()

			binaryValue, ok := value.(scalar.BinaryScalar)
			require.True(t, ok)
			assert.Equal(t, tc.want, string(binaryValue.Data()))
			binaryValue.Release()
		})
	}
}

func TestToScalar(t *testing.T) {
	ot := &OptionValTest{ToType: arrow.BinaryTypes.String, Allow: true}
	sc, err := scalar.ToScalar(ot, memory.DefaultAllocator)
	assert.NoError(t, err)
	assert.Equal(t, `{type:utf8 = null, allow:bool = true, _type_name:binary = OptionValTest}`, sc.String())

	meta := arrow.MetadataFrom(map[string]string{
		"option":  "val",
		"captain": "planet",
		"souper":  "bowl",
	})

	olt := OptionListTest{
		FieldNames: []string{"foo", "bar", "baz"},
		FieldNulls: []bool{true, false},
		FieldMeta:  []*arrow.Metadata{&meta, nil, &meta},
		Val8:       []int8{1, 2, 3, 4},
		ValU8:      []uint8{5, 6},
		Val16:      []int16{7, 8, 9, 10},
		ValU16:     []uint16{},
		Val32:      nil,
		ValU32:     []uint32{25, 26, 27, 28},
		Val64:      []int64{-1, -2, -3, -4, -5},
		ValU64:     []uint64{1, 2, 3},
		ValInt:     []int{10, 11, 12, 13},
		ValUint:    []uint{14, 15, 16},
	}
	sc, err = scalar.ToScalar(olt, memory.DefaultAllocator)
	assert.NoError(t, err)

	expected := `{field_names:list<item: utf8, nullable> = ["foo" "bar" "baz"], ` +
		`field_null:list<item: bool, nullable> = [true false], ` +
		`field_metadata:list<item: map<binary, binary, items_nullable>, nullable> = ` +
		`[{["captain" "option" "souper"] ["planet" "val" "bowl"]} {[] []} {["captain" "option" "souper"] ["planet" "val" "bowl"]}], ` +
		`val8:list<item: int8, nullable> = [1 2 3 4], ` +
		`u8:list<item: uint8, nullable> = [5 6], ` +
		`val16:list<item: int16, nullable> = [7 8 9 10], ` +
		`u16:list<item: uint16, nullable> = [], ` +
		`val32:list<item: int32, nullable> = [], ` +
		`u32:list<item: uint32, nullable> = [25 26 27 28], ` +
		`val64:list<item: int64, nullable> = [-1 -2 -3 -4 -5], ` +
		`u64:list<item: uint64, nullable> = [1 2 3], ` +
		fmt.Sprintf("valint:list<item: int%d, nullable> = [10 11 12 13], ", strconv.IntSize) +
		fmt.Sprintf("valuint:list<item: uint%d, nullable> = [14 15 16]}", strconv.IntSize)

	assert.Equal(t, expected, sc.String())
}

func TestFromScalarRejectsInvalidTargets(t *testing.T) {
	input, err := scalar.ToScalar(&OptionValTest{ToType: arrow.BinaryTypes.String, Allow: true}, memory.DefaultAllocator)
	require.NoError(t, err)
	structScalar := input.(*scalar.Struct)
	defer structScalar.Release()

	assertErrorWithoutPanic := func(target interface{}) {
		var got error
		assert.NotPanics(t, func() {
			got = scalar.FromScalar(structScalar, target)
		})
		assert.Error(t, got)
	}

	assertErrorWithoutPanic(nil)
	var typedNil *OptionValTest
	assertErrorWithoutPanic(typedNil)
	var typedNilCustom *typedNilFromScalar
	assertErrorWithoutPanic(typedNilCustom)
	value := 0
	assertErrorWithoutPanic(&value)
	values := []int{}
	assertErrorWithoutPanic(&values)
	assertErrorWithoutPanic(OptionValTest{})

	var custom customFromScalarTarget
	require.NoError(t, scalar.FromScalar(structScalar, &custom))
	assert.Equal(t, customFromScalarTarget(42), custom)

	valueOutput := 0
	require.NoError(t, scalar.FromScalar(structScalar, valueFromScalarTarget{output: &valueOutput}))
	assert.Equal(t, 42, valueOutput)

	var output OptionValTest
	require.NoError(t, scalar.FromScalar(structScalar, &output))
	assert.Equal(t, arrow.BinaryTypes.String, output.ToType)
	assert.True(t, output.Allow)
}

func TestFromScalarMetadataDoesNotPrependEmptyEntries(t *testing.T) {
	meta := arrow.NewMetadata(
		[]string{"option", "captain", "souper"},
		[]string{"val", "planet", "bowl"},
	)
	in := MetadataScalarTest{FieldMeta: []*arrow.Metadata{&meta}}

	sc, err := scalar.ToScalar(in, memory.DefaultAllocator)
	require.NoError(t, err)

	var out MetadataScalarTest
	require.NoError(t, scalar.FromScalar(sc.(*scalar.Struct), &out))
	require.Len(t, out.FieldMeta, 1)
	require.NotNil(t, out.FieldMeta[0])
	assert.Equal(t, meta.Keys(), out.FieldMeta[0].Keys())
	assert.Equal(t, meta.Values(), out.FieldMeta[0].Values())
}

func TestFromScalarSlicedMapMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	bldr := array.NewMapBuilder(mem, arrow.BinaryTypes.Binary, arrow.BinaryTypes.Binary, false)
	defer bldr.Release()

	kbldr := bldr.KeyBuilder().(*array.BinaryBuilder)
	ibldr := bldr.ItemBuilder().(*array.BinaryBuilder)

	entries := []struct {
		keys   []string
		values []string
	}{
		{keys: []string{"k0"}, values: []string{"v0"}},
		{keys: []string{"k1a", "k1b"}, values: []string{"v1a", "v1b"}},
		{keys: []string{"k2"}, values: []string{"v2"}},
		{keys: []string{"k3a", "k3b"}, values: []string{"v3a", "v3b"}},
	}
	for _, entry := range entries {
		bldr.Append(true)
		kbldr.AppendStringValues(entry.keys, nil)
		ibldr.AppendStringValues(entry.values, nil)
	}

	full := bldr.NewMapArray()
	defer full.Release()

	cases := []struct {
		name  string
		start int64
		end   int64
	}{
		{name: "middle_slice", start: 1, end: 3},
		{name: "empty_slice_at_offset", start: 2, end: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sliced := array.NewSlice(full, tc.start, tc.end)
			defer sliced.Release()

			listScalar := scalar.NewListScalar(sliced)
			structScalar, err := scalar.NewStructScalarWithNames([]scalar.Scalar{listScalar}, []string{"field_metadata"})
			require.NoError(t, err)
			defer structScalar.Release()

			var out MetadataScalarTest
			require.NoError(t, scalar.FromScalarWithAllocator(structScalar, &out, mem))

			want := entries[tc.start:tc.end]
			require.Len(t, out.FieldMeta, len(want))
			for i, w := range want {
				require.NotNil(t, out.FieldMeta[i])
				assert.Equal(t, w.keys, out.FieldMeta[i].Keys())
				assert.Equal(t, w.values, out.FieldMeta[i].Values())
			}
		})
	}
}

func TestFromScalarMapNullEntries(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	t.Run("bitmap_masked_null_with_non_empty_offsets", func(t *testing.T) {
		bldr := array.NewMapBuilder(mem, arrow.BinaryTypes.Binary, arrow.BinaryTypes.Binary, false)
		defer bldr.Release()

		kbldr := bldr.KeyBuilder().(*array.BinaryBuilder)
		ibldr := bldr.ItemBuilder().(*array.BinaryBuilder)

		for _, kv := range [][2]string{{"k0", "v0"}, {"masked_k", "masked_v"}, {"k2", "v2"}} {
			bldr.Append(true)
			kbldr.AppendString(kv[0])
			ibldr.AppendString(kv[1])
		}

		base := bldr.NewMapArray()
		defer base.Release()

		validity := memory.NewBufferBytes([]byte{0b00000101})
		defer validity.Release()

		maskedData := array.NewData(
			base.DataType(),
			base.Len(),
			[]*memory.Buffer{validity, base.Data().Buffers()[1]},
			base.Data().Children(),
			1,
			0,
		)
		defer maskedData.Release()

		masked := array.NewMapData(maskedData)
		defer masked.Release()

		sliced := array.NewSlice(masked, 1, 3)
		defer sliced.Release()

		structScalar, err := scalar.NewStructScalarWithNames([]scalar.Scalar{scalar.NewListScalar(sliced)}, []string{"field_metadata"})
		require.NoError(t, err)
		defer structScalar.Release()

		var out MetadataScalarTest
		require.NoError(t, scalar.FromScalarWithAllocator(structScalar, &out, mem))
		require.Len(t, out.FieldMeta, 2)
		assert.Nil(t, out.FieldMeta[0])
		require.NotNil(t, out.FieldMeta[1])
		assert.Equal(t, []string{"k2"}, out.FieldMeta[1].Keys())
		assert.Equal(t, []string{"v2"}, out.FieldMeta[1].Values())
	})
}

func TestFromScalarMapChildStructOffset(t *testing.T) {
	cases := []struct {
		name string
		typ  arrow.DataType
	}{
		{name: "binary", typ: arrow.BinaryTypes.Binary},
		{name: "string", typ: arrow.BinaryTypes.String},
		{name: "large_binary", typ: arrow.BinaryTypes.LargeBinary},
		{name: "large_string", typ: arrow.BinaryTypes.LargeString},
		{name: "binary_view", typ: arrow.BinaryTypes.BinaryView},
		{name: "string_view", typ: arrow.BinaryTypes.StringView},
		{name: "fixed_size_binary", typ: &arrow.FixedSizeBinaryType{ByteWidth: 4}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(&zeroingAllocator{})
			defer mem.AssertSize(t, 0)

			bldr := array.NewMapBuilder(mem, tc.typ, tc.typ, false)
			defer bldr.Release()

			kbldr := bldr.KeyBuilder()
			ibldr := bldr.ItemBuilder()

			bldr.Append(true)
			for _, kv := range [][2]string{{"skpk", "skpv"}, {"k001", "v001"}, {"k02a", "v02a"}, {"k02b", "v02b"}} {
				appendMapStringValue(t, kbldr, kv[0])
				appendMapStringValue(t, ibldr, kv[1])
			}

			base := bldr.NewMapArray()
			childSliced := array.NewSliceData(base.Data().Children()[0], 1, 4)
			offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 3}))
			mapData := array.NewData(
				base.DataType(),
				2,
				[]*memory.Buffer{nil, offsets},
				[]arrow.ArrayData{childSliced},
				0,
				0,
			)
			base.Release()
			childSliced.Release()
			offsets.Release()

			mapArr := array.NewMapData(mapData)
			mapData.Release()

			structScalar, err := scalar.NewStructScalarWithNames([]scalar.Scalar{scalar.NewListScalar(mapArr)}, []string{"field_metadata"})
			mapArr.Release()
			require.NoError(t, err)

			var out MetadataScalarTest
			err = scalar.FromScalarWithAllocator(structScalar, &out, mem)
			structScalar.Release()
			require.NoError(t, err)
			mem.AssertSize(t, 0)

			require.Len(t, out.FieldMeta, 2)
			assert.Equal(t, []string{"k001"}, out.FieldMeta[0].Keys())
			assert.Equal(t, []string{"v001"}, out.FieldMeta[0].Values())
			assert.Equal(t, []string{"k02a", "k02b"}, out.FieldMeta[1].Keys())
			assert.Equal(t, []string{"v02a", "v02b"}, out.FieldMeta[1].Values())
		})
	}
}

func TestFromScalarMapNullItemValue(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	bldr := array.NewMapBuilder(mem, arrow.BinaryTypes.Binary, arrow.BinaryTypes.Binary, false)
	defer bldr.Release()

	kbldr := bldr.KeyBuilder().(*array.BinaryBuilder)
	ibldr := bldr.ItemBuilder().(*array.BinaryBuilder)

	bldr.Append(true)
	kbldr.AppendStringValues([]string{"k0", "k1"}, nil)
	ibldr.AppendStringValues([]string{"v0", "masked_secret"}, nil)

	base := bldr.NewMapArray()
	defer base.Release()

	baseStruct := base.Data().Children()[0]
	baseItems := baseStruct.Children()[1]

	itemValidity := memory.NewBufferBytes([]byte{0b00000001})
	defer itemValidity.Release()

	maskedItems := array.NewData(
		baseItems.DataType(),
		baseItems.Len(),
		[]*memory.Buffer{itemValidity, baseItems.Buffers()[1], baseItems.Buffers()[2]},
		nil,
		1,
		0,
	)
	defer maskedItems.Release()

	structData := array.NewData(
		baseStruct.DataType(),
		baseStruct.Len(),
		baseStruct.Buffers(),
		[]arrow.ArrayData{baseStruct.Children()[0], maskedItems},
		0,
		0,
	)
	defer structData.Release()

	mapData := array.NewData(
		base.DataType(),
		base.Len(),
		base.Data().Buffers(),
		[]arrow.ArrayData{structData},
		0,
		0,
	)
	defer mapData.Release()

	mapArr := array.NewMapData(mapData)
	defer mapArr.Release()

	structScalar, err := scalar.NewStructScalarWithNames([]scalar.Scalar{scalar.NewListScalar(mapArr)}, []string{"field_metadata"})
	require.NoError(t, err)
	defer structScalar.Release()

	var out MetadataScalarTest
	require.NoError(t, scalar.FromScalarWithAllocator(structScalar, &out, mem))
	require.Len(t, out.FieldMeta, 1)
	assert.Equal(t, []string{"k0", "k1"}, out.FieldMeta[0].Keys())
	assert.Equal(t, []string{"v0", ""}, out.FieldMeta[0].Values())
}

func appendMapStringValue(t *testing.T, bldr array.Builder, val string) {
	t.Helper()
	switch b := bldr.(type) {
	case array.StringLikeBuilder:
		b.Append(val)
	case interface{ Append([]byte) }:
		b.Append([]byte(val))
	default:
		t.Fatalf("unexpected builder type %T", bldr)
	}
}

func TestFromScalarMapStringKeyAndItem(t *testing.T) {
	fixed4 := &arrow.FixedSizeBinaryType{ByteWidth: 4}
	cases := []struct {
		name     string
		keyType  arrow.DataType
		itemType arrow.DataType
		fixed    bool
	}{
		{name: "string_key_and_item", keyType: arrow.BinaryTypes.String, itemType: arrow.BinaryTypes.String},
		{name: "string_key_binary_item", keyType: arrow.BinaryTypes.String, itemType: arrow.BinaryTypes.Binary},
		{name: "binary_key_string_item", keyType: arrow.BinaryTypes.Binary, itemType: arrow.BinaryTypes.String},
		{name: "large_string_key_and_item", keyType: arrow.BinaryTypes.LargeString, itemType: arrow.BinaryTypes.LargeString},
		{name: "large_string_key_large_binary_item", keyType: arrow.BinaryTypes.LargeString, itemType: arrow.BinaryTypes.LargeBinary},
		{name: "large_binary_key_and_item", keyType: arrow.BinaryTypes.LargeBinary, itemType: arrow.BinaryTypes.LargeBinary},
		{name: "string_view_key_and_item", keyType: arrow.BinaryTypes.StringView, itemType: arrow.BinaryTypes.StringView},
		{name: "binary_view_key_and_item", keyType: arrow.BinaryTypes.BinaryView, itemType: arrow.BinaryTypes.BinaryView},
		{name: "string_view_key_binary_view_item", keyType: arrow.BinaryTypes.StringView, itemType: arrow.BinaryTypes.BinaryView},
		{name: "fixed_size_binary_key_and_item", keyType: fixed4, itemType: fixed4, fixed: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(&zeroingAllocator{})
			defer mem.AssertSize(t, 0)

			bldr := array.NewMapBuilder(mem, tc.keyType, tc.itemType, false)
			defer bldr.Release()

			kbldr := bldr.KeyBuilder()
			ibldr := bldr.ItemBuilder()

			skipK, skipV := "skip_k", "skip_v"
			k1a, v1a := "k1a", "v1a"
			k1b, v1b := "k1b_out_of_line_key", "v1b_out_of_line_val"
			k3a, v3a, k3b := "k3a", "v3a", "k3b"
			if tc.fixed {
				skipK, skipV = "skpk", "skpv"
				k1a, v1a = "k01a", "v01a"
				k1b, v1b = "k01b", "v01b"
				k3a, v3a, k3b = "k03a", "v03a", "k03b"
			}

			// entry 0: skipped by slice
			bldr.Append(true)
			appendMapStringValue(t, kbldr, skipK)
			appendMapStringValue(t, ibldr, skipV)

			// entry 1: multi-pair (includes >12B values for out-of-line view buffers)
			bldr.Append(true)
			appendMapStringValue(t, kbldr, k1a)
			appendMapStringValue(t, ibldr, v1a)
			appendMapStringValue(t, kbldr, k1b)
			appendMapStringValue(t, ibldr, v1b)

			// entry 2: null map entry
			bldr.AppendNull()

			// entry 3: null item value
			bldr.Append(true)
			appendMapStringValue(t, kbldr, k3a)
			appendMapStringValue(t, ibldr, v3a)
			appendMapStringValue(t, kbldr, k3b)
			ibldr.AppendNull()

			full := bldr.NewMapArray()
			sliced := array.NewSlice(full, 1, 4)
			full.Release()

			structScalar, err := scalar.NewStructScalarWithNames([]scalar.Scalar{scalar.NewListScalar(sliced)}, []string{"field_metadata"})
			sliced.Release()
			require.NoError(t, err)

			var out MetadataScalarTest
			err = scalar.FromScalarWithAllocator(structScalar, &out, mem)
			structScalar.Release()
			require.NoError(t, err)
			mem.AssertSize(t, 0)

			require.Len(t, out.FieldMeta, 3)
			require.NotNil(t, out.FieldMeta[0])
			assert.Equal(t, []string{k1a, k1b}, out.FieldMeta[0].Keys())
			assert.Equal(t, []string{v1a, v1b}, out.FieldMeta[0].Values())
			assert.Nil(t, out.FieldMeta[1])
			require.NotNil(t, out.FieldMeta[2])
			assert.Equal(t, []string{k3a, k3b}, out.FieldMeta[2].Keys())
			assert.Equal(t, []string{v3a, ""}, out.FieldMeta[2].Values())
		})
	}
}

func TestFromScalarMapUnsupportedKeyOrItemType(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	cases := []struct {
		name     string
		keyType  arrow.DataType
		itemType arrow.DataType
	}{
		{name: "int32_key", keyType: arrow.PrimitiveTypes.Int32, itemType: arrow.BinaryTypes.Binary},
		{name: "int32_item", keyType: arrow.BinaryTypes.String, itemType: arrow.PrimitiveTypes.Int32},
		{name: "bool_key", keyType: arrow.FixedWidthTypes.Boolean, itemType: arrow.BinaryTypes.String},
		{name: "float64_item", keyType: arrow.BinaryTypes.Binary, itemType: arrow.PrimitiveTypes.Float64},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bldr := array.NewMapBuilder(mem, tc.keyType, tc.itemType, false)
			defer bldr.Release()

			mapArr := bldr.NewMapArray()
			defer mapArr.Release()

			structScalar, err := scalar.NewStructScalarWithNames([]scalar.Scalar{scalar.NewListScalar(mapArr)}, []string{"field_metadata"})
			require.NoError(t, err)
			defer structScalar.Release()

			var out MetadataScalarTest
			err = scalar.FromScalarWithAllocator(structScalar, &out, mem)
			require.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestFromScalarMapMetadataOwnsStrings(t *testing.T) {
	mem := memory.NewCheckedAllocator(&zeroingAllocator{})
	defer mem.AssertSize(t, 0)

	meta := arrow.NewMetadata([]string{"k0", "k1"}, []string{"v0", "v1"})
	sc, err := scalar.ToScalar(MetadataScalarTest{FieldMeta: []*arrow.Metadata{&meta}}, mem)
	require.NoError(t, err)

	var out MetadataScalarTest
	err = scalar.FromScalarWithAllocator(sc.(*scalar.Struct), &out, mem)
	sc.(*scalar.Struct).Release()
	require.NoError(t, err)
	mem.AssertSize(t, 0)

	require.Len(t, out.FieldMeta, 1)
	require.NotNil(t, out.FieldMeta[0])
	assert.Equal(t, []string{"k0", "k1"}, out.FieldMeta[0].Keys())
	assert.Equal(t, []string{"v0", "v1"}, out.FieldMeta[0].Values())
}

func TestToScalarReleasesPartialStructOnError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	_, err := scalar.ToScalar(PartialScalarTest{
		Good: []string{"retained before error"},
		Bad:  []complex64{complex(1, 2)},
	}, mem)
	require.Error(t, err)
}

var dictIndexTypes = []arrow.DataType{
	arrow.PrimitiveTypes.Int8,
	arrow.PrimitiveTypes.Uint8,
	arrow.PrimitiveTypes.Int16,
	arrow.PrimitiveTypes.Uint16,
	arrow.PrimitiveTypes.Int32,
	arrow.PrimitiveTypes.Uint32,
	arrow.PrimitiveTypes.Int64,
	arrow.PrimitiveTypes.Uint64,
}

func TestDictionaryScalarBasics(t *testing.T) {
	for _, indexType := range dictIndexTypes {
		t.Run(fmt.Sprint(indexType), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			ty := &arrow.DictionaryType{IndexType: indexType, ValueType: arrow.BinaryTypes.String}
			dict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["alpha", null, "gamma"]`))
			defer dict.Release()

			idxScalar, _ := scalar.MakeScalarParam(0, indexType)
			alpha := scalar.NewDictScalar(idxScalar, dict)
			defer alpha.Release()

			idxScalar, _ = scalar.MakeScalarParam(2, indexType)
			gamma := scalar.NewDictScalar(idxScalar, dict)
			defer gamma.Release()

			idxScalar, _ = scalar.MakeScalarParam(1, indexType)
			nullVal := scalar.NewDictScalar(idxScalar, dict)
			defer nullVal.Release()

			scalarNull := scalar.NewDictScalar(scalar.MakeNullScalar(indexType), dict)
			defer scalarNull.Release()

			assert.NoError(t, scalarNull.ValidateFull())
			assert.NoError(t, alpha.ValidateFull())
			assert.NoError(t, gamma.ValidateFull())

			// index is valid, corresponding value is null
			assert.NoError(t, nullVal.ValidateFull())

			encodedNull, err := scalarNull.GetEncodedValue()
			assert.NoError(t, err)
			assert.NoError(t, encodedNull.ValidateFull())
			assert.True(t, scalar.Equals(encodedNull, scalar.MakeNullScalar(arrow.BinaryTypes.String)))

			encodedNullVal, err := nullVal.GetEncodedValue()
			assert.NoError(t, err)
			assert.NoError(t, encodedNullVal.ValidateFull())
			assert.True(t, scalar.Equals(encodedNullVal, scalar.MakeNullScalar(arrow.BinaryTypes.String)))

			encodedAlpha, err := alpha.GetEncodedValue()
			assert.NoError(t, err)
			assert.NoError(t, encodedAlpha.ValidateFull())
			assert.True(t, scalar.Equals(encodedAlpha, scalar.MakeScalar("alpha")))

			encodedGamma, err := gamma.GetEncodedValue()
			assert.NoError(t, err)
			assert.NoError(t, encodedGamma.ValidateFull())
			assert.True(t, scalar.Equals(encodedGamma, scalar.MakeScalar("gamma")))

			idxArr, _, _ := array.FromJSON(mem, indexType, strings.NewReader(`[2, 0, 1, null]`))
			defer idxArr.Release()
			arr := array.NewDictionaryArray(ty, idxArr, dict)
			defer arr.Release()

			first, err := scalar.GetScalar(arr, 0)
			assert.NoError(t, err)
			second, err := scalar.GetScalar(arr, 1)
			assert.NoError(t, err)
			third, err := scalar.GetScalar(arr, 2)
			assert.NoError(t, err)
			last, err := scalar.GetScalar(arr, 3)
			assert.NoError(t, err)

			defer func() {
				first.(*scalar.Dictionary).Release()
				second.(*scalar.Dictionary).Release()
				third.(*scalar.Dictionary).Release()
				last.(*scalar.Dictionary).Release()
			}()

			assert.NoError(t, first.ValidateFull())
			assert.NoError(t, second.ValidateFull())
			assert.NoError(t, third.ValidateFull())
			assert.NoError(t, last.ValidateFull())

			assert.True(t, first.IsValid())
			assert.True(t, second.IsValid())
			assert.True(t, third.IsValid()) // valid because of valid index despite null value
			assert.False(t, last.IsValid())

			assert.True(t, scalar.Equals(first, gamma))
			assert.True(t, scalar.Equals(second, alpha))
			assert.True(t, scalar.Equals(third, nullVal))
			assert.True(t, scalar.Equals(last, scalarNull))

			assert.Same(t, first.(*scalar.Dictionary).Value.Dict, arr.Dictionary())
			assert.Same(t, second.(*scalar.Dictionary).Value.Dict, arr.Dictionary())
		})
	}
}

func TestGetScalarIndexOutOfRange(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	arr, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["alpha", "beta"]`))
	defer arr.Release()

	_, err := scalar.GetScalar(arr, -1)
	assert.ErrorIs(t, err, arrow.ErrIndex)
	_, err = scalar.GetScalar(arr, 2)
	assert.ErrorIs(t, err, arrow.ErrIndex)
}

func TestGetScalarPreservesListType(t *testing.T) {
	field := arrow.Field{
		Name:     "score",
		Type:     arrow.PrimitiveTypes.Int32,
		Metadata: arrow.MetadataFrom(map[string]string{"unit": "points"}),
	}
	m := arrow.MapOfFields(arrow.Field{Type: arrow.BinaryTypes.String}, field)
	m.KeysSorted = true

	for _, tt := range []struct {
		dt     arrow.DataType
		values string
	}{
		{arrow.ListOfField(field), `[null, [], [1, 2]]`},
		{arrow.LargeListOfField(field), `[null, [], [1, 2]]`},
		{m, `[null, [], [{"key": "a", "value": 1}, {"key": "b", "value": 2}]]`},
	} {
		t.Run(tt.dt.Name(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			arr, _, err := array.FromJSON(mem, tt.dt, strings.NewReader(tt.values))
			require.NoError(t, err)
			defer arr.Release()

			for i := 0; i < arr.Len(); i++ {
				got, err := scalar.GetScalar(arr, i)
				require.NoError(t, err)
				defer releaseScalar(got)
				assert.Equal(t, arr.DataType(), got.DataType())
				assert.NoError(t, got.ValidateFull())
			}
		})
	}
}

func TestGetScalarSlicedListLike(t *testing.T) {
	i32 := arrow.PrimitiveTypes.Int32
	tests := []struct {
		name     string
		dt       arrow.DataType
		values   string
		expected string
	}{
		{"list", arrow.ListOf(i32), `[[1], [2, 3], [], null, [4]]`, `[[2, 3], [], null, [4]]`},
		{"large_list", arrow.LargeListOf(i32), `[[1], [2, 3], [], null, [4]]`, `[[2, 3], [], null, [4]]`},
		{
			"map", arrow.MapOf(arrow.BinaryTypes.String, i32),
			`[[{"key": "a", "value": 1}], [{"key": "b", "value": 2}, {"key": "c", "value": 3}], [], null, [{"key": "d", "value": 4}]]`,
			`[[{"key": "b", "value": 2}, {"key": "c", "value": 3}], [], null, [{"key": "d", "value": 4}]]`,
		},
		{"fixed_size_list", arrow.FixedSizeListOf(2, i32), `[[1, 2], [3, 4], null, [7, 8]]`, `[[3, 4], null, [7, 8]]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			full, _, err := array.FromJSON(mem, tt.dt, strings.NewReader(tt.values))
			require.NoError(t, err)
			defer full.Release()
			sliced := array.NewSlice(full, 1, int64(full.Len()))
			defer sliced.Release()
			expected, _, err := array.FromJSON(mem, tt.dt, strings.NewReader(tt.expected))
			require.NoError(t, err)
			defer expected.Release()

			for i := 0; i < sliced.Len(); i++ {
				want, err := scalar.GetScalar(expected, i)
				require.NoError(t, err)
				got, err := scalar.GetScalar(sliced, i)
				require.NoError(t, err)
				assertScalarsEqual(t, want, got)
				releaseScalar(want)
				releaseScalar(got)
			}
		})
	}
}

func TestListScalarHashNestedSliced(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int32))
	full, _, err := array.FromJSON(mem, dt, strings.NewReader(`[[[1]], [[2, 3], []]]`))
	require.NoError(t, err)
	defer full.Release()
	fresh, _, err := array.FromJSON(mem, dt, strings.NewReader(`[[[2, 3], []]]`))
	require.NoError(t, err)
	defer fresh.Release()

	want, err := scalar.GetScalar(fresh, 0)
	require.NoError(t, err)
	defer releaseScalar(want)
	got, err := scalar.GetScalar(full, 1)
	require.NoError(t, err)
	defer releaseScalar(got)
	assertScalarsEqual(t, want, got)
}

func TestAppendNestedSlicedListScalar(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int32))
	full, _, err := array.FromJSON(mem, dt, strings.NewReader(`[[[1]], [[2, 3], []]]`))
	require.NoError(t, err)
	defer full.Release()
	expected, _, err := array.FromJSON(mem, dt, strings.NewReader(`[[[2, 3], []]]`))
	require.NoError(t, err)
	defer expected.Release()

	sc, err := scalar.GetScalar(full, 1)
	require.NoError(t, err)
	defer releaseScalar(sc)

	bldr := array.NewBuilder(mem, dt)
	defer bldr.Release()
	require.NoError(t, scalar.Append(bldr, sc))
	got := bldr.NewArray()
	defer got.Release()
	assert.Truef(t, array.Equal(expected, got), "expected: %s, got: %s", expected, got)
}

func TestGetScalarReleasesPartialStructChildrenOnError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	listBuilder := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
	defer listBuilder.Release()
	listBuilder.Append(true)
	listBuilder.ValueBuilder().(*array.Int32Builder).Append(1)
	lists := listBuilder.NewArray()
	defer lists.Release()

	// The union's only value is at offset 5 of a one-element child.
	unionType := arrow.DenseUnionOf(
		[]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}},
		[]arrow.UnionTypeCode{0},
	)
	child, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1]`))
	require.NoError(t, err)
	defer child.Release()
	typeIDs := memory.NewBufferBytes([]byte{0})
	offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{5}))
	unionData := array.NewData(unionType, 1, []*memory.Buffer{nil, typeIDs, offsets}, []arrow.ArrayData{child.Data()}, 0, 0)
	union := array.NewDenseUnionData(unionData)
	unionData.Release()
	defer union.Release()

	arr, err := array.NewStructArray([]arrow.Array{lists, union}, []string{"values", "bad"})
	require.NoError(t, err)
	defer arr.Release()

	_, err = scalar.GetScalar(arr, 0)
	require.ErrorIs(t, err, arrow.ErrIndex)
}

func TestDictionaryScalarValidateErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	var (
		indexTy = arrow.PrimitiveTypes.Int16
		valueTy = arrow.BinaryTypes.String
		dictTy  = &arrow.DictionaryType{IndexType: indexTy, ValueType: valueTy}
	)

	dict, _, _ := array.FromJSON(mem, valueTy, strings.NewReader(`["alpha", null, "gamma"]`))
	defer dict.Release()

	alpha := scalar.NewDictScalar(scalar.MakeScalar(int16(0)), dict)
	defer alpha.Release()

	// Valid index, null underlying value
	nullVal := scalar.NewDictScalar(scalar.MakeScalar(int16(1)), dict)
	defer nullVal.Release()

	// inconsistent index type
	dictSc := scalar.NewDictScalar(alpha.Value.Index, dict)
	defer dictSc.Release()
	dictSc.Type = &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valueTy}
	assert.Error(t, dictSc.Validate())

	// inconsistent value type between dict and type
	dictSc.Type = &arrow.DictionaryType{IndexType: indexTy, ValueType: arrow.BinaryTypes.Binary}
	assert.Error(t, dictSc.Validate())

	// inconsistent Valid/Value
	dictSc.Type = dictTy
	assert.NoError(t, dictSc.ValidateFull())
	dictSc.Valid = false
	assert.Error(t, dictSc.ValidateFull())

	assert.NoError(t, nullVal.ValidateFull())
	nullVal.Valid = false
	assert.Error(t, nullVal.ValidateFull())

	nullSc := scalar.NewNullDictScalar(dictTy)
	defer nullSc.Release()
	nullSc.Valid = true
	assert.Error(t, nullSc.ValidateFull())
	nullSc.Valid = false
	assert.NoError(t, nullSc.ValidateFull())

	// index value out of bounds
	for _, idx := range []int16{-1, 3} {
		invalid := scalar.NewDictScalar(scalar.MakeScalar(idx), dict)
		defer invalid.Release()

		assert.NoError(t, invalid.Validate())
		assert.Error(t, invalid.ValidateFull())
	}
}

func TestNullDictionaryScalar(t *testing.T) {
	for _, valueType := range []arrow.DataType{
		arrow.BinaryTypes.String,
		arrow.StructOf(arrow.Field{Name: "n", Type: arrow.Null, Nullable: true}),
	} {
		t.Run(valueType.String(), func(t *testing.T) {
			dictTy := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: valueType}
			sc := scalar.MakeNullScalar(dictTy).(*scalar.Dictionary)
			defer sc.Release()

			require.NotNil(t, sc.Value.Dict)
			assert.Equal(t, 0, sc.Value.Dict.Len())
			assert.Truef(t, arrow.TypeEqual(dictTy.ValueType, sc.Value.Dict.DataType()),
				"dictionary type %s", sc.Value.Dict.DataType())
		})
	}
}

func TestDictionaryScalarIndexBounds(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	valueType := arrow.BinaryTypes.String
	dict, _, _ := array.FromJSON(mem, valueType, strings.NewReader(`["alpha", "beta", "gamma"]`))
	defer dict.Release()
	emptyDict, _, _ := array.FromJSON(mem, valueType, strings.NewReader(`[]`))
	defer emptyDict.Release()

	for _, indexType := range dictIndexTypes {
		t.Run(fmt.Sprint(indexType), func(t *testing.T) {
			bits := indexType.(arrow.FixedWidthDataType).BitWidth()
			newIndex := func(signed int64, unsigned uint64) scalar.Scalar {
				if arrow.IsUnsignedInteger(indexType.ID()) {
					idx, err := scalar.MakeUnsignedIntegerScalar(unsigned, bits)
					require.NoError(t, err)
					return idx
				}

				idx, err := scalar.MakeIntegerScalar(signed, bits)
				require.NoError(t, err)
				return idx
			}
			checkValid := func(signed int64, unsigned uint64) {
				idx := newIndex(signed, unsigned)
				value := scalar.NewDictScalar(idx, dict)
				defer value.Release()

				assert.NoError(t, value.ValidateFull())
				encoded, err := value.GetEncodedValue()
				assert.NoError(t, err)
				assert.NoError(t, encoded.ValidateFull())
			}
			checkInvalid := func(signed int64, unsigned uint64) {
				idx := newIndex(signed, unsigned)
				value := scalar.NewDictScalar(idx, dict)
				defer value.Release()

				assert.Error(t, value.ValidateFull())
				_, err := value.GetEncodedValue()
				assert.Error(t, err)
			}

			checkValid(0, 0)
			checkValid(2, 2)
			checkInvalid(3, 3)

			if arrow.IsUnsignedInteger(indexType.ID()) {
				var max uint64
				switch bits {
				case 8:
					max = uint64(^uint8(0))
				case 16:
					max = uint64(^uint16(0))
				case 32:
					max = uint64(^uint32(0))
				case 64:
					max = ^uint64(0)
				}
				checkInvalid(0, max)
			} else {
				checkInvalid(-1, 0)
				var max int64
				switch bits {
				case 8:
					max = int64(^uint8(0) >> 1)
				case 16:
					max = int64(^uint16(0) >> 1)
				case 32:
					max = int64(^uint32(0) >> 1)
				case 64:
					max = int64(^uint64(0) >> 1)
				}
				checkInvalid(max, 0)
			}

			empty := scalar.NewDictScalar(newIndex(0, 0), emptyDict)
			assert.Error(t, empty.ValidateFull())
			_, err := empty.GetEncodedValue()
			assert.Error(t, err)
			empty.Release()
		})
	}
}

func checkGetValidUnionScalar(t *testing.T, arr arrow.Array, idx int, expected, expectedValue scalar.Scalar) {
	s, err := scalar.GetScalar(arr, idx)
	assert.NoError(t, err)
	assert.NoError(t, s.ValidateFull())
	assert.True(t, scalar.Equals(expected, s))

	assert.True(t, s.IsValid())
	assert.True(t, scalar.Equals(s.(scalar.Union).ChildValue(), expectedValue), s, expectedValue)
}

func checkGetNullUnionScalar(t *testing.T, arr arrow.Array, idx int) {
	s, err := scalar.GetScalar(arr, idx)
	assert.NoError(t, err)
	assert.True(t, scalar.Equals(scalar.MakeNullScalar(arr.DataType()), s))
	assert.False(t, s.IsValid())
	assert.False(t, s.(scalar.Union).ChildValue().IsValid())
}

func makeSparseUnionScalar(ty *arrow.SparseUnionType, val scalar.Scalar, idx int) scalar.Scalar {
	return scalar.NewSparseUnionScalarFromValue(val, idx, ty)
}

func makeDenseUnionScalar(ty *arrow.DenseUnionType, val scalar.Scalar, idx int) scalar.Scalar {
	return scalar.NewDenseUnionScalar(val, ty.TypeCodes()[idx], ty)
}

func makeSpecificNullScalar(dt arrow.UnionType, idx int) scalar.Scalar {
	switch dt.Mode() {
	case arrow.SparseMode:
		values := make([]scalar.Scalar, dt.NumFields())
		for i, f := range dt.Fields() {
			values[i] = scalar.MakeNullScalar(f.Type)
		}
		return scalar.NewSparseUnionScalar(values, dt.TypeCodes()[idx], dt.(*arrow.SparseUnionType))
	case arrow.DenseMode:
		code := dt.TypeCodes()[idx]
		value := scalar.MakeNullScalar(dt.Fields()[idx].Type)
		return scalar.NewDenseUnionScalar(value, code, dt.(*arrow.DenseUnionType))
	}
	return nil
}

type UnionScalarSuite struct {
	suite.Suite

	mode                                            arrow.UnionMode
	dt                                              arrow.DataType
	unionType                                       arrow.UnionType
	alpha, beta, two, three                         scalar.Scalar
	unionAlpha, unionBeta, unionTwo, unionThree     scalar.Scalar
	unionOtherTwo, unionStringNull, unionNumberNull scalar.Scalar
}

func (s *UnionScalarSuite) scalarFromValue(idx int, val scalar.Scalar) scalar.Scalar {
	switch s.mode {
	case arrow.SparseMode:
		return makeSparseUnionScalar(s.dt.(*arrow.SparseUnionType), val, idx)
	case arrow.DenseMode:
		return makeDenseUnionScalar(s.dt.(*arrow.DenseUnionType), val, idx)
	}
	return nil
}

func (s *UnionScalarSuite) specificNull(idx int) scalar.Scalar {
	return makeSpecificNullScalar(s.unionType, idx)
}

func (s *UnionScalarSuite) SetupTest() {
	s.dt = arrow.UnionOf(s.mode, []arrow.Field{
		{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
		{Name: "other_number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
	}, []arrow.UnionTypeCode{3, 42, 43})

	s.unionType = s.dt.(arrow.UnionType)

	s.alpha = scalar.MakeScalar("alpha")
	s.beta = scalar.MakeScalar("beta")
	s.two = scalar.MakeScalar(uint64(2))
	s.three = scalar.MakeScalar(uint64(3))

	s.unionAlpha = s.scalarFromValue(0, s.alpha)
	s.unionBeta = s.scalarFromValue(0, s.beta)
	s.unionTwo = s.scalarFromValue(1, s.two)
	s.unionOtherTwo = s.scalarFromValue(2, s.two)
	s.unionThree = s.scalarFromValue(1, s.three)
	s.unionStringNull = s.specificNull(0)
	s.unionNumberNull = s.specificNull(1)
}

func (s *UnionScalarSuite) TestValidate() {
	s.NoError(s.unionAlpha.ValidateFull())
	s.NoError(s.unionAlpha.Validate())
	s.NoError(s.unionBeta.ValidateFull())
	s.NoError(s.unionBeta.Validate())
	s.NoError(s.unionTwo.ValidateFull())
	s.NoError(s.unionTwo.Validate())
	s.NoError(s.unionOtherTwo.ValidateFull())
	s.NoError(s.unionOtherTwo.Validate())
	s.NoError(s.unionThree.ValidateFull())
	s.NoError(s.unionThree.Validate())
	s.NoError(s.unionStringNull.ValidateFull())
	s.NoError(s.unionStringNull.Validate())
	s.NoError(s.unionNumberNull.ValidateFull())
	s.NoError(s.unionNumberNull.Validate())
}

func (s *UnionScalarSuite) setTypeCode(sc scalar.Scalar, c arrow.UnionTypeCode) {
	switch sc := sc.(type) {
	case *scalar.SparseUnion:
		sc.TypeCode = c
	case *scalar.DenseUnion:
		sc.TypeCode = c
	}
}

func (s *UnionScalarSuite) setIsValid(sc scalar.Scalar, v bool) {
	switch sc := sc.(type) {
	case *scalar.SparseUnion:
		sc.Valid = v
	case *scalar.DenseUnion:
		sc.Valid = v
	}
}

func (s *UnionScalarSuite) TestValidateErrors() {
	// type code doesn't exist
	sc := s.scalarFromValue(0, s.alpha)

	// invalid type code
	s.setTypeCode(sc, 0)
	s.Error(sc.Validate())
	s.Error(sc.ValidateFull())

	s.setIsValid(sc, false)
	s.Error(sc.Validate())
	s.Error(sc.ValidateFull())

	s.setTypeCode(sc, -42)
	s.setIsValid(sc, true)
	s.Error(sc.Validate())
	s.Error(sc.ValidateFull())

	s.setIsValid(sc, false)
	s.Error(sc.Validate())
	s.Error(sc.ValidateFull())

	// type code doesn't correspond to child type
	if sc, ok := sc.(*scalar.DenseUnion); ok {
		sc.TypeCode = 42
		sc.Valid = true
		s.Error(sc.Validate())
		s.Error(sc.ValidateFull())

		sc = s.scalarFromValue(2, s.two).(*scalar.DenseUnion)
		sc.TypeCode = 3
		s.Error(sc.Validate())
		s.Error(sc.ValidateFull())
	}

	// underlying value is missing, whether or not the scalar is declared valid
	for _, valid := range []bool{false, true} {
		switch missing := s.scalarFromValue(1, s.two).(type) {
		case *scalar.DenseUnion:
			missing.Valid = valid
			missing.Value = nil
			s.Error(missing.Validate())
			s.Error(missing.ValidateFull())
		case *scalar.SparseUnion:
			missing.Valid = valid
			missing.Value[1] = nil
			s.Error(missing.Validate())
			s.Error(missing.ValidateFull())
		}
	}

	// underlying value has invalid utf8
	sc = s.scalarFromValue(0, scalar.NewStringScalar("\xff"))
	s.NoError(sc.Validate())
	s.Error(sc.ValidateFull())
}

func (s *UnionScalarSuite) TestEquals() {
	// differing values
	s.False(scalar.Equals(s.unionAlpha, s.unionBeta))
	s.False(scalar.Equals(s.unionTwo, s.unionThree))
	// differing validities
	s.False(scalar.Equals(s.unionAlpha, s.unionStringNull))
	// differing types
	s.False(scalar.Equals(s.unionAlpha, s.unionTwo))
	s.False(scalar.Equals(s.unionAlpha, s.unionOtherTwo))
	// type codes don't count when comparing union scalars: the underlying
	// values are identical even though their provenance is different
	s.True(scalar.Equals(s.unionTwo, s.unionOtherTwo))
	s.True(scalar.Equals(s.unionStringNull, s.unionNumberNull))
}

func (s *UnionScalarSuite) TestMakeNullScalar() {
	sc := scalar.MakeNullScalar(s.dt)
	s.True(arrow.TypeEqual(s.dt, sc.DataType()))
	s.False(sc.IsValid())

	// the first child field is chosen arbitrarily for the purposes of
	// making a null scalar
	switch s.mode {
	case arrow.DenseMode:
		asDense := sc.(*scalar.DenseUnion)
		s.EqualValues(3, asDense.TypeCode)
		s.False(asDense.Value.IsValid())
	case arrow.SparseMode:
		asSparse := sc.(*scalar.SparseUnion)
		s.EqualValues(3, asSparse.TypeCode)
		s.False(asSparse.Value[asSparse.ChildID].IsValid())
	}
}

type SparseUnionSuite struct {
	UnionScalarSuite
}

func (s *SparseUnionSuite) SetupSuite() {
	s.mode = arrow.SparseMode
}

func (s *SparseUnionSuite) TestGetScalar() {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(s.T(), 0)

	children := make([]arrow.Array, 3)
	children[0], _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["alpha", "", "beta", null, "gamma"]`))
	defer children[0].Release()
	children[1], _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Uint64, strings.NewReader(`[1, 2, 11, 22, null]`))
	defer children[1].Release()
	children[2], _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Uint64, strings.NewReader(`[100, 101, 102, 103, 104]`))
	defer children[2].Release()

	typeIDs, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[3, 42, 3, 3, 42]`))
	defer typeIDs.Release()

	arr := array.NewSparseUnion(s.dt.(*arrow.SparseUnionType), 5, children, typeIDs.Data().Buffers()[1], 0)
	defer arr.Release()

	checkGetValidUnionScalar(s.T(), arr, 0, s.unionAlpha, s.alpha)
	checkGetValidUnionScalar(s.T(), arr, 1, s.unionTwo, s.two)
	checkGetValidUnionScalar(s.T(), arr, 2, s.unionBeta, s.beta)
	checkGetNullUnionScalar(s.T(), arr, 3)
	checkGetNullUnionScalar(s.T(), arr, 4)
}

type DenseUnionSuite struct {
	UnionScalarSuite
}

func (s *DenseUnionSuite) SetupSuite() {
	s.mode = arrow.DenseMode
}

func (s *DenseUnionSuite) TestGetScalar() {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(s.T(), 0)

	children := make([]arrow.Array, 3)
	children[0], _, _ = array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["alpha", "beta", null]`))
	defer children[0].Release()
	children[1], _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Uint64, strings.NewReader(`[2, 3]`))
	defer children[1].Release()
	children[2], _, _ = array.FromJSON(mem, arrow.PrimitiveTypes.Uint64, strings.NewReader(`[]`))
	defer children[2].Release()

	typeIDs, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[3, 42, 3, 3, 42]`))
	defer typeIDs.Release()
	offsets, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, 0, 1, 2, 1]`))
	defer offsets.Release()

	arr := array.NewDenseUnion(s.dt.(*arrow.DenseUnionType), 5, children, typeIDs.Data().Buffers()[1], offsets.Data().Buffers()[1], 0)
	defer arr.Release()

	checkGetValidUnionScalar(s.T(), arr, 0, s.unionAlpha, s.alpha)
	checkGetValidUnionScalar(s.T(), arr, 1, s.unionTwo, s.two)
	checkGetValidUnionScalar(s.T(), arr, 2, s.unionBeta, s.beta)
	checkGetNullUnionScalar(s.T(), arr, 3)
	checkGetValidUnionScalar(s.T(), arr, 4, s.unionThree, s.three)
}

func TestUnionScalars(t *testing.T) {
	suite.Run(t, new(SparseUnionSuite))
	suite.Run(t, new(DenseUnionSuite))
}

func TestRunEndEncodedGetScalar(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	runEnds, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[100, 200, 300, 400, 500]`))
	defer runEnds.Release()

	values, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["Hello", "beautiful", "world", "of", "RLE"]`))
	defer values.Release()

	reeArray := array.NewRunEndEncodedArray(runEnds, values, 500, 0)
	defer reeArray.Release()

	slice := array.NewSlice(reeArray, 199, 404).(*array.RunEndEncoded)
	defer slice.Release()

	nullRunEnds, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2]`))
	defer nullRunEnds.Release()

	nullValues, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int64, strings.NewReader(`[null, 7]`))
	defer nullValues.Release()

	nullRun := array.NewRunEndEncodedArray(nullRunEnds, nullValues, 2, 0)
	defer nullRun.Release()

	tests := []struct {
		name  string
		arr   arrow.Array
		idx   int
		exval string
	}{
		{"simple", reeArray, 225, "world"},
		{"offset", slice, 125, "of"},
		{"null primitive", nullRun, 0, "null"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sc, err := scalar.GetScalar(tt.arr, tt.idx)
			require.NoError(t, err)
			reeScalar := sc.(*scalar.RunEndEncoded)
			defer reeScalar.Release()

			assert.NoError(t, reeScalar.Validate())
			expectedType := tt.arr.DataType().(*arrow.RunEndEncodedType).Encoded()
			assert.Truef(t, arrow.TypeEqual(expectedType, reeScalar.Value.DataType()),
				"expected: %s\ngot: %s", expectedType, reeScalar.Value.DataType())
			assert.Equal(t, tt.exval, reeScalar.Value.String())
		})
	}
}

func TestRunEndEncodedNullScalar(t *testing.T) {
	dt := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String)
	sc := scalar.MakeNullScalar(dt)

	assert.False(t, sc.IsValid())
	assert.Truef(t, arrow.TypeEqual(dt, sc.DataType()), "expected: %s\ngot: %s", dt, sc.DataType())
	assert.IsType(t, (*scalar.RunEndEncoded)(nil), sc)
	assert.NoError(t, sc.Validate())
	assert.NoError(t, sc.ValidateFull())
}

func TestRunEndEncodedScalarValidateRejectsMismatches(t *testing.T) {
	dt := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64)

	nullWithValue := scalar.NewRunEndEncodedScalar(scalar.NewInt64Scalar(7), dt)
	nullWithValue.Valid = false
	assert.ErrorContains(t, nullWithValue.Validate(), "has non-null storage value")

	validWithNull := scalar.NewRunEndEncodedScalar(scalar.MakeNullScalar(arrow.PrimitiveTypes.Int64), dt)
	validWithNull.Valid = true
	assert.ErrorContains(t, validWithNull.Validate(), "has null storage value")

	nullWrongType := scalar.NewRunEndEncodedScalar(scalar.MakeNullScalar(arrow.PrimitiveTypes.Int32), dt)
	assert.ErrorContains(t, nullWrongType.Validate(), "does not match type")

	noType := &scalar.RunEndEncoded{Value: scalar.MakeNullScalar(arrow.BinaryTypes.String)}
	assert.ErrorContains(t, noType.Validate(), "lacks a type")

	nilType := scalar.NewRunEndEncodedScalar(scalar.MakeNullScalar(arrow.BinaryTypes.String), nil)
	assert.ErrorContains(t, nilType.Validate(), "should not have type")
}

func TestRunEndEncodedScalarValidateRejectsMissingNonNullValue(t *testing.T) {
	sc := scalar.MakeNullScalar(arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int16, arrow.BinaryTypes.String)).(*scalar.RunEndEncoded)
	sc.Valid = true

	assert.ErrorContains(t, sc.Validate(), "has no value")
	assert.ErrorContains(t, sc.ValidateFull(), "has no value")
}

func TestRunEndEncodedCastOwnsValue(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	for _, target := range []string{"list", "same encoding", "different run ends"} {
		t.Run(target, func(t *testing.T) {
			arr, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader("[1, 2]"))
			require.NoError(t, err)
			list := scalar.NewListScalar(arr)
			arr.Release()
			from := scalar.NewRunEndEncodedScalar(list, arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int16, list.DataType()))
			to := list.DataType()
			switch target {
			case "same encoding":
				to = from.DataType()
			case "different run ends":
				to = arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, to)
			}
			got, err := from.CastTo(to)
			require.NoError(t, err)
			from.Release()
			require.Positive(t, mem.CurrentAlloc(), "cast result should still own the list buffers")
			releaseScalar(got)
		})
	}
}

func TestExtensionIdentityCastOwnsStorage(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	typ := extensions.NewUUIDType()
	buf := memory.NewResizableBuffer(mem)
	buf.Resize(16)
	storage := scalar.NewFixedSizeBinaryScalar(buf, typ.StorageType())
	buf.Release()
	input := scalar.NewExtensionScalar(storage, typ)
	result, err := input.CastTo(typ)
	require.NoError(t, err)
	input.Release()
	require.Positive(t, mem.CurrentAlloc(), "cast result should still own the UUID storage")
	releaseScalar(result)
}

func TestListLikeScalarSameTypeCastTo(t *testing.T) {
	t.Run("large_list", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		vals, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2]`))
		require.NoError(t, err)
		src := scalar.NewLargeListScalar(vals)
		vals.Release()

		got, err := src.CastTo(src.DataType())
		require.NoError(t, err)
		assert.Same(t, src, got)
		_, ok := got.(*scalar.LargeList)
		assert.True(t, ok, "expected *scalar.LargeList, got %T", got)

		src.Release()
		require.Positive(t, mem.CurrentAlloc(), "cast result should still own the underlying array")

		arr, err := scalar.MakeArrayFromScalar(got, 2, mem)
		require.NoError(t, err)
		assert.Equal(t, 2, arr.Len())
		arr.Release()
		releaseScalar(got)

		nullSrc := scalar.MakeNullScalar(arrow.LargeListOf(arrow.PrimitiveTypes.Int32))
		nullGot, err := nullSrc.CastTo(nullSrc.DataType())
		require.NoError(t, err)
		assert.False(t, nullGot.IsValid())
		_, ok = nullGot.(*scalar.LargeList)
		assert.True(t, ok, "expected null *scalar.LargeList, got %T", nullGot)
	})

	t.Run("fixed_size_list", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		vals, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2]`))
		require.NoError(t, err)
		src := scalar.NewFixedSizeListScalar(vals)
		vals.Release()

		got, err := src.CastTo(src.DataType())
		require.NoError(t, err)
		assert.Same(t, src, got)
		_, ok := got.(*scalar.FixedSizeList)
		assert.True(t, ok, "expected *scalar.FixedSizeList, got %T", got)

		src.Release()
		require.Positive(t, mem.CurrentAlloc(), "cast result should still own the underlying array")

		arr, err := scalar.MakeArrayFromScalar(got, 2, mem)
		require.NoError(t, err)
		assert.Equal(t, 2, arr.Len())
		arr.Release()
		releaseScalar(got)

		nullSrc := scalar.MakeNullScalar(arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Int32))
		nullGot, err := nullSrc.CastTo(nullSrc.DataType())
		require.NoError(t, err)
		assert.False(t, nullGot.IsValid())
		_, ok = nullGot.(*scalar.FixedSizeList)
		assert.True(t, ok, "expected null *scalar.FixedSizeList, got %T", nullGot)
	})

	t.Run("map", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		entryType := arrow.StructOf(
			arrow.Field{Name: "key", Type: arrow.BinaryTypes.String, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		)
		entries, _, err := array.FromJSON(mem, entryType, strings.NewReader(`[{"key": "a", "value": 1}, {"key": "b", "value": 2}]`))
		require.NoError(t, err)
		src := scalar.NewMapScalar(entries)
		entries.Release()

		got, err := src.CastTo(src.DataType())
		require.NoError(t, err)
		assert.Same(t, src, got)
		_, ok := got.(*scalar.Map)
		assert.True(t, ok, "expected *scalar.Map, got %T", got)

		src.Release()
		require.Positive(t, mem.CurrentAlloc(), "cast result should still own the underlying array")

		arr, err := scalar.MakeArrayFromScalar(got, 2, mem)
		require.NoError(t, err)
		assert.Equal(t, 2, arr.Len())
		arr.Release()
		releaseScalar(got)

		nullSrc := scalar.MakeNullScalar(arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32))
		nullGot, err := nullSrc.CastTo(nullSrc.DataType())
		require.NoError(t, err)
		assert.False(t, nullGot.IsValid())
		_, ok = nullGot.(*scalar.Map)
		assert.True(t, ok, "expected null *scalar.Map, got %T", nullGot)
	})
}
