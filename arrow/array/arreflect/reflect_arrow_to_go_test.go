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

package arreflect

import (
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setValueAt[T any](t *testing.T, arr arrow.Array, i int) T {
	t.Helper()
	var got T
	setValueInto(t, &got, arr, i)
	return got
}

func TestSetValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("bool", func(t *testing.T) {
		b := array.NewBooleanBuilder(mem)
		defer b.Release()
		b.Append(true)
		b.AppendNull()
		arr := b.NewBooleanArray()
		defer arr.Release()

		got := setValueAt[bool](t, arr, 0)
		assert.True(t, got, "expected true, got false")

		got = true
		setValueInto(t, &got, arr, 1)
		assert.False(t, got, "expected false (null → zero), got true")
	})

	t.Run("string", func(t *testing.T) {
		b := array.NewStringBuilder(mem)
		defer b.Release()
		b.Append("hello")
		arr := b.NewStringArray()
		defer arr.Release()

		got := setValueAt[string](t, arr, 0)
		assert.Equal(t, "hello", got)
	})

	t.Run("binary", func(t *testing.T) {
		b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer b.Release()
		b.Append([]byte("data"))
		arr := b.NewBinaryArray()
		defer arr.Release()

		got := setValueAt[[]byte](t, arr, 0)
		assert.Equal(t, "data", string(got))
	})

	t.Run("unsupported type error", func(t *testing.T) {
		b := array.NewBooleanBuilder(mem)
		defer b.Release()
		b.Append(true)
		arr := b.NewBooleanArray()
		defer arr.Release()

		var got int32
		err := setValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.Error(t, err, "expected error for bool→int32 mismatch")
	})

	t.Run("pointer allocation", func(t *testing.T) {
		b := array.NewStringBuilder(mem)
		defer b.Release()
		b.Append("ptr")
		b.AppendNull()
		arr := b.NewStringArray()
		defer arr.Release()

		got := setValueAt[*string](t, arr, 0)
		if assert.NotNil(t, got) {
			assert.Equal(t, "ptr", *got)
		}

		got = new(string)
		setValueInto(t, &got, arr, 1)
		assert.Nil(t, got, "expected nil for null, got %v", got)
	})
}

func TestSetPrimitiveValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("int32", func(t *testing.T) {
		b := array.NewInt32Builder(mem)
		defer b.Release()
		b.Append(42)
		b.AppendNull()
		arr := b.NewInt32Array()
		defer arr.Release()

		got := setValueAt[int32](t, arr, 0)
		assert.Equal(t, int32(42), got)

		got = 99
		setValueInto(t, &got, arr, 1)
		assert.Equal(t, int32(0), got, "expected 0 for null, got %d", got)
	})

	t.Run("int64", func(t *testing.T) {
		b := array.NewInt64Builder(mem)
		defer b.Release()
		b.Append(int64(1 << 40))
		arr := b.NewInt64Array()
		defer arr.Release()

		var got int64
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, int64(1<<40), got)
	})

	t.Run("uint8", func(t *testing.T) {
		b := array.NewUint8Builder(mem)
		defer b.Release()
		b.Append(255)
		arr := b.NewUint8Array()
		defer arr.Release()

		var got uint8
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, uint8(255), got)
	})

	t.Run("float64", func(t *testing.T) {
		b := array.NewFloat64Builder(mem)
		defer b.Release()
		b.Append(3.14)
		arr := b.NewFloat64Array()
		defer arr.Release()

		var got float64
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, 3.14, got)
	})

	t.Run("type mismatch returns error", func(t *testing.T) {
		b := array.NewInt32Builder(mem)
		defer b.Release()
		b.Append(10)
		arr := b.NewInt32Array()
		defer arr.Release()

		var got float64
		err := setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.Error(t, err, "expected error for int32→float64 mismatch")
	})

	t.Run("int8", func(t *testing.T) {
		b := array.NewInt8Builder(mem)
		defer b.Release()
		b.Append(-42)
		arr := b.NewArray().(*array.Int8)
		defer arr.Release()

		var got int8
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, int8(-42), got)

		var bad float32
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("int16", func(t *testing.T) {
		b := array.NewInt16Builder(mem)
		defer b.Release()
		b.Append(-1234)
		arr := b.NewArray().(*array.Int16)
		defer arr.Release()

		var got int16
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, int16(-1234), got)

		var bad float32
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("int64 mismatch", func(t *testing.T) {
		b := array.NewInt64Builder(mem)
		defer b.Release()
		b.Append(1)
		arr := b.NewArray().(*array.Int64)
		defer arr.Release()

		var bad string
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("int64 overflow into int8 returns error", func(t *testing.T) {
		b := array.NewInt64Builder(mem)
		defer b.Release()
		b.Append(int64(300))
		arr := b.NewArray().(*array.Int64)
		defer arr.Release()

		got := int8(7)
		err := setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrTypeMismatch)
		assert.Equal(t, int8(7), got)
	})

	t.Run("uint16", func(t *testing.T) {
		b := array.NewUint16Builder(mem)
		defer b.Release()
		b.Append(65535)
		arr := b.NewArray().(*array.Uint16)
		defer arr.Release()

		var got uint16
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, uint16(65535), got)

		var bad int32
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("uint64 overflow into uint8 returns error", func(t *testing.T) {
		b := array.NewUint64Builder(mem)
		defer b.Release()
		b.Append(300)
		arr := b.NewArray().(*array.Uint64)
		defer arr.Release()

		got := uint8(7)
		err := setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrTypeMismatch)
		assert.Equal(t, uint8(7), got)
	})

	t.Run("uint32", func(t *testing.T) {
		b := array.NewUint32Builder(mem)
		defer b.Release()
		b.Append(4_000_000_000)
		arr := b.NewArray().(*array.Uint32)
		defer arr.Release()

		var got uint32
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, uint32(4_000_000_000), got)

		var bad int32
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("uint64", func(t *testing.T) {
		b := array.NewUint64Builder(mem)
		defer b.Release()
		b.Append(1 << 63)
		arr := b.NewArray().(*array.Uint64)
		defer arr.Release()

		var got uint64
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, uint64(1<<63), got)

		var bad float64
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("uint8 mismatch", func(t *testing.T) {
		b := array.NewUint8Builder(mem)
		defer b.Release()
		b.Append(1)
		arr := b.NewArray().(*array.Uint8)
		defer arr.Release()

		var bad int8
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("float32", func(t *testing.T) {
		b := array.NewFloat32Builder(mem)
		defer b.Release()
		b.Append(2.5)
		arr := b.NewArray().(*array.Float32)
		defer arr.Release()

		var got float32
		require.NoError(t, setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0))
		assert.Equal(t, float32(2.5), got)

		var bad int32
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("float64 overflow into float32 returns error", func(t *testing.T) {
		b := array.NewFloat64Builder(mem)
		defer b.Release()
		b.Append(math.MaxFloat64)
		arr := b.NewArray().(*array.Float64)
		defer arr.Release()

		got := float32(1)
		err := setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrTypeMismatch)
		assert.Equal(t, float32(1), got)
	})

	t.Run("float64 mismatch", func(t *testing.T) {
		b := array.NewFloat64Builder(mem)
		defer b.Release()
		b.Append(1.0)
		arr := b.NewArray().(*array.Float64)
		defer arr.Release()

		var bad int32
		assert.ErrorIs(t, setPrimitiveValue(reflect.ValueOf(&bad).Elem(), arr, 0), ErrTypeMismatch)
	})

	t.Run("unsupported primitive type returns error", func(t *testing.T) {
		b := array.NewBooleanBuilder(mem)
		defer b.Release()
		b.Append(true)
		arr := b.NewArray().(*array.Boolean)
		defer arr.Release()

		var got bool
		err := setPrimitiveValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrUnsupportedType)
	})
}

func TestSetTemporalValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("timestamp", func(t *testing.T) {
		dt := &arrow.TimestampType{Unit: arrow.Second}
		b := array.NewTimestampBuilder(mem, dt)
		defer b.Release()
		now := time.Unix(1700000000, 0).UTC()
		b.Append(arrow.Timestamp(now.Unix()))
		arr := b.NewArray().(*array.Timestamp)
		defer arr.Release()

		got := setValueAt[time.Time](t, arr, 0)
		assert.True(t, got.Equal(now), "expected %v, got %v", now, got)
	})

	t.Run("date32", func(t *testing.T) {
		b := array.NewDate32Builder(mem)
		defer b.Release()
		b.Append(arrow.Date32(19000))
		arr := b.NewArray().(*array.Date32)
		defer arr.Release()

		got := setValueAt[time.Time](t, arr, 0)
		expected := arrow.Date32(19000).ToTime()
		assert.True(t, got.Equal(expected), "expected %v, got %v", expected, got)
	})

	t.Run("duration", func(t *testing.T) {
		dt := &arrow.DurationType{Unit: arrow.Second}
		b := array.NewDurationBuilder(mem, dt)
		defer b.Release()
		b.Append(arrow.Duration(5))
		arr := b.NewArray().(*array.Duration)
		defer arr.Release()

		got := setValueAt[time.Duration](t, arr, 0)
		expected := 5 * time.Second
		assert.Equal(t, expected, got)
	})

	t.Run("duration out of range for time.Duration", func(t *testing.T) {
		maxSeconds := int64(math.MaxInt64 / time.Second)
		minSeconds := int64(math.MinInt64 / time.Second)
		b := array.NewDurationBuilder(mem, &arrow.DurationType{Unit: arrow.Second})
		defer b.Release()
		b.AppendValues([]arrow.Duration{
			arrow.Duration(maxSeconds), arrow.Duration(minSeconds),
			arrow.Duration(maxSeconds + 1), arrow.Duration(minSeconds - 1),
		}, nil)
		arr := b.NewArray()
		defer arr.Release()

		got, err := At[time.Duration](arr, 0)
		require.NoError(t, err)
		assert.Equal(t, time.Duration(maxSeconds)*time.Second, got)
		got, err = At[time.Duration](arr, 1)
		require.NoError(t, err)
		assert.Equal(t, time.Duration(minSeconds)*time.Second, got)

		for i := 2; i < arr.Len(); i++ {
			_, err := At[time.Duration](arr, i)
			assert.ErrorIs(t, err, arrow.ErrInvalid, "index %d", i)
		}
	})

	t.Run("null temporal", func(t *testing.T) {
		dt := &arrow.TimestampType{Unit: arrow.Second}
		b := array.NewTimestampBuilder(mem, dt)
		defer b.Release()
		b.AppendNull()
		arr := b.NewArray().(*array.Timestamp)
		defer arr.Release()

		got := setValueAt[*time.Time](t, arr, 0)
		assert.Nil(t, got, "expected nil for null timestamp pointer")
	})

	t.Run("time32", func(t *testing.T) {
		dt := &arrow.Time32Type{Unit: arrow.Millisecond}
		b := array.NewTime32Builder(mem, dt)
		defer b.Release()
		// 10h30m0s500ms = (10*3600 + 30*60)*1000 + 500 = 37800500 ms
		b.Append(arrow.Time32(37800500))
		arr := b.NewArray()
		defer arr.Release()

		var got time.Time
		v := reflect.ValueOf(&got).Elem()
		require.NoError(t, setValue(v, arr, 0))
		assert.True(t, got.Hour() == 10 && got.Minute() == 30 && got.Second() == 0 && got.Nanosecond()/1_000_000 == 500,
			"time32: got %v, want 10:30:00.500", got)
	})

	t.Run("time64", func(t *testing.T) {
		dt := &arrow.Time64Type{Unit: arrow.Nanosecond}
		b := array.NewTime64Builder(mem, dt)
		defer b.Release()
		// 10h30m0s123456789ns
		nanos := int64(10*3600+30*60)*1_000_000_000 + 123456789
		b.Append(arrow.Time64(nanos))
		arr := b.NewArray()
		defer arr.Release()

		var got time.Time
		v := reflect.ValueOf(&got).Elem()
		require.NoError(t, setValue(v, arr, 0))
		assert.True(t, got.Hour() == 10 && got.Minute() == 30 && got.Second() == 0 && got.Nanosecond() == 123456789,
			"time64: got %v, want 10:30:00.123456789", got)
	})

	t.Run("date64", func(t *testing.T) {
		b := array.NewDate64Builder(mem)
		defer b.Release()
		ms := int64(1705276800000)
		b.Append(arrow.Date64(ms))
		arr := b.NewArray().(*array.Date64)
		defer arr.Release()

		got := setValueAt[time.Time](t, arr, 0)
		expected := arrow.Date64(ms).ToTime()
		assert.True(t, got.Equal(expected), "date64: expected %v, got %v", expected, got)
	})

	t.Run("type mismatch into non-time returns error", func(t *testing.T) {
		b := array.NewTimestampBuilder(mem, &arrow.TimestampType{Unit: arrow.Second})
		defer b.Release()
		b.Append(arrow.Timestamp(0))
		arr := b.NewArray().(*array.Timestamp)
		defer arr.Release()

		var bad int64
		err := setTemporalValue(reflect.ValueOf(&bad).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrTypeMismatch)
	})

	t.Run("duration into non-duration returns error", func(t *testing.T) {
		dt := &arrow.DurationType{Unit: arrow.Second}
		b := array.NewDurationBuilder(mem, dt)
		defer b.Release()
		b.Append(arrow.Duration(1))
		arr := b.NewArray().(*array.Duration)
		defer arr.Release()

		var bad int64
		err := setTemporalValue(reflect.ValueOf(&bad).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrTypeMismatch)
	})

	t.Run("unsupported temporal type returns error", func(t *testing.T) {
		b := array.NewInt32Builder(mem)
		defer b.Release()
		b.Append(1)
		arr := b.NewArray().(*array.Int32)
		defer arr.Release()

		var got time.Time
		err := setTemporalValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrUnsupportedType)
	})
}

func TestSetDecimalValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("decimal128", func(t *testing.T) {
		dt := &arrow.Decimal128Type{Precision: 10, Scale: 2}
		b := array.NewDecimal128Builder(mem, dt)
		defer b.Release()
		num := decimal128.New(0, 12345)
		b.Append(num)
		b.AppendNull()
		arr := b.NewDecimal128Array()
		defer arr.Release()

		got := setValueAt[decimal128.Num](t, arr, 0)
		assert.Equal(t, num, got)

		gotPtr := setValueAt[*decimal128.Num](t, arr, 1)
		assert.Nil(t, gotPtr, "expected nil for null decimal128")
	})

	t.Run("decimal256", func(t *testing.T) {
		dt := &arrow.Decimal256Type{Precision: 20, Scale: 4}
		b := array.NewDecimal256Builder(mem, dt)
		defer b.Release()
		num := decimal256.New(0, 0, 0, 9876)
		b.Append(num)
		arr := b.NewDecimal256Array()
		defer arr.Release()

		got := setValueAt[decimal256.Num](t, arr, 0)
		assert.Equal(t, num, got)
	})

	t.Run("decimal32", func(t *testing.T) {
		dt := &arrow.Decimal32Type{Precision: 9, Scale: 2}
		b := array.NewDecimal32Builder(mem, dt)
		defer b.Release()
		num := decimal.Decimal32(12345)
		b.Append(num)
		b.AppendNull()
		arr := b.NewArray().(*array.Decimal32)
		defer arr.Release()

		got := setValueAt[decimal.Decimal32](t, arr, 0)
		assert.Equal(t, num, got)

		gotPtr := setValueAt[*decimal.Decimal32](t, arr, 1)
		assert.Nil(t, gotPtr, "expected nil for null decimal32")
	})

	t.Run("decimal64", func(t *testing.T) {
		dt := &arrow.Decimal64Type{Precision: 18, Scale: 3}
		b := array.NewDecimal64Builder(mem, dt)
		defer b.Release()
		num := decimal.Decimal64(987654321)
		b.Append(num)
		arr := b.NewArray().(*array.Decimal64)
		defer arr.Release()

		got := setValueAt[decimal.Decimal64](t, arr, 0)
		assert.Equal(t, num, got)
	})

	t.Run("type mismatch into wrong decimal kind returns error", func(t *testing.T) {
		b128 := array.NewDecimal128Builder(mem, &arrow.Decimal128Type{Precision: 10, Scale: 2})
		defer b128.Release()
		b128.Append(decimal128.New(0, 1))
		arr128 := b128.NewDecimal128Array()
		defer arr128.Release()

		var got256 decimal256.Num
		assert.ErrorIs(t, setDecimalValue(reflect.ValueOf(&got256).Elem(), arr128, 0), ErrTypeMismatch)

		var got32 decimal.Decimal32
		assert.ErrorIs(t, setDecimalValue(reflect.ValueOf(&got32).Elem(), arr128, 0), ErrTypeMismatch)

		b256 := array.NewDecimal256Builder(mem, &arrow.Decimal256Type{Precision: 20, Scale: 4})
		defer b256.Release()
		b256.Append(decimal256.New(0, 0, 0, 1))
		arr256 := b256.NewDecimal256Array()
		defer arr256.Release()

		var got128 decimal128.Num
		assert.ErrorIs(t, setDecimalValue(reflect.ValueOf(&got128).Elem(), arr256, 0), ErrTypeMismatch)

		b32 := array.NewDecimal32Builder(mem, &arrow.Decimal32Type{Precision: 9, Scale: 2})
		defer b32.Release()
		b32.Append(decimal.Decimal32(1))
		arr32 := b32.NewArray().(*array.Decimal32)
		defer arr32.Release()

		var got64 decimal.Decimal64
		assert.ErrorIs(t, setDecimalValue(reflect.ValueOf(&got64).Elem(), arr32, 0), ErrTypeMismatch)

		b64 := array.NewDecimal64Builder(mem, &arrow.Decimal64Type{Precision: 18, Scale: 3})
		defer b64.Release()
		b64.Append(decimal.Decimal64(1))
		arr64 := b64.NewArray().(*array.Decimal64)
		defer arr64.Release()

		var badF float64
		assert.ErrorIs(t, setDecimalValue(reflect.ValueOf(&badF).Elem(), arr64, 0), ErrTypeMismatch)
	})

	t.Run("unsupported decimal type returns error", func(t *testing.T) {
		b := array.NewInt32Builder(mem)
		defer b.Release()
		b.Append(1)
		arr := b.NewArray().(*array.Int32)
		defer arr.Release()

		var got decimal128.Num
		err := setDecimalValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.ErrorIs(t, err, ErrUnsupportedType)
	})
}

func TestAssertArrayTypeMismatch(t *testing.T) {
	mem := checkedMem(t)
	b := array.NewInt32Builder(mem)
	defer b.Release()
	b.Append(1)
	arr := b.NewInt32Array()
	defer arr.Release()

	_, err := assertArray[array.Float64](arr)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrTypeMismatch)
}

func TestSetStructValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("basic struct", func(t *testing.T) {
		nameArr := makeStringArray(t, mem, "Alice", "Bob")
		ageArr := makeInt32Array(t, mem, 30, 25)
		sa := makeStructArray(t, []arrow.Array{nameArr, ageArr}, []string{"Name", "Age"})

		type Person struct {
			Name string
			Age  int32
		}

		var got Person
		setValueInto(t, &got, sa, 0)
		assert.Equal(t, "Alice", got.Name)
		assert.Equal(t, int32(30), got.Age)

		setValueInto(t, &got, sa, 1)
		assert.Equal(t, "Bob", got.Name)
		assert.Equal(t, int32(25), got.Age)
	})

	t.Run("arrow tag mapping", func(t *testing.T) {
		nameArr := makeStringArray(t, mem, "Charlie")
		sa := makeStructArray(t, []arrow.Array{nameArr}, []string{"full_name"})

		type TaggedPerson struct {
			FullName string `arrow:"full_name"`
		}

		var got TaggedPerson
		setValueInto(t, &got, sa, 0)
		assert.Equal(t, "Charlie", got.FullName)
	})

	t.Run("missing arrow field leaves go field zero", func(t *testing.T) {
		nameArr := makeStringArray(t, mem, "Dave")
		sa := makeStructArray(t, []arrow.Array{nameArr}, []string{"Name"})

		type PersonWithExtra struct {
			Name  string
			Email string
		}

		var got PersonWithExtra
		setValueInto(t, &got, sa, 0)
		assert.Equal(t, "Dave", got.Name)
		assert.Equal(t, "", got.Email)
	})

	t.Run("nil embedded pointer leaves promoted fields zero", func(t *testing.T) {
		// Regression: reflect.Value.FieldByIndex panics on nil embedded pointer;
		// the walker must stop and leave promoted fields at their zero value.
		nameArr := makeStringArray(t, mem, "Alice")
		cityArr := makeStringArray(t, mem, "NYC")
		sa := makeStructArray(t, []arrow.Array{nameArr, cityArr}, []string{"Name", "City"})

		type Inner struct {
			City string
		}
		type Outer struct {
			Name string
			*Inner
		}

		var got Outer
		setValueInto(t, &got, sa, 0)
		assert.Equal(t, "Alice", got.Name)
		assert.Nil(t, got.Inner, "nil embedded pointer should remain nil; promoted City left at zero value")
	})
}

func TestSetValueClonesStringAndBytes(t *testing.T) {
	// Regression: String.Value / Binary.Value return views into the array's
	// backing buffer. setValue must copy so Go values outlive the array.
	mem := checkedMem(t)

	t.Run("string", func(t *testing.T) {
		sb := array.NewStringBuilder(mem)
		sb.Append("hello world")
		arr := sb.NewStringArray()
		sb.Release()

		var got string
		setValueInto(t, &got, arr, 0)
		assert.Equal(t, "hello world", got)
		arr.Release()
		assert.Equal(t, "hello world", got, "string must survive Arrow array release")
	})

	t.Run("bytes", func(t *testing.T) {
		bb := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		bb.Append([]byte{0x01, 0x02, 0x03, 0x04})
		arr := bb.NewBinaryArray()
		bb.Release()

		var got []byte
		setValueInto(t, &got, arr, 0)
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, got)
		arr.Release()
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, got, "[]byte must survive Arrow array release")
	})
}

func TestSetListValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("list of int32", func(t *testing.T) {
		lb := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
		defer lb.Release()

		vb := lb.ValueBuilder().(*array.Int32Builder)
		lb.Append(true)
		vb.AppendValues([]int32{1, 2, 3}, nil)
		lb.Append(true)
		vb.AppendValues([]int32{4, 5}, nil)
		lb.AppendNull()

		arr := lb.NewListArray()
		defer arr.Release()

		got := setValueAt[[]int32](t, arr, 0)
		assert.Equal(t, []int32{1, 2, 3}, got)

		setValueInto(t, &got, arr, 1)
		assert.Equal(t, []int32{4, 5}, got)

		setValueInto(t, &got, arr, 2)
		assert.Nil(t, got, "expected nil slice for null list, got %v", got)
	})

	t.Run("nested list of lists", func(t *testing.T) {
		inner := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
		defer inner.Release()
		outer := array.NewListBuilder(mem, arrow.ListOf(arrow.PrimitiveTypes.Int32))
		defer outer.Release()

		innerVB := inner.ValueBuilder().(*array.Int32Builder)

		inner.Append(true)
		innerVB.AppendValues([]int32{1, 2}, nil)
		inner.Append(true)
		innerVB.AppendValues([]int32{3}, nil)
		innerArr := inner.NewListArray()
		defer innerArr.Release()

		outerVB := outer.ValueBuilder().(*array.ListBuilder)
		outerInnerVB := outerVB.ValueBuilder().(*array.Int32Builder)
		outer.Append(true)
		outerVB.Append(true)
		outerInnerVB.AppendValues([]int32{10, 20}, nil)
		outerVB.Append(true)
		outerInnerVB.AppendValues([]int32{30}, nil)

		outerArr := outer.NewListArray()
		defer outerArr.Release()

		var got [][]int32
		setValueInto(t, &got, outerArr, 0)
		require.Len(t, got, 2, "expected 2 inner slices, got %d", len(got))
		assert.Equal(t, []int32{10, 20}, got[0])
		assert.Equal(t, []int32{30}, got[1])
	})

	t.Run("large list view of int32", func(t *testing.T) {
		lvb := array.NewLargeListViewBuilder(mem, arrow.PrimitiveTypes.Int32)
		defer lvb.Release()
		vb := lvb.ValueBuilder().(*array.Int32Builder)

		lvb.AppendWithSize(true, 2)
		vb.AppendValues([]int32{1, 2}, nil)
		lvb.AppendWithSize(true, 1)
		vb.AppendValues([]int32{3}, nil)

		arr := lvb.NewLargeListViewArray()
		defer arr.Release()

		got := setValueAt[[]int32](t, arr, 0)
		assert.Equal(t, []int32{1, 2}, got, "row 0: expected [1,2], got %v", got)

		setValueInto(t, &got, arr, 1)
		assert.Equal(t, []int32{3}, got, "row 1: expected [3], got %v", got)
	})
}

func TestSetMapValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("map string to int32", func(t *testing.T) {
		mb := array.NewMapBuilder(mem, arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32, false)
		defer mb.Release()

		kb := mb.KeyBuilder().(*array.StringBuilder)
		ib := mb.ItemBuilder().(*array.Int32Builder)

		mb.Append(true)
		kb.Append("a")
		ib.Append(1)
		kb.Append("b")
		ib.Append(2)

		mb.Append(true)
		kb.Append("x")
		ib.Append(10)

		mb.AppendNull()

		arr := mb.NewMapArray()
		defer arr.Release()

		got := setValueAt[map[string]int32](t, arr, 0)
		assert.Equal(t, int32(1), got["a"])
		assert.Equal(t, int32(2), got["b"])

		setValueInto(t, &got, arr, 1)
		assert.Equal(t, int32(10), got["x"])

		setValueInto(t, &got, arr, 2)
		assert.Nil(t, got, "expected nil map for null, got %v", got)
	})
}

func TestSetFixedSizeListValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("go array", func(t *testing.T) {
		b := array.NewFixedSizeListBuilder(mem, 3, arrow.PrimitiveTypes.Int32)
		defer b.Release()
		vb := b.ValueBuilder().(*array.Int32Builder)

		b.Append(true)
		vb.AppendValues([]int32{10, 20, 30}, nil)
		b.Append(true)
		vb.AppendValues([]int32{40, 50, 60}, nil)
		b.AppendNull()

		arr := b.NewArray().(*array.FixedSizeList)
		defer arr.Release()

		got := setValueAt[[3]int32](t, arr, 0)
		assert.Equal(t, [3]int32{10, 20, 30}, got)

		setValueInto(t, &got, arr, 1)
		assert.Equal(t, [3]int32{40, 50, 60}, got)

		got = [3]int32{1, 2, 3}
		setValueInto(t, &got, arr, 2)
		assert.Equal(t, [3]int32{}, got, "expected zero array for null, got %v", got)
	})

	t.Run("go slice", func(t *testing.T) {
		b := array.NewFixedSizeListBuilder(mem, 2, arrow.PrimitiveTypes.Int32)
		defer b.Release()
		vb := b.ValueBuilder().(*array.Int32Builder)

		b.Append(true)
		vb.AppendValues([]int32{7, 8}, nil)

		arr := b.NewArray().(*array.FixedSizeList)
		defer arr.Release()

		got := setValueAt[[]int32](t, arr, 0)
		assert.Equal(t, []int32{7, 8}, got)
	})

	t.Run("size mismatch returns error", func(t *testing.T) {
		b := array.NewFixedSizeListBuilder(mem, 3, arrow.PrimitiveTypes.Int32)
		defer b.Release()
		vb := b.ValueBuilder().(*array.Int32Builder)
		b.Append(true)
		vb.AppendValues([]int32{1, 2, 3}, nil)

		arr := b.NewArray().(*array.FixedSizeList)
		defer arr.Release()

		var got [2]int32
		err := setValue(reflect.ValueOf(&got).Elem(), arr, 0)
		assert.Error(t, err, "expected error for size mismatch")
	})

	t.Run("child element type mismatch errors", func(t *testing.T) {
		b := array.NewFixedSizeListBuilder(mem, 3, arrow.PrimitiveTypes.Int32)
		defer b.Release()
		vb := b.ValueBuilder().(*array.Int32Builder)
		b.Append(true)
		vb.AppendValues([]int32{1, 2, 3}, nil)

		arr := b.NewArray().(*array.FixedSizeList)
		defer arr.Release()

		var got [3]string
		err := setValue(reflect.ValueOf(&got).Elem(), arr, 0)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrTypeMismatch)
	})

	t.Run("child element type mismatch on slice errors", func(t *testing.T) {
		b := array.NewFixedSizeListBuilder(mem, 2, arrow.PrimitiveTypes.Int32)
		defer b.Release()
		vb := b.ValueBuilder().(*array.Int32Builder)
		b.Append(true)
		vb.AppendValues([]int32{10, 20}, nil)

		arr := b.NewArray().(*array.FixedSizeList)
		defer arr.Release()

		var got []string
		err := setValue(reflect.ValueOf(&got).Elem(), arr, 0)
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrTypeMismatch)
	})
}

func TestSetDictionaryValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("dictionary int8 to string", func(t *testing.T) {
		dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
		bldr := array.NewDictionaryBuilder(mem, dt)
		defer bldr.Release()
		db := bldr.(*array.BinaryDictionaryBuilder)

		db.AppendString("foo")
		db.AppendString("bar")
		db.AppendString("foo")
		db.AppendNull()

		arr := bldr.NewDictionaryArray()
		defer arr.Release()

		got := setValueAt[string](t, arr, 0)
		assert.Equal(t, "foo", got)

		setValueInto(t, &got, arr, 1)
		assert.Equal(t, "bar", got)

		setValueInto(t, &got, arr, 2)
		assert.Equal(t, "foo", got)

		gotPtr := setValueAt[*string](t, arr, 3)
		assert.Nil(t, gotPtr, "expected nil for null dictionary entry")
	})
}

func TestSetRunEndEncodedValue(t *testing.T) {
	mem := checkedMem(t)

	t.Run("ree int32 to string", func(t *testing.T) {
		b := array.NewRunEndEncodedBuilder(mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)
		defer b.Release()
		vb := b.ValueBuilder().(*array.StringBuilder)

		b.Append(3)
		vb.Append("aaa")
		b.Append(2)
		vb.Append("bbb")

		arr := b.NewRunEndEncodedArray()
		defer arr.Release()

		got := setValueAt[string](t, arr, 0)
		assert.Equal(t, "aaa", got, "expected aaa at logical 0, got %q", got)

		setValueInto(t, &got, arr, 2)
		assert.Equal(t, "aaa", got, "expected aaa at logical 2, got %q", got)

		setValueInto(t, &got, arr, 3)
		assert.Equal(t, "bbb", got, "expected bbb at logical 3, got %q", got)

		setValueInto(t, &got, arr, 4)
		assert.Equal(t, "bbb", got, "expected bbb at logical 4, got %q", got)
	})
}
