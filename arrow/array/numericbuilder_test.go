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
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The numeric builders accept slightly different text in AppendValueFromString,
// in quoted JSON values and in JSON numbers. This pins what each one takes.
func TestNumericBuilderParsing(t *testing.T) {
	const bad = "error"
	type row struct {
		in string
		// Wanted values for AppendValueFromString, a quoted JSON value and a
		// bare JSON number. Empty means that the input is not valid JSON there.
		text, quoted, number string
	}
	all := func(in, want string) row { return row{in, want, want, want} }
	jsonOnly := func(in, want string) row { return row{in, bad, want, want} }

	rows := map[arrow.DataType][]row{
		arrow.PrimitiveTypes.Float32: {
			all("1.5", "1.5"), all("-0.25", "-0.25"), all("1e3", "1000"), all("1e39", bad),
			{"NaN", "NaN", "NaN", ""}, {"-Inf", "-Inf", "-Inf", ""}, {"x", bad, bad, ""},
		},
		arrow.PrimitiveTypes.Float64: {
			all("1.5", "1.5"), all("1e39", "1e+39"), all("1e309", bad),
			{"NaN", "NaN", "NaN", ""}, {"+Inf", "+Inf", "+Inf", ""}, {"x", bad, bad, ""},
		},
		arrow.PrimitiveTypes.Date32: {
			all("19000", "19000"), all("2147483648", bad), all("1e3", bad),
			{"1970-01-02", "1", "1", ""}, {"1969-12-31", "-1", "-1", ""}, {"1970-13-01", bad, bad, ""},
		},
		arrow.PrimitiveTypes.Date64: {
			all("86400000", "86400000"), all("1e3", bad),
			{"1970-01-02", "86400000", "86400000", ""}, {"x", bad, bad, ""},
		},
		arrow.FixedWidthTypes.Time32s: {
			all("3661", "3661"), all("1e3", bad),
			{"01:01:01", "3661", "3661", ""}, {"25:00:00", bad, bad, ""},
		},
		arrow.FixedWidthTypes.Time32ms: {{"01:01:01.5", "3661500", "3661500", ""}},
		arrow.FixedWidthTypes.Time64us: {{"01:01:01.5", "3661500000", "3661500000", ""}},
		arrow.FixedWidthTypes.Time64ns: {
			all("9223372036854775807", "9223372036854775807"),
			{"00:00:01.000000001", "1000000001", "1000000001", ""},
		},
		arrow.FixedWidthTypes.Duration_s: {
			all("90", "90"), all("1e3", bad), {"1m30s", "90", "90", ""}, {"1999ms", "1", "1", ""},
			// Only JSON takes a count with the unit that overflows time.Duration.
			{"9223372036854775807s", bad, "9223372036854775807", ""}, {"x", bad, bad, ""},
		},
		arrow.FixedWidthTypes.Duration_ms: {{"1.5s", "1500", "1500", ""}, {"-2s", "-2000", "-2000", ""}},
		arrow.FixedWidthTypes.Duration_us: {{"2ms", "2000", "2000", ""}},
		arrow.FixedWidthTypes.Duration_ns: {{"1us", "1000", "1000", ""}},
	}

	const maxExact = 1 << 53 // whole floats from here on are rejected as inexact
	for _, tt := range []struct {
		dt       arrow.DataType
		min, max string
		below    string
		above    string
	}{
		{arrow.PrimitiveTypes.Int8, "-128", "127", "-129", "128"},
		{arrow.PrimitiveTypes.Int16, "-32768", "32767", "-32769", "32768"},
		{arrow.PrimitiveTypes.Int32, "-2147483648", "2147483647", "-2147483649", "2147483648"},
		{arrow.PrimitiveTypes.Int64, "-9223372036854775808", "9223372036854775807", "-9223372036854775809", "9223372036854775808"},
		{arrow.PrimitiveTypes.Uint8, "0", "255", "-1", "256"},
		{arrow.PrimitiveTypes.Uint16, "0", "65535", "-1", "65536"},
		{arrow.PrimitiveTypes.Uint32, "0", "4294967295", "-1", "4294967296"},
		{arrow.PrimitiveTypes.Uint64, "0", "18446744073709551615", "-1", "18446744073709551616"},
	} {
		rows[tt.dt] = []row{
			all(tt.min, tt.min), all(tt.max, tt.max), all(tt.below, bad), all(tt.above, bad),
			jsonOnly("1e2", "100"), jsonOnly("7.0", "7"), all("1.5", bad), all("1e30", bad),
			{"NaN", bad, bad, ""}, {"Inf", bad, bad, ""}, {"x", bad, bad, ""}, {"", bad, bad, ""},
		}
		if tt.dt.(arrow.FixedWidthDataType).BitWidth() == 64 {
			rows[tt.dt] = append(rows[tt.dt],
				jsonOnly(fmt.Sprintf("%d.0", uint64(maxExact-1)), fmt.Sprint(uint64(maxExact-1))),
				jsonOnly(fmt.Sprintf("%d.0", uint64(maxExact)), bad))
		}
	}

	for dt, rows := range rows {
		t.Run(dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			b := array.NewBuilder(mem, dt)
			defer b.Release()

			check := func(want, what string, err error) {
				t.Helper()
				arr := b.NewArray()
				defer arr.Release()
				if want == bad {
					assert.Error(t, err, what)
					return
				}
				if assert.NoError(t, err, what) && assert.Equal(t, 1, arr.Len(), what) {
					assert.Equal(t, want, rawValue(arr), what)
				}
			}
			for _, r := range rows {
				check(r.text, fmt.Sprintf("text %q", r.in), b.AppendValueFromString(r.in))
				check(r.quoted, fmt.Sprintf("quoted %q", r.in), b.UnmarshalJSON([]byte(`["`+r.in+`"]`)))
				if r.number != "" {
					check(r.number, fmt.Sprintf("number %s", r.in), b.UnmarshalJSON([]byte(`[`+r.in+`]`)))
				}
			}
			check(array.NullValueStr, "text null", b.AppendValueFromString(array.NullValueStr))
			check(array.NullValueStr, "json null", b.UnmarshalJSON([]byte(`[null]`)))
			check(bad, "json bool", b.UnmarshalJSON([]byte(`[true]`)))
			check(bad, "not an array", b.UnmarshalJSON([]byte(`1`)))
		})
	}
}

// rawValue formats the first value without turning dates, times and durations into text.
func rawValue(arr arrow.Array) string {
	if arr.IsNull(0) {
		return array.NullValueStr
	}
	switch arr := arr.(type) {
	case *array.Date32:
		return fmt.Sprint(int32(arr.Value(0)))
	case *array.Date64:
		return fmt.Sprint(int64(arr.Value(0)))
	case *array.Time32:
		return fmt.Sprint(int32(arr.Value(0)))
	case *array.Time64:
		return fmt.Sprint(int64(arr.Value(0)))
	case *array.Duration:
		return fmt.Sprint(int64(arr.Value(0)))
	}
	return strings.Trim(fmt.Sprint(arr.(interface{ ValueStr(int) string }).ValueStr(0)), `"`)
}

// Like the conversions of arrow.TimeUnit, the builder only looks at the two
// lowest bits of the unit, so 99 means nanoseconds.
func TestDurationBuilderInvalidUnit(t *testing.T) {
	b := array.NewDurationBuilder(memory.DefaultAllocator, &arrow.DurationType{Unit: arrow.TimeUnit(99)})
	defer b.Release()

	require.NoError(t, b.AppendValueFromString("2us"))
	require.NoError(t, b.UnmarshalJSON([]byte(`["2us", 5]`)))
	arr := b.NewDurationArray()
	defer arr.Release()
	assert.Equal(t, []arrow.Duration{2000, 2000, 5}, arr.Values())
}

// numericBuilderAPI is the typed part of a numeric builder the tests below use.
type numericBuilderAPI[T arrow.NumericType] interface {
	array.Builder
	Append(T)
	AppendValues([]T, []bool)
}

type numericBuilderCase[T arrow.NumericType] struct {
	name                string
	newBuilder          func(memory.Allocator) numericBuilderAPI[T]
	newRoundTripBuilder func(memory.Allocator) numericBuilderAPI[T] // defaults to newBuilder
	newTypedArray       func(numericBuilderAPI[T]) arrow.Array
	values              func(arrow.Array) []T
	isType              func(arrow.Array) bool
	arrayString         string
	sliceString         string
	jsonFloat           bool
	roundTrip           func(*testing.T, arrow.Array, arrow.Array) // defaults to array.Equal
}

func TestNumericBuilder(t *testing.T) {
	t.Run("Int64", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[int64]{
			name:          "Int64",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[int64] { return array.NewInt64Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[int64]) arrow.Array { return b.(*array.Int64Builder).NewInt64Array() },
			values:        func(a arrow.Array) []int64 { return a.(*array.Int64).Int64Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Int64); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Uint64", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[uint64]{
			name:          "Uint64",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[uint64] { return array.NewUint64Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[uint64]) arrow.Array { return b.(*array.Uint64Builder).NewUint64Array() },
			values:        func(a arrow.Array) []uint64 { return a.(*array.Uint64).Uint64Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Uint64); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Float64", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[float64]{
			name:          "Float64",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[float64] { return array.NewFloat64Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[float64]) arrow.Array { return b.(*array.Float64Builder).NewFloat64Array() },
			values:        func(a arrow.Array) []float64 { return a.(*array.Float64).Float64Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Float64); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
			jsonFloat:     true,
		})
	})
	t.Run("Int32", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[int32]{
			name:          "Int32",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[int32] { return array.NewInt32Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[int32]) arrow.Array { return b.(*array.Int32Builder).NewInt32Array() },
			values:        func(a arrow.Array) []int32 { return a.(*array.Int32).Int32Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Int32); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Uint32", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[uint32]{
			name:          "Uint32",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[uint32] { return array.NewUint32Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[uint32]) arrow.Array { return b.(*array.Uint32Builder).NewUint32Array() },
			values:        func(a arrow.Array) []uint32 { return a.(*array.Uint32).Uint32Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Uint32); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Float32", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[float32]{
			name:          "Float32",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[float32] { return array.NewFloat32Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[float32]) arrow.Array { return b.(*array.Float32Builder).NewFloat32Array() },
			values:        func(a arrow.Array) []float32 { return a.(*array.Float32).Float32Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Float32); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
			jsonFloat:     true,
		})
	})
	t.Run("Int16", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[int16]{
			name:          "Int16",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[int16] { return array.NewInt16Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[int16]) arrow.Array { return b.(*array.Int16Builder).NewInt16Array() },
			values:        func(a arrow.Array) []int16 { return a.(*array.Int16).Int16Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Int16); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Uint16", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[uint16]{
			name:          "Uint16",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[uint16] { return array.NewUint16Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[uint16]) arrow.Array { return b.(*array.Uint16Builder).NewUint16Array() },
			values:        func(a arrow.Array) []uint16 { return a.(*array.Uint16).Uint16Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Uint16); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Int8", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[int8]{
			name:          "Int8",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[int8] { return array.NewInt8Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[int8]) arrow.Array { return b.(*array.Int8Builder).NewInt8Array() },
			values:        func(a arrow.Array) []int8 { return a.(*array.Int8).Int8Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Int8); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Uint8", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[uint8]{
			name:          "Uint8",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[uint8] { return array.NewUint8Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[uint8]) arrow.Array { return b.(*array.Uint8Builder).NewUint8Array() },
			values:        func(a arrow.Array) []uint8 { return a.(*array.Uint8).Uint8Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Uint8); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Time32", func(t *testing.T) {
		dt := &arrow.Time32Type{Unit: arrow.Second}
		testNumericBuilder(t, numericBuilderCase[arrow.Time32]{
			name:          "Time32",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[arrow.Time32] { return array.NewTime32Builder(mem, dt) },
			newTypedArray: func(b numericBuilderAPI[arrow.Time32]) arrow.Array { return b.(*array.Time32Builder).NewTime32Array() },
			values:        func(a arrow.Array) []arrow.Time32 { return a.(*array.Time32).Time32Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Time32); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Time64", func(t *testing.T) {
		dt := &arrow.Time64Type{Unit: arrow.Second}
		testNumericBuilder(t, numericBuilderCase[arrow.Time64]{
			name:       "Time64",
			newBuilder: func(mem memory.Allocator) numericBuilderAPI[arrow.Time64] { return array.NewTime64Builder(mem, dt) },
			newRoundTripBuilder: func(mem memory.Allocator) numericBuilderAPI[arrow.Time64] {
				return array.NewTime64Builder(mem, &arrow.Time64Type{Unit: arrow.Microsecond})
			},
			newTypedArray: func(b numericBuilderAPI[arrow.Time64]) arrow.Array { return b.(*array.Time64Builder).NewTime64Array() },
			values:        func(a arrow.Array) []arrow.Time64 { return a.(*array.Time64).Time64Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Time64); return ok },
			arrayString:   "[1 2 (null) 4]",
			sliceString:   "[(null) 4]",
		})
	})
	t.Run("Date32", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[arrow.Date32]{
			name:          "Date32",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[arrow.Date32] { return array.NewDate32Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[arrow.Date32]) arrow.Array { return b.(*array.Date32Builder).NewDate32Array() },
			values:        func(a arrow.Array) []arrow.Date32 { return a.(*array.Date32).Date32Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Date32); return ok },
			arrayString:   "[1970-01-02 1970-01-03 (null) 1970-01-05]",
			sliceString:   "[(null) 1970-01-05]",
		})
	})
	t.Run("Date64", func(t *testing.T) {
		testNumericBuilder(t, numericBuilderCase[arrow.Date64]{
			name:          "Date64",
			newBuilder:    func(mem memory.Allocator) numericBuilderAPI[arrow.Date64] { return array.NewDate64Builder(mem) },
			newTypedArray: func(b numericBuilderAPI[arrow.Date64]) arrow.Array { return b.(*array.Date64Builder).NewDate64Array() },
			values:        func(a arrow.Array) []arrow.Date64 { return a.(*array.Date64).Date64Values() },
			isType:        func(a arrow.Array) bool { _, ok := a.(*array.Date64); return ok },
			arrayString:   "[1970-01-01 1970-01-01 (null) 1970-01-01]",
			sliceString:   "[(null) 1970-01-01]",
			roundTrip:     checkDate64RoundTrip,
		})
	})
	t.Run("Duration", func(t *testing.T) {
		dt := &arrow.DurationType{Unit: arrow.Second}
		testNumericBuilder(t, numericBuilderCase[arrow.Duration]{
			name:       "Duration",
			newBuilder: func(mem memory.Allocator) numericBuilderAPI[arrow.Duration] { return array.NewDurationBuilder(mem, dt) },
			newTypedArray: func(b numericBuilderAPI[arrow.Duration]) arrow.Array {
				return b.(*array.DurationBuilder).NewDurationArray()
			},
			values:      func(a arrow.Array) []arrow.Duration { return a.(*array.Duration).DurationValues() },
			isType:      func(a arrow.Array) bool { _, ok := a.(*array.Duration); return ok },
			arrayString: "[1 2 (null) 4]",
			sliceString: "[(null) 4]",
		})
	})
}

func testNumericBuilder[T arrow.NumericType](t *testing.T, tc numericBuilderCase[T]) {
	t.Helper()

	t.Run("StringRoundTrip", func(t *testing.T) {
		// 1. create array
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		newBuilder := tc.newBuilder
		if tc.newRoundTripBuilder != nil {
			newBuilder = tc.newRoundTripBuilder
		}
		b := newBuilder(mem)
		defer b.Release()

		b.Append(1)
		b.Append(2)
		b.Append(3)
		b.AppendNull()
		b.Append(5)
		b.Append(6)
		b.AppendNull()
		b.Append(8)
		b.Append(9)
		b.Append(10)

		arr := b.NewArray()
		if !tc.isType(arr) {
			t.Fatalf("could not type-assert to array.%s", tc.name)
		}
		defer arr.Release()

		// 2. create array via AppendValueFromString
		b1 := newBuilder(mem)
		defer b1.Release()

		for i := 0; i < arr.Len(); i++ {
			assert.NoError(t, b1.AppendValueFromString(arr.ValueStr(i)))
		}

		arr1 := b1.NewArray()
		if !tc.isType(arr1) {
			t.Fatalf("could not type-assert to array.%s", tc.name)
		}
		defer arr1.Release()

		if tc.roundTrip != nil {
			tc.roundTrip(t, arr, arr1)
		} else {
			assert.True(t, array.Equal(arr, arr1))
		}
	})

	t.Run("NewBuilder", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		ab := tc.newBuilder(mem)
		defer ab.Release()

		ab.Retain()
		ab.Release()

		ab.Append(1)
		ab.Append(2)
		ab.Append(3)
		ab.AppendNull()
		ab.Append(5)
		ab.Append(6)
		ab.AppendNull()
		ab.Append(8)
		ab.Append(9)
		ab.Append(10)

		// check state of builder before New<Name>Array
		assert.Equal(t, 10, ab.Len(), "unexpected Len()")
		assert.Equal(t, 2, ab.NullN(), "unexpected NullN()")

		a := tc.newTypedArray(ab)

		// check state of builder after New<Name>Array
		assert.Zero(t, ab.Len(), "unexpected ArrayBuilder.Len(), New"+tc.name+"Array did not reset state")
		assert.Zero(t, ab.Cap(), "unexpected ArrayBuilder.Cap(), New"+tc.name+"Array did not reset state")
		assert.Zero(t, ab.NullN(), "unexpected ArrayBuilder.NullN(), New"+tc.name+"Array did not reset state")

		// check state of array
		assert.Equal(t, 2, a.NullN(), "unexpected null count")
		assert.Equal(t, []T{1, 2, 3, 0, 5, 6, 0, 8, 9, 10}, tc.values(a), "unexpected "+tc.name+"Values")
		assert.Equal(t, []byte{0xb7}, a.NullBitmapBytes()[:1]) // 4 bytes due to minBuilderCapacity
		assert.Len(t, tc.values(a), 10, "unexpected length of "+tc.name+"Values")

		a.Release()

		ab.Append(7)
		ab.Append(8)

		a = tc.newTypedArray(ab)

		assert.Equal(t, 0, a.NullN())
		assert.Equal(t, []T{7, 8}, tc.values(a))
		assert.Len(t, tc.values(a), 2)

		a.Release()

		want := []T{1, 2, 3, 4}
		valids := []bool{true, true, false, true}

		ab.AppendValues(want, valids)
		a = tc.newTypedArray(ab)

		sub := array.MakeFromData(a.Data())
		defer sub.Release()

		if got, want := sub.DataType().ID(), a.DataType().ID(); got != want {
			t.Fatalf("invalid type: got=%q, want=%q", got, want)
		}

		if !tc.isType(sub) {
			t.Fatalf("could not type-assert to array.%s", tc.name)
		}

		if got, want := a.String(), tc.arrayString; got != want {
			t.Fatalf("got=%q, want=%q", got, want)
		}

		slice := array.NewSliceData(a.Data(), 2, 4)
		defer slice.Release()

		sub1 := array.MakeFromData(slice)
		defer sub1.Release()

		if !tc.isType(sub1) {
			t.Fatalf("could not type-assert to array.%s", tc.name)
		}

		if got, want := sub1.String(), tc.sliceString; got != want {
			t.Fatalf("got=%q, want=%q", got, want)
		}

		a.Release()
	})

	t.Run("AppendValues", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		ab := tc.newBuilder(mem)
		defer ab.Release()

		exp := []T{0, 1, 2, 3}
		ab.AppendValues(exp, nil)
		a := tc.newTypedArray(ab)
		assert.Equal(t, exp, tc.values(a))

		a.Release()
	})

	t.Run("Empty", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		ab := tc.newBuilder(mem)
		defer ab.Release()

		exp := []T{0, 1, 2, 3}

		ab.AppendValues([]T{}, nil)
		a := tc.newTypedArray(ab)
		assert.Zero(t, a.Len())
		a.Release()

		ab.AppendValues(nil, nil)
		a = tc.newTypedArray(ab)
		assert.Zero(t, a.Len())
		a.Release()

		ab.AppendValues([]T{}, nil)
		ab.AppendValues(exp, nil)
		a = tc.newTypedArray(ab)
		assert.Equal(t, exp, tc.values(a))
		a.Release()

		ab.AppendValues(exp, nil)
		ab.AppendValues([]T{}, nil)
		a = tc.newTypedArray(ab)
		assert.Equal(t, exp, tc.values(a))
		a.Release()
	})

	t.Run("Resize", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		ab := tc.newBuilder(mem)
		defer ab.Release()

		assert.Equal(t, 0, ab.Cap())
		assert.Equal(t, 0, ab.Len())

		ab.Reserve(63)
		assert.Equal(t, 64, ab.Cap())
		assert.Equal(t, 0, ab.Len())

		for i := 0; i < 63; i++ {
			ab.Append(0)
		}
		assert.Equal(t, 64, ab.Cap())
		assert.Equal(t, 63, ab.Len())

		ab.Resize(5)
		assert.Equal(t, 5, ab.Len())

		ab.Resize(32)
		assert.Equal(t, 5, ab.Len())
	})

	t.Run("ResizeToZeroThenAppend", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		ab := tc.newBuilder(mem)
		defer ab.Release()

		ab.Append(0)
		ab.Resize(0)
		ab.Append(0)
	})

	t.Run("UnmarshalJSON", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		bldr := tc.newBuilder(mem)
		defer bldr.Release()

		if tc.jsonFloat {
			jsonstr := `[0, 1, "+Inf", 2.5, 3, "NaN", "NaN", 4, 5, "-Inf"]`

			err := bldr.UnmarshalJSON([]byte(jsonstr))
			assert.NoError(t, err)

			arr := tc.newTypedArray(bldr)
			defer arr.Release()

			assert.NotNil(t, arr)

			vals := tc.values(arr)
			assert.False(t, math.IsInf(float64(vals[0]), 0), vals[0])
			assert.True(t, math.IsInf(float64(vals[2]), 1), vals[2])
			assert.True(t, math.IsNaN(float64(vals[5])), vals[5])
			assert.Equal(t, float64(2.5), float64(vals[3]))
			return
		}

		jsonstr := `[0, 1, null, 2, 100]`

		err := bldr.UnmarshalJSON([]byte(jsonstr))
		assert.NoError(t, err)

		arr := tc.newTypedArray(bldr)
		defer arr.Release()

		assert.NotNil(t, arr)

		vals := tc.values(arr)
		assert.Equal(t, T(0), vals[0])
		assert.Equal(t, T(1), vals[1])
		assert.True(t, arr.IsNull(2))
		assert.Equal(t, T(2), vals[3])
		assert.Equal(t, T(100), vals[4])
		assert.Equal(t, 5, arr.Len())
	})
}

func checkDate64RoundTrip(t *testing.T, want, got arrow.Array) {
	t.Helper()
	w := want.(*array.Date64)
	g := got.(*array.Date64)
	assert.Exactly(t, w.Len(), g.Len())
	for i := 0; i < w.Len(); i++ {
		assert.Exactly(t, w.IsValid(i), g.IsValid(i))
		assert.Exactly(t, w.ValueStr(i), g.ValueStr(i))
		if w.IsValid(i) {
			assert.Exactly(t, w.Value(i).ToTime(), g.Value(i).ToTime())
		}
	}
}
