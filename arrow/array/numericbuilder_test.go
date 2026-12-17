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
