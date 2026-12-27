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

package array

import (
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Without a direct comparison Diff silently falls back to SliceEqual, so check
// that every type has one and that it agrees with the fallback.
func TestDiffDirectComparisonMatchesSliceEqual(t *testing.T) {
	const (
		ints      = `[0, 1, null, 1, 2, 100]`
		floats    = `[0, "-0", null, "NaN", "NaN", "+Inf", "-Inf", 1.5, 1.5, -2]`
		decimals  = `["0.00", "1.23", null, "1.23", "-1.23", "99.99"]`
		strs      = `["", "a", null, "a", "longer than twelve bytes", "longer than twelve bytes", "longer than twelve chars"]`
		binaries  = `["", "YQ==", null, "YQ==", "bG9uZ2VyIHRoYW4gdHdlbHZlIGJ5dGVz", "bG9uZ2VyIHRoYW4gdHdlbHZlIGJ5dGVz", "bG9uZ2VyIHRoYW4gdHdlbHZlIGNoYXJz"]`
		dayTimes  = `[{"days": 0, "milliseconds": 0}, {"days": 1, "milliseconds": 0}, null, {"days": 1, "milliseconds": 0}, {"days": 0, "milliseconds": 1}]`
		monthDays = `[{"months": 0, "days": 0, "nanoseconds": 0}, {"months": 1, "days": 2, "nanoseconds": 3}, null, {"months": 1, "days": 2, "nanoseconds": 3}, {"months": 1, "days": 2, "nanoseconds": 4}]`
	)
	tests := []struct {
		dt     arrow.DataType
		values string
	}{
		{arrow.FixedWidthTypes.Boolean, `[true, false, null, true, false]`},
		{arrow.PrimitiveTypes.Int8, ints},
		{arrow.PrimitiveTypes.Int16, ints},
		{arrow.PrimitiveTypes.Int32, ints},
		{arrow.PrimitiveTypes.Int64, ints},
		{arrow.PrimitiveTypes.Uint8, ints},
		{arrow.PrimitiveTypes.Uint16, ints},
		{arrow.PrimitiveTypes.Uint32, ints},
		{arrow.PrimitiveTypes.Uint64, ints},
		{arrow.PrimitiveTypes.Date32, ints},
		{arrow.PrimitiveTypes.Date64, ints},
		{arrow.FixedWidthTypes.Time32s, ints},
		{arrow.FixedWidthTypes.Time64us, ints},
		{arrow.FixedWidthTypes.Timestamp_s, ints},
		{arrow.FixedWidthTypes.Duration_s, ints},
		{arrow.FixedWidthTypes.Float16, floats},
		{arrow.PrimitiveTypes.Float32, floats},
		{arrow.PrimitiveTypes.Float64, floats},
		{&arrow.Decimal32Type{Precision: 9, Scale: 2}, decimals},
		{&arrow.Decimal64Type{Precision: 18, Scale: 2}, decimals},
		{&arrow.Decimal128Type{Precision: 38, Scale: 2}, decimals},
		{&arrow.Decimal256Type{Precision: 76, Scale: 2}, decimals},
		{arrow.FixedWidthTypes.MonthInterval, `[{"months": 0}, {"months": 1}, null, {"months": 1}, {"months": -1}]`},
		{arrow.FixedWidthTypes.DayTimeInterval, dayTimes},
		{arrow.FixedWidthTypes.MonthDayNanoInterval, monthDays},
		{arrow.BinaryTypes.String, strs},
		{arrow.BinaryTypes.LargeString, strs},
		{arrow.BinaryTypes.StringView, strs},
		{arrow.BinaryTypes.Binary, binaries},
		{arrow.BinaryTypes.LargeBinary, binaries},
		{arrow.BinaryTypes.BinaryView, binaries},
		{&arrow.FixedSizeBinaryType{ByteWidth: 1}, `["YQ==", "Yg==", null, "YQ==", "Yw=="]`},
	}

	for _, tt := range tests {
		t.Run(tt.dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			full, _, err := FromJSON(mem, tt.dt, strings.NewReader(tt.values))
			require.NoError(t, err)
			defer full.Release()
			sliced := NewSlice(full, 1, int64(full.Len()))
			defer sliced.Release()

			for _, pair := range [][2]arrow.Array{{full, full}, {full, sliced}, {sliced, full}, {sliced, sliced}} {
				left, right := pair[0], pair[1]
				equal := newDiffValueEqual(left, right)
				require.NotNil(t, equal)
				for i := range left.Len() {
					for j := range right.Len() {
						if left.IsNull(i) || right.IsNull(j) {
							continue
						}
						want := SliceEqual(left, int64(i), int64(i+1), right, int64(j), int64(j+1))
						assert.Equalf(t, want, equal(i, j), "%s and %s", left.ValueStr(i), right.ValueStr(j))
					}
				}
			}
		})
	}
}

func TestDiffDirectComparisonFloats(t *testing.T) {
	for _, dt := range []arrow.DataType{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64} {
		t.Run(dt.String(), func(t *testing.T) {
			arr, _, err := FromJSON(memory.DefaultAllocator, dt, strings.NewReader(`[0, "-0", "NaN"]`))
			require.NoError(t, err)
			defer arr.Release()

			equal := newDiffValueEqual(arr, arr)
			require.NotNil(t, equal)
			assert.True(t, equal(0, 1), "0 and -0")
			assert.False(t, equal(2, 2), "NaN and NaN")
		})
	}
}
