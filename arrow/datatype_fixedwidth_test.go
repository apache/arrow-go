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

package arrow_test

import (
	"math"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTimeUnit_String verifies each time unit matches its string representation.
func TestTimeUnit_String(t *testing.T) {
	tests := []struct {
		u   arrow.TimeUnit
		exp string
	}{
		{arrow.Nanosecond, "ns"},
		{arrow.Microsecond, "us"},
		{arrow.Millisecond, "ms"},
		{arrow.Second, "s"},
	}
	for _, test := range tests {
		t.Run(test.exp, func(t *testing.T) {
			assert.Equal(t, test.exp, test.u.String())
		})
	}
}

func TestDecimal32Type(t *testing.T) {
	for _, tc := range []struct {
		precision int32
		scale     int32
		want      string
	}{
		{1, 9, "decimal32(1, 9)"},
		{9, 9, "decimal32(9, 9)"},
		{9, 1, "decimal32(9, 1)"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.Decimal32Type{Precision: tc.precision, Scale: tc.scale}
			if got, want := dt.BitWidth(), 32; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.ID(), arrow.DECIMAL32; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid stringer: got=%q, want=%q", got, want)
			}
		})
	}
}

func TestDecimal64Type(t *testing.T) {
	for _, tc := range []struct {
		precision int32
		scale     int32
		want      string
	}{
		{1, 10, "decimal64(1, 10)"},
		{10, 10, "decimal64(10, 10)"},
		{10, 1, "decimal64(10, 1)"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.Decimal64Type{Precision: tc.precision, Scale: tc.scale}
			if got, want := dt.BitWidth(), 64; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.ID(), arrow.DECIMAL64; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid stringer: got=%q, want=%q", got, want)
			}
		})
	}
}

func TestDecimal128Type(t *testing.T) {
	for _, tc := range []struct {
		precision int32
		scale     int32
		want      string
	}{
		{1, 10, "decimal(1, 10)"},
		{10, 10, "decimal(10, 10)"},
		{10, 1, "decimal(10, 1)"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.Decimal128Type{Precision: tc.precision, Scale: tc.scale}
			if got, want := dt.BitWidth(), 128; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.ID(), arrow.DECIMAL128; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid stringer: got=%q, want=%q", got, want)
			}
		})
	}
}

func TestDecimal256Type(t *testing.T) {
	for _, tc := range []struct {
		precision int32
		scale     int32
		want      string
	}{
		{1, 10, "decimal256(1, 10)"},
		{10, 10, "decimal256(10, 10)"},
		{10, 1, "decimal256(10, 1)"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.Decimal256Type{Precision: tc.precision, Scale: tc.scale}
			if got, want := dt.BitWidth(), 256; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.ID(), arrow.DECIMAL256; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid stringer: got=%q, want=%q", got, want)
			}
		})
	}
}

func TestFixedSizeBinaryType(t *testing.T) {
	for _, tc := range []struct {
		byteWidth int
		want      string
	}{
		{1, "fixed_size_binary[1]"},
		{8, "fixed_size_binary[8]"},
		{100, "fixed_size_binary[100]"},
		{100000000, "fixed_size_binary[100000000]"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.FixedSizeBinaryType{tc.byteWidth}
			if got, want := dt.BitWidth(), 8*tc.byteWidth; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.Name(), "fixed_size_binary"; got != want {
				t.Fatalf("invalid type name: got=%q, want=%q", got, want)
			}

			if got, want := dt.ID(), arrow.FIXED_SIZE_BINARY; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
			}
		})
	}
}

func TestTimestampType(t *testing.T) {
	for _, tc := range []struct {
		unit     arrow.TimeUnit
		timeZone string
		want     string
	}{
		{arrow.Nanosecond, "CST", "timestamp[ns, tz=CST]"},
		{arrow.Microsecond, "EST", "timestamp[us, tz=EST]"},
		{arrow.Millisecond, "UTC", "timestamp[ms, tz=UTC]"},
		{arrow.Second, "", "timestamp[s]"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.TimestampType{Unit: tc.unit, TimeZone: tc.timeZone}
			if got, want := dt.BitWidth(), 64; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.Name(), "timestamp"; got != want {
				t.Fatalf("invalid type name: got=%q, want=%q", got, want)
			}

			if got, want := dt.ID(), arrow.TIMESTAMP; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
			}
		})
	}
}

func TestTimestampToTime(t *testing.T) {
	ts := arrow.Timestamp(11865225600000)
	tm := ts.ToTime(arrow.Millisecond)

	assert.Equal(t, "2345-12-30 00:00:00", tm.Format("2006-01-02 15:04:05.999"))
}

func TestTimestampType_GetToTimeFunc(t *testing.T) {
	typUTC := &arrow.TimestampType{Unit: arrow.Millisecond}
	toTimeUTC, err := typUTC.GetToTimeFunc()
	assert.NoError(t, err)

	typNY := &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "America/New_York"}
	toTimeNY, err := typNY.GetToTimeFunc()
	assert.NoError(t, err)

	ts := arrow.Timestamp(11865225600000)
	assert.Equal(t, "2345-12-30T00:00:00Z", toTimeUTC(ts).Format(time.RFC3339))
	assert.Equal(t, "2345-12-29T19:00:00-05:00", toTimeNY(ts).Format(time.RFC3339))
}

func TestTimestampTypeGetZoneAcceptsCaseInsensitiveUTC(t *testing.T) {
	for _, timezone := range []string{"UTC", "utc", "Utc", "uTc"} {
		t.Run(timezone, func(t *testing.T) {
			typ := &arrow.TimestampType{TimeZone: timezone}
			zone, err := typ.GetZone()
			require.NoError(t, err)
			assert.Same(t, time.UTC, zone)
		})
	}
}

func TestTimestampTypeGetZoneRejectsInvalidFixedOffsets(t *testing.T) {
	for _, timezone := range []string{"+24:00", "-24:00", "+00:60", "-00:60", "+01:00:00", "+0100"} {
		t.Run(timezone, func(t *testing.T) {
			typ := &arrow.TimestampType{TimeZone: timezone}
			_, err := typ.GetZone()
			assert.Error(t, err)
		})
	}
}

// Test race condition from GH-38795
func TestGetToTimeFuncRace(t *testing.T) {
	var (
		wg         sync.WaitGroup
		w          = make(chan bool)
		routineNum = 10
	)

	wg.Add(routineNum)
	for i := 0; i < routineNum; i++ {
		go func() {
			defer wg.Done()

			<-w

			_, _ = arrow.FixedWidthTypes.Timestamp_s.(*arrow.TimestampType).GetToTimeFunc()
		}()
	}

	close(w)

	wg.Wait()
}

func TestTime32Type(t *testing.T) {
	for _, tc := range []struct {
		unit arrow.TimeUnit
		want string
	}{
		{arrow.Millisecond, "time32[ms]"},
		{arrow.Second, "time32[s]"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.Time32Type{tc.unit}
			if got, want := dt.BitWidth(), 32; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.Name(), "time32"; got != want {
				t.Fatalf("invalid type name: got=%q, want=%q", got, want)
			}

			if got, want := dt.ID(), arrow.TIME32; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
			}
		})
	}

	for _, tc := range []struct {
		unit    arrow.TimeUnit
		str     string
		want    arrow.Time32
		wantErr bool
	}{
		{arrow.Second, "12:21", arrow.Time32(12*3600 + 21*60), false},
		{arrow.Second, "02:30:45", arrow.Time32(2*3600 + 30*60 + 45), false},
		{arrow.Second, "21:21:21.21", arrow.Time32(0), true},
		{arrow.Millisecond, "21:21:21.21", arrow.Time32(21*3600000 + 21*60000 + 21*1000 + 210), false},
		{arrow.Millisecond, "15:02:04.123", arrow.Time32(15*3600000 + 2*60000 + 4*1000 + 123), false},
		{arrow.Millisecond, "12:12:12.1212", arrow.Time32(0), true},
		{arrow.Microsecond, "10:10:10", arrow.Time32(0), true},
		{arrow.Nanosecond, "10:10:10", arrow.Time32(0), true},
	} {
		t.Run("FromString", func(t *testing.T) {
			v, e := arrow.Time32FromString(tc.str, tc.unit)
			assert.Equal(t, tc.want, v)
			if tc.wantErr {
				assert.Error(t, e)
			} else {
				assert.NoError(t, e)
			}
		})
	}
}

func TestTime64Type(t *testing.T) {
	for _, tc := range []struct {
		unit arrow.TimeUnit
		want string
	}{
		{arrow.Nanosecond, "time64[ns]"},
		{arrow.Microsecond, "time64[us]"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.Time64Type{tc.unit}
			if got, want := dt.BitWidth(), 64; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.Name(), "time64"; got != want {
				t.Fatalf("invalid type name: got=%q, want=%q", got, want)
			}

			if got, want := dt.ID(), arrow.TIME64; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
			}
		})
	}

	const (
		h  = time.Hour
		m  = time.Minute
		s  = time.Second
		us = time.Microsecond
		ns = time.Nanosecond
	)

	for _, tc := range []struct {
		unit    arrow.TimeUnit
		str     string
		want    arrow.Time64
		wantErr bool
	}{
		{arrow.Second, "12:21", arrow.Time64(0), true},
		{arrow.Millisecond, "21:21:21.21", arrow.Time64(0), true},
		{arrow.Microsecond, "10:10:10", arrow.Time64((10*h + 10*m + 10*s).Microseconds()), false},
		{arrow.Microsecond, "22:10:15.123456", arrow.Time64((22*h + 10*m + 15*s + 123456*us).Microseconds()), false},
		{arrow.Microsecond, "12:34:56.78901234", arrow.Time64(0), true},
		{arrow.Nanosecond, "12:34:56.78901234", arrow.Time64(12*h + 34*m + 56*s + 789012340), false},
		{arrow.Nanosecond, "12:34:56.123456789 9", arrow.Time64(0), true},
	} {
		t.Run("FromString", func(t *testing.T) {
			v, e := arrow.Time64FromString(tc.str, tc.unit)
			assert.Equal(t, tc.want, v)
			if tc.wantErr {
				assert.Error(t, e)
			} else {
				assert.NoError(t, e)
			}
		})
	}
}

func TestDurationType(t *testing.T) {
	for _, tc := range []struct {
		unit arrow.TimeUnit
		want string
	}{
		{arrow.Nanosecond, "duration[ns]"},
		{arrow.Microsecond, "duration[us]"},
		{arrow.Millisecond, "duration[ms]"},
		{arrow.Second, "duration[s]"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			dt := arrow.DurationType{tc.unit}
			if got, want := dt.BitWidth(), 64; got != want {
				t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
			}

			if got, want := dt.Name(), "duration"; got != want {
				t.Fatalf("invalid type name: got=%q, want=%q", got, want)
			}

			if got, want := dt.ID(), arrow.DURATION; got != want {
				t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
			}

			if got, want := dt.String(), tc.want; got != want {
				t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
			}
		})
	}
}

func TestBooleanType(t *testing.T) {
	dt := arrow.BooleanType{}
	if got, want := dt.BitWidth(), 1; got != want {
		t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
	}

	if got, want := dt.Name(), "bool"; got != want {
		t.Fatalf("invalid type name: got=%q, want=%q", got, want)
	}

	if got, want := dt.ID(), arrow.BOOL; got != want {
		t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
	}

	if got, want := dt.String(), "bool"; got != want {
		t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
	}
}

func TestFloat16Type(t *testing.T) {
	dt := arrow.Float16Type{}
	if got, want := dt.BitWidth(), 16; got != want {
		t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
	}

	if got, want := dt.Name(), "float16"; got != want {
		t.Fatalf("invalid type name: got=%q, want=%q", got, want)
	}

	if got, want := dt.ID(), arrow.FLOAT16; got != want {
		t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
	}

	if got, want := dt.String(), "float16"; got != want {
		t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
	}
}

func TestDayTimeIntervalType(t *testing.T) {
	dt := arrow.DayTimeIntervalType{}
	if got, want := dt.BitWidth(), 64; got != want {
		t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
	}

	if got, want := dt.Name(), "day_time_interval"; got != want {
		t.Fatalf("invalid type name: got=%q, want=%q", got, want)
	}

	if got, want := dt.ID(), arrow.INTERVAL_DAY_TIME; got != want {
		t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
	}

	if got, want := dt.String(), "day_time_interval"; got != want {
		t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
	}
}

func TestMonthIntervalType(t *testing.T) {
	dt := arrow.MonthIntervalType{}
	if got, want := dt.BitWidth(), 32; got != want {
		t.Fatalf("invalid bitwidth: got=%d, want=%d", got, want)
	}

	if got, want := dt.Name(), "month_interval"; got != want {
		t.Fatalf("invalid type name: got=%q, want=%q", got, want)
	}

	if got, want := dt.ID(), arrow.INTERVAL_MONTHS; got != want {
		t.Fatalf("invalid type ID: got=%v, want=%v", got, want)
	}

	if got, want := dt.String(), "month_interval"; got != want {
		t.Fatalf("invalid type stringer: got=%q, want=%q", got, want)
	}
}

func TestDateFromTime(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Hong_Kong")
	tm := time.Date(2024, time.January, 18, 3, 0, 0, 0, loc)

	wantD32 := time.Date(2024, time.January, 17, 0, 0, 0, 0, time.UTC).Truncate(24*time.Hour).Unix() / int64((time.Hour * 24).Seconds())
	wantD64 := time.Date(2024, time.January, 17, 0, 0, 0, 0, time.UTC).UnixMilli()
	assert.EqualValues(t, wantD64, arrow.Date64FromTime(tm))
	assert.EqualValues(t, wantD32, arrow.Date32FromTime(tm))
}

func timestampBoundaryTime(value arrow.Timestamp, unit arrow.TimeUnit) time.Time {
	nanosPerUnit := int64(unit.Multiplier())
	unitsPerSecond := int64(time.Second) / nanosPerUnit
	seconds := int64(value) / unitsPerSecond
	remainder := int64(value) % unitsPerSecond
	if remainder < 0 {
		seconds--
		remainder += unitsPerSecond
	}
	return time.Unix(seconds, remainder*nanosPerUnit).UTC()
}

func TestTimestampFromTimeBoundaries(t *testing.T) {
	for _, unit := range arrow.TimeUnitValues {
		t.Run(unit.String(), func(t *testing.T) {
			maxTime := timestampBoundaryTime(arrow.Timestamp(math.MaxInt64), unit)
			got, err := arrow.TimestampFromTime(maxTime, unit)
			require.NoError(t, err)
			assert.Equal(t, arrow.Timestamp(math.MaxInt64), got)

			minTime := timestampBoundaryTime(arrow.Timestamp(math.MinInt64), unit)
			got, err = arrow.TimestampFromTime(minTime, unit)
			require.NoError(t, err)
			assert.Equal(t, arrow.Timestamp(math.MinInt64), got)

			if unit != arrow.Second {
				_, err = arrow.TimestampFromTime(maxTime.Add(unit.Multiplier()), unit)
				assert.ErrorIs(t, err, arrow.ErrInvalid)

				_, err = arrow.TimestampFromTime(minTime.Add(-unit.Multiplier()), unit)
				assert.ErrorIs(t, err, arrow.ErrInvalid)
			}
		})
	}
}

func TestTimestampFromTimeFractionalSeconds(t *testing.T) {
	tests := []struct {
		unit arrow.TimeUnit
		want arrow.Timestamp
	}{
		{unit: arrow.Second, want: -1},
		{unit: arrow.Millisecond, want: -500},
		{unit: arrow.Microsecond, want: -500_000},
		{unit: arrow.Nanosecond, want: -500_000_000},
	}

	value := time.Date(1969, time.December, 31, 23, 59, 59, 500_000_000, time.UTC)
	for _, tc := range tests {
		t.Run(tc.unit.String(), func(t *testing.T) {
			got, err := arrow.TimestampFromTime(value, tc.unit)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}

	positive := time.Date(1970, time.January, 1, 0, 0, 0, 500_000_000, time.UTC)
	for _, tc := range []struct {
		unit arrow.TimeUnit
		want arrow.Timestamp
	}{
		{unit: arrow.Second, want: 0},
		{unit: arrow.Millisecond, want: 500},
		{unit: arrow.Microsecond, want: 500_000},
		{unit: arrow.Nanosecond, want: 500_000_000},
	} {
		t.Run("positive_"+tc.unit.String(), func(t *testing.T) {
			got, err := arrow.TimestampFromTime(positive, tc.unit)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}

	_, err := arrow.TimestampFromTime(value, arrow.TimeUnit(99))
	assert.ErrorIs(t, err, arrow.ErrInvalid)
}

func TestTimestampFromStringInLocation(t *testing.T) {
	loc := time.FixedZone("UTC+05:30", 5*3600+30*60)
	for _, tc := range []struct {
		value       string
		want        arrow.Timestamp
		zonePresent bool
	}{
		{"1970-01-01", -19800, false},
		{"1970-01-01T05:30:00", 0, false},
		{"1970-01-01T05:30:00Z", 19800, true},
		{"1970-01-01T05:30:00+02:00", 12600, true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			got, zonePresent, err := arrow.TimestampFromStringInLocation(tc.value, arrow.Second, loc)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.zonePresent, zonePresent)
		})
	}
}

func TestTimestampFromStringWithSecondOffsets(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
		want  arrow.Timestamp
	}{
		{name: "compact positive", value: "1970-01-01 00:00:00+005328", want: -3208},
		{name: "colon positive", value: "1970-01-01 00:00:00+00:53:28", want: -3208},
		{name: "compact negative", value: "1970-01-01 00:00:00-005328", want: 3208},
		{name: "colon negative", value: "1970-01-01 00:00:00-00:53:28", want: 3208},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := arrow.TimestampFromString(tc.value, arrow.Second)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestTimestampFromStringRejectsDateOnlyTimezone(t *testing.T) {
	for _, value := range []string{
		"2024-01-01Z",
		"2024-01-01+01",
		"2024-01-01+0100",
		"2024-01-01+01:00",
	} {
		t.Run(value, func(t *testing.T) {
			_, err := arrow.TimestampFromString(value, arrow.Second)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}

	value, err := arrow.TimestampFromString("2024-01-01", arrow.Second)
	require.NoError(t, err)
	assert.Equal(t, arrow.Timestamp(1704067200), value)
}

func TestTimestampFromStringRejectsInvalidTimeSeparator(t *testing.T) {
	for _, value := range []string{
		"2024-01-01X00:00:00",
		"2024-01-01_00:00:00Z",
		"2024-01-01X00:00:00+01:00",
	} {
		t.Run(value, func(t *testing.T) {
			_, err := arrow.TimestampFromString(value, arrow.Second)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestTimestampFromStringRejectsInvalidOffsets(t *testing.T) {
	for _, value := range []string{
		"2024-01-01 00:00:00+24",
		"2024-01-01 00:00:00+2400",
		"2024-01-01 00:00:00+24:00",
		"2024-01-01 00:00:00+00:60",
		"2024-01-01 00:00:00+00:00:60",
	} {
		t.Run(value, func(t *testing.T) {
			_, err := arrow.TimestampFromString(value, arrow.Second)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestTimestampFromStringRejectsInvalidFractions(t *testing.T) {
	for _, tc := range []struct {
		value string
		unit  arrow.TimeUnit
	}{
		{value: "2024-01-01 00:00:00.1", unit: arrow.Second},
		{value: "2024-01-01 00:00:00.1234", unit: arrow.Millisecond},
		{value: "2024-01-01 00:00:00.1234567", unit: arrow.Microsecond},
		{value: "2024-01-01 00:00:00,1", unit: arrow.Millisecond},
		{value: "2024-01-01 00:00:00.1234567890", unit: arrow.Nanosecond},
	} {
		t.Run(tc.value, func(t *testing.T) {
			_, err := arrow.TimestampFromString(tc.value, tc.unit)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestNarrowestDecimalType(t *testing.T) {
	tests := []struct {
		min, max int32
		expected arrow.Type
	}{
		{1, 9, arrow.DECIMAL32},
		{10, 18, arrow.DECIMAL64},
		{19, 38, arrow.DECIMAL128},
		{39, 76, arrow.DECIMAL256},
	}

	for _, tt := range tests {
		t.Run(tt.expected.String(), func(t *testing.T) {
			for i := tt.min; i <= tt.max; i++ {
				typ, err := arrow.NarrowestDecimalType(i, 5)
				require.NoError(t, err)

				assert.Equal(t, i, typ.GetPrecision())
				assert.Equal(t, int32(5), typ.GetScale())
				assert.Equal(t, tt.expected, typ.ID())
			}
		})
	}

	_, err := arrow.NarrowestDecimalType(-1, 5)
	assert.Error(t, err)
	assert.ErrorIs(t, err, arrow.ErrInvalid)

	_, err = arrow.NarrowestDecimalType(78, 5)
	assert.Error(t, err)
	assert.ErrorIs(t, err, arrow.ErrInvalid)
}

func TestNewDecimalTypeValidatesPrecision(t *testing.T) {
	tests := []struct {
		id           arrow.Type
		maxPrecision int32
	}{
		{arrow.DECIMAL32, 9},
		{arrow.DECIMAL64, 18},
		{arrow.DECIMAL128, 38},
		{arrow.DECIMAL256, 76},
	}

	for _, tt := range tests {
		t.Run(tt.id.String(), func(t *testing.T) {
			for _, precision := range []int32{1, tt.maxPrecision} {
				typ, err := arrow.NewDecimalType(tt.id, precision, 2)
				require.NoError(t, err)
				assert.Equal(t, precision, typ.GetPrecision())
				assert.Equal(t, int32(2), typ.GetScale())
			}

			for _, precision := range []int32{-1, 0, tt.maxPrecision + 1} {
				typ, err := arrow.NewDecimalType(tt.id, precision, 2)
				assert.Nil(t, typ)
				assert.ErrorIs(t, err, arrow.ErrInvalid)
			}
		})
	}
}

func TestTimestampFromStringShortTimeComponents(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  time.Time
	}{
		{"2024-01-01", time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		{"2024-01-01T12", time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)},
		{"2024-01-01T12:30", time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC)},
		{"2024-01-01T12:30+01", time.Date(2024, 1, 1, 11, 30, 0, 0, time.UTC)},
		{"2024-01-01T12:30+0100", time.Date(2024, 1, 1, 11, 30, 0, 0, time.UTC)},
		{"2024-01-01T12:30+01:00", time.Date(2024, 1, 1, 11, 30, 0, 0, time.UTC)},
		{"2024-01-01T12:30+010028", time.Date(2024, 1, 1, 11, 29, 32, 0, time.UTC)},
		{"2024-01-01T12:30+01:00:28", time.Date(2024, 1, 1, 11, 29, 32, 0, time.UTC)},
	} {
		t.Run(tc.value, func(t *testing.T) {
			got, err := arrow.TimestampFromString(tc.value, arrow.Second)
			require.NoError(t, err)
			assert.Equal(t, arrow.Timestamp(tc.want.Unix()), got)
		})
	}
}
