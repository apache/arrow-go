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

package metadata_test

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestByteArrayStatisticsSizeLimit(t *testing.T) {
	descr := schema.NewColumn(schema.NewByteArrayNode("value", parquet.Repetitions.Optional, -1), 1, 0)
	for _, tc := range []struct {
		name   string
		limit  int64
		values []parquet.ByteArray
	}{
		{"recover both extrema", 2, []parquet.ByteArray{[]byte("mmX"), []byte("a"), []byte("z")}},
		{"equal prefix", 2, []parquet.ByteArray{[]byte("aaX"), []byte("aa")}},
		{"update clipped extrema", 2, []parquet.ByteArray{[]byte("aaX"), []byte("zzX"), []byte("bb")}},
		{"complete then clipped", 2, []parquet.ByteArray{[]byte("aa"), []byte("aaX")}},
		{"different clipped suffixes", 2, []parquet.ByteArray{[]byte("aaZ"), []byte("aaA"), []byte("ab")}},
		{"shorter prefix", 2, []parquet.ByteArray{[]byte("aaX"), []byte("a"), []byte("ab")}},
		{"binary order", 2, []parquet.ByteArray{{0, 255, 1}, {0, 255}, {255}}},
		{"empty and null", 2, []parquet.ByteArray{nil, {}, []byte("aaX")}},
		{"null only", 2, []parquet.ByteArray{nil, nil}},
		{"zero limit", 0, []parquet.ByteArray{[]byte("a"), {}}},
		{"negative limit", -1, []parquet.ByteArray{[]byte("aaX"), []byte("zzX")}},
		{"default boundary", 4096, []parquet.ByteArray{bytes.Repeat([]byte("a"), 4096), bytes.Repeat([]byte("a"), 4097)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reference := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.ByteArrayStatistics)
			for _, value := range tc.values {
				if value == nil {
					reference.Update(nil, 1)
				} else {
					reference.Update([]parquet.ByteArray{value}, 0)
				}
			}
			want, err := reference.Encode()
			require.NoError(t, err)
			if tc.limit >= 0 {
				want.ApplyStatSizeLimits(int(tc.limit))
			}
			page := metadata.NewStatisticsWithSizeLimit(descr, memory.DefaultAllocator, tc.limit).(*metadata.ByteArrayStatistics)
			for _, merge := range []bool{false, true} {
				stats := metadata.NewStatisticsWithSizeLimit(descr, memory.DefaultAllocator, tc.limit).(*metadata.ByteArrayStatistics)
				for _, value := range tc.values {
					target := stats
					if merge {
						page.Reset()
						target = page
					}
					if value == nil {
						target.Update(nil, 1)
					} else {
						target.Update([]parquet.ByteArray{value}, 0)
					}
					if merge {
						stats.Merge(page)
					}
				}
				got, err := stats.Encode()
				require.NoError(t, err)
				require.Equal(t, want, got, "merge=%v", merge)
				require.Equal(t, reference.NumValues(), stats.NumValues())
				require.Equal(t, got.HasMin && got.HasMax, stats.HasMinMax())
				if reference.HasMinMax() {
					require.Equal(t, got.Min, []byte(stats.Min()))
					require.Equal(t, got.Max, []byte(stats.Max()))
				}
				require.Equal(t, got.Min, stats.EncodeMin())
				require.Equal(t, got.Max, stats.EncodeMax())
			}
		})
	}
}

func TestByteArrayStatisticsSizeLimitUpdatePaths(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	descr := schema.NewColumn(schema.NewByteArrayNode("value", parquet.Repetitions.Optional, -1), 1, 0)
	stats := metadata.NewStatisticsWithSizeLimit(descr, mem, 2).(*metadata.ByteArrayStatistics)
	input := []byte("aaX")
	stats.UpdateSpaced([]parquet.ByteArray{nil, input}, []byte{2}, 0, 1)
	copy(input, "zzZ")
	require.Nil(t, stats.Min())
	require.Nil(t, stats.Max())
	stats.Update([]parquet.ByteArray{[]byte("bb")}, 0)
	encoded, err := stats.Encode()
	require.NoError(t, err)
	require.False(t, encoded.HasMin)
	require.Equal(t, []byte("bb"), encoded.Max)
	require.EqualValues(t, 1, encoded.NullCount)

	stats.Reset()
	b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
	b.AppendValues([][]byte{[]byte("unused"), []byte("aaX"), nil, []byte("aa")}, []bool{true, true, false, true})
	arr := b.NewArray()
	b.Release()
	sliced := array.NewSlice(arr, 1, 4)
	require.NoError(t, stats.UpdateFromArrow(sliced, true))
	sliced.Release()
	arr.Release()
	encoded, err = stats.Encode()
	require.NoError(t, err)
	require.Equal(t, []byte("aa"), encoded.Min)
	require.False(t, encoded.HasMax)
	require.EqualValues(t, 1, encoded.NullCount)
	require.EqualValues(t, 2, stats.NumValues())

	stats.Reset()
	stats.Update([]parquet.ByteArray{[]byte("a"), []byte("z")}, 0)
	require.True(t, stats.HasMinMax())
	unlimited := metadata.NewStatistics(descr, mem).(*metadata.ByteArrayStatistics)
	require.Panics(t, func() { stats.Merge(unlimited) })

	node := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("decimal", parquet.Repetitions.Required,
		schema.NewDecimalLogicalType(6, 0), parquet.Types.ByteArray, -1, -1))
	signed := metadata.NewStatisticsWithSizeLimit(schema.NewColumn(node, 0, 0), mem, 1).(*metadata.ByteArrayStatistics)
	signed.Update([]parquet.ByteArray{{1, 0}, {2}}, 0)
	require.Equal(t, parquet.ByteArray{1, 0}, signed.Max())
	// Equivalent signed values can have different encodings: min keeps the last
	// encoding, while max keeps the first.
	for _, values := range [][2]parquet.ByteArray{
		{{0, 1}, {1}},
		{{1}, {0, 1}},
		{{255, 128}, {128}},
		{{128}, {255, 128}},
	} {
		signed.Reset()
		signed.Update([]parquet.ByteArray{values[0]}, 0)
		signed.Update([]parquet.ByteArray{values[1]}, 0)
		require.Equal(t, values[1], signed.Min())
		require.Equal(t, values[0], signed.Max())
		encoded, err := signed.Encode()
		require.NoError(t, err)
		encoded.ApplyStatSizeLimits(1)
		require.Equal(t, len(values[1]) <= 1, encoded.HasMin)
		require.Equal(t, len(values[0]) <= 1, encoded.HasMax)
	}
}

func TestByteArrayStatisticsSizeLimitEquality(t *testing.T) {
	descr := schema.NewColumn(schema.NewByteArrayNode("value", parquet.Repetitions.Required, -1), 0, 0)
	left := metadata.NewStatisticsWithSizeLimit(descr, nil, 2).(*metadata.ByteArrayStatistics)
	left.Update([]parquet.ByteArray{[]byte("aaX")}, 0)
	for _, tc := range []struct {
		value string
		equal bool
	}{
		{"aaY", true},
		{"bbX", false},
		{"aa", false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			right := metadata.NewStatisticsWithSizeLimit(descr, nil, 2).(*metadata.ByteArrayStatistics)
			right.Update([]parquet.ByteArray{[]byte(tc.value)}, 0)
			require.Equal(t, tc.equal, left.MinMaxEqual(right))
			require.Equal(t, tc.equal, left.Equals(right))
		})
	}
}

func FuzzByteArrayStatisticsSizeLimit(f *testing.F) {
	f.Add([]byte("aaX"), []byte("zzX"), []byte("bb"), uint8(2))
	f.Add([]byte("aaX"), []byte("aa"), []byte("a"), uint8(2))
	f.Add([]byte{}, []byte{0}, []byte{255, 0}, uint8(0))
	descr := schema.NewColumn(schema.NewByteArrayNode("value", parquet.Repetitions.Required, -1), 0, 0)
	f.Fuzz(func(t *testing.T, a, b, c []byte, limit uint8) {
		values := []parquet.ByteArray{a, b, c}
		for i, value := range values {
			if value == nil {
				values[i] = parquet.ByteArray{}
			}
		}
		full := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.ByteArrayStatistics)
		full.Update(values, 0)
		want, err := full.Encode()
		require.NoError(t, err)
		want.ApplyStatSizeLimits(int(limit))
		for split := 0; split <= len(values); split++ {
			left := metadata.NewStatisticsWithSizeLimit(descr, memory.DefaultAllocator, int64(limit)).(*metadata.ByteArrayStatistics)
			right := metadata.NewStatisticsWithSizeLimit(descr, memory.DefaultAllocator, int64(limit)).(*metadata.ByteArrayStatistics)
			left.Update(values[:split], 0)
			right.Update(values[split:], 0)
			left.Merge(right)
			got, err := left.Encode()
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	})
}

func BenchmarkByteArrayStatisticsSizeLimit(b *testing.B) {
	descr := schema.NewColumn(schema.NewByteArrayNode("value", parquet.Repetitions.Required, -1), 0, 0)
	for _, size := range []int{64, 4096, 1 << 20} {
		values := []parquet.ByteArray{bytes.Repeat([]byte("a"), size)}
		for _, limit := range []int64{-1, 4096} {
			b.Run(fmt.Sprintf("bytes=%d/limit=%d", size, limit), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					stats := metadata.NewStatisticsWithSizeLimit(descr, memory.DefaultAllocator, limit).(*metadata.ByteArrayStatistics)
					stats.Update(values, 0)
					_, err := stats.Encode()
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

// NOTE(zeroshade): tests will be added and updated after merging the "file" package
// since the tests that I wrote relied on the file writer/reader for ease of use.

func newFloat16Node(name string, rep parquet.Repetition, fieldID int32) *schema.PrimitiveNode {
	return schema.MustPrimitive(schema.NewPrimitiveNodeLogical(name, rep, schema.Float16LogicalType{}, parquet.Types.FixedLenByteArray, 2, fieldID))
}

func TestCheckNaNs(t *testing.T) {
	const (
		numvals = 8
		min     = -4.0
		max     = 3.0
	)
	var (
		nan                              = math.NaN()
		f16Min parquet.FixedLenByteArray = float16.New(float32(min)).ToLEBytes()
		f16Max parquet.FixedLenByteArray = float16.New(float32(max)).ToLEBytes()
	)

	allNans := []float64{nan, nan, nan, nan, nan, nan, nan, nan}
	allNansf32 := make([]float32, numvals)
	allNansf16 := make([]parquet.FixedLenByteArray, numvals)
	for idx, v := range allNans {
		allNansf32[idx] = float32(v)
		allNansf16[idx] = float16.New(float32(v)).ToLEBytes()
	}

	someNans := []float64{nan, max, -3.0, -1.0, nan, 2.0, min, nan}
	someNansf32 := make([]float32, numvals)
	someNansf16 := make([]parquet.FixedLenByteArray, numvals)
	for idx, v := range someNans {
		someNansf32[idx] = float32(v)
		someNansf16[idx] = float16.New(float32(v)).ToLEBytes()
	}

	validBitmap := []byte{0x7F}       // 0b01111111
	validBitmapNoNaNs := []byte{0x6E} // 0b01101110

	assertUnsetMinMax := func(stats metadata.TypedStatistics, values interface{}, bitmap []byte) {
		if bitmap == nil {
			switch s := stats.(type) {
			case *metadata.Float32Statistics:
				s.Update(values.([]float32), 0)
			case *metadata.Float64Statistics:
				s.Update(values.([]float64), 0)
			case *metadata.Float16Statistics:
				s.Update(values.([]parquet.FixedLenByteArray), 0)
			}
			assert.False(t, stats.HasMinMax())
		} else {
			nvalues := reflect.ValueOf(values).Len()
			nullCount := bitutil.CountSetBits(bitmap, 0, nvalues)
			switch s := stats.(type) {
			case *metadata.Float32Statistics:
				s.UpdateSpaced(values.([]float32), bitmap, 0, int64(nullCount))
			case *metadata.Float64Statistics:
				s.UpdateSpaced(values.([]float64), bitmap, 0, int64(nullCount))
			case *metadata.Float16Statistics:
				s.UpdateSpaced(values.([]parquet.FixedLenByteArray), bitmap, 0, int64(nullCount))
			}
			assert.False(t, stats.HasMinMax())
		}
	}

	assertMinMaxAre := func(stats metadata.TypedStatistics, values interface{}, expectedMin, expectedMax interface{}) {
		switch s := stats.(type) {
		case *metadata.Float32Statistics:
			s.Update(values.([]float32), 0)
			assert.True(t, stats.HasMinMax())
			assert.Equal(t, expectedMin, s.Min())
			assert.Equal(t, expectedMax, s.Max())
		case *metadata.Float64Statistics:
			s.Update(values.([]float64), 0)
			assert.True(t, stats.HasMinMax())
			assert.Equal(t, expectedMin, s.Min())
			assert.Equal(t, expectedMax, s.Max())
		case *metadata.Float16Statistics:
			s.Update(values.([]parquet.FixedLenByteArray), 0)
			assert.True(t, stats.HasMinMax())
			assert.Equal(t, expectedMin, s.Min())
			assert.Equal(t, expectedMax, s.Max())
		}
	}

	assertMinMaxAreSpaced := func(stats metadata.TypedStatistics, values interface{}, bitmap []byte, expectedMin, expectedMax interface{}) {
		nvalues := reflect.ValueOf(values).Len()
		nullCount := bitutil.CountSetBits(bitmap, 0, nvalues)
		switch s := stats.(type) {
		case *metadata.Float32Statistics:
			s.UpdateSpaced(values.([]float32), bitmap, 0, int64(nullCount))
			assert.True(t, s.HasMinMax())
			assert.Equal(t, expectedMin, s.Min())
			assert.Equal(t, expectedMax, s.Max())
		case *metadata.Float64Statistics:
			s.UpdateSpaced(values.([]float64), bitmap, 0, int64(nullCount))
			assert.True(t, s.HasMinMax())
			assert.Equal(t, expectedMin, s.Min())
			assert.Equal(t, expectedMax, s.Max())
		case *metadata.Float16Statistics:
			s.UpdateSpaced(values.([]parquet.FixedLenByteArray), bitmap, 0, int64(nullCount))
			assert.True(t, s.HasMinMax())
			assert.Equal(t, expectedMin, s.Min())
			assert.Equal(t, expectedMax, s.Max())
		}
	}

	f32Col := schema.NewColumn(schema.NewFloat32Node("f", parquet.Repetitions.Optional, -1), 1, 1)
	f64Col := schema.NewColumn(schema.NewFloat64Node("f", parquet.Repetitions.Optional, -1), 1, 1)
	f16Col := schema.NewColumn(newFloat16Node("f", parquet.Repetitions.Required, -1), 1, 1)
	// test values
	someNanStats := metadata.NewStatistics(f64Col, memory.DefaultAllocator)
	someNanStatsf32 := metadata.NewStatistics(f32Col, memory.DefaultAllocator)
	someNanStatsf16 := metadata.NewStatistics(f16Col, memory.DefaultAllocator)
	// ingesting only nans should not yield a min or max
	assertUnsetMinMax(someNanStats, allNans, nil)
	assertUnsetMinMax(someNanStatsf32, allNansf32, nil)
	assertUnsetMinMax(someNanStatsf16, allNansf16, nil)
	// ingesting a mix should yield a valid min/max
	assertMinMaxAre(someNanStats, someNans, min, max)
	assertMinMaxAre(someNanStatsf32, someNansf32, float32(min), float32(max))
	assertMinMaxAre(someNanStatsf16, someNansf16, f16Min, f16Max)
	// ingesting only nans after a valid min/max should have no effect
	assertMinMaxAre(someNanStats, allNans, min, max)
	assertMinMaxAre(someNanStatsf32, allNansf32, float32(min), float32(max))
	assertMinMaxAre(someNanStatsf16, allNansf16, f16Min, f16Max)

	someNanStats = metadata.NewStatistics(f64Col, memory.DefaultAllocator)
	someNanStatsf32 = metadata.NewStatistics(f32Col, memory.DefaultAllocator)
	someNanStatsf16 = metadata.NewStatistics(f16Col, memory.DefaultAllocator)
	assertUnsetMinMax(someNanStats, allNans, validBitmap)
	assertUnsetMinMax(someNanStatsf32, allNansf32, validBitmap)
	assertUnsetMinMax(someNanStatsf16, allNansf16, validBitmap)
	// nans should not pollute min/max when excluded via null bitmap
	assertMinMaxAreSpaced(someNanStats, someNans, validBitmapNoNaNs, min, max)
	assertMinMaxAreSpaced(someNanStatsf32, someNansf32, validBitmapNoNaNs, float32(min), float32(max))
	assertMinMaxAreSpaced(someNanStatsf16, someNansf16, validBitmapNoNaNs, f16Min, f16Max)
	// ingesting nans with a null bitmap should not change the result
	assertMinMaxAreSpaced(someNanStats, someNans, validBitmap, min, max)
	assertMinMaxAreSpaced(someNanStatsf32, someNansf32, validBitmap, float32(min), float32(max))
	assertMinMaxAreSpaced(someNanStatsf16, someNansf16, validBitmap, f16Min, f16Max)
}

func TestFloatingPointInfinityStatistics(t *testing.T) {
	f32Col := schema.NewColumn(schema.NewFloat32Node("f32", parquet.Repetitions.Required, -1), 0, 0)
	f64Col := schema.NewColumn(schema.NewFloat64Node("f64", parquet.Repetitions.Required, -1), 0, 0)
	f16Col := schema.NewColumn(newFloat16Node("f16", parquet.Repetitions.Required, -1), 0, 0)

	t.Run("float32", func(t *testing.T) {
		for _, value := range []float32{float32(math.Inf(1)), float32(math.Inf(-1))} {
			stats := metadata.NewStatistics(f32Col, memory.DefaultAllocator).(*metadata.Float32Statistics)
			stats.Update([]float32{value, value}, 0)
			require.True(t, stats.HasMinMax())
			assert.Equal(t, value, stats.Min())
			assert.Equal(t, value, stats.Max())
		}
	})

	t.Run("float64", func(t *testing.T) {
		for _, value := range []float64{math.Inf(1), math.Inf(-1)} {
			stats := metadata.NewStatistics(f64Col, memory.DefaultAllocator).(*metadata.Float64Statistics)
			stats.Update([]float64{value, value}, 0)
			require.True(t, stats.HasMinMax())
			assert.Equal(t, value, stats.Min())
			assert.Equal(t, value, stats.Max())
		}
	})

	t.Run("float16", func(t *testing.T) {
		for _, value := range []float16.Num{float16.Inf(), float16.Inf().Negate()} {
			stats := metadata.NewStatistics(f16Col, memory.DefaultAllocator).(*metadata.Float16Statistics)
			stats.Update([]parquet.FixedLenByteArray{value.ToLEBytes(), value.ToLEBytes()}, 0)
			require.True(t, stats.HasMinMax())
			assert.True(t, value.Equal(float16.FromLEBytes(stats.Min())))
			assert.True(t, value.Equal(float16.FromLEBytes(stats.Max())))
		}
	})
}

func TestCheckNegativeZeroStats(t *testing.T) {
	assertMinMaxZeroesSign := func(stats metadata.TypedStatistics, values interface{}) {
		switch s := stats.(type) {
		case *metadata.Float32Statistics:
			s.Update(values.([]float32), 0)
			assert.True(t, s.HasMinMax())
			var zero float32
			assert.Equal(t, zero, s.Min())
			assert.True(t, math.Signbit(float64(s.Min())))
			assert.Equal(t, zero, s.Max())
			assert.False(t, math.Signbit(float64(s.Max())))
		case *metadata.Float64Statistics:
			s.Update(values.([]float64), 0)
			assert.True(t, s.HasMinMax())
			var zero float64
			assert.Equal(t, zero, s.Min())
			assert.True(t, math.Signbit(s.Min()))
			assert.Equal(t, zero, s.Max())
			assert.False(t, math.Signbit(s.Max()))
		case *metadata.Float16Statistics:
			s.Update(values.([]parquet.FixedLenByteArray), 0)
			assert.True(t, s.HasMinMax())
			var zero float64
			min := float64(float16.FromLEBytes(s.Min()).Float32())
			max := float64(float16.FromLEBytes(s.Max()).Float32())
			assert.Equal(t, zero, min)
			assert.True(t, math.Signbit(min))
			assert.Equal(t, zero, max)
			assert.False(t, math.Signbit(max))
		}
	}

	fcol := schema.NewColumn(schema.NewFloat32Node("f", parquet.Repetitions.Optional, -1), 1, 1)
	dcol := schema.NewColumn(schema.NewFloat64Node("d", parquet.Repetitions.Optional, -1), 1, 1)
	hcol := schema.NewColumn(newFloat16Node("h", parquet.Repetitions.Optional, -1), 1, 1)

	var f32zero float32
	var f64zero float64
	var f16PosZero parquet.FixedLenByteArray = float16.New(+f32zero).ToLEBytes()
	var f16NegZero parquet.FixedLenByteArray = float16.New(-f32zero).ToLEBytes()

	assert.False(t, float16.FromLEBytes(f16PosZero).Signbit())
	assert.True(t, float16.FromLEBytes(f16NegZero).Signbit())
	{
		fstats := metadata.NewStatistics(fcol, memory.DefaultAllocator)
		dstats := metadata.NewStatistics(dcol, memory.DefaultAllocator)
		hstats := metadata.NewStatistics(hcol, memory.DefaultAllocator)
		assertMinMaxZeroesSign(fstats, []float32{-f32zero, f32zero})
		assertMinMaxZeroesSign(dstats, []float64{-f64zero, f64zero})
		assertMinMaxZeroesSign(hstats, []parquet.FixedLenByteArray{f16NegZero, f16PosZero})
	}
	{
		fstats := metadata.NewStatistics(fcol, memory.DefaultAllocator)
		dstats := metadata.NewStatistics(dcol, memory.DefaultAllocator)
		hstats := metadata.NewStatistics(hcol, memory.DefaultAllocator)
		assertMinMaxZeroesSign(fstats, []float32{f32zero, -f32zero})
		assertMinMaxZeroesSign(dstats, []float64{f64zero, -f64zero})
		assertMinMaxZeroesSign(hstats, []parquet.FixedLenByteArray{f16PosZero, f16NegZero})
	}
	{
		fstats := metadata.NewStatistics(fcol, memory.DefaultAllocator)
		dstats := metadata.NewStatistics(dcol, memory.DefaultAllocator)
		hstats := metadata.NewStatistics(hcol, memory.DefaultAllocator)
		assertMinMaxZeroesSign(fstats, []float32{-f32zero, -f32zero})
		assertMinMaxZeroesSign(dstats, []float64{-f64zero, -f64zero})
		assertMinMaxZeroesSign(hstats, []parquet.FixedLenByteArray{f16NegZero, f16NegZero})
	}
	{
		fstats := metadata.NewStatistics(fcol, memory.DefaultAllocator)
		dstats := metadata.NewStatistics(dcol, memory.DefaultAllocator)
		hstats := metadata.NewStatistics(hcol, memory.DefaultAllocator)
		assertMinMaxZeroesSign(fstats, []float32{f32zero, f32zero})
		assertMinMaxZeroesSign(dstats, []float64{f64zero, f64zero})
		assertMinMaxZeroesSign(hstats, []parquet.FixedLenByteArray{f16PosZero, f16PosZero})
	}
}

func TestBooleanStatisticsEncoding(t *testing.T) {
	n := schema.NewBooleanNode("boolean", parquet.Repetitions.Required, -1)
	descr := schema.NewColumn(n, 0, 0)
	s := metadata.NewStatistics(descr, nil)
	bs := s.(*metadata.BooleanStatistics)
	bs.SetMinMax(false, true)
	maxEnc := bs.EncodeMax()
	minEnc := bs.EncodeMin()
	assert.Equal(t, []byte{1}, maxEnc)
	assert.Equal(t, []byte{0}, minEnc)
}

func TestUnsignedDefaultStats(t *testing.T) {
	// testing issue github.com/apache/arrow-go/issues/209
	// stats for unsigned columns should not have invalid min values
	{
		n, err := schema.NewPrimitiveNodeLogical("uint16", parquet.Repetitions.Optional,
			schema.NewIntLogicalType(16, false), parquet.Types.Int32, 4, -1)
		require.NoError(t, err)
		descr := schema.NewColumn(n, 1, 0)
		s := metadata.NewStatistics(descr, nil).(*metadata.Int32Statistics)
		s.UpdateSpaced([]int32{0}, []byte{1}, 0, 0)

		minv, maxv := s.Min(), s.Max()
		assert.Zero(t, minv)
		assert.Zero(t, maxv)
	}
	{
		n, err := schema.NewPrimitiveNodeLogical("uint64", parquet.Repetitions.Optional,
			schema.NewIntLogicalType(64, false), parquet.Types.Int64, 4, -1)
		require.NoError(t, err)
		descr := schema.NewColumn(n, 1, 0)
		s := metadata.NewStatistics(descr, nil).(*metadata.Int64Statistics)
		s.UpdateSpaced([]int64{0}, []byte{1}, 0, 0)

		minv, maxv := s.Min(), s.Max()
		assert.Zero(t, minv)
		assert.Zero(t, maxv)
	}
}

func TestBooleanStatisticsUpdateFromBitmap(t *testing.T) {
	mem := memory.DefaultAllocator
	node, err := schema.NewPrimitiveNode("test", parquet.Repetitions.Required, parquet.Types.Boolean, 0, 0)
	require.NoError(t, err)
	descr := schema.NewColumn(node, 0, 0)

	t.Run("all true bits", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		bitmap := []byte{0xFF, 0xFF} // all bits set
		numValues := int64(16)

		stats.UpdateFromBitmap(bitmap, 0, numValues, 0)

		assert.True(t, stats.HasMinMax())
		assert.Equal(t, true, stats.Min(), "min should be true when all bits are true")
		assert.Equal(t, true, stats.Max(), "max should be true when all bits are true")
		assert.Equal(t, numValues, stats.NumValues())
		assert.Equal(t, int64(0), stats.NullCount())
	})

	t.Run("all false bits", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		bitmap := []byte{0x00, 0x00} // all bits clear
		numValues := int64(16)

		stats.UpdateFromBitmap(bitmap, 0, numValues, 0)

		assert.True(t, stats.HasMinMax())
		assert.Equal(t, false, stats.Min(), "min should be false when all bits are false")
		assert.Equal(t, false, stats.Max(), "max should be false when all bits are false")
		assert.Equal(t, numValues, stats.NumValues())
		assert.Equal(t, int64(0), stats.NullCount())
	})

	t.Run("mixed true and false", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		bitmap := []byte{0b10101010} // alternating bits
		numValues := int64(8)

		stats.UpdateFromBitmap(bitmap, 0, numValues, 0)

		assert.True(t, stats.HasMinMax())
		assert.Equal(t, false, stats.Min(), "min should be false with mixed bits")
		assert.Equal(t, true, stats.Max(), "max should be true with mixed bits")
		assert.Equal(t, numValues, stats.NumValues())
	})

	t.Run("unaligned offset", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		// Bitmap: [0,0,0,1,1,0,1,0, 1,1,...]
		bitmap := make([]byte, 2)
		bitutil.SetBit(bitmap, 3)
		bitutil.SetBit(bitmap, 4)
		bitutil.SetBit(bitmap, 6)
		bitutil.SetBit(bitmap, 8)
		bitutil.SetBit(bitmap, 9)

		// Read 5 bits starting from offset 3: [1,1,0,1,0] -> has both true and false
		offset := int64(3)
		numValues := int64(5)

		stats.UpdateFromBitmap(bitmap, offset, numValues, 0)

		assert.True(t, stats.HasMinMax())
		assert.Equal(t, false, stats.Min(), "should find false bit")
		assert.Equal(t, true, stats.Max(), "should find true bit")
		assert.Equal(t, numValues, stats.NumValues())
	})

	t.Run("with nulls", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		bitmap := []byte{0xFF}
		numValues := int64(8)
		numNulls := int64(3)

		stats.UpdateFromBitmap(bitmap, 0, numValues, numNulls)

		assert.Equal(t, numValues, stats.NumValues())
		assert.Equal(t, numNulls, stats.NullCount())
	})

	t.Run("multiple updates", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)

		// First update: all true
		bitmap1 := []byte{0xFF}
		stats.UpdateFromBitmap(bitmap1, 0, 8, 0)
		assert.Equal(t, true, stats.Min())
		assert.Equal(t, true, stats.Max())

		// Second update: has false - should update min
		bitmap2 := []byte{0x00}
		stats.UpdateFromBitmap(bitmap2, 0, 8, 0)
		assert.Equal(t, false, stats.Min(), "min should update to false")
		assert.Equal(t, true, stats.Max(), "max should remain true")
		assert.Equal(t, int64(16), stats.NumValues())
	})

	t.Run("early exit optimization", func(t *testing.T) {
		// Create a large bitmap with both true and false in first few bits
		stats := metadata.NewBooleanStatistics(descr, mem)
		numValues := int64(10000)
		bitmap := make([]byte, bitutil.BytesForBits(numValues))

		// Set first bit to true, second to false (early exit should trigger)
		bitutil.SetBit(bitmap, 0) // true
		// bit 1 is false

		stats.UpdateFromBitmap(bitmap, 0, numValues, 0)

		assert.Equal(t, false, stats.Min())
		assert.Equal(t, true, stats.Max())
	})

	t.Run("consistency with Update method", func(t *testing.T) {
		// Verify UpdateFromBitmap produces same results as Update with []bool
		testCases := []struct {
			name   string
			bitmap []byte
			offset int64
			count  int64
		}{
			{"all_true", []byte{0xFF}, 0, 8},
			{"all_false", []byte{0x00}, 0, 8},
			{"mixed", []byte{0b10110010}, 0, 8},
			{"unaligned", []byte{0xFF, 0x00}, 3, 10},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				stats1 := metadata.NewBooleanStatistics(descr, mem)
				stats2 := metadata.NewBooleanStatistics(descr, mem)

				// Update using bitmap
				stats1.UpdateFromBitmap(tc.bitmap, tc.offset, tc.count, 0)

				// Update using []bool
				bools := make([]bool, tc.count)
				for i := int64(0); i < tc.count; i++ {
					bools[i] = bitutil.BitIsSet(tc.bitmap, int(tc.offset+i))
				}
				stats2.Update(bools, 0)

				// Both should produce same results
				assert.Equal(t, stats2.Min(), stats1.Min(), "min mismatch")
				assert.Equal(t, stats2.Max(), stats1.Max(), "max mismatch")
				assert.Equal(t, stats2.NumValues(), stats1.NumValues(), "numValues mismatch")
			})
		}
	})
}

func TestBooleanStatisticsUpdateFromBitmapSpaced(t *testing.T) {
	mem := memory.DefaultAllocator
	node, err := schema.NewPrimitiveNode("test", parquet.Repetitions.Optional, parquet.Types.Boolean, 0, 0)
	require.NoError(t, err)
	descr := schema.NewColumn(node, 0, 0)

	t.Run("all valid bits", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		bitmap := []byte{0b10101010} // data: alternating
		validBits := []byte{0xFF}    // all valid
		numValues := int64(8)

		stats.UpdateFromBitmapSpaced(bitmap, 0, numValues, validBits, 0, 0)

		assert.True(t, stats.HasMinMax())
		assert.Equal(t, false, stats.Min())
		assert.Equal(t, true, stats.Max())
		assert.Equal(t, numValues, stats.NumValues())
	})

	t.Run("some null values", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		// Data bitmap: [1,1,1,1,0,0,0,0]
		bitmap := []byte{0b00001111}
		// Valid bits: [1,0,1,0,1,0,1,0] - only positions 0,2,4,6 are valid
		validBits := []byte{0b01010101}
		numValues := int64(8)
		numNulls := int64(4)

		stats.UpdateFromBitmapSpaced(bitmap, 0, numValues, validBits, 0, numNulls)

		assert.True(t, stats.HasMinMax())
		// Valid positions are 0,2,4,6 with data bits: 1,1,0,0
		assert.Equal(t, false, stats.Min(), "should find false at position 4 or 6")
		assert.Equal(t, true, stats.Max(), "should find true at position 0 or 2")
		assert.Equal(t, int64(4), stats.NumValues(), "should count only valid values")
		assert.Equal(t, numNulls, stats.NullCount())
	})

	t.Run("all null values", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		bitmap := []byte{0xFF}
		validBits := []byte{0x00} // all null
		numValues := int64(8)

		stats.UpdateFromBitmapSpaced(bitmap, 0, numValues, validBits, 0, numValues)

		assert.False(t, stats.HasMinMax(), "should not have min/max with all nulls")
		assert.Equal(t, int64(0), stats.NumValues())
		assert.Equal(t, numValues, stats.NullCount())
	})

	t.Run("unaligned offsets", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		// Create larger bitmaps with offset
		bitmap := make([]byte, 3)
		validBits := make([]byte, 3)

		// Set some data bits starting from offset 5
		bitutil.SetBit(bitmap, 5) // true
		bitutil.SetBit(bitmap, 6) // true
		// bit 7 = false
		bitutil.SetBit(bitmap, 8) // true
		// bit 9 = false

		// Set valid bits (skip position 6)
		bitutil.SetBit(validBits, 5)
		// bit 6 is null
		bitutil.SetBit(validBits, 7)
		bitutil.SetBit(validBits, 8)
		bitutil.SetBit(validBits, 9)

		stats.UpdateFromBitmapSpaced(bitmap, 5, 5, validBits, 5, 1)

		assert.True(t, stats.HasMinMax())
		// Valid positions: 5(true), 7(false), 8(true), 9(false)
		assert.Equal(t, false, stats.Min())
		assert.Equal(t, true, stats.Max())
		assert.Equal(t, int64(4), stats.NumValues())
	})

	t.Run("only true values valid", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		// Data: [1,1,1,1,0,0,0,0]
		bitmap := []byte{0b00001111}
		// Valid: only first 4 bits (all true in data)
		validBits := []byte{0b00001111}

		stats.UpdateFromBitmapSpaced(bitmap, 0, 8, validBits, 0, 4)

		assert.True(t, stats.HasMinMax())
		assert.Equal(t, true, stats.Min(), "only true values are valid")
		assert.Equal(t, true, stats.Max())
	})

	t.Run("only false values valid", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)
		// Data: [1,1,1,1,0,0,0,0]
		bitmap := []byte{0b00001111}
		// Valid: only last 4 bits (all false in data)
		validBits := []byte{0b11110000}

		stats.UpdateFromBitmapSpaced(bitmap, 0, 8, validBits, 0, 4)

		assert.True(t, stats.HasMinMax())
		assert.Equal(t, false, stats.Min(), "only false values are valid")
		assert.Equal(t, false, stats.Max())
	})

	t.Run("consistency with UpdateSpaced", func(t *testing.T) {
		// Verify UpdateFromBitmapSpaced produces same results as UpdateSpaced with []bool
		bitmap := []byte{0b10110010}
		validBits := []byte{0b11010110}
		numValues := int64(8)
		numNulls := int64(3)

		stats1 := metadata.NewBooleanStatistics(descr, mem)
		stats2 := metadata.NewBooleanStatistics(descr, mem)

		// Update using bitmap
		stats1.UpdateFromBitmapSpaced(bitmap, 0, numValues, validBits, 0, numNulls)

		// Update using []bool
		bools := make([]bool, numValues)
		for i := int64(0); i < numValues; i++ {
			bools[i] = bitutil.BitIsSet(bitmap, int(i))
		}
		stats2.UpdateSpaced(bools, validBits, 0, numNulls)

		// Both should produce same results
		assert.Equal(t, stats2.HasMinMax(), stats1.HasMinMax())
		if stats1.HasMinMax() {
			assert.Equal(t, stats2.Min(), stats1.Min(), "min mismatch")
			assert.Equal(t, stats2.Max(), stats1.Max(), "max mismatch")
		}
		assert.Equal(t, stats2.NumValues(), stats1.NumValues(), "numValues mismatch")
		assert.Equal(t, stats2.NullCount(), stats1.NullCount(), "nullCount mismatch")
	})

	t.Run("multiple updates accumulate correctly", func(t *testing.T) {
		stats := metadata.NewBooleanStatistics(descr, mem)

		// First update: only true values
		bitmap1 := []byte{0xFF}
		validBits1 := []byte{0x0F} // first 4 valid
		stats.UpdateFromBitmapSpaced(bitmap1, 0, 8, validBits1, 0, 4)
		assert.Equal(t, true, stats.Min())
		assert.Equal(t, true, stats.Max())

		// Second update: has false values
		bitmap2 := []byte{0x00}
		validBits2 := []byte{0xF0} // last 4 valid
		stats.UpdateFromBitmapSpaced(bitmap2, 0, 8, validBits2, 0, 4)

		assert.Equal(t, false, stats.Min(), "should update to include false")
		assert.Equal(t, true, stats.Max())
		assert.Equal(t, int64(8), stats.NumValues())
		assert.Equal(t, int64(8), stats.NullCount())
	})
}

func TestNewStatisticsDistinctCountUnset(t *testing.T) {
	// Issue #806: factories must not pre-set hasDistinctCount, otherwise
	// Encode() emits distinct_count=0 for every column instead of leaving the
	// optional Thrift field absent. IncDistinct() is responsible for marking
	// it set when an actual distinct count is computed.
	mk := func(n *schema.PrimitiveNode) metadata.TypedStatistics {
		col := schema.NewColumn(n, 0, 0)
		return metadata.NewStatistics(col, memory.DefaultAllocator)
	}
	cases := []struct {
		name string
		s    metadata.TypedStatistics
	}{
		{"Int32", mk(schema.NewInt32Node("i32", parquet.Repetitions.Required, -1))},
		{"Int64", mk(schema.NewInt64Node("i64", parquet.Repetitions.Required, -1))},
		{"Float32", mk(schema.NewFloat32Node("f32", parquet.Repetitions.Required, -1))},
		{"Float64", mk(schema.NewFloat64Node("f64", parquet.Repetitions.Required, -1))},
		{"Boolean", mk(schema.NewBooleanNode("b", parquet.Repetitions.Required, -1))},
		{"ByteArray", mk(schema.NewByteArrayNode("ba", parquet.Repetitions.Required, -1))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.False(t, c.s.HasDistinctCount(), "fresh stats must not advertise a distinct count")
			enc, err := c.s.Encode()
			require.NoError(t, err)
			assert.False(t, enc.HasDistinctCount, "encoded stats must leave distinct_count unset until IncDistinct is called")

			c.s.IncDistinct(3)
			assert.True(t, c.s.HasDistinctCount())
			enc, err = c.s.Encode()
			require.NoError(t, err)
			assert.True(t, enc.HasDistinctCount)
			assert.Equal(t, int64(3), enc.DistinctCount)
		})
	}
}

// TestByteArrayStatisticsDoesNotAliasInput is a regression test for
// adbc-drivers/bigquery#229: ByteArrayStatistics stored the min/max as slices
// aliasing the caller's value buffer (e.g. an Arrow array value buffer) instead
// of copying the bytes. When a streaming writer released a batch before the
// statistics were serialized during Close, the lazily-accessed min/max pointed
// at freed memory and bytes.Compare in less() segfaulted. SetMinMax must copy
// the min/max into statistics-owned memory so they remain valid after the
// source buffer is released.
func TestByteArrayStatisticsDoesNotAliasInput(t *testing.T) {
	descr := schema.NewColumn(schema.NewByteArrayNode("ba", parquet.Repetitions.Required, -1), 0, 0)

	t.Run("Update copies min/max", func(t *testing.T) {
		stats := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.ByteArrayStatistics)

		buf := []byte("mmmmm")
		stats.Update([]parquet.ByteArray{parquet.ByteArray(buf)}, 0)
		require.True(t, stats.HasMinMax())
		require.Equal(t, "mmmmm", string(stats.Min()))
		require.Equal(t, "mmmmm", string(stats.Max()))

		// Simulate the source buffer being freed/reused after the batch is written.
		copy(buf, "zzzzz")
		assert.Equal(t, "mmmmm", string(stats.Min()), "min must not alias the input buffer")
		assert.Equal(t, "mmmmm", string(stats.Max()), "max must not alias the input buffer")
	})

	t.Run("stored min/max survive freeing a prior batch", func(t *testing.T) {
		// Mirrors the crash flow directly: batch N establishes min/max, its buffer
		// is released, then batch N+1's SetMinMax compares new values against the
		// stored (previously dangling) min/max via less().
		stats := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.ByteArrayStatistics)

		batch1 := []byte("aaazzz")
		stats.UpdateSpaced([]parquet.ByteArray{batch1[0:3], batch1[3:6]}, []byte{0x3}, 0, 0)
		require.Equal(t, "aaa", string(stats.Min()))
		require.Equal(t, "zzz", string(stats.Max()))

		// Batch 1's buffer is released and its memory reused for other data.
		copy(batch1, "######")

		batch2 := []byte("mmm")
		stats.UpdateSpaced([]parquet.ByteArray{parquet.ByteArray(batch2)}, []byte{0x1}, 0, 0)

		assert.Equal(t, "aaa", string(stats.Min()), "min from a released batch must survive")
		assert.Equal(t, "zzz", string(stats.Max()), "max from a released batch must survive")
	})

	t.Run("Merge copies min/max", func(t *testing.T) {
		src := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.ByteArrayStatistics)
		src.Update([]parquet.ByteArray{parquet.ByteArray("kkkkk")}, 0)

		dst := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.ByteArrayStatistics)
		dst.Merge(src)
		require.Equal(t, "kkkkk", string(dst.Min()))
		require.Equal(t, "kkkkk", string(dst.Max()))

		// Updating src overwrites its statistics-owned min/max buffers in place. If
		// Merge had aliased src's buffers instead of copying, this would corrupt dst.
		src.Update([]parquet.ByteArray{parquet.ByteArray("aaaaa"), parquet.ByteArray("zzzzz")}, 0)
		require.Equal(t, "aaaaa", string(src.Min()))
		require.Equal(t, "zzzzz", string(src.Max()))
		assert.Equal(t, "kkkkk", string(dst.Min()), "merged min must be independent of src")
		assert.Equal(t, "kkkkk", string(dst.Max()), "merged max must be independent of src")
	})

	t.Run("encoded min/max survive freeing the source", func(t *testing.T) {
		stats := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.ByteArrayStatistics)
		buf := []byte("hello")
		stats.Update([]parquet.ByteArray{parquet.ByteArray(buf)}, 0)

		copy(buf, "world")
		assert.Equal(t, []byte("hello"), stats.EncodeMin())
		assert.Equal(t, []byte("hello"), stats.EncodeMax())
	})
}

// TestFixedLenByteArrayStatisticsDoesNotAliasInput is the FIXED_LEN_BYTE_ARRAY
// counterpart to TestByteArrayStatisticsDoesNotAliasInput (adbc-drivers/bigquery#229).
func TestFixedLenByteArrayStatisticsDoesNotAliasInput(t *testing.T) {
	n, err := schema.NewPrimitiveNode("flba", parquet.Repetitions.Required, parquet.Types.FixedLenByteArray, -1, 3)
	require.NoError(t, err)
	descr := schema.NewColumn(n, 0, 0)

	stats := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.FixedLenByteArrayStatistics)

	buf := []byte("mmm")
	stats.Update([]parquet.FixedLenByteArray{parquet.FixedLenByteArray(buf)}, 0)
	require.True(t, stats.HasMinMax())
	require.Equal(t, "mmm", string(stats.Min()))
	require.Equal(t, "mmm", string(stats.Max()))

	// Simulate the source buffer being freed/reused after the batch is written.
	copy(buf, "zzz")
	assert.Equal(t, "mmm", string(stats.Min()), "min must not alias the input buffer")
	assert.Equal(t, "mmm", string(stats.Max()), "max must not alias the input buffer")
}

// TestFloat16StatisticsDoesNotAliasInput covers the FLOAT16 logical type, which
// is backed by parquet.FixedLenByteArray and shares the copy-on-store fix
// (adbc-drivers/bigquery#229).
func TestFloat16StatisticsDoesNotAliasInput(t *testing.T) {
	descr := schema.NewColumn(newFloat16Node("f16", parquet.Repetitions.Required, -1), 0, 0)
	stats := metadata.NewStatistics(descr, memory.DefaultAllocator).(*metadata.Float16Statistics)

	want := float16.New(1.5).ToLEBytes()
	mutable := float16.New(1.5).ToLEBytes()
	stats.Update([]parquet.FixedLenByteArray{parquet.FixedLenByteArray(mutable)}, 0)
	require.True(t, stats.HasMinMax())
	require.Equal(t, []byte(want), []byte(stats.Min()))

	// Overwrite the source buffer to model it being freed/reused after the batch.
	copy(mutable, float16.New(9.5).ToLEBytes())
	assert.Equal(t, []byte(want), []byte(stats.Min()), "min must not alias the input buffer")
	assert.Equal(t, []byte(want), []byte(stats.Max()), "max must not alias the input buffer")
}

// TestFixedLenByteArrayStatisticsUpdateFromArrowMax is a regression test for a
// separate pre-existing bug in FixedLenByteArray.UpdateFromArrow: it computed
// the running max against the running min instead of the running max, producing
// an incorrect maximum for FIXED_LEN_BYTE_ARRAY columns updated from Arrow.
func TestFixedLenByteArrayStatisticsUpdateFromArrowMax(t *testing.T) {
	mem := memory.DefaultAllocator
	n, err := schema.NewPrimitiveNode("flba", parquet.Repetitions.Required, parquet.Types.FixedLenByteArray, -1, 3)
	require.NoError(t, err)
	descr := schema.NewColumn(n, 0, 0)
	stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)

	bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 3})
	defer bldr.Release()
	for _, v := range []string{"bbb", "aaa", "ccc", "abc"} {
		bldr.Append([]byte(v))
	}
	arr := bldr.NewArray()
	defer arr.Release()

	require.NoError(t, stats.UpdateFromArrow(arr, true))
	require.True(t, stats.HasMinMax())
	assert.Equal(t, "aaa", string(stats.Min()))
	assert.Equal(t, "ccc", string(stats.Max()), "max must be computed against the running max, not the running min")
}

func TestByteArrayStatisticsUpdateFromArrowSkipsNullValueBytes(t *testing.T) {
	mem := memory.DefaultAllocator
	n, err := schema.NewPrimitiveNode("s", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	stats := metadata.NewStatistics(schema.NewColumn(n, 1, 0), mem).(*metadata.ByteArrayStatistics)

	// ["a", null], where the null slot still spans the byte "b"
	data := array.NewData(arrow.BinaryTypes.String, 2, []*memory.Buffer{
		memory.NewBufferBytes([]byte{0b01}),
		memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 2})),
		memory.NewBufferBytes([]byte("ab")),
	}, nil, 1, 0)
	defer data.Release()
	arr := array.MakeFromData(data)
	defer arr.Release()

	require.NoError(t, stats.UpdateFromArrow(arr, true))
	require.True(t, stats.HasMinMax())
	assert.Equal(t, "a", string(stats.Min()))
	assert.Equal(t, "a", string(stats.Max()))
}

type encodedStatProvider struct {
	min, max []byte
}

func (e *encodedStatProvider) GetMin() []byte           { return e.min }
func (e *encodedStatProvider) GetMax() []byte           { return e.max }
func (e *encodedStatProvider) GetNullCount() int64      { return 0 }
func (e *encodedStatProvider) GetDistinctCount() int64  { return 0 }
func (e *encodedStatProvider) IsSetMax() bool           { return e.max != nil }
func (e *encodedStatProvider) IsSetMin() bool           { return e.min != nil }
func (e *encodedStatProvider) IsSetNullCount() bool     { return false }
func (e *encodedStatProvider) IsSetDistinctCount() bool { return false }

func TestStatisticsFromEncodedNullCount(t *testing.T) {
	descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
	for _, tc := range []struct {
		name    string
		present bool
		count   int64
	}{
		{"absent", false, 0},
		{"zero", true, 0},
		{"positive", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded := metadata.EncodedStatistics{Signed: true}
			encoded.SetMin([]byte{3, 0, 0, 0}).SetMax([]byte{7, 0, 0, 0})
			if tc.present {
				encoded.SetNullCount(tc.count)
			}

			stats := metadata.NewStatisticsFromEncoded(descr, memory.DefaultAllocator, 2, encoded.ToThrift())
			assert.Equal(t, tc.present, stats.HasNullCount())
			assert.True(t, stats.HasMinMax())

			got, err := stats.Encode()
			require.NoError(t, err)
			assert.Equal(t, tc.present, got.ToThrift().IsSetNullCount())
			if tc.present {
				assert.Equal(t, tc.count, got.NullCount)
			}
		})
	}
}

func TestStatisticsEqualsNullCount(t *testing.T) {
	descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
	encoded := metadata.EncodedStatistics{Signed: true}
	encoded.SetMin([]byte{3, 0, 0, 0}).SetMax([]byte{7, 0, 0, 0})
	decode := func() *metadata.Int32Statistics {
		return metadata.NewInt32StatisticsFromEncoded(descr, memory.DefaultAllocator, 3, encoded.ToThrift())
	}

	missing := decode()
	assert.True(t, missing.Equals(decode()))
	encoded.SetNullCount(0)
	zero := decode()
	assert.True(t, zero.Equals(decode()))
	assert.False(t, missing.Equals(zero))
	assert.False(t, zero.Equals(missing))
}

func TestMergeMissingNullCount(t *testing.T) {
	descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
	missing := func() *metadata.Int32Statistics {
		encoded := metadata.EncodedStatistics{Signed: true}
		encoded.SetMin([]byte{3, 0, 0, 0}).SetMax([]byte{7, 0, 0, 0})
		return metadata.NewInt32StatisticsFromEncoded(descr, memory.DefaultAllocator, 2, encoded.ToThrift())
	}
	known := func(nulls int64) *metadata.Int32Statistics {
		stats := metadata.NewInt32Statistics(descr, memory.DefaultAllocator)
		stats.Update([]int32{1}, nulls)
		return stats
	}

	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("missingFirst=%t", first), func(t *testing.T) {
			left, right := missing(), known(0)
			if !first {
				left, right = right, left
			}
			left.Merge(right)
			assert.False(t, left.HasNullCount())
			assert.Equal(t, int32(1), left.Min())
			assert.Equal(t, int32(7), left.Max())

			// Later updates cannot supply a missing count from an earlier page.
			left.Merge(known(2))
			assert.False(t, left.HasNullCount())
			left.Update([]int32{5}, 1)
			assert.False(t, left.HasNullCount())
			encoded, err := left.Encode()
			require.NoError(t, err)
			assert.False(t, encoded.ToThrift().IsSetNullCount())

			left.Reset()
			left.Merge(known(2))
			require.True(t, left.HasNullCount())
			left.Update(nil, 1)
			assert.Equal(t, int64(3), left.NullCount())
		})
	}
}

func TestMergeMissingBounds(t *testing.T) {
	descr := schema.NewColumn(schema.NewByteArrayNode("category", parquet.Repetitions.Optional, -1), 1, 0)
	known := func() *metadata.ByteArrayStatistics {
		s := metadata.NewByteArrayStatistics(descr, memory.DefaultAllocator)
		s.Update([]parquet.ByteArray{[]byte("Owner"), []byte("Renter")}, 1)
		return s
	}
	for _, first := range []bool{true, false} {
		t.Run(fmt.Sprintf("missingFirst=%t", first), func(t *testing.T) {
			// A size limit can omit the bounds even though the group has a value.
			var encoded metadata.EncodedStatistics
			encoded.SetNullCount(0)
			left := metadata.NewByteArrayStatisticsFromEncoded(descr, memory.DefaultAllocator, 1, encoded.ToThrift())
			right := known()
			if !first {
				left, right = right, left
			}
			left.Merge(right)
			assert.False(t, left.HasMinMax())
			assert.Equal(t, int64(3), left.NumValues())
			assert.True(t, left.HasNullCount())
			assert.Equal(t, int64(1), left.NullCount())

			left.Update([]parquet.ByteArray{[]byte("Tenant")}, 0)
			left.Merge(known())
			assert.False(t, left.HasMinMax())
			assert.Nil(t, left.EncodeMin())
			assert.Nil(t, left.EncodeMax())
			got, err := left.Encode()
			require.NoError(t, err)
			assert.False(t, got.HasMin)
			assert.False(t, got.HasMax)
			assert.Equal(t, int64(2), got.NullCount)

			left.Reset()
			left.Merge(known())
			require.True(t, left.HasMinMax())
			assert.Equal(t, "Renter", string(left.Max()))
		})
	}
}

func TestMergeIncompleteInt32Bounds(t *testing.T) {
	descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
	for _, tc := range []struct {
		name       string
		values     int64
		max        []byte
		wantBounds bool
	}{
		{"missing max", 1, nil, false},
		{"invalid max", 1, []byte{9}, false},
		{"all null", 0, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := metadata.EncodedStatistics{Signed: true}
			src.SetNullCount(1 - tc.values)
			if tc.values > 0 {
				src.SetMin([]byte{1, 0, 0, 0})
				if tc.max != nil {
					src.SetMax(tc.max)
				}
			}
			stats := metadata.NewInt32StatisticsFromEncoded(descr, memory.DefaultAllocator, tc.values, src.ToThrift())
			dst := metadata.NewInt32Statistics(descr, memory.DefaultAllocator)
			dst.Update([]int32{2, 3}, 0)
			dst.Merge(stats)
			dst.Update([]int32{4}, 0)
			assert.Equal(t, tc.wantBounds, dst.HasMinMax())
			enc, err := dst.Encode()
			require.NoError(t, err)
			assert.Equal(t, tc.wantBounds, enc.HasMin)
			assert.Equal(t, tc.wantBounds, enc.HasMax)
		})
	}
}

// TestByteArrayStatisticsFromEncodedOwnsMinMax is a regression test for a review
// finding on the use-after-free fix: statistics built from encoded metadata via
// New*StatisticsFromEncoded stored min/max slices aliasing the caller's metadata
// buffer. Because SetMinMax now reuses those buffers on update, a later update
// could write through and corrupt the caller's metadata, so the decoded min/max
// must be copied into statistics-owned buffers.
func TestByteArrayStatisticsFromEncodedOwnsMinMax(t *testing.T) {
	descr := schema.NewColumn(schema.NewByteArrayNode("ba", parquet.Repetitions.Required, -1), 0, 0)

	encMin := []byte("bbb")
	encMax := []byte("yyy")
	stats := metadata.NewStatisticsFromEncoded(descr, memory.DefaultAllocator, 4,
		&encodedStatProvider{min: encMin, max: encMax}).(*metadata.ByteArrayStatistics)
	require.True(t, stats.HasMinMax())
	require.Equal(t, "bbb", string(stats.Min()))
	require.Equal(t, "yyy", string(stats.Max()))

	// Updating with new extremes must not write through into the encoded source
	// buffers, which would happen if the stored min/max still aliased them.
	stats.Update([]parquet.ByteArray{parquet.ByteArray("aaa"), parquet.ByteArray("zzz")}, 0)
	assert.Equal(t, "bbb", string(encMin), "encoded min source buffer must not be overwritten")
	assert.Equal(t, "yyy", string(encMax), "encoded max source buffer must not be overwritten")
	assert.Equal(t, "aaa", string(stats.Min()))
	assert.Equal(t, "zzz", string(stats.Max()))
}

func TestMalformedFixedWidthStatisticsAreIgnored(t *testing.T) {
	descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Required, -1), 0, 0)
	stats := metadata.NewStatisticsFromEncoded(descr, memory.DefaultAllocator, 1,
		&encodedStatProvider{min: []byte{0x34, 0x12}, max: []byte{0x78}}).(*metadata.Int32Statistics)

	assert.False(t, stats.HasMinMax())
	assert.Equal(t, []byte{0x34, 0x12}, metadata.GetStatValue(parquet.Types.Int32, []byte{0x34, 0x12}))
	assert.Equal(t, []byte(nil), metadata.GetStatValue(parquet.Types.Boolean, nil))

	for _, typ := range []parquet.Type{
		parquet.Types.Boolean,
		parquet.Types.Int32,
		parquet.Types.Int64,
		parquet.Types.Int96,
		parquet.Types.Float,
		parquet.Types.Double,
	} {
		assert.NotPanics(t, func() {
			metadata.GetStatValue(typ, []byte{1})
		})
	}
}

func TestMalformedFixedLenByteArrayStatisticsAreIgnored(t *testing.T) {
	descr := schema.NewColumn(schema.NewFixedLenByteArrayNode("flba", parquet.Repetitions.Required, 8, -1), 0, 0)
	stats := metadata.NewStatisticsFromEncoded(descr, memory.DefaultAllocator, 1,
		&encodedStatProvider{min: []byte("ab"), max: []byte("xy")}).(*metadata.FixedLenByteArrayStatistics)

	assert.False(t, stats.HasMinMax())
}

func TestGetStatValuePreservesByteArrays(t *testing.T) {
	assert.Equal(t, []byte("ab"), metadata.GetStatValue(parquet.Types.ByteArray, []byte("ab")))
	assert.Equal(t, []byte("xy"), metadata.GetStatValue(parquet.Types.FixedLenByteArray, []byte("xy")))
}

func TestNumericUpdateFromArrowNullsAndSlices(t *testing.T) {
	mem := memory.DefaultAllocator

	t.Run("Int32 signed nulls and slice", func(t *testing.T) {
		n := schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1)
		descr := schema.NewColumn(n, 1, 0)

		data := array.NewData(arrow.PrimitiveTypes.Int32, 5, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b11011}),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{-999, 10, -500, 20, 999})),
		}, nil, 1, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		defer arr.Release()

		stats := metadata.NewStatistics(descr, mem).(*metadata.Int32Statistics)
		require.NoError(t, stats.UpdateFromArrow(arr, true))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, int32(-999), stats.Min())
		assert.Equal(t, int32(999), stats.Max())

		sliced := array.NewSlice(arr, 1, 4)
		defer sliced.Release()
		statsSliced := metadata.NewStatistics(descr, mem).(*metadata.Int32Statistics)
		require.NoError(t, statsSliced.UpdateFromArrow(sliced, true))
		require.True(t, statsSliced.HasMinMax())
		assert.Equal(t, int32(10), statsSliced.Min())
		assert.Equal(t, int32(20), statsSliced.Max())
		assert.Equal(t, int64(1), statsSliced.NullCount())
		assert.Equal(t, int64(2), statsSliced.NumValues())
	})

	t.Run("Int32 unsigned high-bit values nulls and slice", func(t *testing.T) {
		n := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("u32", parquet.Repetitions.Optional,
			schema.NewIntLogicalType(32, false), parquet.Types.Int32, -1, -1))
		descr := schema.NewColumn(n, 1, 0)

		data := array.NewData(arrow.PrimitiveTypes.Int32, 5, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b11011}),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 10, 0, -1, 5})),
		}, nil, 1, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		defer arr.Release()

		sliced := array.NewSlice(arr, 1, 4)
		defer sliced.Release()
		stats := metadata.NewStatistics(descr, mem).(*metadata.Int32Statistics)
		require.NoError(t, stats.UpdateFromArrow(sliced, true))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, int32(10), stats.Min())
		assert.Equal(t, int32(-1), stats.Max())
	})

	t.Run("Int64 signed and unsigned high-bit values nulls and slice", func(t *testing.T) {
		for _, tc := range []struct {
			signed  bool
			wantMin int64
			wantMax int64
		}{
			{signed: true, wantMin: -1, wantMax: 10},
			{signed: false, wantMin: 10, wantMax: -1},
		} {
			n := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("i64", parquet.Repetitions.Optional,
				schema.NewIntLogicalType(64, tc.signed), parquet.Types.Int64, -1, -1))
			descr := schema.NewColumn(n, 1, 0)

			data := array.NewData(arrow.PrimitiveTypes.Int64, 5, []*memory.Buffer{
				memory.NewBufferBytes([]byte{0b11011}),
				memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{-500, 10, 0, -1, 1000})),
			}, nil, 1, 0)
			defer data.Release()
			arr := array.MakeFromData(data)
			defer arr.Release()

			sliced := array.NewSlice(arr, 1, 4)
			defer sliced.Release()
			stats := metadata.NewStatistics(descr, mem).(*metadata.Int64Statistics)
			require.NoError(t, stats.UpdateFromArrow(sliced, true))
			require.True(t, stats.HasMinMax())
			assert.Equal(t, tc.wantMin, stats.Min())
			assert.Equal(t, tc.wantMax, stats.Max())
		}
	})

	t.Run("byte-crossing bitmap offset >= 8", func(t *testing.T) {
		n := schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1)
		descr := schema.NewColumn(n, 1, 0)

		vals := []int32{-100, -99, -98, -97, -96, -95, -94, -93, -92, 10, -500, 20, 999}
		// Valid bits: 0..8 valid, 9 valid (10), 10 null (-500), 11 valid (20), 12 valid (999)
		valid := []byte{0xFF, 0b00011011}
		data := array.NewData(arrow.PrimitiveTypes.Int32, len(vals), []*memory.Buffer{
			memory.NewBufferBytes(valid),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(vals)),
		}, nil, 1, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		defer arr.Release()

		sliced := array.NewSlice(arr, 9, 12)
		defer sliced.Release()
		stats := metadata.NewStatistics(descr, mem).(*metadata.Int32Statistics)
		require.NoError(t, stats.UpdateFromArrow(sliced, true))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, int32(10), stats.Min())
		assert.Equal(t, int32(20), stats.Max())
		assert.Equal(t, int64(1), stats.NullCount())
		assert.Equal(t, int64(2), stats.NumValues())
	})

	t.Run("Float32 nulls slice and NaN/zero dispatch", func(t *testing.T) {
		n := schema.NewFloat32Node("f32", parquet.Repetitions.Optional, -1)
		descr := schema.NewColumn(n, 1, 0)

		data := array.NewData(arrow.PrimitiveTypes.Float32, 5, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b11011}),
			memory.NewBufferBytes(arrow.Float32Traits.CastToBytes([]float32{-999, 1.5, -500, 2.5, 999})),
		}, nil, 1, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		defer arr.Release()

		sliced := array.NewSlice(arr, 1, 4)
		defer sliced.Release()
		stats := metadata.NewStatistics(descr, mem).(*metadata.Float32Statistics)
		require.NoError(t, stats.UpdateFromArrow(sliced, true))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, float32(1.5), stats.Min())
		assert.Equal(t, float32(2.5), stats.Max())

		nanData := array.NewData(arrow.PrimitiveTypes.Float32, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Float32Traits.CastToBytes([]float32{float32(math.NaN()), 42.0, float32(math.NaN())})),
		}, nil, 1, 0)
		defer nanData.Release()
		nanArr := array.MakeFromData(nanData)
		defer nanArr.Release()

		nanStats := metadata.NewStatistics(descr, mem).(*metadata.Float32Statistics)
		require.NoError(t, nanStats.UpdateFromArrow(nanArr, true))
		assert.False(t, nanStats.HasMinMax())

		zeroData := array.NewData(arrow.PrimitiveTypes.Float32, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Float32Traits.CastToBytes([]float32{0.0, 99.0, float32(math.Copysign(0, -1))})),
		}, nil, 1, 0)
		defer zeroData.Release()
		zeroArr := array.MakeFromData(zeroData)
		defer zeroArr.Release()

		zeroStats := metadata.NewStatistics(descr, mem).(*metadata.Float32Statistics)
		require.NoError(t, zeroStats.UpdateFromArrow(zeroArr, true))
		require.True(t, zeroStats.HasMinMax())
		assert.True(t, math.Signbit(float64(zeroStats.Min())))
		assert.False(t, math.Signbit(float64(zeroStats.Max())))
	})

	t.Run("Float64 nulls and slice", func(t *testing.T) {
		n := schema.NewFloat64Node("f64", parquet.Repetitions.Optional, -1)
		descr := schema.NewColumn(n, 1, 0)

		data := array.NewData(arrow.PrimitiveTypes.Float64, 5, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b11011}),
			memory.NewBufferBytes(arrow.Float64Traits.CastToBytes([]float64{-999, 1.5, -500, 2.5, 999})),
		}, nil, 1, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		defer arr.Release()

		sliced := array.NewSlice(arr, 1, 4)
		defer sliced.Release()
		stats := metadata.NewStatistics(descr, mem).(*metadata.Float64Statistics)
		require.NoError(t, stats.UpdateFromArrow(sliced, true))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, float64(1.5), stats.Min())
		assert.Equal(t, float64(2.5), stats.Max())
	})

	t.Run("empty and all-null arrays", func(t *testing.T) {
		n := schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1)
		descr := schema.NewColumn(n, 1, 0)

		bldr := array.NewInt32Builder(mem)
		defer bldr.Release()
		emptyArr := bldr.NewArray()
		defer emptyArr.Release()

		stats := metadata.NewStatistics(descr, mem).(*metadata.Int32Statistics)
		require.NoError(t, stats.UpdateFromArrow(emptyArr, true))
		assert.False(t, stats.HasMinMax())
		assert.Equal(t, int64(0), stats.NullCount())
		assert.Equal(t, int64(0), stats.NumValues())

		bldr.AppendNulls(3)
		allNullArr := bldr.NewArray()
		defer allNullArr.Release()

		require.NoError(t, stats.UpdateFromArrow(allNullArr, true))
		assert.False(t, stats.HasMinMax())
		assert.Equal(t, int64(3), stats.NullCount())
		assert.Equal(t, int64(0), stats.NumValues())
	})
}

func TestFixedLenByteArrayUpdateFromArrowNullsAndSlices(t *testing.T) {
	mem := memory.DefaultAllocator

	n, err := schema.NewPrimitiveNode("flba", parquet.Repetitions.Optional, parquet.Types.FixedLenByteArray, -1, 3)
	require.NoError(t, err)
	descr := schema.NewColumn(n, 1, 0)

	data := array.NewData(&arrow.FixedSizeBinaryType{ByteWidth: 3}, 5, []*memory.Buffer{
		memory.NewBufferBytes([]byte{0b11011}),
		memory.NewBufferBytes([]byte("aaabbb000dddzzz")),
	}, nil, 1, 0)
	defer data.Release()
	arr := array.MakeFromData(data)
	defer arr.Release()

	sliced := array.NewSlice(arr, 1, 4)
	defer sliced.Release()

	stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
	require.NoError(t, stats.UpdateFromArrow(sliced, true))
	require.True(t, stats.HasMinMax())
	assert.Equal(t, "bbb", string(stats.Min()))
	assert.Equal(t, "ddd", string(stats.Max()))
	assert.Equal(t, int64(1), stats.NullCount())
	assert.Equal(t, int64(2), stats.NumValues())
}

func TestByteArrayUpdateFromArrowSlicedWithNulls(t *testing.T) {
	mem := memory.DefaultAllocator
	n, err := schema.NewPrimitiveNode("s", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	descr := schema.NewColumn(n, 1, 0)

	data := array.NewData(arrow.BinaryTypes.String, 5, []*memory.Buffer{
		memory.NewBufferBytes([]byte{0b11011}),
		memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 3, 6, 9, 12, 15})),
		memory.NewBufferBytes([]byte("aaabbb000dddzzz")),
	}, nil, 1, 0)
	defer data.Release()
	arr := array.MakeFromData(data)
	defer arr.Release()

	sliced := array.NewSlice(arr, 1, 4)
	defer sliced.Release()

	stats := metadata.NewStatistics(descr, mem).(*metadata.ByteArrayStatistics)
	require.NoError(t, stats.UpdateFromArrow(sliced, true))
	require.True(t, stats.HasMinMax())
	assert.Equal(t, "bbb", string(stats.Min()))
	assert.Equal(t, "ddd", string(stats.Max()))
	assert.Equal(t, int64(1), stats.NullCount())
	assert.Equal(t, int64(2), stats.NumValues())
}

func checkOrderedSpacedOracle(
	t *testing.T,
	signed bool,
	descr32, descr64 *schema.Column,
	off, length int,
	isValid func(int) bool,
	valAt func(int) (int32, int64),
) {
	t.Helper()
	mem := memory.DefaultAllocator

	// Tight exact-length bitmap with padding bits set to 1 so any OOB read or
	// unmasked padding bit fails immediately.
	totalBytes := int(bitutil.BytesForBits(int64(off + length)))
	bitmap := make([]byte, totalBytes)
	for b := 0; b < totalBytes*8; b++ {
		if b < off || b >= off+length {
			bitutil.SetBit(bitmap, b)
		}
	}

	vals32 := make([]int32, length)
	vals64 := make([]int64, length)
	var (
		wantMin32, wantMax32 int32
		wantMin64, wantMax64 int64
		hasValid             bool
		numNull              int64
	)
	for i := range length {
		if isValid(i) {
			bitutil.SetBit(bitmap, off+i)
			v32, v64 := valAt(i)
			vals32[i], vals64[i] = v32, v64
			if !hasValid {
				wantMin32, wantMax32 = v32, v32
				wantMin64, wantMax64 = v64, v64
				hasValid = true
			} else if signed {
				wantMin32, wantMax32 = min(wantMin32, v32), max(wantMax32, v32)
				wantMin64, wantMax64 = min(wantMin64, v64), max(wantMax64, v64)
			} else {
				wantMin32 = int32(min(uint32(wantMin32), uint32(v32)))
				wantMax32 = int32(max(uint32(wantMax32), uint32(v32)))
				wantMin64 = int64(min(uint64(wantMin64), uint64(v64)))
				wantMax64 = int64(max(uint64(wantMax64), uint64(v64)))
			}
		} else {
			if signed {
				if i%2 == 0 {
					vals32[i], vals64[i] = math.MinInt32, math.MinInt64
				} else {
					vals32[i], vals64[i] = math.MaxInt32, math.MaxInt64
				}
			} else if i%2 == 0 {
				vals32[i], vals64[i] = 0, 0
			} else {
				vals32[i], vals64[i] = -1, -1
			}
			numNull++
		}
	}

	wantValid := int64(length) - numNull
	s32 := metadata.NewStatistics(descr32, mem).(*metadata.Int32Statistics)
	s32.UpdateSpaced(vals32, bitmap, int64(off), numNull)
	require.Equal(t, hasValid, s32.HasMinMax(), "i32 signed=%v off=%d len=%d", signed, off, length)
	require.Equal(t, wantValid, s32.NumValues())
	require.Equal(t, numNull, s32.NullCount())
	if hasValid {
		require.Equal(t, wantMin32, s32.Min(), "i32 signed=%v off=%d len=%d", signed, off, length)
		require.Equal(t, wantMax32, s32.Max(), "i32 signed=%v off=%d len=%d", signed, off, length)
	}

	s64 := metadata.NewStatistics(descr64, mem).(*metadata.Int64Statistics)
	s64.UpdateSpaced(vals64, bitmap, int64(off), numNull)
	require.Equal(t, hasValid, s64.HasMinMax(), "i64 signed=%v off=%d len=%d", signed, off, length)
	require.Equal(t, wantValid, s64.NumValues())
	require.Equal(t, numNull, s64.NullCount())
	if hasValid {
		require.Equal(t, wantMin64, s64.Min(), "i64 signed=%v off=%d len=%d", signed, off, length)
		require.Equal(t, wantMax64, s64.Max(), "i64 signed=%v off=%d len=%d", signed, off, length)
	}
}

func TestOrderedSpacedBitmapOffsetsAndTailPadding(t *testing.T) {
	offsets := []int{0, 1, 7, 63, 64, 65, 127, 131}
	lengths := []int{0, 1, 7, 8, 63, 64, 65, 128, 130}
	rng := rand.New(rand.NewPCG(1785, 42))
	densities := []float64{0, 0.01, 0.05, 0.1, 0.5, 0.9, 0.99, 1.0}

	for _, signed := range []bool{true, false} {
		n32 := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("i32", parquet.Repetitions.Optional,
			schema.NewIntLogicalType(32, signed), parquet.Types.Int32, -1, -1))
		descr32 := schema.NewColumn(n32, 1, 0)
		n64 := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("i64", parquet.Repetitions.Optional,
			schema.NewIntLogicalType(64, signed), parquet.Types.Int64, -1, -1))
		descr64 := schema.NewColumn(n64, 1, 0)

		for _, off := range offsets {
			for _, length := range lengths {
				checkOrderedSpacedOracle(t, signed, descr32, descr64, off, length,
					func(i int) bool { return i == 0 || i == length-1 || i%3 != 0 },
					func(i int) (int32, int64) {
						if i == length/2 {
							return -1, -1
						}
						v32 := int32((i*37)%200 - 100)
						return v32, int64(v32) * 1000
					},
				)
			}
		}

		for _, validIdx := range []int{-1, 0, 32, 65} {
			checkOrderedSpacedOracle(t, signed, descr32, descr64, 65, 66,
				func(i int) bool { return i == validIdx },
				func(int) (int32, int64) { return 42, -42 },
			)
		}

		randVal := func(int) (int32, int64) { return int32(rng.Uint32()), int64(rng.Uint64()) }
		for _, off := range []int{0, 3, 7, 13, 64} {
			for _, runLen := range []int{1, 15, 16, 17, 63, 64, 65, 128, 257} {
				checkOrderedSpacedOracle(t, signed, descr32, descr64, off, runLen,
					func(int) bool { return true }, randVal)
				checkOrderedSpacedOracle(t, signed, descr32, descr64, off, runLen+128,
					func(i int) bool { return i >= 63 && i < 63+runLen }, randVal)
			}
		}

		for range 1000 {
			off := rng.IntN(68)
			length := rng.IntN(520)
			p := densities[rng.IntN(len(densities))]
			checkOrderedSpacedOracle(t, signed, descr32, descr64, off, length,
				func(int) bool { return rng.Float64() < p }, randVal)
		}
	}
}

func encodeBigIntTwosComplementBE(t *testing.T, v *big.Int, typeLen int) []byte {
	t.Helper()
	half := new(big.Int).Lsh(big.NewInt(1), uint(typeLen*8-1))
	minBound := new(big.Int).Neg(half)
	require.GreaterOrEqual(t, v.Cmp(minBound), 0, "value %s underflows %d signed bytes", v, typeLen)
	require.Less(t, v.Cmp(half), 0, "value %s overflows %d signed bytes", v, typeLen)

	out := make([]byte, typeLen)
	if v.Sign() >= 0 {
		v.FillBytes(out)
		return out
	}
	mod := new(big.Int).Lsh(big.NewInt(1), uint(typeLen*8))
	new(big.Int).Add(mod, v).FillBytes(out)
	return out
}

func makeTightBitmap(off, length int, isValid func(int) bool) ([]byte, int64) {
	totalBytes := int(bitutil.BytesForBits(int64(off + length)))
	bm := make([]byte, totalBytes)
	for b := 0; b < totalBytes*8; b++ {
		if b < off || b >= off+length {
			bitutil.SetBit(bm, b)
		}
	}
	var nulls int64
	for i := range length {
		if isValid(i) {
			bitutil.SetBit(bm, off+i)
		} else {
			nulls++
		}
	}
	return bm, nulls
}

func decimalCol(t *testing.T, order schema.SortOrder, prec int32, typeLen int, optional bool) *schema.Column {
	t.Helper()
	rep, maxDef := parquet.Repetitions.Required, int16(0)
	if optional {
		rep, maxDef = parquet.Repetitions.Optional, 1
	}
	var node schema.Node
	var err error
	switch order {
	case schema.SortSIGNED:
		node, err = schema.NewPrimitiveNodeLogical("dec", rep,
			schema.NewDecimalLogicalType(prec, 2), parquet.Types.FixedLenByteArray, typeLen, -1)
	case schema.SortUNSIGNED:
		node, err = schema.NewPrimitiveNode("flba", rep, parquet.Types.FixedLenByteArray, -1, int32(typeLen))
	case schema.SortUNKNOWN:
		node, err = schema.NewPrimitiveNodeConverted("interval", rep,
			parquet.Types.FixedLenByteArray, schema.ConvertedTypes.Interval, typeLen, 0, 0, -1)
	default:
		t.Fatalf("unexpected sort order: %v", order)
	}
	require.NoError(t, err)
	descr := schema.NewColumn(node.(*schema.PrimitiveNode), maxDef, 0)
	require.Equal(t, order, descr.SortOrder())
	return descr
}

type decimalDenseCase[T decimal.DecimalTypes] struct {
	name             string
	order            schema.SortOrder
	prec             int32
	typeLen          int
	vals             []T
	wantMin, wantMax T
}

type decimalSuiteConfig[T decimal.DecimalTypes] struct {
	maxBytes       int
	maxPrec        int32
	spacedTypeLen  int
	spacedPrec     int32
	spacedOffsets  []int
	negPoison      T
	posPoison      T
	makeSpacedVal  func(int) T
	denseCases     []decimalDenseCase[T]
	overflowLen    int
	overflowPrec   int32
	overflowPos    T
	overflowNeg    T
	makeType       func(prec, scale int32) arrow.DataType
	makeArray      func(t *testing.T, dt arrow.DataType, vals []T, valid []bool) arrow.Array
	makeAllNullArr func(t *testing.T, dt arrow.DataType, n int) arrow.Array
	castBytes      func([]T) []byte
	fromData       func(arrow.ArrayData) arrow.Array
	fromI64        func(int64) T
	toBigInt       func(T) *big.Int
}

func assertDecimalMatchesRef(
	t *testing.T,
	descr *schema.Column,
	arr arrow.Array,
	validVals []*big.Int,
	wantMin, wantMax *big.Int,
) {
	t.Helper()
	mem := memory.DefaultAllocator
	typeLen := int(descr.TypeLength())

	got := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
	require.NoError(t, got.UpdateFromArrow(arr, true))
	require.True(t, got.HasMinMax())
	assert.Equal(t, int64(arr.NullN()), got.NullCount())
	assert.Equal(t, int64(arr.Len()-arr.NullN()), got.NumValues())

	if wantMin != nil {
		assert.Equal(t, encodeBigIntTwosComplementBE(t, wantMin, typeLen), got.EncodeMin())
	}
	if wantMax != nil {
		assert.Equal(t, encodeBigIntTwosComplementBE(t, wantMax, typeLen), got.EncodeMax())
	}

	ref := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
	encoded := make([]parquet.FixedLenByteArray, len(validVals))
	for i, v := range validVals {
		encoded[i] = encodeBigIntTwosComplementBE(t, v, typeLen)
	}
	ref.Update(encoded, int64(arr.NullN()))
	assert.Equal(t, ref.EncodeMin(), got.EncodeMin())
	assert.Equal(t, ref.EncodeMax(), got.EncodeMax())
}

func assertDecimalUpdateErrorAtomic(t *testing.T, descr *schema.Column, arr arrow.Array) {
	t.Helper()
	mem := memory.DefaultAllocator
	stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
	stats.Reset()
	require.False(t, stats.HasMinMax())
	require.False(t, stats.HasNullCount())

	assert.ErrorIs(t, stats.UpdateFromArrow(arr, true), arrow.ErrInvalid)
	assert.False(t, stats.HasMinMax())
	assert.False(t, stats.HasNullCount())
	assert.Equal(t, int64(0), stats.NullCount())
	assert.Equal(t, int64(0), stats.NumValues())
}

func checkDecimalSpacedOffsets[T decimal.DecimalTypes](
	t *testing.T,
	descr *schema.Column,
	dt arrow.DataType,
	offsets []int,
	negPoison, posPoison T,
	makeVal func(int) T,
	toBigInt func(T) *big.Int,
	castBytes func([]T) []byte,
	makeArr func(arrow.ArrayData) arrow.Array,
) {
	t.Helper()
	const length = 80
	for _, off := range offsets {
		bm, nulls := makeTightBitmap(off, length, func(i int) bool { return i%4 != 0 })
		rawVals := make([]T, off+length)
		for i := range rawVals {
			if i%2 == 0 {
				rawVals[i] = negPoison
			} else {
				rawVals[i] = posPoison
			}
		}
		var validAll, validSlice []*big.Int
		for i := range length {
			if i%4 != 0 {
				v := makeVal(i)
				rawVals[off+i] = v
				bi := toBigInt(v)
				validAll = append(validAll, bi)
				if i >= 5 && i < 45 {
					validSlice = append(validSlice, bi)
				}
			}
		}

		data := array.NewData(
			dt, length,
			[]*memory.Buffer{memory.NewBufferBytes(bm), memory.NewBufferBytes(castBytes(rawVals))},
			nil, int(nulls), off,
		)
		arr := makeArr(data)
		data.Release()
		t.Cleanup(arr.Release)

		assertDecimalMatchesRef(t, descr, arr, validAll, nil, nil)

		sliced := array.NewSlice(arr, 5, 45)
		t.Cleanup(sliced.Release)
		assertDecimalMatchesRef(t, descr, sliced, validSlice, nil, nil)
	}
}

func runDecimalStatsSuite[T decimal.DecimalTypes](t *testing.T, cfg decimalSuiteConfig[T]) {
	mem := memory.DefaultAllocator

	t.Run("dense signed unsigned and unknown order", func(t *testing.T) {
		for _, tc := range cfg.denseCases {
			t.Run(tc.name, func(t *testing.T) {
				descr := decimalCol(t, tc.order, tc.prec, tc.typeLen, false)
				arr := cfg.makeArray(t, cfg.makeType(tc.prec, 2), tc.vals, nil)
				bigs := make([]*big.Int, len(tc.vals))
				for i, v := range tc.vals {
					bigs[i] = cfg.toBigInt(v)
				}
				assertDecimalMatchesRef(t, descr, arr, bigs, cfg.toBigInt(tc.wantMin), cfg.toBigInt(tc.wantMax))
			})
		}

		// Dense unsigned scans must reject a narrow signed overflow even when it
		// is neither the unsigned min (0) nor the unsigned max (-1).
		uDescr := decimalCol(t, schema.SortUNSIGNED, cfg.overflowPrec, cfg.overflowLen, false)
		dt := cfg.makeType(cfg.overflowPrec, 0)
		for _, bad := range []T{cfg.overflowPos, cfg.overflowNeg} {
			arr := cfg.makeArray(t, dt, []T{cfg.fromI64(0), bad, cfg.fromI64(-1)}, nil)
			assertDecimalUpdateErrorAtomic(t, uDescr, arr)
		}
	})

	t.Run("nullable sliced signed and unsigned with two-sided poisons", func(t *testing.T) {
		dt := cfg.makeType(cfg.spacedPrec, 2)
		for _, order := range []schema.SortOrder{schema.SortSIGNED, schema.SortUNSIGNED} {
			descr := decimalCol(t, order, cfg.spacedPrec, cfg.spacedTypeLen, true)
			checkDecimalSpacedOffsets(
				t, descr, dt, cfg.spacedOffsets,
				cfg.negPoison, cfg.posPoison, cfg.makeSpacedVal, cfg.toBigInt,
				cfg.castBytes, cfg.fromData,
			)
		}
	})

	t.Run("empty all-null and updateCounts false", func(t *testing.T) {
		descr := decimalCol(t, schema.SortSIGNED, cfg.spacedPrec, cfg.spacedTypeLen, true)
		dt := cfg.makeType(cfg.spacedPrec, 2)
		stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)

		require.NoError(t, stats.UpdateFromArrow(cfg.makeArray(t, dt, nil, nil), true))
		assert.False(t, stats.HasMinMax())
		assert.Equal(t, int64(0), stats.NullCount())
		assert.Equal(t, int64(0), stats.NumValues())

		require.NoError(t, stats.UpdateFromArrow(cfg.makeAllNullArr(t, dt, 4), true))
		assert.False(t, stats.HasMinMax())
		assert.Equal(t, int64(4), stats.NullCount())
		assert.Equal(t, int64(0), stats.NumValues())

		arr := cfg.makeArray(t, dt, []T{cfg.fromI64(50), cfg.fromI64(-10)}, nil)
		require.NoError(t, stats.UpdateFromArrow(arr, false))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, int64(4), stats.NullCount())
		assert.Equal(t, int64(0), stats.NumValues())
		assert.Equal(t, encodeBigIntTwosComplementBE(t, big.NewInt(-10), cfg.spacedTypeLen), stats.EncodeMin())
		assert.Equal(t, encodeBigIntTwosComplementBE(t, big.NewInt(50), cfg.spacedTypeLen), stats.EncodeMax())
	})

	t.Run("errors leave counts and state unchanged", func(t *testing.T) {
		dt := cfg.makeType(cfg.maxPrec, 2)

		// Invalid typeLen (> maxBytes) on both non-empty and all-null arrays.
		wideDescr := decimalCol(t, schema.SortUNSIGNED, cfg.maxPrec, cfg.maxBytes+1, true)
		assertDecimalUpdateErrorAtomic(t, wideDescr, cfg.makeArray(t, dt, []T{cfg.fromI64(1)}, nil))
		assertDecimalUpdateErrorAtomic(t, wideDescr, cfg.makeAllNullArr(t, dt, 3))

		// Malformed nil value buffer on non-all-null decimal array.
		narrowDescr := decimalCol(t, schema.SortSIGNED, cfg.overflowPrec, cfg.overflowLen, true)
		nilBufData := array.NewData(dt, 2, []*memory.Buffer{nil, nil}, nil, 0, 0)
		nilBufArr := cfg.fromData(nilBufData)
		nilBufData.Release()
		t.Cleanup(nilBufArr.Release)
		assertDecimalUpdateErrorAtomic(t, narrowDescr, nilBufArr)

		// Signed positive and negative overflow, plus spaced unsigned middle-value overflow.
		uNarrowDescr := decimalCol(t, schema.SortUNSIGNED, cfg.overflowPrec, cfg.overflowLen, true)
		for _, bad := range []T{cfg.overflowPos, cfg.overflowNeg} {
			assertDecimalUpdateErrorAtomic(t, narrowDescr, cfg.makeArray(t, dt, []T{cfg.fromI64(0), bad}, nil))
			spacedBad := cfg.makeArray(t, dt,
				[]T{cfg.fromI64(-1), cfg.fromI64(0), cfg.fromI64(0), bad},
				[]bool{true, false, true, true})
			assertDecimalUpdateErrorAtomic(t, uNarrowDescr, spacedBad)
		}
	})
}

func makeDec128Arr(t *testing.T, dt arrow.DataType, vals []decimal.Decimal128, valid []bool) arrow.Array {
	t.Helper()
	bldr := array.NewDecimal128Builder(memory.DefaultAllocator, dt.(*arrow.Decimal128Type))
	defer bldr.Release()
	bldr.AppendValues(vals, valid)
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

func makeDec256Arr(t *testing.T, dt arrow.DataType, vals []decimal.Decimal256, valid []bool) arrow.Array {
	t.Helper()
	bldr := array.NewDecimal256Builder(memory.DefaultAllocator, dt.(*arrow.Decimal256Type))
	defer bldr.Release()
	bldr.AppendValues(vals, valid)
	arr := bldr.NewArray()
	t.Cleanup(arr.Release)
	return arr
}

func runSmallDecimalStatsSuite[T decimal.Decimal32 | decimal.Decimal64](
	t *testing.T, id arrow.Type, width int, castBytes func([]T) []byte, minVal, maxVal T,
) {
	precision := int32(decimal.MaxPrecision[T]())
	runDecimalStatsSuite(t, decimalSuiteConfig[T]{
		maxBytes:      width,
		maxPrec:       precision,
		spacedTypeLen: 2,
		spacedPrec:    4,
		spacedOffsets: []int{0, 3, 65},
		negPoison:     minVal,
		posPoison:     maxVal,
		makeSpacedVal: func(i int) T { return T((i%7-3)*1000 - i*37) },
		overflowLen:   1,
		overflowPrec:  2,
		overflowPos:   128,
		overflowNeg:   -129,
		denseCases: []decimalDenseCase[T]{
			{"signed narrow", schema.SortSIGNED, 4, 2, []T{1, 256, -1, 0, -257}, -257, 256},
			{"signed one byte", schema.SortSIGNED, 2, 1, []T{0, 127, -128, -1}, -128, 127},
			// Exercise the physical width, including extrema beyond the declared precision.
			{"signed full width", schema.SortSIGNED, precision, width, []T{1, minVal, maxVal, -1}, minVal, maxVal},
			{"unsigned narrow", schema.SortUNSIGNED, 4, 2, []T{256, -1, 1, 0, 128}, 0, -1},
			{"unsigned full width", schema.SortUNSIGNED, precision, width, []T{-1, maxVal, minVal, 1}, 1, -1},
		},
		makeType: func(prec, scale int32) arrow.DataType {
			dt, err := arrow.NewDecimalType(id, prec, scale)
			require.NoError(t, err)
			return dt
		},
		makeArray: func(t *testing.T, dt arrow.DataType, vals []T, valid []bool) arrow.Array {
			b := array.NewBuilder(memory.DefaultAllocator, dt)
			defer b.Release()
			b.(interface{ AppendValues([]T, []bool) }).AppendValues(vals, valid)
			arr := b.NewArray()
			t.Cleanup(arr.Release)
			return arr
		},
		makeAllNullArr: func(t *testing.T, dt arrow.DataType, n int) arrow.Array {
			arr := array.MakeArrayOfNull(memory.DefaultAllocator, dt, n)
			t.Cleanup(arr.Release)
			return arr
		},
		castBytes: castBytes,
		fromData:  array.MakeFromData,
		fromI64:   func(v int64) T { return T(v) },
		toBigInt:  func(v T) *big.Int { return big.NewInt(int64(v)) },
	})
}

func TestFixedLenByteArrayUpdateFromArrowDecimal32(t *testing.T) {
	runSmallDecimalStatsSuite(t, arrow.DECIMAL32, arrow.Decimal32SizeBytes, arrow.Decimal32Traits.CastToBytes, math.MinInt32, math.MaxInt32)
}

func TestFixedLenByteArrayUpdateFromArrowDecimal64(t *testing.T) {
	runSmallDecimalStatsSuite(t, arrow.DECIMAL64, arrow.Decimal64SizeBytes, arrow.Decimal64Traits.CastToBytes, math.MinInt64, math.MaxInt64)
}

func TestFixedLenByteArrayUpdateFromArrowDecimal128(t *testing.T) {
	d := decimal.Decimal128FromI64
	n := decimal.NewDecimal128
	min128, max128 := n(math.MinInt64, 0), n(math.MaxInt64, math.MaxUint64)

	runDecimalStatsSuite(t, decimalSuiteConfig[decimal.Decimal128]{
		maxBytes:      16,
		maxPrec:       38,
		spacedTypeLen: 5,
		spacedPrec:    10,
		spacedOffsets: []int{0, 3, 65, 131},
		negPoison:     d(-999999999),
		posPoison:     d(999999999),
		makeSpacedVal: func(i int) decimal.Decimal128 { return d(int64((i%7-3)*1000 - i*37)) },
		overflowLen:   1,
		overflowPrec:  2,
		overflowPos:   d(128),
		overflowNeg:   d(-129),
		denseCases: []decimalDenseCase[decimal.Decimal128]{
			{"signed narrow 5", schema.SortSIGNED, 10, 5, []decimal.Decimal128{d(1), d(256), d(128), d(-1), d(0)}, d(-1), d(256)},
			{"signed typeLen 1 bounds", schema.SortSIGNED, 2, 1, []decimal.Decimal128{d(0), d(127), d(-128), d(-1)}, d(-128), d(127)},
			{"signed typeLen 8", schema.SortSIGNED, 18, 8, []decimal.Decimal128{d(math.MaxInt64), d(math.MinInt64), d(42)}, d(math.MinInt64), d(math.MaxInt64)},
			{"signed full 16 extremes", schema.SortSIGNED, 38, 16, []decimal.Decimal128{n(0, 1), min128, max128, n(-1, math.MaxUint64)}, min128, max128},
			{"unsigned narrow 5", schema.SortUNSIGNED, 10, 5, []decimal.Decimal128{d(256), d(-1), d(1), d(0), d(128)}, d(0), d(-1)},
			{"unsigned full 16", schema.SortUNSIGNED, 38, 16, []decimal.Decimal128{d(-1), max128, min128, n(0, 1)}, n(0, 1), d(-1)},
			{"unknown order interval 12", schema.SortUNKNOWN, 20, 12, []decimal.Decimal128{d(256), d(-1), d(128), d(0)}, d(-1), d(256)},
		},
		makeType:  func(prec, scale int32) arrow.DataType { return &arrow.Decimal128Type{Precision: prec, Scale: scale} },
		makeArray: makeDec128Arr,
		makeAllNullArr: func(t *testing.T, dt arrow.DataType, count int) arrow.Array {
			bldr := array.NewDecimal128Builder(memory.DefaultAllocator, dt.(*arrow.Decimal128Type))
			defer bldr.Release()
			bldr.AppendNulls(count)
			arr := bldr.NewArray()
			t.Cleanup(arr.Release)
			return arr
		},
		castBytes: arrow.Decimal128Traits.CastToBytes,
		fromData:  func(data arrow.ArrayData) arrow.Array { return array.NewDecimal128Data(data) },
		fromI64:   d,
		toBigInt:  decimal.Decimal128.BigInt,
	})

	t.Run("unsupported arrow type leaves counts unchanged", func(t *testing.T) {
		i32Bldr := array.NewInt32Builder(memory.DefaultAllocator)
		defer i32Bldr.Release()
		i32Bldr.AppendNulls(2)
		i32NullArr := i32Bldr.NewArray()
		t.Cleanup(i32NullArr.Release)
		assertDecimalUpdateErrorAtomic(t, decimalCol(t, schema.SortUNSIGNED, 38, 17, true), i32NullArr)
	})
}

func TestFixedLenByteArrayUpdateFromArrowDecimal256(t *testing.T) {
	d := decimal.Decimal256FromI64
	n := decimal.NewDecimal256
	min256 := n(1<<63, 0, 0, 0)
	max256 := n(math.MaxInt64, math.MaxUint64, math.MaxUint64, math.MaxUint64)

	runDecimalStatsSuite(t, decimalSuiteConfig[decimal.Decimal256]{
		maxBytes:      32,
		maxPrec:       76,
		spacedTypeLen: 20,
		spacedPrec:    45,
		spacedOffsets: []int{0, 67},
		negPoison:     min256,
		posPoison:     max256,
		makeSpacedVal: func(i int) decimal.Decimal256 { return d(int64((i%7-3)*2000 - i*53)) },
		overflowLen:   5,
		overflowPrec:  10,
		overflowPos:   n(0, 1, 0, 0),
		overflowNeg:   d(math.MinInt64),
		denseCases: []decimalDenseCase[decimal.Decimal256]{
			{"signed narrow 5", schema.SortSIGNED, 10, 5, []decimal.Decimal256{d(256), d(-1), d(128), d(1)}, d(-1), d(256)},
			{"signed mid 20", schema.SortSIGNED, 45, 20, []decimal.Decimal256{n(0, 0, 1, 0), d(-1), n(math.MaxUint64, math.MaxUint64-1, 0, 0), d(0)}, n(math.MaxUint64, math.MaxUint64-1, 0, 0), n(0, 0, 1, 0)},
			{"signed full 32 extremes", schema.SortSIGNED, 76, 32, []decimal.Decimal256{n(0, 0, 0, 1), min256, max256, d(-42)}, min256, max256},
			{"unsigned narrow 20", schema.SortUNSIGNED, 45, 20, []decimal.Decimal256{d(256), d(-1), n(0, 0, 1, 0), d(1), d(0)}, d(0), d(-1)},
			{"unsigned full 32", schema.SortUNSIGNED, 76, 32, []decimal.Decimal256{d(-1), max256, n(0, 0, 0, 1), d(-42)}, n(0, 0, 0, 1), d(-1)},
			{"unknown order interval 12", schema.SortUNKNOWN, 20, 12, []decimal.Decimal256{d(256), d(-1), d(128), d(0)}, d(-1), d(256)},
		},
		makeType:  func(prec, scale int32) arrow.DataType { return &arrow.Decimal256Type{Precision: prec, Scale: scale} },
		makeArray: makeDec256Arr,
		makeAllNullArr: func(t *testing.T, dt arrow.DataType, count int) arrow.Array {
			bldr := array.NewDecimal256Builder(memory.DefaultAllocator, dt.(*arrow.Decimal256Type))
			defer bldr.Release()
			bldr.AppendNulls(count)
			arr := bldr.NewArray()
			t.Cleanup(arr.Release)
			return arr
		},
		castBytes: arrow.Decimal256Traits.CastToBytes,
		fromData:  func(data arrow.ArrayData) arrow.Array { return array.NewDecimal256Data(data) },
		fromI64:   d,
		toBigInt:  decimal.Decimal256.BigInt,
	})
}
