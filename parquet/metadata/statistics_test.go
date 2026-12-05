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
	"encoding/binary"
	"math"
	"math/bits"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

	t.Run("Float32 nulls slice all-NaN and zero normalization", func(t *testing.T) {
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

		negZero := float32(math.Copysign(0, -1))
		zeroData := array.NewData(arrow.PrimitiveTypes.Float32, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Float32Traits.CastToBytes([]float32{0.0, 99.0, negZero})),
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

	t.Run("Float64 nulls slice all-NaN and zero normalization", func(t *testing.T) {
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

		nanData := array.NewData(arrow.PrimitiveTypes.Float64, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Float64Traits.CastToBytes([]float64{math.NaN(), 42.0, math.NaN()})),
		}, nil, 1, 0)
		defer nanData.Release()
		nanArr := array.MakeFromData(nanData)
		defer nanArr.Release()

		nanStats := metadata.NewStatistics(descr, mem).(*metadata.Float64Statistics)
		require.NoError(t, nanStats.UpdateFromArrow(nanArr, true))
		assert.False(t, nanStats.HasMinMax())

		zeroData := array.NewData(arrow.PrimitiveTypes.Float64, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Float64Traits.CastToBytes([]float64{0.0, 99.0, math.Copysign(0, -1)})),
		}, nil, 1, 0)
		defer zeroData.Release()
		zeroArr := array.MakeFromData(zeroData)
		defer zeroArr.Release()

		zeroStats := metadata.NewStatistics(descr, mem).(*metadata.Float64Statistics)
		require.NoError(t, zeroStats.UpdateFromArrow(zeroArr, true))
		require.True(t, zeroStats.HasMinMax())
		assert.True(t, math.Signbit(zeroStats.Min()))
		assert.False(t, math.Signbit(zeroStats.Max()))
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

	t.Run("invalid types including dictionary leave counts unchanged", func(t *testing.T) {
		sb := array.NewStringBuilder(mem)
		defer sb.Release()
		sb.Append("abc")
		strArr := sb.NewArray()
		defer strArr.Release()

		emptyStr := sb.NewArray()
		defer emptyStr.Release()

		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
		db := array.NewDictionaryBuilder(mem, dictType).(*array.BinaryDictionaryBuilder)
		defer db.Release()
		require.NoError(t, db.AppendString("x"))
		dictArr := db.NewArray()
		defer dictArr.Release()

		nodes := []*schema.PrimitiveNode{
			schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1),
			schema.NewInt64Node("i64", parquet.Repetitions.Optional, -1),
			schema.NewFloat32Node("f32", parquet.Repetitions.Optional, -1),
			schema.NewFloat64Node("f64", parquet.Repetitions.Optional, -1),
		}
		for _, n := range nodes {
			for _, bad := range []arrow.Array{strArr, emptyStr, dictArr} {
				stats := metadata.NewStatistics(schema.NewColumn(n, 1, 0), mem)
				require.NotPanics(t, func() {
					err := stats.UpdateFromArrow(bad, true)
					require.ErrorIs(t, err, arrow.ErrInvalid)
				})
				assert.Equal(t, int64(0), stats.NullCount())
				assert.Equal(t, int64(0), stats.NumValues())
				assert.False(t, stats.HasMinMax())
			}
		}

		for _, n := range []*schema.PrimitiveNode{
			schema.NewBooleanNode("b", parquet.Repetitions.Optional, -1),
			schema.NewInt96Node("i96", parquet.Repetitions.Optional, -1),
			newFloat16Node("f16", parquet.Repetitions.Optional, -1),
		} {
			stats := metadata.NewStatistics(schema.NewColumn(n, 1, 0), mem)
			require.ErrorIs(t, stats.UpdateFromArrow(emptyStr, true), arrow.ErrNotImplemented)
			assert.Equal(t, int64(0), stats.NullCount())
			assert.Equal(t, int64(0), stats.NumValues())
		}
	})

	t.Run("same-width numeric mismatches leave counts unchanged", func(t *testing.T) {
		f32Data := array.NewData(arrow.PrimitiveTypes.Float32, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Float32Traits.CastToBytes([]float32{1.5, 0, -2.5})),
		}, nil, 1, 0)
		defer f32Data.Release()
		f32Arr := array.MakeFromData(f32Data)
		defer f32Arr.Release()

		i32Data := array.NewData(arrow.PrimitiveTypes.Int32, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{1, 0, -2})),
		}, nil, 1, 0)
		defer i32Data.Release()
		i32Arr := array.MakeFromData(i32Data)
		defer i32Arr.Release()

		f64Data := array.NewData(arrow.PrimitiveTypes.Float64, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Float64Traits.CastToBytes([]float64{1.5, 0, -2.5})),
		}, nil, 1, 0)
		defer f64Data.Release()
		f64Arr := array.MakeFromData(f64Data)
		defer f64Arr.Release()

		i64Data := array.NewData(arrow.PrimitiveTypes.Int64, 3, []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{1, 0, -2})),
		}, nil, 1, 0)
		defer i64Data.Release()
		i64Arr := array.MakeFromData(i64Data)
		defer i64Arr.Release()

		t.Run("Float32 array into Int32Statistics", func(t *testing.T) {
			descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
			stats := metadata.NewStatistics(descr, mem).(*metadata.Int32Statistics)
			require.ErrorIs(t, stats.UpdateFromArrow(f32Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(0), stats.NullCount())
			assert.Equal(t, int64(0), stats.NumValues())
			assert.False(t, stats.HasMinMax())

			stats.Update([]int32{10, 20}, 1)
			require.ErrorIs(t, stats.UpdateFromArrow(f32Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(1), stats.NullCount())
			assert.Equal(t, int64(2), stats.NumValues())
			require.True(t, stats.HasMinMax())
			assert.Equal(t, int32(10), stats.Min())
			assert.Equal(t, int32(20), stats.Max())
		})

		t.Run("Int32 array into Float32Statistics", func(t *testing.T) {
			descr := schema.NewColumn(schema.NewFloat32Node("f32", parquet.Repetitions.Optional, -1), 1, 0)
			stats := metadata.NewStatistics(descr, mem).(*metadata.Float32Statistics)
			require.ErrorIs(t, stats.UpdateFromArrow(i32Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(0), stats.NullCount())
			assert.Equal(t, int64(0), stats.NumValues())
			assert.False(t, stats.HasMinMax())

			stats.Update([]float32{0.5, 2.5}, 1)
			require.ErrorIs(t, stats.UpdateFromArrow(i32Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(1), stats.NullCount())
			assert.Equal(t, int64(2), stats.NumValues())
			require.True(t, stats.HasMinMax())
			assert.Equal(t, float32(0.5), stats.Min())
			assert.Equal(t, float32(2.5), stats.Max())
		})

		t.Run("Float64 array into Int64Statistics", func(t *testing.T) {
			descr := schema.NewColumn(schema.NewInt64Node("i64", parquet.Repetitions.Optional, -1), 1, 0)
			stats := metadata.NewStatistics(descr, mem).(*metadata.Int64Statistics)
			require.ErrorIs(t, stats.UpdateFromArrow(f64Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(0), stats.NullCount())
			assert.Equal(t, int64(0), stats.NumValues())
			assert.False(t, stats.HasMinMax())

			stats.Update([]int64{-5, 5}, 1)
			require.ErrorIs(t, stats.UpdateFromArrow(f64Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(1), stats.NullCount())
			assert.Equal(t, int64(2), stats.NumValues())
			require.True(t, stats.HasMinMax())
			assert.Equal(t, int64(-5), stats.Min())
			assert.Equal(t, int64(5), stats.Max())
		})

		t.Run("Int64 array into Float64Statistics", func(t *testing.T) {
			descr := schema.NewColumn(schema.NewFloat64Node("f64", parquet.Repetitions.Optional, -1), 1, 0)
			stats := metadata.NewStatistics(descr, mem).(*metadata.Float64Statistics)
			require.ErrorIs(t, stats.UpdateFromArrow(i64Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(0), stats.NullCount())
			assert.Equal(t, int64(0), stats.NumValues())
			assert.False(t, stats.HasMinMax())

			stats.Update([]float64{-0.5, 0.5}, 1)
			require.ErrorIs(t, stats.UpdateFromArrow(i64Arr, true), arrow.ErrInvalid)
			assert.Equal(t, int64(1), stats.NullCount())
			assert.Equal(t, int64(2), stats.NumValues())
			require.True(t, stats.HasMinMax())
			assert.Equal(t, -0.5, stats.Min())
			assert.Equal(t, 0.5, stats.Max())
		})
	})
}

func TestFixedLenByteArrayUpdateFromArrowNullsAndSlices(t *testing.T) {
	mem := memory.DefaultAllocator

	t.Run("FixedSizeBinary nulls and slice", func(t *testing.T) {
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
	})

	t.Run("Decimal128 big-endian signed order narrower width nulls and slice", func(t *testing.T) {
		n, err := schema.NewPrimitiveNodeLogical("dec128", parquet.Repetitions.Optional,
			schema.NewDecimalLogicalType(9, 2), parquet.Types.FixedLenByteArray, 4, -1)
		require.NoError(t, err)
		descr := schema.NewColumn(n, 1, 0)

		vals := []decimal128.Num{
			decimal128.FromI64(-9999),
			decimal128.FromI64(1),
			decimal128.FromI64(256),
			decimal128.FromI64(-999),
			decimal128.FromI64(-1),
			decimal128.FromI64(-256),
			decimal128.FromI64(9999),
		}
		// Index 3 (-999) is null; slice [1:6] contains [1, 256, null(-999), -1, -256]
		data := array.NewData(&arrow.Decimal128Type{Precision: 9, Scale: 2}, len(vals), []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b1110111}),
			memory.NewBufferBytes(arrow.Decimal128Traits.CastToBytes(vals)),
		}, nil, 1, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		defer arr.Release()

		sliced := array.NewSlice(arr, 1, 6)
		defer sliced.Release()

		stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
		require.NoError(t, stats.UpdateFromArrow(sliced, true))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, []byte{0xFF, 0xFF, 0xFF, 0x00}, []byte(stats.Min())) // -256 big-endian
		assert.Equal(t, []byte{0x00, 0x00, 0x01, 0x00}, []byte(stats.Max())) // 256 big-endian
		assert.Equal(t, int64(1), stats.NullCount())
		assert.Equal(t, int64(4), stats.NumValues())
	})

	t.Run("Decimal256 big-endian signed order narrower width nulls and slice", func(t *testing.T) {
		n, err := schema.NewPrimitiveNodeLogical("dec256", parquet.Repetitions.Optional,
			schema.NewDecimalLogicalType(9, 2), parquet.Types.FixedLenByteArray, 4, -1)
		require.NoError(t, err)
		descr := schema.NewColumn(n, 1, 0)

		vals := []decimal256.Num{
			decimal256.FromI64(-9999),
			decimal256.FromI64(1),
			decimal256.FromI64(256),
			decimal256.FromI64(-999),
			decimal256.FromI64(-1),
			decimal256.FromI64(-256),
			decimal256.FromI64(9999),
		}
		data := array.NewData(&arrow.Decimal256Type{Precision: 9, Scale: 2}, len(vals), []*memory.Buffer{
			memory.NewBufferBytes([]byte{0b1110111}),
			memory.NewBufferBytes(arrow.Decimal256Traits.CastToBytes(vals)),
		}, nil, 1, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		defer arr.Release()

		sliced := array.NewSlice(arr, 1, 6)
		defer sliced.Release()

		stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
		require.NoError(t, stats.UpdateFromArrow(sliced, true))
		require.True(t, stats.HasMinMax())
		assert.Equal(t, []byte{0xFF, 0xFF, 0xFF, 0x00}, []byte(stats.Min()))
		assert.Equal(t, []byte{0x00, 0x00, 0x01, 0x00}, []byte(stats.Max()))
		assert.Equal(t, int64(1), stats.NullCount())
		assert.Equal(t, int64(4), stats.NumValues())
	})

	t.Run("Decimal128 and Decimal256 overflow rejected without mutating stats and boundary values accepted", func(t *testing.T) {
		n, err := schema.NewPrimitiveNodeLogical("dec4", parquet.Repetitions.Optional,
			schema.NewDecimalLogicalType(9, 0), parquet.Types.FixedLenByteArray, 4, -1)
		require.NoError(t, err)
		descr := schema.NewColumn(n, 1, 0)

		t.Run("Decimal128", func(t *testing.T) {
			for _, badVal := range []int64{math.MaxInt32 + 1, math.MinInt32 - 1} {
				vals := []decimal128.Num{decimal128.FromI64(1), decimal128.FromI64(badVal)}
				data := array.NewData(&arrow.Decimal128Type{Precision: 10, Scale: 0}, len(vals), []*memory.Buffer{
					nil,
					memory.NewBufferBytes(arrow.Decimal128Traits.CastToBytes(vals)),
				}, nil, 0, 0)
				arr := array.MakeFromData(data)

				stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
				require.ErrorIs(t, stats.UpdateFromArrow(arr, true), arrow.ErrInvalid)
				assert.False(t, stats.HasMinMax())
				assert.Equal(t, int64(0), stats.NullCount())
				assert.Equal(t, int64(0), stats.NumValues())

				arr.Release()
				data.Release()
			}

			// Boundary representable values with an overflowing value in a null slot
			vals := []decimal128.Num{
				decimal128.FromI64(math.MinInt32),
				decimal128.FromI64(math.MaxInt32 + 1),
				decimal128.FromI64(math.MaxInt32),
			}
			data := array.NewData(&arrow.Decimal128Type{Precision: 10, Scale: 0}, len(vals), []*memory.Buffer{
				memory.NewBufferBytes([]byte{0b101}),
				memory.NewBufferBytes(arrow.Decimal128Traits.CastToBytes(vals)),
			}, nil, 1, 0)
			defer data.Release()
			arr := array.MakeFromData(data)
			defer arr.Release()

			stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
			require.NoError(t, stats.UpdateFromArrow(arr, true))
			require.True(t, stats.HasMinMax())
			assert.Equal(t, []byte{0x80, 0x00, 0x00, 0x00}, []byte(stats.Min()))
			assert.Equal(t, []byte{0x7F, 0xFF, 0xFF, 0xFF}, []byte(stats.Max()))
			assert.Equal(t, int64(1), stats.NullCount())
			assert.Equal(t, int64(2), stats.NumValues())
		})

		t.Run("Decimal256", func(t *testing.T) {
			for _, badVal := range []int64{math.MaxInt32 + 1, math.MinInt32 - 1} {
				vals := []decimal256.Num{decimal256.FromI64(1), decimal256.FromI64(badVal)}
				data := array.NewData(&arrow.Decimal256Type{Precision: 10, Scale: 0}, len(vals), []*memory.Buffer{
					nil,
					memory.NewBufferBytes(arrow.Decimal256Traits.CastToBytes(vals)),
				}, nil, 0, 0)
				arr := array.MakeFromData(data)

				stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
				require.ErrorIs(t, stats.UpdateFromArrow(arr, true), arrow.ErrInvalid)
				assert.False(t, stats.HasMinMax())
				assert.Equal(t, int64(0), stats.NullCount())
				assert.Equal(t, int64(0), stats.NumValues())

				arr.Release()
				data.Release()
			}

			vals := []decimal256.Num{
				decimal256.FromI64(math.MinInt32),
				decimal256.FromI64(math.MinInt32 - 1),
				decimal256.FromI64(math.MaxInt32),
			}
			data := array.NewData(&arrow.Decimal256Type{Precision: 10, Scale: 0}, len(vals), []*memory.Buffer{
				memory.NewBufferBytes([]byte{0b101}),
				memory.NewBufferBytes(arrow.Decimal256Traits.CastToBytes(vals)),
			}, nil, 1, 0)
			defer data.Release()
			arr := array.MakeFromData(data)
			defer arr.Release()

			stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
			require.NoError(t, stats.UpdateFromArrow(arr, true))
			require.True(t, stats.HasMinMax())
			assert.Equal(t, []byte{0x80, 0x00, 0x00, 0x00}, []byte(stats.Min()))
			assert.Equal(t, []byte{0x7F, 0xFF, 0xFF, 0xFF}, []byte(stats.Max()))
			assert.Equal(t, int64(1), stats.NullCount())
			assert.Equal(t, int64(2), stats.NumValues())
		})
	})

	t.Run("mismatched byte width leaves counts unchanged", func(t *testing.T) {
		n, err := schema.NewPrimitiveNode("flba", parquet.Repetitions.Optional, parquet.Types.FixedLenByteArray, -1, 4)
		require.NoError(t, err)
		descr := schema.NewColumn(n, 1, 0)

		bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 3})
		defer bldr.Release()
		bldr.Append([]byte("abc"))
		arr := bldr.NewArray()
		defer arr.Release()

		stats := metadata.NewStatistics(descr, mem).(*metadata.FixedLenByteArrayStatistics)
		require.ErrorIs(t, stats.UpdateFromArrow(arr, true), arrow.ErrInvalid)
		assert.Equal(t, int64(0), stats.NullCount())
		assert.Equal(t, int64(0), stats.NumValues())
		assert.False(t, stats.HasMinMax())
	})
}

func TestUpdateFromArrowMalformedBuffers(t *testing.T) {
	mem := memory.DefaultAllocator
	overflowOffset := 1 << (bits.UintSize - 2)

	i32Descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
	flbaNode, err := schema.NewPrimitiveNode("flba", parquet.Repetitions.Optional, parquet.Types.FixedLenByteArray, -1, 4)
	require.NoError(t, err)
	flbaDescr := schema.NewColumn(flbaNode, 1, 0)

	cases := []struct {
		name     string
		descr    *schema.Column
		dt       arrow.DataType
		length   int
		nulls    int
		offset   int
		validity []byte
		values   []byte
	}{
		{
			name:   "FixedLenByteArray/negative length",
			descr:  flbaDescr,
			dt:     &arrow.FixedSizeBinaryType{ByteWidth: 4},
			length: -1,
			nulls:  -2,
			offset: 2,
			values: make([]byte, 16),
		},
		{
			name:   "FixedLenByteArray/offset multiplication overflow",
			descr:  flbaDescr,
			dt:     &arrow.FixedSizeBinaryType{ByteWidth: 4},
			length: 2,
			nulls:  0,
			offset: overflowOffset,
			values: make([]byte, 16),
		},
		{
			name:     "FixedLenByteArray/negative offset with unknown null count",
			descr:    flbaDescr,
			dt:       &arrow.FixedSizeBinaryType{ByteWidth: 4},
			length:   2,
			nulls:    array.UnknownNullCount,
			offset:   -1,
			validity: []byte{0xFF},
			values:   make([]byte, 16),
		},
		{
			name:   "FixedLenByteArray/nulls greater than length",
			descr:  flbaDescr,
			dt:     &arrow.FixedSizeBinaryType{ByteWidth: 4},
			length: 2,
			nulls:  5,
			offset: 0,
			values: make([]byte, 16),
		},
		{
			name:   "Int32/negative length",
			descr:  i32Descr,
			dt:     arrow.PrimitiveTypes.Int32,
			length: -1,
			nulls:  -2,
			offset: 2,
		},
		{
			name:     "Int32/negative offset with unknown null count",
			descr:    i32Descr,
			dt:       arrow.PrimitiveTypes.Int32,
			length:   2,
			nulls:    array.UnknownNullCount,
			offset:   -1,
			validity: []byte{0xFF},
		},
		{
			name:   "Int32/nulls greater than length",
			descr:  i32Descr,
			dt:     arrow.PrimitiveTypes.Int32,
			length: 2,
			nulls:  5,
			offset: 0,
			values: make([]byte, 16),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var validBuf, valBuf *memory.Buffer
			if tc.validity != nil {
				validBuf = memory.NewBufferBytes(tc.validity)
			}
			if tc.values != nil {
				valBuf = memory.NewBufferBytes(tc.values)
			}

			data := array.NewData(tc.dt, tc.length, []*memory.Buffer{validBuf, valBuf}, nil, tc.nulls, tc.offset)
			defer data.Release()
			arr := array.MakeFromData(data)
			defer arr.Release()

			stats := metadata.NewStatistics(tc.descr, mem)
			stats.IncNumValues(7)
			stats.IncNulls(3)

			require.NotPanics(t, func() {
				err := stats.UpdateFromArrow(arr, true)
				require.ErrorIs(t, err, arrow.ErrInvalid)
			})
			assert.Equal(t, int64(7), stats.NumValues())
			assert.Equal(t, int64(3), stats.NullCount())
			assert.False(t, stats.HasMinMax())
		})
	}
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

func benchValidity(n, nullEvery int) []bool {
	valid := make([]bool, n)
	for i := range valid {
		valid[i] = i%nullEvery != 0
	}
	return valid
}

func benchValues(n int) []int64 {
	vals := make([]int64, n)
	for i := range vals {
		vals[i] = int64(i*7919%1009 - 504)
	}
	return vals
}

func benchInt64Array(b *testing.B, mem memory.Allocator, n int, valid []bool) *array.Int64 {
	b.Helper()
	bldr := array.NewInt64Builder(mem)
	defer bldr.Release()
	bldr.AppendValues(benchValues(n), valid)
	return bldr.NewInt64Array()
}

func benchFloat64Array(b *testing.B, mem memory.Allocator, n int, valid []bool) *array.Float64 {
	b.Helper()
	bldr := array.NewFloat64Builder(mem)
	defer bldr.Release()
	vals := make([]float64, n)
	for i, v := range benchValues(n) {
		vals[i] = float64(v) / 7
	}
	bldr.AppendValues(vals, valid)
	return bldr.NewFloat64Array()
}

func benchFixedSize16Array(b *testing.B, mem memory.Allocator, n int, valid []bool) *array.FixedSizeBinary {
	b.Helper()
	bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 16})
	defer bldr.Release()
	var value [16]byte
	for i, v := range benchValues(n) {
		if valid != nil && !valid[i] {
			bldr.AppendNull()
			continue
		}
		binary.BigEndian.PutUint64(value[:8], uint64(v))
		bldr.Append(value[:])
	}
	return bldr.NewFixedSizeBinaryArray()
}

func benchDecimal128Array(b *testing.B, mem memory.Allocator, n int, valid []bool) *array.Decimal128 {
	b.Helper()
	bldr := array.NewDecimal128Builder(mem, &arrow.Decimal128Type{Precision: 18, Scale: 0})
	defer bldr.Release()
	values := benchValues(n)
	nums := make([]decimal128.Num, len(values))
	for i, v := range values {
		nums[i] = decimal128.FromI64(v)
	}
	bldr.AppendValues(nums, valid)
	return bldr.NewDecimal128Array()
}

func benchDecimal256Array(b *testing.B, mem memory.Allocator, n int, valid []bool) *array.Decimal256 {
	b.Helper()
	bldr := array.NewDecimal256Builder(mem, &arrow.Decimal256Type{Precision: 38, Scale: 0})
	defer bldr.Release()
	values := benchValues(n)
	nums := make([]decimal256.Num, len(values))
	for i, v := range values {
		nums[i] = decimal256.FromI64(v)
	}
	bldr.AppendValues(nums, valid)
	return bldr.NewDecimal256Array()
}

func benchUpdateFromArrow(b *testing.B, descr *schema.Column, arr arrow.Array) {
	b.Helper()
	stats := metadata.NewStatistics(descr, memory.DefaultAllocator)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stats.Reset()
		if err := stats.UpdateFromArrow(arr, true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkUpdateFromArrow(b *testing.B) {
	const n = 65536
	mem := memory.DefaultAllocator

	int64Descr := schema.NewColumn(schema.NewInt64Node("i64", parquet.Repetitions.Optional, -1), 1, 0)
	float64Descr := schema.NewColumn(schema.NewFloat64Node("f64", parquet.Repetitions.Optional, -1), 1, 0)
	fsb16Descr := schema.NewColumn(schema.NewFixedLenByteArrayNode("fsb16", parquet.Repetitions.Optional, 16, -1), 1, 0)
	dec128Descr := schema.NewColumn(schema.MustPrimitive(schema.NewPrimitiveNodeLogical("dec128",
		parquet.Repetitions.Optional, schema.NewDecimalLogicalType(18, 0), parquet.Types.FixedLenByteArray, 8, -1)), 1, 0)
	dec256Descr := schema.NewColumn(schema.MustPrimitive(schema.NewPrimitiveNodeLogical("dec256",
		parquet.Repetitions.Optional, schema.NewDecimalLogicalType(38, 0), parquet.Types.FixedLenByteArray, 16, -1)), 1, 0)

	valid10 := benchValidity(n, 10)
	valid50 := benchValidity(n, 2)

	i64Dense := benchInt64Array(b, mem, n, nil)
	defer i64Dense.Release()
	i64Nulls10 := benchInt64Array(b, mem, n, valid10)
	defer i64Nulls10.Release()
	i64Nulls50 := benchInt64Array(b, mem, n, valid50)
	defer i64Nulls50.Release()
	i64Sliced := array.NewSlice(i64Dense, n/4, 3*n/4)
	defer i64Sliced.Release()
	f64Dense := benchFloat64Array(b, mem, n, nil)
	defer f64Dense.Release()
	f64Nulls10 := benchFloat64Array(b, mem, n, valid10)
	defer f64Nulls10.Release()
	fsb16Dense := benchFixedSize16Array(b, mem, n, nil)
	defer fsb16Dense.Release()
	fsb16Nulls10 := benchFixedSize16Array(b, mem, n, valid10)
	defer fsb16Nulls10.Release()
	dec128Dense := benchDecimal128Array(b, mem, n, nil)
	defer dec128Dense.Release()
	dec128Nulls10 := benchDecimal128Array(b, mem, n, valid10)
	defer dec128Nulls10.Release()
	dec256Dense := benchDecimal256Array(b, mem, n, nil)
	defer dec256Dense.Release()

	b.Run("Int64/dense", func(b *testing.B) { benchUpdateFromArrow(b, int64Descr, i64Dense) })
	b.Run("Int64/nulls_10pct", func(b *testing.B) { benchUpdateFromArrow(b, int64Descr, i64Nulls10) })
	b.Run("Int64/nulls_50pct", func(b *testing.B) { benchUpdateFromArrow(b, int64Descr, i64Nulls50) })
	b.Run("Int64/sliced_half", func(b *testing.B) { benchUpdateFromArrow(b, int64Descr, i64Sliced) })
	b.Run("Float64/dense", func(b *testing.B) { benchUpdateFromArrow(b, float64Descr, f64Dense) })
	b.Run("Float64/nulls_10pct", func(b *testing.B) { benchUpdateFromArrow(b, float64Descr, f64Nulls10) })
	b.Run("FixedLenByteArray/fsb16_dense", func(b *testing.B) { benchUpdateFromArrow(b, fsb16Descr, fsb16Dense) })
	b.Run("FixedLenByteArray/fsb16_nulls_10pct", func(b *testing.B) { benchUpdateFromArrow(b, fsb16Descr, fsb16Nulls10) })
	b.Run("FixedLenByteArray/dec128_len8_dense", func(b *testing.B) { benchUpdateFromArrow(b, dec128Descr, dec128Dense) })
	b.Run("FixedLenByteArray/dec128_len8_nulls_10pct", func(b *testing.B) { benchUpdateFromArrow(b, dec128Descr, dec128Nulls10) })
	b.Run("FixedLenByteArray/dec256_len16_dense", func(b *testing.B) { benchUpdateFromArrow(b, dec256Descr, dec256Dense) })
}
