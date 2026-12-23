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
	"encoding/binary"
	"math"
	"testing"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type minMaxValueProvider struct {
	*format.Statistics
}

func (p *minMaxValueProvider) GetMin() []byte { return p.GetMinValue() }
func (p *minMaxValueProvider) GetMax() []byte { return p.GetMaxValue() }
func (p *minMaxValueProvider) IsSetMin() bool { return p.IsSetMinValue() }
func (p *minMaxValueProvider) IsSetMax() bool { return p.IsSetMaxValue() }

func makeLogicalColumn(t *testing.T, name string, phys parquet.Type, logical schema.LogicalType, typeLen int) *schema.Column {
	t.Helper()
	node, err := schema.NewPrimitiveNodeLogical(name, parquet.Repetitions.Optional, logical, phys, typeLen, -1)
	require.NoError(t, err)
	return schema.NewColumn(node, 1, 0)
}

func makeConvertedColumn(t *testing.T, name string, phys parquet.Type, converted schema.ConvertedType, typeLen int) *schema.Column {
	t.Helper()
	node, err := schema.NewPrimitiveNodeConverted(name, parquet.Repetitions.Optional, phys, converted, typeLen, 0, 0, -1)
	require.NoError(t, err)
	return schema.NewColumn(node, 1, 0)
}

func TestEncodedStatisticsTruncateUTF8(t *testing.T) {
	strCol := makeLogicalColumn(t, "s", parquet.Types.ByteArray, schema.StringLogicalType{}, -1)

	tests := []struct {
		name     string
		min      []byte
		max      []byte
		maxBytes int
		wantMin  []byte
		wantMax  []byte
		minTrunc bool
		maxTrunc bool
	}{
		{
			name:     "disabled zero",
			min:      []byte("abcdef"),
			max:      []byte("uvwxyz"),
			maxBytes: 0,
			wantMin:  []byte("abcdef"),
			wantMax:  []byte("uvwxyz"),
		},
		{
			name:     "already within limit",
			min:      []byte("abc"),
			max:      []byte("xyz"),
			maxBytes: 3,
			wantMin:  []byte("abc"),
			wantMax:  []byte("xyz"),
		},
		{
			name:     "ascii",
			min:      []byte("abcdef"),
			max:      []byte("abcdef"),
			maxBytes: 3,
			wantMin:  []byte("abc"),
			wantMax:  []byte("abd"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "multibyte rune boundaries 2-3-4 byte",
			min:      []byte("abé€😀"),
			max:      []byte("abé€😀"),
			maxBytes: 3,
			wantMin:  []byte("ab"),
			wantMax:  []byte("ac"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "multibyte 3-byte euro boundary",
			min:      []byte("a€bc"),
			max:      []byte("a€bc"),
			maxBytes: 4,
			wantMin:  []byte("a€"),
			wantMax:  []byte("a\u20ad"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "byte width growth U+007F to U+0080 fits",
			min:      []byte("a\x7f\u00e9"),
			max:      []byte("a\x7f\u00e9"),
			maxBytes: 3,
			wantMin:  []byte("a\x7f"),
			wantMax:  []byte("a\u0080"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "byte width growth U+007F overflows and backtracks",
			min:      []byte("a\x7fxx"),
			max:      []byte("a\x7fxx"),
			maxBytes: 2,
			wantMin:  []byte("a\x7f"),
			wantMax:  []byte("b"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "byte width growth U+07FF to U+0800 fits",
			min:      []byte("\u07ff\u00e9"),
			max:      []byte("\u07ff\u00e9"),
			maxBytes: 3,
			wantMin:  []byte("\u07ff"),
			wantMax:  []byte("\u0800"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "byte width growth U+07FF overflows and backtracks",
			min:      []byte("a\u07ffxx"),
			max:      []byte("a\u07ffxx"),
			maxBytes: 3,
			wantMin:  []byte("a\u07ff"),
			wantMax:  []byte("b"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "byte width growth U+FFFF to U+10000 fits",
			min:      []byte("\uffff\u00e9"),
			max:      []byte("\uffff\u00e9"),
			maxBytes: 4,
			wantMin:  []byte("\uffff"),
			wantMax:  []byte("\U00010000"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "byte width growth U+FFFF overflows and backtracks",
			min:      []byte("a\uffffxx"),
			max:      []byte("a\uffffxx"),
			maxBytes: 4,
			wantMin:  []byte("a\uffff"),
			wantMax:  []byte("b"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "surrogate boundary U+D7FF to U+E000",
			min:      []byte("\ud7ffabc"),
			max:      []byte("\ud7ffabc"),
			maxBytes: 3,
			wantMin:  []byte("\ud7ff"),
			wantMax:  []byte("\ue000"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "U+10FFFF carry backtracks to previous rune",
			min:      []byte("a\U0010ffffxx"),
			max:      []byte("a\U0010ffffxx"),
			maxBytes: 5,
			wantMin:  []byte("a\U0010ffff"),
			wantMax:  []byte("b"),
			minTrunc: true,
			maxTrunc: true,
		},
		{
			name:     "all U+10FFFF untruncatable max stays exact",
			min:      []byte("\U0010ffff\U0010ffff"),
			max:      []byte("\U0010ffff\U0010ffff"),
			maxBytes: 4,
			wantMin:  []byte("\U0010ffff"),
			wantMax:  []byte("\U0010ffff\U0010ffff"),
			minTrunc: true,
			maxTrunc: false,
		},
		{
			name:     "maxBytes smaller than first rune",
			min:      []byte("😀abc"),
			max:      []byte("😀abc"),
			maxBytes: 2,
			wantMin:  []byte("😀abc"),
			wantMax:  []byte("😀abc"),
		},
		{
			name:     "invalid utf8 left unchanged",
			min:      []byte{0x61, 0xFF, 0xFE, 0x62},
			max:      []byte{0x61, 0xFF, 0xFE, 0x63},
			maxBytes: 2,
			wantMin:  []byte{0x61, 0xFF, 0xFE, 0x62},
			wantMax:  []byte{0x61, 0xFF, 0xFE, 0x63},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var es metadata.EncodedStatistics
			es.SetMin(bytes.Clone(tc.min)).SetMax(bytes.Clone(tc.max))
			es.Truncate(strCol, tc.maxBytes)

			assert.Equal(t, tc.wantMin, es.Min)
			assert.Equal(t, tc.wantMax, es.Max)
			assert.Equal(t, tc.minTrunc, es.HasIsMinValueExact)
			assert.Equal(t, tc.maxTrunc, es.HasIsMaxValueExact)
			if tc.minTrunc {
				assert.False(t, es.IsMinValueExact)
				assert.LessOrEqual(t, len(es.Min), tc.maxBytes)
				assert.True(t, utf8.Valid(es.Min))
				assert.LessOrEqual(t, bytes.Compare(es.Min, tc.min), 0)
			}
			if tc.maxTrunc {
				assert.False(t, es.IsMaxValueExact)
				assert.LessOrEqual(t, len(es.Max), tc.maxBytes)
				assert.True(t, utf8.Valid(es.Max))
				assert.GreaterOrEqual(t, bytes.Compare(es.Max, tc.max), 0)
			}
		})
	}
}

func TestEncodedStatisticsTruncateUTF8Types(t *testing.T) {
	cols := []*schema.Column{
		makeLogicalColumn(t, "str", parquet.Types.ByteArray, schema.StringLogicalType{}, -1),
		makeLogicalColumn(t, "str_ptr", parquet.Types.ByteArray, &schema.StringLogicalType{}, -1),
		makeLogicalColumn(t, "enum", parquet.Types.ByteArray, schema.EnumLogicalType{}, -1),
		makeLogicalColumn(t, "enum_ptr", parquet.Types.ByteArray, &schema.EnumLogicalType{}, -1),
		makeConvertedColumn(t, "c_utf8", parquet.Types.ByteArray, schema.ConvertedTypes.UTF8, -1),
		makeConvertedColumn(t, "c_enum", parquet.Types.ByteArray, schema.ConvertedTypes.Enum, -1),
	}

	for _, col := range cols {
		t.Run(col.Name(), func(t *testing.T) {
			var es metadata.EncodedStatistics
			es.SetMin([]byte("abé")).SetMax([]byte("abé"))
			es.Truncate(col, 3)
			assert.Equal(t, []byte("ab"), es.Min)
			assert.Equal(t, []byte("ac"), es.Max)
			assert.True(t, utf8.Valid(es.Min))
			assert.True(t, utf8.Valid(es.Max))
			assert.True(t, es.HasIsMinValueExact && !es.IsMinValueExact)
			assert.True(t, es.HasIsMaxValueExact && !es.IsMaxValueExact)
		})
	}
}

func TestBoundedStatisticsTruncation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		logical schema.LogicalType
		limit   int64
		values  []parquet.ByteArray
	}{
		{"binary carry", schema.NoLogicalType{}, 4, []parquet.ByteArray{[]byte("aaaaa"), {0x62, 0xff, 0xff, 0xff, 0xff}}},
		{"binary all FF", schema.NoLogicalType{}, 4, []parquet.ByteArray{[]byte("aaaaa"), {0xff, 0xff, 0xff, 0xff, 0xff}}},
		{"equal prefix", schema.NoLogicalType{}, 4, []parquet.ByteArray{[]byte("aaabc"), []byte("aaab")}},
		{"valid UTF-8", schema.StringLogicalType{}, -1, []parquet.ByteArray{[]byte("ab世界")}},
		{"invalid suffix", schema.StringLogicalType{}, -1, []parquet.ByteArray{[]byte("abcdef"), []byte("abcde\xff")}},
		{"json", schema.JSONLogicalType{}, 3, []parquet.ByteArray{[]byte(`{"k":1}`)}},
		{"bson", schema.BSONLogicalType{}, 3, []parquet.ByteArray{{5, 0, 0, 0, 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col := makeLogicalColumn(t, "s", parquet.Types.ByteArray, tc.logical, -1)
			const maxSize = 3
			limit := metadata.StatisticsCollectionLimit(col, maxSize, 4)
			require.Equal(t, tc.limit, limit)
			page := metadata.NewStatisticsWithSizeLimit(col, nil, limit).(*metadata.ByteArrayStatistics)
			chunk := metadata.NewStatisticsWithSizeLimit(col, nil, limit)
			full := metadata.NewByteArrayStatistics(col, memory.DefaultAllocator)
			for _, v := range tc.values {
				page.Update([]parquet.ByteArray{v}, 0)
				chunk.Merge(page)
				page.Reset()
			}
			full.Update(tc.values, 0)
			for _, length := range []int{0, 2, 3, 4} {
				want, err := full.Encode()
				require.NoError(t, err)
				want.Truncate(col, length)
				want.ApplyStatSizeLimits(maxSize)
				got, err := metadata.EncodeStatisticsWithTruncation(chunk, length)
				require.NoError(t, err)
				got.ApplyStatSizeLimits(maxSize)
				require.Equal(t, want, got, "truncate length %d", length)
			}
		})
	}
}

func TestEncodedStatisticsTruncateRawBinary(t *testing.T) {
	cols := []*schema.Column{
		makeLogicalColumn(t, "bin", parquet.Types.ByteArray, schema.NoLogicalType{}, -1),
		makeLogicalColumn(t, "bin_ptr", parquet.Types.ByteArray, &schema.NoLogicalType{}, -1),
	}
	for _, col := range cols {
		t.Run(col.Name(), func(t *testing.T) {
			rawMin := []byte{0x01, 0x02, 0x03, 0x04, 0x05}
			rawMax := []byte{0x01, 0xFF, 0xFF, 0x05}
			var es metadata.EncodedStatistics
			es.SetMin(rawMin).SetMax(rawMax)
			es.Truncate(col, 3)

			assert.Equal(t, []byte{0x01, 0x02, 0x03}, es.Min)
			assert.Equal(t, []byte{0x02}, es.Max)
			assert.True(t, es.HasIsMinValueExact && !es.IsMinValueExact)
			assert.True(t, es.HasIsMaxValueExact && !es.IsMaxValueExact)

			// Mutating original slices must not affect truncated bounds.
			rawMin[0] = 0xAA
			rawMax[0] = 0xBB
			assert.Equal(t, byte(0x01), es.Min[0])
			assert.Equal(t, byte(0x02), es.Max[0])

			// All-0xFF max is untruncatable and stays exact; ApplyStatSizeLimits drops it cleanly.
			var allFF metadata.EncodedStatistics
			allFF.SetMin([]byte{0x01, 0x02, 0x03, 0x04}).SetMax([]byte{0xFF, 0xFF, 0xFF, 0x01})
			allFF.Truncate(col, 3)
			assert.Equal(t, []byte{0x01, 0x02, 0x03}, allFF.Min)
			assert.True(t, allFF.HasIsMinValueExact && !allFF.IsMinValueExact)
			assert.Equal(t, []byte{0xFF, 0xFF, 0xFF, 0x01}, allFF.Max)
			assert.False(t, allFF.HasIsMaxValueExact)

			allFF.ApplyStatSizeLimits(3)
			assert.True(t, allFF.HasMin)
			assert.True(t, allFF.HasIsMinValueExact && !allFF.IsMinValueExact)
			assert.False(t, allFF.HasMax)
			assert.Nil(t, allFF.Max)
			assert.False(t, allFF.HasIsMaxValueExact)
		})
	}
}

func TestEncodedStatisticsTruncateIneligibleColumns(t *testing.T) {
	ineligible := []*schema.Column{
		makeLogicalColumn(t, "json", parquet.Types.ByteArray, schema.JSONLogicalType{}, -1),
		makeConvertedColumn(t, "c_json", parquet.Types.ByteArray, schema.ConvertedTypes.JSON, -1),
		makeLogicalColumn(t, "bson", parquet.Types.ByteArray, schema.BSONLogicalType{}, -1),
		makeConvertedColumn(t, "c_bson", parquet.Types.ByteArray, schema.ConvertedTypes.BSON, -1),
		makeLogicalColumn(t, "ba_decimal", parquet.Types.ByteArray, schema.NewDecimalLogicalType(10, 2), -1),
		makeLogicalColumn(t, "flba_plain", parquet.Types.FixedLenByteArray, schema.NoLogicalType{}, 16),
		makeLogicalColumn(t, "flba_uuid", parquet.Types.FixedLenByteArray, schema.UUIDLogicalType{}, 16),
		makeLogicalColumn(t, "flba_decimal", parquet.Types.FixedLenByteArray, schema.NewDecimalLogicalType(10, 2), 16),
		makeLogicalColumn(t, "int64_col", parquet.Types.Int64, schema.NoLogicalType{}, -1),
		makeLogicalColumn(t, "geom", parquet.Types.ByteArray, schema.GeometryLogicalType{}, -1),
		makeLogicalColumn(t, "geog", parquet.Types.ByteArray, schema.GeographyLogicalType{}, -1),
	}

	val := bytes.Repeat([]byte{'a'}, 16)
	for _, col := range ineligible {
		t.Run(col.Name(), func(t *testing.T) {
			var es metadata.EncodedStatistics
			es.SetMin(bytes.Clone(val)).SetMax(bytes.Clone(val))
			es.Truncate(col, 4)

			assert.Equal(t, val, es.Min)
			assert.Equal(t, val, es.Max)
			assert.False(t, es.HasIsMinValueExact)
			assert.False(t, es.HasIsMaxValueExact)
		})
	}
}

func TestEncodedStatisticsExactnessThriftRoundTrip(t *testing.T) {
	col := makeLogicalColumn(t, "s", parquet.Types.ByteArray, schema.StringLogicalType{}, -1)

	t.Run("untruncated omits exactness flags", func(t *testing.T) {
		var es metadata.EncodedStatistics
		es.SetMin([]byte("abc")).SetMax([]byte("xyz")).SetNullCount(0)
		th := es.ToThrift()
		assert.Nil(t, th.IsMinValueExact)
		assert.Nil(t, th.IsMaxValueExact)

		decoded := metadata.NewStatisticsFromEncoded(col, memory.DefaultAllocator, 2, &minMaxValueProvider{th})
		require.True(t, decoded.HasMinMax())
		roundTripped, err := decoded.Encode()
		require.NoError(t, err)
		assert.Equal(t, []byte("abc"), roundTripped.Min)
		assert.Equal(t, []byte("xyz"), roundTripped.Max)
		assert.False(t, roundTripped.HasIsMinValueExact)
		assert.False(t, roundTripped.HasIsMaxValueExact)
	})

	t.Run("truncated emits false and round-trips", func(t *testing.T) {
		var es metadata.EncodedStatistics
		es.SetMin([]byte("aaaaaaaa")).SetMax([]byte("zzzzzzzz")).SetNullCount(0)
		es.Truncate(col, 4)

		th := es.ToThrift()
		require.NotNil(t, th.IsMinValueExact)
		require.NotNil(t, th.IsMaxValueExact)
		assert.False(t, *th.IsMinValueExact)
		assert.False(t, *th.IsMaxValueExact)

		decoded := metadata.NewStatisticsFromEncoded(col, memory.DefaultAllocator, 2, &minMaxValueProvider{th})
		require.True(t, decoded.HasMinMax())
		roundTripped, err := decoded.Encode()
		require.NoError(t, err)
		assert.True(t, roundTripped.HasIsMinValueExact)
		assert.False(t, roundTripped.IsMinValueExact)
		assert.True(t, roundTripped.HasIsMaxValueExact)
		assert.False(t, roundTripped.IsMaxValueExact)

		decoded.Reset()
		afterReset, err := decoded.Encode()
		require.NoError(t, err)
		assert.False(t, afterReset.HasIsMinValueExact)
		assert.False(t, afterReset.HasIsMaxValueExact)
	})

	t.Run("partial min without max does not fabricate bound", func(t *testing.T) {
		var es metadata.EncodedStatistics
		es.SetMin([]byte("aaaa")).SetIsMinValueExact(false).SetNullCount(0)
		th := es.ToThrift()

		decoded := metadata.NewStatisticsFromEncoded(col, memory.DefaultAllocator, 1, &minMaxValueProvider{th})
		assert.False(t, decoded.HasMinMax())
		enc, err := decoded.Encode()
		require.NoError(t, err)
		assert.False(t, enc.HasMin)
		assert.False(t, enc.HasMax)
		assert.False(t, enc.HasIsMinValueExact)
		assert.False(t, enc.HasIsMaxValueExact)
	})

	t.Run("ApplyStatSizeLimits clears exactness flags on dropped bounds", func(t *testing.T) {
		var es metadata.EncodedStatistics
		es.SetMin([]byte("aaaaaaaa")).SetMax([]byte("zzzzzzzz"))
		es.Truncate(col, 4)
		es.ApplyStatSizeLimits(2)

		assert.False(t, es.HasMin)
		assert.False(t, es.HasMax)
		assert.False(t, es.HasIsMinValueExact)
		assert.False(t, es.HasIsMaxValueExact)
		th := es.ToThrift()
		assert.Nil(t, th.IsMinValueExact)
		assert.Nil(t, th.IsMaxValueExact)
	})
}

func TestStatisticsMergeExactness(t *testing.T) {
	col := makeLogicalColumn(t, "s", parquet.Types.ByteArray, schema.StringLogicalType{}, -1)

	makeStats := func(minVal, maxVal string, hasMinEx, minEx, hasMaxEx, maxEx bool) *metadata.ByteArrayStatistics {
		var es metadata.EncodedStatistics
		es.SetMin([]byte(minVal)).SetMax([]byte(maxVal)).SetNullCount(0)
		if hasMinEx {
			es.SetIsMinValueExact(minEx)
		}
		if hasMaxEx {
			es.SetIsMaxValueExact(maxEx)
		}
		return metadata.NewByteArrayStatisticsFromEncoded(col, memory.DefaultAllocator, 1, &minMaxValueProvider{es.ToThrift()})
	}

	t.Run("empty target copies rhs exactness", func(t *testing.T) {
		dst := metadata.NewByteArrayStatistics(col, memory.DefaultAllocator)
		src := makeStats("aa", "zz", true, false, true, true)
		dst.Merge(src)

		enc, err := dst.Encode()
		require.NoError(t, err)
		assert.True(t, enc.HasIsMinValueExact && !enc.IsMinValueExact)
		assert.True(t, enc.HasIsMaxValueExact && enc.IsMaxValueExact)
	})

	t.Run("strictly wider rhs replaces exactness", func(t *testing.T) {
		dst := makeStats("bb", "yy", true, true, true, true)
		src := makeStats("aa", "zz", true, false, false, false)
		dst.Merge(src)

		enc, err := dst.Encode()
		require.NoError(t, err)
		assert.Equal(t, []byte("aa"), enc.Min)
		assert.Equal(t, []byte("zz"), enc.Max)
		assert.True(t, enc.HasIsMinValueExact && !enc.IsMinValueExact)
		assert.False(t, enc.HasIsMaxValueExact)
	})

	t.Run("strictly narrower rhs keeps dst exactness", func(t *testing.T) {
		dst := makeStats("aa", "zz", true, false, true, true)
		src := makeStats("bb", "yy", true, true, true, false)
		dst.Merge(src)

		enc, err := dst.Encode()
		require.NoError(t, err)
		assert.True(t, enc.HasIsMinValueExact && !enc.IsMinValueExact)
		assert.True(t, enc.HasIsMaxValueExact && enc.IsMaxValueExact)
	})

	t.Run("equal bounds prefer exact over truncated, and truncated over unset", func(t *testing.T) {
		// min: truncated + exact -> exact; max: unset + truncated -> truncated
		dst := makeStats("aa", "zz", true, false, false, false)
		src := makeStats("aa", "zz", true, true, true, false)
		dst.Merge(src)

		enc, err := dst.Encode()
		require.NoError(t, err)
		assert.True(t, enc.HasIsMinValueExact && enc.IsMinValueExact)
		assert.True(t, enc.HasIsMaxValueExact && !enc.IsMaxValueExact)

		// unset + unset -> unset
		dst2 := makeStats("aa", "zz", false, false, false, false)
		src2 := makeStats("aa", "zz", false, false, false, false)
		dst2.Merge(src2)
		enc2, err := dst2.Encode()
		require.NoError(t, err)
		assert.False(t, enc2.HasIsMinValueExact)
		assert.False(t, enc2.HasIsMaxValueExact)
	})

	t.Run("Float64 Merge ignores NaN rhs exactness", func(t *testing.T) {
		fCol := makeLogicalColumn(t, "f", parquet.Types.Double, schema.NoLogicalType{}, -1)
		encodeF64 := func(v float64) []byte {
			b := make([]byte, 8)
			binary.LittleEndian.PutUint64(b, math.Float64bits(v))
			return b
		}
		var nanES metadata.EncodedStatistics
		nanES.SetMin(encodeF64(math.NaN())).SetMax(encodeF64(math.NaN())).
			SetIsMinValueExact(false).SetIsMaxValueExact(false).SetNullCount(0)
		nanStats := metadata.NewFloat64StatisticsFromEncoded(fCol, memory.DefaultAllocator, 1, &minMaxValueProvider{nanES.ToThrift()})
		require.True(t, nanStats.HasMinMax())

		// Empty target: remains unset without inheriting NaN rhs exactness.
		emptyDst := metadata.NewFloat64Statistics(fCol, memory.DefaultAllocator)
		emptyDst.Merge(nanStats)
		assert.False(t, emptyDst.HasMinMax())
		emptyDst.SetMinMax(1.0, 2.0)
		emptyEnc, err := emptyDst.Encode()
		require.NoError(t, err)
		assert.False(t, emptyEnc.HasIsMinValueExact)
		assert.False(t, emptyEnc.HasIsMaxValueExact)

		// Populated exact target: keeps its bounds and exactness flags intact.
		var exactES metadata.EncodedStatistics
		exactES.SetMin(encodeF64(1.0)).SetMax(encodeF64(2.0)).
			SetIsMinValueExact(true).SetIsMaxValueExact(true).SetNullCount(0)
		popDst := metadata.NewFloat64StatisticsFromEncoded(fCol, memory.DefaultAllocator, 2, &minMaxValueProvider{exactES.ToThrift()})
		popDst.Merge(nanStats)
		popEnc, err := popDst.Encode()
		require.NoError(t, err)
		assert.Equal(t, 1.0, popDst.Min())
		assert.Equal(t, 2.0, popDst.Max())
		assert.True(t, popEnc.HasIsMinValueExact && popEnc.IsMinValueExact)
		assert.True(t, popEnc.HasIsMaxValueExact && popEnc.IsMaxValueExact)
	})
}
