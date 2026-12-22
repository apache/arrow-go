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

package file_test

import (
	"bytes"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeByteArrayBatches writes one row group where cols[c] is the sequence of
// WriteBatch slices written to column c.
func writeByteArrayBatches(t *testing.T, fields schema.FieldList, props *parquet.WriterProperties, cols [][][]parquet.ByteArray) []byte {
	t.Helper()
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	fw := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
	rgw := fw.AppendRowGroup()
	for i, batches := range cols {
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		baWriter := cw.(*file.ByteArrayColumnChunkWriter)
		for _, vals := range batches {
			defLevels := make([]int16, len(vals))
			for j := range defLevels {
				defLevels[j] = 1
			}
			_, err = baWriter.WriteBatch(vals, defLevels, nil)
			require.NoError(t, err)
		}
		require.NoError(t, cw.Close(), "col %d", i)
	}
	require.NoError(t, rgw.Close())
	require.NoError(t, fw.Close())
	return buf.Bytes()
}

func readColumnChunkStats(t *testing.T, rdr *file.Reader, col int) (metadata.TypedStatistics, metadata.EncodedStatistics) {
	t.Helper()
	cc, err := rdr.MetaData().RowGroup(0).ColumnChunk(col)
	require.NoError(t, err)
	stats, err := cc.Statistics()
	require.NoError(t, err)
	require.NotNil(t, stats)
	enc, err := stats.Encode()
	require.NoError(t, err)
	return stats, enc
}

func readColumnIndex(t *testing.T, rdr *file.Reader, col int) metadata.ColumnIndex {
	t.Helper()
	rgIdx, err := rdr.GetPageIndexReader().RowGroup(0)
	require.NoError(t, err)
	require.NotNil(t, rgIdx)
	colIdx, err := rgIdx.GetColumnIndex(col)
	require.NoError(t, err)
	require.NotNil(t, colIdx)
	return colIdx
}

func stringField(name string) schema.Node {
	return schema.MustPrimitive(schema.NewPrimitiveNodeLogical(
		name, parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, -1, -1))
}

func TestPerColumnMaxStatsSize(t *testing.T) {
	fields := schema.FieldList{
		stringField("keep"),
		stringField("drop_for"),
		stringField("drop_path"),
	}
	props := parquet.NewWriterProperties(
		parquet.WithMaxStatsSize(64),
		parquet.WithMaxStatsSizeFor("drop_for", 16),
		parquet.WithMaxStatsSizePath(parquet.ColumnPath{"drop_path"}, 16),
	)

	val := parquet.ByteArray(strings.Repeat("x", 32))
	data := writeByteArrayBatches(t, fields, props, [][][]parquet.ByteArray{{{val}}, {{val}}, {{val}}})

	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer rdr.Close()

	for col, want := range []bool{true, false, false} {
		stats, _ := readColumnChunkStats(t, rdr, col)
		assert.Equal(t, want, stats.HasMinMax(), "col %d", col)
	}
}

func TestStatsAndColumnIndexTruncationIndependence(t *testing.T) {
	longMin := strings.Repeat("a", 5000)
	longMax := strings.Repeat("z", 5000)
	fields := schema.FieldList{stringField("s")}
	input := [][][]parquet.ByteArray{{{parquet.ByteArray(longMin), parquet.ByteArray(longMax)}}}

	for _, pageVer := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		verName := "V1"
		if pageVer == parquet.DataPageV2 {
			verName = "V2"
		}
		t.Run(verName, func(t *testing.T) {
			t.Run("column index 16B and chunk stats 64B with exact observer", func(t *testing.T) {
				var observed []parquet.ColumnChunkBounds
				props := parquet.NewWriterProperties(
					parquet.WithDataPageVersion(pageVer),
					parquet.WithPageIndexEnabled(true),
					parquet.WithColumnIndexTruncateLength(16),
					parquet.WithStatsTruncateLength(64),
					parquet.WithColumnChunkBoundsObserver(func(b parquet.ColumnChunkBounds) {
						observed = append(observed, parquet.ColumnChunkBounds{
							Path:     b.Path,
							RowGroup: b.RowGroup,
							Column:   b.Column,
							Min:      bytes.Clone(b.Min),
							Max:      bytes.Clone(b.Max),
						})
					}),
				)

				data := writeByteArrayBatches(t, fields, props, input)

				require.Len(t, observed, 1)
				assert.Equal(t, []byte(longMin), observed[0].Min)
				assert.Equal(t, []byte(longMax), observed[0].Max)

				rdr, err := file.NewParquetReader(bytes.NewReader(data))
				require.NoError(t, err)
				defer rdr.Close()

				// ColumnIndex is preserved (not discarded despite >4096B strings) and <= 16B.
				colIdx := readColumnIndex(t, rdr, 0)
				require.Len(t, colIdx.GetMinValues(), 1)
				ciMin, ciMax := colIdx.GetMinValues()[0], colIdx.GetMaxValues()[0]
				assert.LessOrEqual(t, len(ciMin), 16)
				assert.LessOrEqual(t, len(ciMax), 16)
				assert.True(t, utf8.Valid(ciMin))
				assert.True(t, utf8.Valid(ciMax))
				assert.LessOrEqual(t, bytes.Compare(ciMin, []byte(longMin)), 0)
				assert.GreaterOrEqual(t, bytes.Compare(ciMax, []byte(longMax)), 0)

				// ColumnChunk statistics truncated to 64B and marked inexact.
				_, enc := readColumnChunkStats(t, rdr, 0)
				assert.Equal(t, 64, len(enc.Min))
				assert.Equal(t, 64, len(enc.Max))
				assert.True(t, utf8.Valid(enc.Min))
				assert.True(t, utf8.Valid(enc.Max))
				assert.LessOrEqual(t, bytes.Compare(enc.Min, []byte(longMin)), 0)
				assert.GreaterOrEqual(t, bytes.Compare(enc.Max, []byte(longMax)), 0)
				assert.True(t, enc.HasIsMinValueExact && !enc.IsMinValueExact)
				assert.True(t, enc.HasIsMaxValueExact && !enc.IsMaxValueExact)
			})

			t.Run("column index truncates before oversized chunk bounds are dropped", func(t *testing.T) {
				props := parquet.NewWriterProperties(
					parquet.WithDataPageVersion(pageVer),
					parquet.WithPageIndexEnabled(true),
					parquet.WithColumnIndexTruncateLengthFor("s", 16),
				)
				data := writeByteArrayBatches(t, fields, props, input)
				rdr, err := file.NewParquetReader(bytes.NewReader(data))
				require.NoError(t, err)
				defer rdr.Close()

				idx := readColumnIndex(t, rdr, 0)
				require.Equal(t, [][]byte{[]byte(longMin[:16])}, idx.GetMinValues())
				require.Equal(t, [][]byte{[]byte(longMax[:15] + "{")}, idx.GetMaxValues())
				stats := rdr.MetaData().RowGroups[0].Columns[0].MetaData.Statistics
				require.NotNil(t, stats)
				assert.Nil(t, stats.MinValue)
				assert.Nil(t, stats.MaxValue)
				assert.Nil(t, stats.IsMinValueExact)
				assert.Nil(t, stats.IsMaxValueExact)
			})

			t.Run("column index truncated while chunk stats remain exact", func(t *testing.T) {
				props := parquet.NewWriterProperties(
					parquet.WithDataPageVersion(pageVer),
					parquet.WithPageIndexEnabled(true),
					parquet.WithMaxStatsSize(8192),
					parquet.WithColumnIndexTruncateLength(16),
				)

				data := writeByteArrayBatches(t, fields, props, input)
				rdr, err := file.NewParquetReader(bytes.NewReader(data))
				require.NoError(t, err)
				defer rdr.Close()

				colIdx := readColumnIndex(t, rdr, 0)
				assert.Equal(t, 16, len(colIdx.GetMinValues()[0]))
				assert.Equal(t, 16, len(colIdx.GetMaxValues()[0]))

				_, enc := readColumnChunkStats(t, rdr, 0)
				assert.Equal(t, []byte(longMin), enc.Min)
				assert.Equal(t, []byte(longMax), enc.Max)
				assert.False(t, enc.HasIsMinValueExact)
				assert.False(t, enc.HasIsMaxValueExact)
			})

			t.Run("page header stats truncated when page index disabled", func(t *testing.T) {
				props := parquet.NewWriterProperties(
					parquet.WithDataPageVersion(pageVer),
					parquet.WithPageIndexEnabled(false),
					parquet.WithDictionaryDefault(false),
					parquet.WithStatsTruncateLengthFor("s", 24),
				)

				data := writeByteArrayBatches(t, fields, props, input)
				rdr, err := file.NewParquetReader(bytes.NewReader(data))
				require.NoError(t, err)
				defer rdr.Close()

				_, chunk := readColumnChunkStats(t, rdr, 0)
				assert.Equal(t, []byte(longMin[:24]), chunk.Min)
				assert.Equal(t, []byte(longMax[:23]+"{"), chunk.Max)
				assert.True(t, chunk.HasIsMinValueExact && !chunk.IsMinValueExact)
				assert.True(t, chunk.HasIsMaxValueExact && !chunk.IsMaxValueExact)

				pr, err := rdr.RowGroup(0).GetColumnPageReader(0)
				require.NoError(t, err)
				require.True(t, pr.Next())
				dp, ok := pr.Page().(file.DataPage)
				require.True(t, ok)
				pgStats := dp.Statistics()
				assert.Equal(t, 24, len(pgStats.Min))
				assert.Equal(t, 24, len(pgStats.Max))
				assert.True(t, pgStats.HasIsMinValueExact && !pgStats.IsMinValueExact)
				assert.True(t, pgStats.HasIsMaxValueExact && !pgStats.IsMaxValueExact)
			})
		})
	}
}

func TestColumnIndexBoundaryOrderAfterTruncation(t *testing.T) {
	fields := schema.FieldList{stringField("s")}

	writeTwoPages := func(p0, p1 []parquet.ByteArray, truncLen int64) metadata.ColumnIndex {
		props := parquet.NewWriterProperties(
			parquet.WithDictionaryDefault(false),
			parquet.WithPageIndexEnabled(true),
			parquet.WithDataPageSize(1),
			parquet.WithBatchSize(2),
			parquet.WithColumnIndexTruncateLength(truncLen),
		)
		data := writeByteArrayBatches(t, fields, props, [][][]parquet.ByteArray{{p0, p1}})
		rdr, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer rdr.Close()
		colIdx := readColumnIndex(t, rdr, 0)
		require.Len(t, colIdx.GetMinValues(), 2)
		return colIdx
	}

	// Untruncated pages are Unordered (min decreases "aaaz" -> "aaab", max increases "aaaz" -> "aazz"),
	// but after truncating to 2 bytes both pages collapse to ["aa", "ab"] which is valid Ascending.
	p0 := []parquet.ByteArray{[]byte("aaaz"), []byte("aaaz")}
	p1 := []parquet.ByteArray{[]byte("aaab"), []byte("aazz")}
	assert.Equal(t, metadata.Unordered, writeTwoPages(p0, p1, 0).GetBoundaryOrder())
	truncIdx := writeTwoPages(p0, p1, 2)
	assert.Equal(t, [][]byte{[]byte("aa"), []byte("aa")}, truncIdx.GetMinValues())
	assert.Equal(t, [][]byte{[]byte("ab"), []byte("ab")}, truncIdx.GetMaxValues())
	assert.Equal(t, metadata.Ascending, truncIdx.GetBoundaryOrder())

	// Distinct ascending pages stay Ascending after truncation.
	ascIdx := writeTwoPages(
		[]parquet.ByteArray{[]byte("aaaz"), []byte("bbbz")},
		[]parquet.ByteArray{[]byte("cccz"), []byte("dddz")},
		2,
	)
	assert.Equal(t, metadata.Ascending, ascIdx.GetBoundaryOrder())

	// Distinct descending pages stay Descending after truncation.
	descIdx := writeTwoPages(
		[]parquet.ByteArray{[]byte("mmma"), []byte("zzza")},
		[]parquet.ByteArray{[]byte("aaaa"), []byte("bbbb")},
		2,
	)
	assert.Equal(t, metadata.Descending, descIdx.GetBoundaryOrder())

	// Pages that remain Unordered after truncation report Unordered.
	unordIdx := writeTwoPages(
		[]parquet.ByteArray{[]byte("mmma"), []byte("mmmb")},
		[]parquet.ByteArray{[]byte("aaaa"), []byte("zzza")},
		2,
	)
	assert.Equal(t, metadata.Unordered, unordIdx.GetBoundaryOrder())
}

func TestBinaryIndexAndChunkTruncationAcrossPages(t *testing.T) {
	fields := schema.FieldList{schema.NewByteArrayNode("bin", parquet.Repetitions.Optional, -1)}
	props := parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(false), parquet.WithDataPageSize(1),
		parquet.WithPageIndexEnabled(true), parquet.WithColumnIndexTruncateLength(2),
		parquet.WithStatsTruncateLength(4), parquet.WithMaxStatsSize(4),
	)
	data := writeByteArrayBatches(t, fields, props, [][][]parquet.ByteArray{{
		{[]byte("abcu1")}, {[]byte("abcd2")},
	}})
	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer rdr.Close()

	idx := readColumnIndex(t, rdr, 0)
	require.Equal(t, [][]byte{[]byte("ab"), []byte("ab")}, idx.GetMinValues())
	require.Equal(t, [][]byte{[]byte("ac"), []byte("ac")}, idx.GetMaxValues())
	_, chunk := readColumnChunkStats(t, rdr, 0)
	require.Equal(t, []byte("abcd"), chunk.Min)
	require.Equal(t, []byte("abcv"), chunk.Max)
	require.True(t, chunk.HasIsMinValueExact && !chunk.IsMinValueExact)
	require.True(t, chunk.HasIsMaxValueExact && !chunk.IsMaxValueExact)
}

func TestStatsTruncationRawBinaryAllFFMax(t *testing.T) {
	fields := schema.FieldList{
		schema.MustPrimitive(schema.NewPrimitiveNodeLogical("bin", parquet.Repetitions.Optional, schema.NoLogicalType{}, parquet.Types.ByteArray, -1, -1)),
	}
	minVal := parquet.ByteArray{0x01, 0x02, 0x03, 0x04, 0x05, 0x06}
	maxVal := parquet.ByteArray{0xFF, 0xFF, 0xFF, 0xFF, 0xFF}

	t.Run("untruncatable max kept exact when within MaxStatsSize", func(t *testing.T) {
		props := parquet.NewWriterProperties(
			parquet.WithStatsTruncateLength(4),
			parquet.WithMaxStatsSize(16),
		)
		data := writeByteArrayBatches(t, fields, props, [][][]parquet.ByteArray{{{minVal, maxVal}}})
		rdr, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer rdr.Close()

		_, enc := readColumnChunkStats(t, rdr, 0)
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, enc.Min)
		assert.True(t, enc.HasIsMinValueExact && !enc.IsMinValueExact)
		assert.Equal(t, []byte(maxVal), enc.Max)
		assert.False(t, enc.HasIsMaxValueExact)
	})

	t.Run("dropped untruncatable max does not fabricate empty Max on read", func(t *testing.T) {
		props := parquet.NewWriterProperties(
			parquet.WithStatsTruncateLength(4),
			parquet.WithMaxStatsSize(4),
		)
		data := writeByteArrayBatches(t, fields, props, [][][]parquet.ByteArray{{{minVal, maxVal}}})

		rdr, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer rdr.Close()

		// Verify raw Thrift footer wrote truncated MinValue (4 bytes, inexact) and dropped MaxValue.
		thStats := rdr.MetaData().RowGroups[0].Columns[0].MetaData.Statistics
		require.NotNil(t, thStats)
		assert.Equal(t, []byte{0x01, 0x02, 0x03, 0x04}, thStats.MinValue)
		require.NotNil(t, thStats.IsMinValueExact)
		assert.False(t, *thStats.IsMinValueExact)
		assert.Nil(t, thStats.MaxValue)
		assert.Nil(t, thStats.IsMaxValueExact)

		// TypedStatistics only has a single HasMinMax(); partial bounds must NOT report
		// HasMinMax()==true with a fabricated empty Max.
		stats, enc := readColumnChunkStats(t, rdr, 0)
		assert.False(t, stats.HasMinMax())
		assert.False(t, enc.HasMin)
		assert.False(t, enc.HasMax)
	})
}
