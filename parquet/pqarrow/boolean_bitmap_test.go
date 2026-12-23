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

package pqarrow

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBooleanBitmapReadAcrossPages(t *testing.T) {
	const numValues = 128
	for _, tc := range []struct {
		name     string
		encoding parquet.Encoding
	}{
		{name: "plain", encoding: parquet.Encodings.Plain},
		{name: "rle", encoding: parquet.Encodings.RLE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			schema := arrow.NewSchema([]arrow.Field{{
				Name:     "bools",
				Type:     arrow.FixedWidthTypes.Boolean,
				Nullable: true,
			}}, nil)

			bldr := array.NewBooleanBuilder(mem)
			defer bldr.Release()
			for i := 0; i < numValues; i++ {
				if i%5 == 0 {
					bldr.AppendNull()
				} else {
					bldr.Append(i%2 == 0)
				}
			}
			expected := bldr.NewBooleanArray()
			defer expected.Release()

			var buf bytes.Buffer
			writer, err := NewFileWriter(schema, &buf,
				parquet.NewWriterProperties(
					parquet.WithCompression(compress.Codecs.Uncompressed),
					parquet.WithDataPageSize(1),
					parquet.WithEncoding(tc.encoding),
				),
				NewArrowWriterProperties(WithAllocator(mem)),
			)
			require.NoError(t, err)

			record := array.NewRecordBatch(schema, []arrow.Array{expected}, numValues)
			require.NoError(t, writer.WriteBuffered(record))
			record.Release()
			require.NoError(t, writer.Close())

			parquetReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
				file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer parquetReader.Close()

			reader, err := NewFileReader(parquetReader, ArrowReadProperties{}, mem)
			require.NoError(t, err)

			column, err := reader.GetColumn(context.Background(), 0)
			require.NoError(t, err)
			defer column.Release()

			got, err := column.NextBatch(numValues)
			require.NoError(t, err)
			defer got.Release()

			require.Len(t, got.Chunks(), 1)
			require.True(t, array.Equal(expected, got.Chunk(0)))
		})
	}
}

func TestBooleanRecordReaderValuesRemainByteEncoded(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const numValues = 10
	schema := arrow.NewSchema([]arrow.Field{{
		Name:     "bools",
		Type:     arrow.FixedWidthTypes.Boolean,
		Nullable: false,
	}}, nil)
	want := []byte{1, 0, 1, 1, 0, 0, 1, 0, 1, 1}

	bldr := array.NewBooleanBuilder(mem)
	defer bldr.Release()
	for _, value := range want {
		bldr.Append(value != 0)
	}
	expected := bldr.NewBooleanArray()
	defer expected.Release()

	var buf bytes.Buffer
	writer, err := NewFileWriter(schema, &buf,
		parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Uncompressed)),
		NewArrowWriterProperties(WithAllocator(mem)),
	)
	require.NoError(t, err)
	record := array.NewRecordBatch(schema, []arrow.Array{expected}, numValues)
	require.NoError(t, writer.WriteBuffered(record))
	record.Release()
	require.NoError(t, writer.Close())

	parquetReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer parquetReader.Close()

	pageReader, err := parquetReader.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	rr := file.NewRecordReader(
		parquetReader.MetaData().Schema.Column(0),
		file.LevelInfo{}, arrow.FixedWidthTypes.Boolean, mem, parquetReader.BufferPool())
	defer rr.Release()
	rr.SetPageReader(pageReader)
	require.NoError(t, rr.Reserve(numValues))
	read, err := rr.ReadRecords(numValues)
	require.NoError(t, err)
	require.EqualValues(t, numValues, read)

	require.Equal(t, want, rr.Values())
	values := rr.ReleaseValues()
	defer values.Release()
	require.Equal(t, want, values.Bytes())
}

func checkBooleanRoundTrip(
	t *testing.T, name string, sc *arrow.Schema, batchSize int64,
	build func(memory.Allocator) arrow.Array,
	check func(*testing.T, arrow.Array, *metadata.BooleanStatistics, [2]bool),
) {
	t.Helper()
	for _, enc := range []parquet.Encoding{parquet.Encodings.Plain, parquet.Encodings.RLE} {
		t.Run(enc.String()+"/"+name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			expected := build(mem)
			defer expected.Release()

			var buf bytes.Buffer
			writer, err := NewFileWriter(sc, &buf,
				parquet.NewWriterProperties(
					parquet.WithCompression(compress.Codecs.Uncompressed), parquet.WithEncoding(enc),
					parquet.WithStats(true), parquet.WithBatchSize(batchSize), parquet.WithBloomFilterEnabled(true),
				),
				NewArrowWriterProperties(WithAllocator(mem)),
			)
			require.NoError(t, err)
			rec := array.NewRecordBatch(sc, []arrow.Array{expected}, int64(expected.Len()))
			require.NoError(t, writer.WriteBuffered(rec))
			rec.Release()
			require.NoError(t, writer.Close())

			pr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer pr.Close()
			cc, err := pr.MetaData().RowGroup(0).ColumnChunk(0)
			require.NoError(t, err)
			rawStats, err := cc.Statistics()
			require.NoError(t, err)
			stats := rawStats.(*metadata.BooleanStatistics)

			// Separate reader avoids checked-allocator tracking of bloom filter buffers.
			var bloom [2]bool
			bloomPR, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer bloomPR.Close()
			rgBloom, err := bloomPR.GetBloomFilterReader().RowGroup(0)
			require.NoError(t, err)
			require.NoError(t, rgBloom.VisitColumnBloomFilter(0, func(filter metadata.BloomFilter) error {
				tf := metadata.TypedBloomFilter[bool]{BloomFilter: filter}
				bloom = [2]bool{tf.Check(false), tf.Check(true)}
				return nil
			}))

			fr, err := NewFileReader(pr, ArrowReadProperties{}, mem)
			require.NoError(t, err)
			tbl, err := fr.ReadTable(context.Background())
			require.NoError(t, err)
			defer tbl.Release()
			chunked := tbl.Column(0).Data()
			require.Len(t, chunked.Chunks(), 1)
			require.True(t, array.Equal(expected, chunked.Chunk(0)))
			check(t, expected, stats, bloom)
		})
	}
}

func TestBooleanBitmapWriteNullableRoundTrip(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{{Name: "bools", Type: arrow.FixedWidthTypes.Boolean, Nullable: true}}, nil)
	for _, tc := range []struct {
		name                       string
		length, sliceFrom, sliceTo int
		nullEvery                  int
		allNull, nilBuf            bool
	}{
		{"0pct_null", 200, 0, 200, 0, false, false},
		{"10pct_null", 200, 0, 200, 10, false, false},
		{"50pct_null", 200, 0, 200, 2, false, false},
		{"100pct_null", 200, 0, 200, 0, true, false},
		{"sliced_offset3", 160, 3, 140, 5, false, false},
		{"all_null_nil_value_buf", 37, 0, 37, 0, true, true},
	} {
		checkBooleanRoundTrip(t, tc.name, sc, 17, func(mem memory.Allocator) arrow.Array {
			if tc.nilBuf {
				nullBuf := memory.NewResizableBuffer(mem)
				nullBuf.Resize((tc.length + 7) / 8)
				data := array.NewData(arrow.FixedWidthTypes.Boolean, tc.length, []*memory.Buffer{nullBuf, nil}, nil, tc.length, 0)
				nullBuf.Release()
				defer data.Release()
				return array.NewBooleanData(data)
			}
			bldr := array.NewBooleanBuilder(mem)
			for i := range tc.length {
				if tc.allNull || (tc.nullEvery > 0 && i%tc.nullEvery == 0) {
					bldr.AppendNull()
				} else {
					bldr.Append(i%3 == 0)
				}
			}
			full := bldr.NewBooleanArray()
			bldr.Release()
			if tc.sliceFrom > 0 || tc.sliceTo < tc.length {
				defer full.Release()
				return array.NewSlice(full, int64(tc.sliceFrom), int64(tc.sliceTo))
			}
			return full
		}, func(t *testing.T, expected arrow.Array, stats *metadata.BooleanStatistics, bloom [2]bool) {
			assert.EqualValues(t, expected.NullN(), stats.NullCount())
			if tc.allNull {
				assert.False(t, stats.HasMinMax())
			} else {
				assert.True(t, stats.HasMinMax())
				assert.False(t, stats.Min())
				assert.True(t, stats.Max())
				assert.Equal(t, [2]bool{true, true}, bloom)
			}
		})
	}
}

func TestBooleanBitmapWriteNullableStructNonNullChild(t *testing.T) {
	structType := arrow.StructOf(arrow.Field{Name: "flag", Type: arrow.FixedWidthTypes.Boolean, Nullable: false})
	sc := arrow.NewSchema([]arrow.Field{{Name: "s", Type: structType, Nullable: true}}, nil)

	checkBooleanRoundTrip(t, "non_null_child", sc, 10, func(mem memory.Allocator) arrow.Array {
		valBuf, nullBuf := memory.NewResizableBuffer(mem), memory.NewResizableBuffer(mem)
		valBuf.Resize(5)
		nullBuf.Resize(5)
		defer valBuf.Release()
		defer nullBuf.Release()
		nullCount := 0
		for i := range 40 {
			if i%3 == 0 {
				valBuf.Bytes()[i/8] |= 1 << (uint(i) % 8)
			}
			if (i >= 10 && i < 20 && i%2 == 0) || (i >= 20 && i < 30) {
				nullCount++
			} else {
				nullBuf.Bytes()[i/8] |= 1 << (uint(i) % 8)
			}
		}
		child := array.NewBoolean(40, valBuf, nil, 0)
		defer child.Release()
		expected, err := array.NewStructArrayWithFieldsAndNulls([]arrow.Array{child}, structType.Fields(), nullBuf, nullCount, 0)
		require.NoError(t, err)
		require.Nil(t, expected.Field(0).NullBitmapBytes())
		return expected
	}, func(t *testing.T, _ arrow.Array, stats *metadata.BooleanStatistics, _ [2]bool) {
		assert.EqualValues(t, 15, stats.NullCount())
		assert.True(t, stats.HasMinMax())
		assert.False(t, stats.Min())
		assert.True(t, stats.Max())
	})
}

func TestBooleanBitmapWriteRepeatedList(t *testing.T) {
	listType := arrow.ListOf(arrow.FixedWidthTypes.Boolean)
	sc := arrow.NewSchema([]arrow.Field{{Name: "flags", Type: listType, Nullable: true}}, nil)
	for _, tc := range []struct {
		name             string
		json             string
		wantNulls        int64
		wantMin, wantMax bool
		wantBloom        [2]bool
	}{
		{"mixed", `[[], null, [], null, [], null, [true, null, false], [], [null, null], [true, true], null]`, 11, false, true, [2]bool{true, true}},
		// Null leaf slots carry false bits in JSON decoding; bloom must not hash them.
		{"only_true_with_nulls", `[[], null, [], null, [null, true], [null, null], [true], null]`, 8, true, true, [2]bool{false, true}},
	} {
		checkBooleanRoundTrip(t, tc.name, sc, 4, func(mem memory.Allocator) arrow.Array {
			expected, _, err := array.FromJSON(mem, listType, strings.NewReader(tc.json))
			require.NoError(t, err)
			return expected
		}, func(t *testing.T, _ arrow.Array, stats *metadata.BooleanStatistics, bloom [2]bool) {
			assert.Equal(t, tc.wantNulls, stats.NullCount())
			assert.True(t, stats.HasMinMax())
			assert.Equal(t, tc.wantMin, stats.Min())
			assert.Equal(t, tc.wantMax, stats.Max())
			assert.Equal(t, tc.wantBloom, bloom)
		})
	}
}
