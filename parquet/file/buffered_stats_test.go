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
	"errors"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEstimatedBufferedValueBytesEmptyAndClosed(t *testing.T) {
	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("col", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	defer sink.Release()

	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true))
	fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	rgw := fw.AppendBufferedRowGroup()
	cw, err := rgw.Column(0)
	require.NoError(t, err)
	icw := cw.(*file.Int64ColumnChunkWriter)

	assert.Zero(t, icw.EstimatedBufferedValueBytes(), "untouched dictionary column writer should report 0 buffered value bytes")

	_, err = icw.WriteBatch([]int64{1, 2, 3}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, rgw.Close())
	require.NoError(t, fw.Close())

	assert.NotPanics(t, func() {
		assert.Zero(t, icw.EstimatedBufferedValueBytes(), "closed column writer should report 0 buffered value bytes")
	})
}

func TestBufferedStatsUntouchedWriters(t *testing.T) {
	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("c0", parquet.Repetitions.Required, -1),
		schema.NewByteArrayNode("c1", parquet.Repetitions.Optional, -1),
	}, -1)
	require.NoError(t, err)

	for _, buffered := range []bool{true, false} {
		name := "serial"
		if buffered {
			name = "buffered"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			sink := encoding.NewBufferWriter(0, mem)
			defer sink.Release()

			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithDictionaryDefault(true),
			)
			fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
			assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
			assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())

			var rgw file.RowGroupWriter
			if buffered {
				rgw = fw.AppendBufferedRowGroup()
			} else {
				srg := fw.AppendRowGroup()
				_, err := srg.NextColumn()
				require.NoError(t, err)
				_, err = srg.NextColumn()
				require.NoError(t, err)
				rgw = srg
			}

			provider, ok := rgw.(file.BufferedStatsProvider)
			require.True(t, ok)
			assert.Equal(t, file.BufferedStats{}, provider.EstimatedBufferedStats())
			assert.Zero(t, provider.EstimatedBufferedBytes())
			assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
			assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())

			require.NoError(t, fw.Close())
			assert.Equal(t, file.BufferedStats{}, provider.EstimatedBufferedStats())
			assert.Zero(t, provider.EstimatedBufferedBytes())
			assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
			assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
		})
	}
}

func TestBufferedStatsPlainEncoding(t *testing.T) {
	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("col", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	for _, buffered := range []bool{true, false} {
		name := "serial"
		if buffered {
			name = "buffered"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			sink := encoding.NewBufferWriter(0, mem)
			defer sink.Release()

			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithDictionaryDefault(false),
				parquet.WithDataPageSize(64*1024),
				parquet.WithCompression(compress.Codecs.Zstd),
			)
			fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))

			var (
				rgw file.RowGroupWriter
				cw  file.ColumnChunkWriter
			)
			if buffered {
				brg := fw.AppendBufferedRowGroup()
				cw, err = brg.Column(0)
				require.NoError(t, err)
				rgw = brg
			} else {
				srg := fw.AppendRowGroup()
				cw, err = srg.NextColumn()
				require.NoError(t, err)
				rgw = srg
			}
			icw := cw.(*file.Int64ColumnChunkWriter)

			vals := make([]int64, 100)
			for i := range vals {
				vals[i] = int64(i)
			}
			_, err = icw.WriteBatch(vals, nil, nil)
			require.NoError(t, err)

			assert.Zero(t, rgw.TotalBytesWritten())
			stats := fw.RowGroupEstimatedBufferedStats()
			assert.Equal(t, int64(100*8), stats.ValueBytes)
			assert.Zero(t, stats.DefLevelBytes)
			assert.Zero(t, stats.RepLevelBytes)
			assert.Zero(t, stats.DictBytes)
			assert.Equal(t, stats.Total(), fw.RowGroupEstimatedBufferedBytes())

			require.NoError(t, icw.FlushCurrentPage())
			assert.Greater(t, rgw.TotalBytesWritten(), int64(0))
			assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
			if buffered {
				assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), int64(0))
			} else {
				assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
			}

			require.NoError(t, fw.Close())
			assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
		})
	}
}

func TestBufferedStatsDictionaryEncoding(t *testing.T) {
	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewByteArrayNode("col", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	for _, codec := range []compress.Compression{compress.Codecs.Uncompressed, compress.Codecs.Zstd} {
		t.Run(codec.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			sink := encoding.NewBufferWriter(0, mem)
			defer sink.Release()

			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithDictionaryDefault(true),
				parquet.WithDataPageSize(64*1024),
				parquet.WithDictionaryPageSizeLimit(1024*1024),
				parquet.WithCompression(codec),
			)
			fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
			rgw := fw.AppendBufferedRowGroup()
			cw, err := rgw.Column(0)
			require.NoError(t, err)
			bcw := cw.(*file.ByteArrayColumnChunkWriter)

			batch := make([]parquet.ByteArray, 64)
			for i := range batch {
				batch[i] = parquet.ByteArray(fmt.Sprintf("dictionary-value-%02d", i%4))
			}
			_, err = bcw.WriteBatch(batch, nil, nil)
			require.NoError(t, err)

			dictEnc := bcw.CurrentEncoder().(encoding.DictEncoder)
			stats := fw.RowGroupEstimatedBufferedStats()
			assert.Equal(t, int64(dictEnc.DictEncodedSize()), stats.DictBytes)
			assert.Greater(t, stats.DictBytes, int64(0))
			assert.Greater(t, stats.ValueBytes, int64(0))
			assert.Equal(t, stats.Total(), fw.RowGroupEstimatedBufferedBytes())

			// Flush multiple data pages; dictionary stays resident in memory.
			for range 3 {
				_, err = bcw.WriteBatch(batch, nil, nil)
				require.NoError(t, err)
				require.NoError(t, bcw.FlushCurrentPage())
			}

			statsAfterFlush := fw.RowGroupEstimatedBufferedStats()
			assert.Zero(t, statsAfterFlush.ValueBytes)
			assert.Equal(t, int64(dictEnc.DictEncodedSize()), statsAfterFlush.DictBytes)
			assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), statsAfterFlush.DictBytes,
				"buffered bytes should include both compressed dict data pages and the resident dictionary")

			require.NoError(t, fw.Close())
			assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
		})
	}
}

func TestBufferedStatsDictionaryFallback(t *testing.T) {
	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("col", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	for _, buffered := range []bool{true, false} {
		for _, flushBeforeFallback := range []bool{false, true} {
			name := fmt.Sprintf("buffered=%t/flushBefore=%t", buffered, flushBeforeFallback)
			t.Run(name, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				sink := encoding.NewBufferWriter(0, mem)
				defer sink.Release()

				props := parquet.NewWriterProperties(
					parquet.WithAllocator(mem),
					parquet.WithDictionaryDefault(true),
					parquet.WithDataPageSize(64*1024),
					parquet.WithCompression(compress.Codecs.Zstd),
				)
				fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))

				var cw file.ColumnChunkWriter
				if buffered {
					brg := fw.AppendBufferedRowGroup()
					cw, err = brg.Column(0)
					require.NoError(t, err)
				} else {
					srg := fw.AppendRowGroup()
					cw, err = srg.NextColumn()
					require.NoError(t, err)
				}
				icw := cw.(*file.Int64ColumnChunkWriter)

				_, err = icw.WriteBatch([]int64{10, 20, 30, 40}, nil, nil)
				require.NoError(t, err)
				if flushBeforeFallback {
					require.NoError(t, icw.FlushCurrentPage())
					_, err = icw.WriteBatch([]int64{50, 60}, nil, nil)
					require.NoError(t, err)
				}

				assert.Greater(t, fw.RowGroupEstimatedBufferedStats().DictBytes, int64(0))

				icw.FallbackToPlain()

				stats := fw.RowGroupEstimatedBufferedStats()
				assert.Zero(t, stats.DictBytes, "dictionary bytes must be 0 after fallback")

				expectedPlainValues := int64(4 * 8)
				if flushBeforeFallback {
					expectedPlainValues = int64(2 * 8)
				}
				assert.Equal(t, expectedPlainValues, stats.ValueBytes)

				bufferedBytes := fw.RowGroupEstimatedBufferedBytes()
				if buffered && flushBeforeFallback {
					// Dict page + flushed dict data page are now in inMemSink, plus unflushed plain values.
					assert.Greater(t, bufferedBytes, stats.Total())
				} else {
					// Either nothing was flushed yet, or serial mode already wrote the dict/data pages to the sink.
					assert.Equal(t, stats.Total(), bufferedBytes)
				}

				require.NoError(t, fw.Close())
				assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
			})
		}
	}
}

func TestBufferedStatsDefAndRepLevels(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version parquet.DataPageVersion
	}{
		{name: "v1", version: parquet.DataPageV1},
		{name: "v2", version: parquet.DataPageV2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
				schema.NewInt64Node("opt", parquet.Repetitions.Optional, -1),
				schema.NewInt64Node("rep", parquet.Repetitions.Repeated, -1),
			}, -1)
			require.NoError(t, err)

			sink := encoding.NewBufferWriter(0, mem)
			defer sink.Release()

			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithDictionaryDefault(false),
				parquet.WithDataPageVersion(tc.version),
				parquet.WithDataPageSize(64*1024),
			)
			fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
			rgw := fw.AppendBufferedRowGroup()

			optCW, err := rgw.Column(0)
			require.NoError(t, err)
			repCW, err := rgw.Column(1)
			require.NoError(t, err)

			opt := optCW.(*file.Int64ColumnChunkWriter)
			rep := repCW.(*file.Int64ColumnChunkWriter)

			optVals := make([]int64, 32)
			optDef := make([]int16, 64)
			for i := range optDef {
				if i%2 == 0 {
					optDef[i] = 1
					optVals[i/2] = int64(i)
				}
			}
			repVals := make([]int64, 64)
			repDef := make([]int16, 64)
			repRep := make([]int16, 64)
			for i := range repVals {
				repVals[i] = int64(i)
				repDef[i] = 1
				repRep[i] = int16(i % 2)
			}

			_, err = opt.WriteBatch(optVals, optDef, nil)
			require.NoError(t, err)
			_, err = rep.WriteBatch(repVals, repDef, repRep)
			require.NoError(t, err)

			stats := fw.RowGroupEstimatedBufferedStats()
			assert.Greater(t, stats.DefLevelBytes, int64(0))
			assert.Greater(t, stats.RepLevelBytes, int64(0))
			assert.Greater(t, stats.ValueBytes, int64(0))
			assert.Equal(t, stats.Total(), fw.RowGroupEstimatedBufferedBytes())

			require.NoError(t, opt.FlushCurrentPage())
			require.NoError(t, rep.FlushCurrentPage())

			afterFlush := fw.RowGroupEstimatedBufferedStats()
			assert.Equal(t, file.BufferedStats{}, afterFlush)
			assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), int64(0))

			// Close fails with row mismatch (64 vs 32 rows), triggering discard().
			err = rgw.Close()
			require.Error(t, err)
			assert.NotPanics(t, func() {
				assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
				assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
				assert.Equal(t, file.BufferedStats{}, opt.EstimatedBufferedStats())
				assert.Zero(t, opt.EstimatedBufferedBytes())
				assert.Zero(t, opt.EstimatedBufferedValueBytes())
			})
		})
	}
}

func TestBufferedStatsSmallDeltaBatches(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("delta_i64", parquet.Repetitions.Required, -1),
		schema.NewByteArrayNode("delta_len", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, mem)
	defer sink.Release()

	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithDictionaryDefault(false),
		parquet.WithEncodingFor("delta_i64", parquet.Encodings.DeltaBinaryPacked),
		parquet.WithEncodingFor("delta_len", parquet.Encodings.DeltaLengthByteArray),
	)
	fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	rgw := fw.AppendBufferedRowGroup()

	c0, err := rgw.Column(0)
	require.NoError(t, err)
	c1, err := rgw.Column(1)
	require.NoError(t, err)

	_, err = c0.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, nil, nil)
	require.NoError(t, err)
	assert.Greater(t, c0.(file.BufferedStatsProvider).EstimatedBufferedStats().ValueBytes, int64(0))
	assert.Greater(t, c0.(file.BufferedStatsProvider).EstimatedBufferedBytes(), int64(0))

	emptyStrings := make([]parquet.ByteArray, 10)
	_, err = c1.(*file.ByteArrayColumnChunkWriter).WriteBatch(emptyStrings, nil, nil)
	require.NoError(t, err)
	assert.Greater(t, c1.(file.BufferedStatsProvider).EstimatedBufferedStats().ValueBytes, int64(0))
	assert.Greater(t, c1.(file.BufferedStatsProvider).EstimatedBufferedBytes(), int64(0))

	assert.Greater(t, fw.RowGroupEstimatedBufferedStats().ValueBytes, int64(0))
	assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), int64(0))

	require.NoError(t, fw.Close())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
}

func TestBufferedStatsSerialNextColumnDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewByteArrayNode("c0", parquet.Repetitions.Required, -1),
		schema.NewByteArrayNode("c1", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, mem)
	defer sink.Release()

	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithDictionaryDefault(true),
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDataPageSize(64*1024),
	)
	fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	srg := fw.AppendRowGroup()

	c0, err := srg.NextColumn()
	require.NoError(t, err)
	batch := make([]parquet.ByteArray, 64)
	for i := range batch {
		batch[i] = parquet.ByteArray(fmt.Sprintf("dict-val-%02d", i%4))
	}
	_, err = c0.(*file.ByteArrayColumnChunkWriter).WriteBatch(batch, nil, nil)
	require.NoError(t, err)
	require.NoError(t, c0.(*file.ByteArrayColumnChunkWriter).FlushCurrentPage())

	assert.Greater(t, fw.RowGroupEstimatedBufferedStats().DictBytes, int64(0))
	assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), fw.RowGroupEstimatedBufferedStats().DictBytes)

	// NextColumn flushes and closes c0, resetting buffered estimates to 0.
	c1, err := srg.NextColumn()
	require.NoError(t, err)
	assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())

	_, err = c1.(*file.ByteArrayColumnChunkWriter).WriteBatch(batch, nil, nil)
	require.NoError(t, err)
	c1Stats := c1.(file.BufferedStatsProvider).EstimatedBufferedStats()
	assert.Equal(t, c1Stats, fw.RowGroupEstimatedBufferedStats())
	assert.Equal(t, c1.(file.BufferedStatsProvider).EstimatedBufferedBytes(), fw.RowGroupEstimatedBufferedBytes())

	require.NoError(t, fw.Close())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
}

func TestBufferedStatsFlushWithFooter(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("col", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, mem)
	defer sink.Release()

	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithDictionaryDefault(false),
	)
	fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))

	rg1 := fw.AppendBufferedRowGroup()
	c1, err := rg1.Column(0)
	require.NoError(t, err)
	_, err = c1.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
	require.NoError(t, err)
	assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), int64(0))

	require.NoError(t, fw.FlushWithFooter())
	assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())

	rg2 := fw.AppendBufferedRowGroup()
	c2, err := rg2.Column(0)
	require.NoError(t, err)
	_, err = c2.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{4, 5}, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(16), fw.RowGroupEstimatedBufferedStats().ValueBytes)

	require.NoError(t, fw.Close())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
}

type failingWriteCloser struct {
	failAfter int
	written   int
}

func (f *failingWriteCloser) Write(p []byte) (int, error) {
	if f.written+len(p) > f.failAfter {
		return 0, errors.New("simulated sink write failure")
	}
	f.written += len(p)
	return len(p), nil
}

func (f *failingWriteCloser) Close() error { return nil }

func TestBufferedStatsAllNullsAndWriteError(t *testing.T) {
	t.Run("all-nulls", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
			schema.NewInt64Node("opt_plain", parquet.Repetitions.Optional, -1),
			schema.NewInt64Node("opt_dict", parquet.Repetitions.Optional, -1),
			schema.NewBooleanNode("opt_bool", parquet.Repetitions.Optional, -1),
		}, -1)
		require.NoError(t, err)

		sink := encoding.NewBufferWriter(0, mem)
		defer sink.Release()

		props := parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithDictionaryFor("opt_plain", false),
			parquet.WithDictionaryFor("opt_dict", true),
			parquet.WithDictionaryFor("opt_bool", false),
			parquet.WithEncodingFor("opt_bool", parquet.Encodings.Plain),
		)
		fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
		rgw := fw.AppendBufferedRowGroup()

		defLevels := make([]int16, 16)
		validBits := make([]byte, 2)

		c0, err := rgw.Column(0)
		require.NoError(t, err)
		_, err = c0.(*file.Int64ColumnChunkWriter).WriteBatch(nil, defLevels, nil)
		require.NoError(t, err)

		c1, err := rgw.Column(1)
		require.NoError(t, err)
		_, err = c1.(*file.Int64ColumnChunkWriter).WriteBatch(nil, defLevels, nil)
		require.NoError(t, err)

		c2, err := rgw.Column(2)
		require.NoError(t, err)
		boolCW := c2.(*file.BooleanColumnChunkWriter)
		_, err = boolCW.WriteBitmapBatchSpacedWithError(make([]byte, 2), 0, len(defLevels), defLevels, nil, validBits, 0)
		require.NoError(t, err)

		assert.NotPanics(t, func() {
			_ = boolCW.EstimatedBufferedStats()
			_ = boolCW.EstimatedBufferedBytes()
			_ = boolCW.EstimatedBufferedValueBytes()
			_ = fw.RowGroupEstimatedBufferedStats()
			_ = fw.RowGroupEstimatedBufferedBytes()
		})

		require.NoError(t, fw.Close())
		assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
	})

	t.Run("sink-write-error", func(t *testing.T) {
		sc, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, schema.FieldList{
			schema.NewInt64Node("col", parquet.Repetitions.Required, -1),
		}, -1)
		require.NoError(t, err)

		sink := &failingWriteCloser{failAfter: 4} // allow PAR1 magic only
		props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))
		fw := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
		srg := fw.AppendRowGroup()
		cw, err := srg.NextColumn()
		require.NoError(t, err)
		icw := cw.(*file.Int64ColumnChunkWriter)

		_, err = icw.WriteBatch([]int64{1, 2, 3, 4}, nil, nil)
		require.NoError(t, err)
		require.Error(t, icw.FlushCurrentPage())

		assert.NotPanics(t, func() {
			_ = fw.RowGroupEstimatedBufferedStats()
			_ = fw.RowGroupEstimatedBufferedBytes()
		})
		require.Error(t, fw.Close())
		assert.NotPanics(t, func() {
			assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
			assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
		})
	})
}
