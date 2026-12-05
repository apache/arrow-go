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
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func buildParallelCloseSchema(t *testing.T, numCols int) *schema.GroupNode {
	t.Helper()
	fields := make(schema.FieldList, numCols)
	for i := range numCols {
		switch i % 3 {
		case 0:
			fields[i] = schema.NewInt64Node(fmt.Sprintf("i64_%d", i), parquet.Repetitions.Required, -1)
		case 1:
			fields[i] = schema.NewByteArrayNode(fmt.Sprintf("str_%d", i), parquet.Repetitions.Required, -1)
		default:
			fields[i] = schema.NewFloat64Node(fmt.Sprintf("f64_%d", i), parquet.Repetitions.Required, -1)
		}
	}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)
	return root
}

func TestBufferedRowGroupCloseParallel(t *testing.T) {
	const (
		numCols = 12
		numRows = 512
	)
	root := buildParallelCloseSchema(t, numCols)

	i64Vals := make([]int64, numRows)
	strVals := make([]parquet.ByteArray, numRows)
	f64Vals := make([]float64, numRows)
	for r := range numRows {
		i64Vals[r] = int64(r * 7)
		strVals[r] = parquet.ByteArray(fmt.Sprintf("dict-val-%03d", r%32))
		f64Vals[r] = float64(r) * 0.25
	}

	writeFile := func(t *testing.T, mem memory.Allocator, maxConc int, withBloom bool) ([]byte, []parquet.ColumnChunkBounds) {
		t.Helper()
		var buf bytes.Buffer
		var observed []parquet.ColumnChunkBounds
		var inCallback atomic.Bool

		opts := []parquet.WriterProperty{
			parquet.WithAllocator(mem),
			parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithDictionaryDefault(true),
			parquet.WithColumnChunkBoundsObserver(func(b parquet.ColumnChunkBounds) {
				require.False(t, inCallback.Swap(true), "bounds observer called concurrently")
				defer inCallback.Store(false)
				observed = append(observed, b)
			}),
		}
		if withBloom {
			opts = append(opts, parquet.WithBloomFilterEnabled(true), parquet.WithMaxBloomFilterBytes(1024))
		}
		props := parquet.NewWriterProperties(opts...)

		fw := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
		rgw := fw.AppendBufferedRowGroup()
		for c := range numCols {
			cw, err := rgw.Column(c)
			require.NoError(t, err)
			switch c % 3 {
			case 0:
				_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch(i64Vals, nil, nil)
			case 1:
				_, err = cw.(*file.ByteArrayColumnChunkWriter).WriteBatch(strVals, nil, nil)
			default:
				_, err = cw.(*file.Float64ColumnChunkWriter).WriteBatch(f64Vals, nil, nil)
			}
			require.NoError(t, err)
		}

		if maxConc <= 1 {
			require.NoError(t, rgw.Close())
		} else {
			closer, ok := rgw.(file.ParallelRowGroupCloser)
			require.True(t, ok, "buffered row group writer must implement ParallelRowGroupCloser")
			require.NoError(t, closer.CloseParallel(maxConc))
			// Idempotent second close
			require.NoError(t, closer.CloseParallel(maxConc))
		}
		require.NoError(t, fw.Close())
		return buf.Bytes(), observed
	}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	serialBytes, serialBounds := writeFile(t, mem, 1, false)
	require.Len(t, serialBounds, numCols)

	for _, conc := range []int{2, 4, 16} {
		t.Run(fmt.Sprintf("conc_%d", conc), func(t *testing.T) {
			parallelBytes, parallelBounds := writeFile(t, mem, conc, false)
			require.True(t, bytes.Equal(serialBytes, parallelBytes))
			require.Equal(t, serialBounds, parallelBounds)
			for i, b := range parallelBounds {
				require.Equal(t, i, b.Column)
			}
		})
	}

	t.Run("bloom_filter", func(t *testing.T) {
		serialBloom, serialBloomBounds := writeFile(t, memory.DefaultAllocator, 1, true)
		parallelBloom, parallelBloomBounds := writeFile(t, memory.DefaultAllocator, 4, true)
		require.True(t, bytes.Equal(serialBloom, parallelBloom))
		require.Equal(t, serialBloomBounds, parallelBloomBounds)
	})
}

func TestBufferedRowGroupCloseParallelErrors(t *testing.T) {
	root := buildParallelCloseSchema(t, 6)

	t.Run("row_count_mismatch_discards", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		var buf bytes.Buffer
		fw := file.NewParquetWriter(&buf, root, file.WithWriterProps(
			parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithCompression(compress.Codecs.Zstd),
				parquet.WithDictionaryDefault(true),
			),
		))
		rgw := fw.AppendBufferedRowGroup()
		cw0, err := rgw.Column(0)
		require.NoError(t, err)
		_, err = cw0.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
		require.NoError(t, err)
		// Remaining columns have 0 rows -> mismatch

		closer := rgw.(file.ParallelRowGroupCloser)
		err1 := closer.CloseParallel(4)
		require.Error(t, err1)
		require.Contains(t, err1.Error(), "row mismatch")
		require.Equal(t, err1, closer.CloseParallel(4))
		require.Equal(t, err1, fw.Close())
	})

	t.Run("sink_error_releases_all_columns", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		sinkErr := errors.New("sink write failed")
		sink := &limitedFailWriter{limit: 8, err: sinkErr}
		fw := file.NewParquetWriter(sink, root, file.WithWriterProps(
			parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithCompression(compress.Codecs.Zstd),
				parquet.WithDictionaryDefault(true),
			),
		))
		rgw := fw.AppendBufferedRowGroup()
		for c := range 6 {
			cw, err := rgw.Column(c)
			require.NoError(t, err)
			switch c % 3 {
			case 0:
				_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3, 4}, nil, nil)
			case 1:
				_, err = cw.(*file.ByteArrayColumnChunkWriter).WriteBatch([]parquet.ByteArray{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}, nil, nil)
			default:
				_, err = cw.(*file.Float64ColumnChunkWriter).WriteBatch([]float64{1, 2, 3, 4}, nil, nil)
			}
			require.NoError(t, err)
		}

		closer := rgw.(file.ParallelRowGroupCloser)
		err := closer.CloseParallel(4)
		require.ErrorIs(t, err, sinkErr)
		require.Equal(t, err, closer.CloseParallel(4))
		_ = fw.Close()
	})
}

type limitedFailWriter struct {
	limit   int
	written int
	err     error
}

func (w *limitedFailWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, w.err
	}
	w.written += len(p)
	return len(p), nil
}

func TestBufferedRowGroupCloseParallelEncrypted(t *testing.T) {
	const (
		footerKey = "0123456789012345"
		colKey1   = "1234567890123450"
		colKey2   = "1234567890123451"
		numRows   = 256
	)

	// Duplicate column names ("x", "x", "x", "y", "y") exercise per-column
	// encryptor AAD isolation under concurrent CloseParallel page flushes.
	fields := schema.FieldList{
		schema.NewInt64Node("x", parquet.Repetitions.Required, -1),
		schema.NewInt64Node("x", parquet.Repetitions.Required, -1),
		schema.NewByteArrayNode("x", parquet.Repetitions.Required, -1),
		schema.NewByteArrayNode("y", parquet.Repetitions.Required, -1),
		schema.NewInt64Node("y", parquet.Repetitions.Required, -1),
	}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)

	i64Vals := make([]int64, numRows)
	strVals := make([]parquet.ByteArray, numRows)
	for r := range numRows {
		i64Vals[r] = int64(r * 13)
		strVals[r] = parquet.ByteArray(fmt.Sprintf("dup-enc-%04d", r))
	}

	for _, perCol := range []bool{false, true} {
		name := "uniform"
		if perCol {
			name = "per_column"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			var encProps *parquet.FileEncryptionProperties
			var decProps *parquet.FileDecryptionProperties
			if perCol {
				encCols := parquet.ColumnPathToEncryptionPropsMap{
					"x": parquet.NewColumnEncryptionProperties("x", parquet.WithKey(colKey1), parquet.WithKeyID("kx")),
					"y": parquet.NewColumnEncryptionProperties("y", parquet.WithKey(colKey2), parquet.WithKeyID("ky")),
				}
				decCols := parquet.ColumnPathToDecryptionPropsMap{
					"x": parquet.NewColumnDecryptionProperties("x", parquet.WithDecryptKey(colKey1)),
					"y": parquet.NewColumnDecryptionProperties("y", parquet.WithDecryptKey(colKey2)),
				}
				encProps = parquet.NewFileEncryptionProperties(footerKey,
					parquet.WithFooterKeyMetadata("kf"),
					parquet.WithEncryptedColumns(encCols),
				)
				decProps = parquet.NewFileDecryptionProperties(
					parquet.WithFooterKey(footerKey),
					parquet.WithColumnKeys(decCols),
				)
			} else {
				encProps = parquet.NewFileEncryptionProperties(footerKey, parquet.WithFooterKeyMetadata("kf"))
				decProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(footerKey))
			}

			var buf bytes.Buffer
			fw := file.NewParquetWriter(&buf, root, file.WithWriterProps(
				parquet.NewWriterProperties(
					parquet.WithAllocator(mem),
					parquet.WithCompression(compress.Codecs.Zstd),
					parquet.WithEncryptionProperties(encProps),
				),
			))
			rgw := fw.AppendBufferedRowGroup()
			for c := range len(fields) {
				cw, err := rgw.Column(c)
				require.NoError(t, err)
				switch c {
				case 0, 1, 4:
					_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch(i64Vals, nil, nil)
				default:
					_, err = cw.(*file.ByteArrayColumnChunkWriter).WriteBatch(strVals, nil, nil)
				}
				require.NoError(t, err)
			}
			require.NoError(t, rgw.(file.ParallelRowGroupCloser).CloseParallel(4))
			require.NoError(t, fw.Close())

			rdProps := parquet.NewReaderProperties(memory.DefaultAllocator)
			rdProps.FileDecryptProps = decProps
			pr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(rdProps))
			require.NoError(t, err)
			defer pr.Close()

			require.Equal(t, 1, pr.NumRowGroups())
			rgr := pr.RowGroup(0)
			for c := range len(fields) {
				cr, err := rgr.Column(c)
				require.NoError(t, err)
				switch c {
				case 0, 1, 4:
					got := make([]int64, numRows)
					total, read, err := cr.(*file.Int64ColumnChunkReader).ReadBatch(numRows, got, nil, nil)
					require.NoError(t, err)
					require.Equal(t, int64(numRows), total)
					require.Equal(t, numRows, read)
					require.Equal(t, i64Vals, got)
				default:
					got := make([]parquet.ByteArray, numRows)
					total, read, err := cr.(*file.ByteArrayColumnChunkReader).ReadBatch(numRows, got, nil, nil)
					require.NoError(t, err)
					require.Equal(t, int64(numRows), total)
					require.Equal(t, numRows, read)
					require.Equal(t, strVals, got)
				}
			}
		})
	}
}
