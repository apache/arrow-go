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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func sampleInt32Value(col, row int) int32 {
	return int32((uint32(row)*2654435761 + uint32(col)) & 0xffffff)
}

func buildBufferedStreamBenchmarkFile(b *testing.B, numCols, numRows int, minChunkBytes int64) ([]byte, *metadata.FileMetaData) {
	b.Helper()

	fields := make(schema.FieldList, numCols)
	for col := range numCols {
		fields[col] = schema.NewInt32Node(fmt.Sprintf("c%d", col), parquet.Repetitions.Required, -1)
	}
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, -1)
	require.NoError(b, err)

	writerProps := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDictionaryDefault(false),
		parquet.WithDataPageSize(32<<10),
		parquet.WithPageIndexEnabled(true),
	)

	var buffer bytes.Buffer
	writer := file.NewParquetWriter(&buffer, root, file.WithWriterProps(writerProps))
	defer writer.Close()
	rowGroupWriter := writer.AppendRowGroup()

	writeValues := make([]int32, numRows)
	for col := range numCols {
		colWriter, err := rowGroupWriter.NextColumn()
		require.NoError(b, err)
		for row := range writeValues {
			writeValues[row] = sampleInt32Value(col, row)
		}
		_, err = colWriter.(*file.Int32ColumnChunkWriter).WriteBatch(writeValues, nil, nil)
		require.NoError(b, err)
		require.NoError(b, colWriter.Close())
	}
	require.NoError(b, rowGroupWriter.Close())
	require.NoError(b, writer.Close())

	fileMeta, err := writer.FileMetadata()
	require.NoError(b, err)

	for col := range numCols {
		chunk, err := fileMeta.RowGroup(0).ColumnChunk(col)
		require.NoError(b, err)
		require.GreaterOrEqual(b, chunk.TotalCompressedSize(), minChunkBytes)
	}

	return buffer.Bytes(), fileMeta
}

func benchmarkBufferedStreamColumnRead(b *testing.B, numCols int, bufSize int64, seekRow, parallel bool) {
	const numRows = 32768

	parquetData, fileMeta := buildBufferedStreamBenchmarkFile(b, numCols, numRows, bufSize)

	readProps := parquet.NewReaderProperties(memory.DefaultAllocator)
	readProps.BufferedStreamEnabled = true
	readProps.BufferSize = bufSize

	startRow := int64(0)
	readCount := numRows
	if seekRow {
		startRow = numRows*3/4 + 17
		readCount = 1
	}

	readOnce := func(values []int32) error {
		reader, err := file.NewParquetReader(
			bytes.NewReader(parquetData),
			file.WithReadProps(readProps),
			file.WithMetadata(fileMeta),
		)
		if err != nil {
			return err
		}
		defer reader.Close()

		rowGroup := reader.RowGroup(0)
		for col := range numCols {
			colReader, err := rowGroup.Column(col)
			if err != nil {
				return err
			}
			int32Reader := colReader.(*file.Int32ColumnChunkReader)
			if seekRow {
				if err := int32Reader.SeekToRow(startRow); err != nil {
					_ = int32Reader.Close()
					return err
				}
			}
			_, n, err := int32Reader.ReadBatch(int64(readCount), values, nil, nil)
			if err != nil {
				_ = int32Reader.Close()
				return err
			}
			if n != readCount || values[n-1] != sampleInt32Value(col, int(startRow)+n-1) {
				_ = int32Reader.Close()
				return fmt.Errorf("column %d: unexpected read at row %d (got %d values)", col, startRow, n)
			}
			if err := int32Reader.Close(); err != nil {
				return err
			}
		}
		return nil
	}

	b.ReportAllocs()
	if parallel {
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			values := make([]int32, readCount)
			for pb.Next() {
				if err := readOnce(values); err != nil {
					b.Error(err)
					return
				}
			}
		})
		return
	}

	values := make([]int32, readCount)
	for b.Loop() {
		if err := readOnce(values); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBufferedStreamColumnRead(b *testing.B) {
	const bufSize = 64 << 10

	b.Run("columns=1/buffer=64KiB/Serial", func(b *testing.B) {
		benchmarkBufferedStreamColumnRead(b, 1, bufSize, false, false)
	})
	b.Run("columns=25/buffer=64KiB/Serial", func(b *testing.B) {
		benchmarkBufferedStreamColumnRead(b, 25, bufSize, false, false)
	})
	b.Run("columns=25/buffer=64KiB/Parallel", func(b *testing.B) {
		benchmarkBufferedStreamColumnRead(b, 25, bufSize, false, true)
	})
	b.Run("columns=25/buffer=64KiB/SeekRow", func(b *testing.B) {
		benchmarkBufferedStreamColumnRead(b, 25, bufSize, true, false)
	})
}
