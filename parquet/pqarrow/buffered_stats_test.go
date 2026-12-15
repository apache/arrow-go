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

package pqarrow_test

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileWriterRowGroupEstimatedBufferedBytes(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const numCols = 32
	fields := make([]arrow.Field, numCols)
	for i := range numCols {
		fields[i] = arrow.Field{Name: fmt.Sprintf("c%d", i), Type: arrow.BinaryTypes.String, Nullable: true}
	}
	sc := arrow.NewSchema(fields, nil)

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDataPageSize(1024*1024),
	)
	arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))

	fw, err := pqarrow.NewFileWriter(sc, &buf, props, arrowProps)
	require.NoError(t, err)

	assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())

	const threshold = int64(32 * 1024)
	rotations := 0
	for batchIdx := range 10 {
		rb := array.NewRecordBuilder(mem, sc)
		for col := range numCols {
			sb := rb.Field(col).(*array.StringBuilder)
			for row := range 64 {
				sb.Append(fmt.Sprintf("b%d-c%d-r%d-payload-value", batchIdx, col, row))
			}
		}
		rec := rb.NewRecordBatch()
		rb.Release()

		err := fw.WriteBuffered(rec)
		rec.Release()
		require.NoError(t, err)

		// DataPageSize is 1 MiB, so no page has flushed yet even though
		// substantial data is buffered across the 32 columns.
		assert.Zero(t, fw.RowGroupTotalBytesWritten())
		assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), int64(0))
		assert.Greater(t, fw.RowGroupEstimatedBufferedStats().Total(), int64(0))

		if batchIdx < 9 && fw.RowGroupEstimatedBufferedBytes() >= threshold {
			require.NoError(t, fw.NewBufferedRowGroupChecked())
			rotations++
			assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
			assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
		}
	}
	assert.Greater(t, rotations, 0, "expected at least one row group rotation based on estimated buffered bytes")

	require.NoError(t, fw.Close())
	assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
}

func TestFileWriterEstimatedBufferedBytesAfterWriteAndClose(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, nil)

	rb := array.NewRecordBuilder(mem, sc)
	rb.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4}, nil)
	rec := rb.NewRecordBatch()
	rb.Release()
	defer rec.Release()

	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(parquet.WithAllocator(mem)),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)),
	)
	require.NoError(t, err)

	require.NoError(t, fw.Write(rec))
	assert.NotPanics(t, func() {
		assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
		assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
	})

	require.NoError(t, fw.Close())
	assert.NotPanics(t, func() {
		assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
		assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
	})
}

func TestFileWriterBufferedDictionaryArray(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.BinaryTypes.String,
	}
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "dict_col", Type: dictType, Nullable: true},
	}, nil)

	rb := array.NewRecordBuilder(mem, sc)
	db := rb.Field(0).(*array.BinaryDictionaryBuilder)
	for i := range 32 {
		require.NoError(t, db.AppendString(fmt.Sprintf("category-%d", i%4)))
	}
	rec := rb.NewRecordBatch()
	rb.Release()
	defer rec.Release()

	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithDictionaryDefault(true),
			parquet.WithDataPageSize(64*1024),
		),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)),
	)
	require.NoError(t, err)

	require.NoError(t, fw.WriteBuffered(rec))
	stats := fw.RowGroupEstimatedBufferedStats()
	assert.Greater(t, stats.DictBytes, int64(0))
	assert.Greater(t, fw.RowGroupEstimatedBufferedBytes(), int64(0))

	require.NoError(t, fw.Close())
	assert.Equal(t, file.BufferedStats{}, fw.RowGroupEstimatedBufferedStats())
	assert.Zero(t, fw.RowGroupEstimatedBufferedBytes())
}
