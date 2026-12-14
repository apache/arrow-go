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
	"context"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

// allocTracker counts every byte requested, including bytes freed again, so a
// code path can be asserted to allocate nothing at all.
type allocTracker struct {
	*memory.CheckedAllocator
	total atomic.Int64
}

func (a *allocTracker) Allocate(size int) []byte {
	a.total.Add(int64(size))
	return a.CheckedAllocator.Allocate(size)
}

func (a *allocTracker) Reallocate(size int, b []byte) []byte {
	if size > len(b) {
		a.total.Add(int64(size - len(b)))
	}
	return a.CheckedAllocator.Reallocate(size, b)
}

func openFileReader(t *testing.T, data []byte, batchSize int64, mem memory.Allocator) *pqarrow.FileReader {
	t.Helper()
	pf, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	t.Cleanup(func() { pf.Close() })
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: batchSize}, mem)
	require.NoError(t, err)
	return fr
}

func openColumn(t *testing.T, data []byte, batchSize int64, mem memory.Allocator) *pqarrow.ColumnReader {
	t.Helper()
	colRdr, err := openFileReader(t, data, batchSize, mem).GetColumn(context.Background(), 0)
	require.NoError(t, err)
	return colRdr
}

// forEachBatch calls fn for each batch read over data, using a checked
// allocator that must be fully released by the time it returns.
func forEachBatch(t *testing.T, data []byte, batchSize int64, fn func(rec arrow.RecordBatch, mem *memory.CheckedAllocator)) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	rr, err := openFileReader(t, data, batchSize, mem).GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)
	defer rr.Release()
	for rr.Next() {
		fn(rr.RecordBatch(), mem)
	}
	require.NoError(t, rr.Err())
}

// writePrimitiveParquet writes one column of numRows values into an in-memory
// parquet file, with rows split into row groups of rgSize.
func writePrimitiveParquet(tb testing.TB, dt arrow.DataType, numRows int, nullable bool, rgSize int64) []byte {
	tb.Helper()
	bldr := array.NewBuilder(memory.DefaultAllocator, dt)
	defer bldr.Release()
	for i := range numRows {
		if nullable && i%7 == 0 {
			bldr.AppendNull()
			continue
		}
		switch b := bldr.(type) {
		case *array.Int64Builder:
			b.Append(int64(i))
		case *array.Int32Builder:
			b.Append(int32(i))
		case *array.Float64Builder:
			b.Append(float64(i))
		default:
			tb.Fatalf("unsupported type %s", dt)
		}
	}

	arr := bldr.NewArray()
	defer arr.Release()
	sc := arrow.NewSchema([]arrow.Field{{Name: "col", Type: dt, Nullable: nullable}}, nil)
	tbl := array.NewTableFromSlice(sc, [][]arrow.Array{{arr}})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(tb, pqarrow.WriteTable(tbl, &buf, rgSize, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))
	return buf.Bytes()
}

// writeInt64RowGroups writes sequential int64 values into one row group per
// entry of rowGroups, including zero-row groups.
func writeInt64RowGroups(t *testing.T, rowGroups ...int) []byte {
	t.Helper()
	root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt64Node("col", parquet.Repetitions.Required, -1),
	}, -1))
	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root)
	next := int64(0)
	for _, n := range rowGroups {
		rgw, err := w.AppendRowGroupChecked()
		require.NoError(t, err)
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		vals := make([]int64, n)
		for i := range vals {
			vals[i], next = next, next+1
		}
		if n > 0 {
			_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
			require.NoError(t, err)
		}
		require.NoError(t, cw.Close())
		require.NoError(t, rgw.Close())
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestPrimitiveBatchExactCapacity(t *testing.T) {
	const batchSize = 65536
	tests := []struct {
		name string
		dt   arrow.DataType
	}{
		{"INT64", arrow.PrimitiveTypes.Int64},
		{"INT32", arrow.PrimitiveTypes.Int32},
		{"FLOAT64", arrow.PrimitiveTypes.Float64},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			wantBytes := batchSize * tt.dt.(arrow.FixedWidthDataType).Bytes()
			batches := 0
			forEachBatch(t, writePrimitiveParquet(t, tt.dt, batchSize, false, batchSize), batchSize,
				func(rec arrow.RecordBatch, mem *memory.CheckedAllocator) {
					batches++
					require.EqualValues(t, batchSize, rec.NumRows())
					valBuf := rec.Column(0).Data().Buffers()[1]
					require.Equal(t, wantBytes, valBuf.Len())
					require.Equal(t, wantBytes, cap(valBuf.Bytes()))
					require.Equal(t, wantBytes, mem.CurrentAlloc())
				})
			require.Equal(t, 1, batches)
		})
	}
}

func TestLeafReaderLoadBatchEOFNoAlloc(t *testing.T) {
	const batchSize = 65536

	tests := []struct {
		name     string
		data     []byte
		seekTo   int64 // -1 reads from the start
		wantRows int64
	}{
		{"single_rg_non_multiple", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, 100, false, 100), -1, 100},
		{"single_rg_exact_multiple", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, batchSize, false, batchSize), -1, batchSize},
		{"multi_rg_exact_multiple", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, 2*batchSize, false, batchSize), -1, 2 * batchSize},
		{"seek_to_last_row", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, 128, false, 128), 127, 1},
		{"empty_adjacent_row_groups", writeInt64RowGroups(t, 0, 128, 0), -1, 128},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tracker := &allocTracker{CheckedAllocator: memory.NewCheckedAllocator(memory.DefaultAllocator)}
			defer tracker.AssertSize(t, 0)
			colRdr := openColumn(t, tt.data, batchSize, tracker)
			defer colRdr.Release()

			if tt.seekTo >= 0 {
				require.NoError(t, colRdr.SeekToRow(tt.seekTo))
			}
			first, rows := max(tt.seekTo, 0), int64(0)
			for {
				before := tracker.total.Load()
				chunked, err := colRdr.NextBatch(batchSize)
				require.NoError(t, err)
				if chunked.Len() == 0 {
					chunked.Release()
					require.Zero(t, tracker.total.Load()-before, "EOF LoadBatch should allocate 0 bytes")
					break
				}
				vals := chunked.Chunk(0).(*array.Int64)
				require.Equal(t, first+rows, vals.Value(0))
				require.Equal(t, first+rows+int64(chunked.Len()-1), vals.Value(chunked.Len()-1))
				rows += int64(chunked.Len())
				chunked.Release()
			}
			require.Equal(t, tt.wantRows, rows)
		})
	}
}

func TestLeafReaderLoadBatchNegativeRecords(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	colRdr := openColumn(t, writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, 16, false, 16), 16, mem)
	defer colRdr.Release()

	_, err := colRdr.NextBatch(-1)
	require.ErrorContains(t, err, "negative size")

	chunked, err := colRdr.NextBatch(16)
	require.NoError(t, err)
	require.Equal(t, 16, chunked.Len())
	chunked.Release()

	_, err = colRdr.NextBatch(-1)
	require.ErrorContains(t, err, "negative size")
}

func TestSmallNullableBatchAllocation(t *testing.T) {
	const totalRows, batchSize = 10000, 64

	row := 0
	forEachBatch(t, writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, totalRows, true, totalRows), batchSize,
		func(rec arrow.RecordBatch, _ *memory.CheckedAllocator) {
			arr := rec.Column(0).(*array.Int64)
			// Each batch reserves for batchSize rows, not the 1024-row level batch.
			require.Equal(t, batchSize*arrow.Int64SizeBytes, cap(arr.Data().Buffers()[1].Bytes()))
			for i := range int(rec.NumRows()) {
				if row%7 == 0 {
					require.True(t, arr.IsNull(i))
				} else {
					require.Equal(t, int64(row), arr.Value(i))
				}
				row++
			}
		})
	require.Equal(t, totalRows, row)
}

func TestRepeatedColumnLargeListPerRecord(t *testing.T) {
	const numRecords, elemsPerRecord, batchSize = 32, 100, 4

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Each record carries far more values than its row count, so the values
	// reserved per batch must be bounded by the records actually delimited.
	lb := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int64)
	defer lb.Release()
	vb := lb.ValueBuilder().(*array.Int64Builder)
	for r := range numRecords {
		lb.Append(true)
		for e := range elemsPerRecord {
			vb.Append(int64(r*elemsPerRecord + e))
		}
	}
	arr := lb.NewArray()
	defer arr.Release()

	sc := arrow.NewSchema([]arrow.Field{{Name: "items", Type: arr.DataType(), Nullable: true}}, nil)
	tbl := array.NewTableFromSlice(sc, [][]arrow.Array{{arr}})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, numRecords, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps()))

	var got []int64
	forEachBatch(t, buf.Bytes(), batchSize, func(rec arrow.RecordBatch, _ *memory.CheckedAllocator) {
		lists := rec.Column(0).(*array.List)
		values, offsets := lists.ListValues().(*array.Int64), lists.Offsets()
		for i := range lists.Len() {
			start, end := offsets[i], offsets[i+1]
			require.EqualValues(t, elemsPerRecord, end-start)
			got = append(got, values.Int64Values()[start:end]...)
		}
	})
	require.Equal(t, arr.(*array.List).ListValues().(*array.Int64).Int64Values(), got)
}

func BenchmarkReadPrimitiveBatchMemory(b *testing.B) {
	cases := []struct {
		name      string
		dt        arrow.DataType
		numRows   int
		batchSize int64
		nullable  bool
	}{
		{"Int64/NonNull/Batch64K", arrow.PrimitiveTypes.Int64, 262144, 65536, false},
		{"Int64/NonNull/Batch16K", arrow.PrimitiveTypes.Int64, 262144, 16384, false},
		{"Int64/Nullable/Batch64K", arrow.PrimitiveTypes.Int64, 262144, 65536, true},
		{"Int64/SmallNullable/Batch64", arrow.PrimitiveTypes.Int64, 16384, 64, true},
		{"Int32/NonNull/Batch64K", arrow.PrimitiveTypes.Int32, 262144, 65536, false},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			data := writePrimitiveParquet(b, tc.dt, tc.numRows, tc.nullable, int64(tc.numRows))

			b.SetBytes(int64(tc.numRows * tc.dt.(arrow.FixedWidthDataType).Bytes()))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				pf, err := file.NewParquetReader(bytes.NewReader(data))
				require.NoError(b, err)
				fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: tc.batchSize}, memory.DefaultAllocator)
				require.NoError(b, err)
				rr, err := fr.GetRecordReader(context.Background(), nil, nil)
				require.NoError(b, err)
				var rows int64
				for rr.Next() {
					rows += rr.RecordBatch().NumRows()
				}
				require.NoError(b, rr.Err())
				require.EqualValues(b, tc.numRows, rows)
				rr.Release()
				pf.Close()
			}
		})
	}
}
