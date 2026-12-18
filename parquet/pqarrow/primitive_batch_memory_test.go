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
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

// allocTracker counts allocated bytes and positive Reallocate growth, even if
// later freed, so a code path can be asserted to perform no allocations.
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

// writePrimitiveParquet writes one column of sequential values into an
// in-memory parquet file with one row group per entry of rowGroups, including
// zero-row groups.
func writePrimitiveParquet(tb testing.TB, dt arrow.DataType, nullable bool, rowGroups ...int) []byte {
	tb.Helper()
	sc := arrow.NewSchema([]arrow.Field{{Name: "col", Type: dt, Nullable: nullable}}, nil)
	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &buf, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(tb, err)

	next := 0
	for _, n := range rowGroups {
		bldr := array.NewBuilder(memory.DefaultAllocator, dt)
		for range n {
			if nullable && next%7 == 0 {
				bldr.AppendNull()
			} else {
				switch b := bldr.(type) {
				case *array.Int64Builder:
					b.Append(int64(next))
				case *array.Int32Builder:
					b.Append(int32(next))
				case *array.Uint64Builder:
					b.Append(uint64(next))
				case *array.Uint32Builder:
					b.Append(uint32(next))
				case *array.Float64Builder:
					b.Append(float64(next))
				default:
					tb.Fatalf("unsupported type %s", dt)
				}
			}
			next++
		}
		arr := bldr.NewArray()
		bldr.Release()
		rec := array.NewRecordBatch(sc, []arrow.Array{arr}, int64(n))
		arr.Release()
		err := fw.Write(rec)
		rec.Release()
		require.NoError(tb, err)
	}
	require.NoError(tb, fw.Close())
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
			forEachBatch(t, writePrimitiveParquet(t, tt.dt, false, batchSize), batchSize,
				func(rec arrow.RecordBatch, mem *memory.CheckedAllocator) {
					batches++
					require.EqualValues(t, batchSize, rec.NumRows())
					valBuf := rec.Column(0).Data().Buffers()[1]
					require.Equal(t, wantBytes, valBuf.Len())
					require.Less(t, cap(valBuf.Bytes()), 2*wantBytes)
					require.Less(t, mem.CurrentAlloc(), 2*wantBytes)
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
		{"single_rg_non_multiple", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, false, 100), -1, 100},
		{"single_rg_exact_multiple", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, false, batchSize), -1, batchSize},
		{"multi_rg_exact_multiple", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, false, batchSize, batchSize), -1, 2 * batchSize},
		{"seek_to_last_row", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, false, 128), 127, 1},
		{"empty_adjacent_row_groups", writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, false, 0, 128, 0), -1, 128},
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
	colRdr := openColumn(t, writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, false, 16), 16, mem)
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
	forEachBatch(t, writePrimitiveParquet(t, arrow.PrimitiveTypes.Int64, true, totalRows), batchSize,
		func(rec arrow.RecordBatch, _ *memory.CheckedAllocator) {
			arr := rec.Column(0).(*array.Int64)
			// Each batch reserves for batchSize rows, not the 1024-row level batch.
			require.Less(t, cap(arr.Data().Buffers()[1].Bytes()), 2*batchSize*arrow.Int64SizeBytes)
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

	// Each record carries far more values than its row count, so the values
	// reserved per batch must be bounded by the records actually delimited.
	lb := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int64)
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

	maxValueBufCap := int(bitutil.NextPowerOf2(batchSize*elemsPerRecord-1)) * arrow.Int64SizeBytes
	var offset int64
	forEachBatch(t, buf.Bytes(), batchSize, func(rec arrow.RecordBatch, _ *memory.CheckedAllocator) {
		lists := rec.Column(0).(*array.List)
		require.LessOrEqual(t, cap(lists.ListValues().Data().Buffers()[1].Bytes()), maxValueBufCap)
		require.True(t, array.SliceEqual(arr, offset, offset+int64(lists.Len()), lists, 0, int64(lists.Len())))
		offset += int64(lists.Len())
	})
	require.EqualValues(t, numRecords, offset)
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
		{"Uint32/NonNull/Batch64K", arrow.PrimitiveTypes.Uint32, 262144, 65536, false},
		{"Uint32/Nullable/Batch16K", arrow.PrimitiveTypes.Uint32, 262144, 16384, true},
		{"Uint64/NonNull/Batch64K", arrow.PrimitiveTypes.Uint64, 262144, 65536, false},
		{"Uint64/Nullable/Batch16K", arrow.PrimitiveTypes.Uint64, 262144, 16384, true},
		{"Uint64/SmallNullable/Batch64", arrow.PrimitiveTypes.Uint64, 16384, 64, true},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			data := writePrimitiveParquet(b, tc.dt, tc.nullable, tc.numRows)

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
