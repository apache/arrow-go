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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

func writeSeekRowGroupFile(t testing.TB, mem memory.Allocator, groupSizes []int) []byte {
	t.Helper()
	sc := arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32}}, nil)
	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(parquet.WithDictionaryDefault(false)),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)

	var next int32
	for _, n := range groupSizes {
		ib := array.NewInt32Builder(mem)
		for i := 0; i < n; i++ {
			ib.Append(next)
			next++
		}
		arr := ib.NewArray()
		ib.Release()
		rec := array.NewRecordBatch(sc, []arrow.Array{arr}, int64(n))
		require.NoError(t, fw.Write(rec))
		rec.Release()
		arr.Release()
	}
	require.NoError(t, fw.Close())
	return buf.Bytes()
}

func openSeekRecordReader(t *testing.T, mem memory.Allocator, data []byte, batchSize int64, rowGroups []int) (pqarrow.RecordReader, func()) {
	t.Helper()
	pf, err := file.NewParquetReader(bytes.NewReader(data),
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: batchSize}, mem)
	require.NoError(t, err)
	rr, err := fr.GetRecordReader(context.Background(), []int{0}, rowGroups)
	require.NoError(t, err)
	return rr, func() {
		rr.Release()
		require.NoError(t, pf.Close())
	}
}

func TestRecordReaderSeekManyRowGroups(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	data := writeSeekRowGroupFile(t, mem, []int{3, 5, 1, 4, 2})
	rr, cleanup := openSeekRecordReader(t, mem, data, 1, nil)
	defer cleanup()

	for _, row := range []int64{14, 0, 3, 8, 2, 12, 1, 11, 5, 7, 13, 4, 6, 9, 10} {
		require.NoError(t, rr.SeekToRow(row))
		rec, err := rr.Read()
		require.NoError(t, err)
		require.Equal(t, int64(1), rec.NumRows())
		require.Equal(t, int32(row), rec.Column(0).(*array.Int32).Value(0))
	}

	require.ErrorContains(t, rr.SeekToRow(-1), "invalid row index -1, file only has 15 rows")
	require.ErrorContains(t, rr.SeekToRow(15), "invalid row index 15, file only has 15 rows")
	require.NoError(t, rr.SeekToRow(9))
	rec, err := rr.Read()
	require.NoError(t, err)
	require.Equal(t, int32(9), rec.Column(0).(*array.Int32).Value(0))
}

func TestRecordReaderSeekRowGroupSubset(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	data := writeSeekRowGroupFile(t, mem, []int{3, 5, 1, 4, 2})
	rr, cleanup := openSeekRecordReader(t, mem, data, 1, []int{4, 0, 2})
	defer cleanup()
	want := []int32{13, 14, 0, 1, 2, 8}
	for _, idx := range []int64{5, 4, 3, 2, 1, 0} {
		require.NoError(t, rr.SeekToRow(idx))
		rec, err := rr.Read()
		require.NoError(t, err)
		require.Equal(t, want[idx], rec.Column(0).(*array.Int32).Value(0))
	}
	require.ErrorContains(t, rr.SeekToRow(6), "invalid row index 6, file only has 6 rows")

	pf, err := file.NewParquetReader(bytes.NewReader(data),
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	cr, err := fr.GetColumn(context.Background(), 0)
	require.NoError(t, err)
	defer cr.Release()
	require.ErrorIs(t, cr.SeekToRow(-1), arrow.ErrInvalid)
	require.ErrorContains(t, cr.SeekToRow(15), "row group subset only has 15 total rows")
	require.NoError(t, cr.SeekToRow(14))
}

func TestRecordReaderSeekZeroRowGroups(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	data := writeSeekRowGroupFile(t, mem, []int{2, 0, 3, 0, 0, 1})
	rr, cleanup := openSeekRecordReader(t, mem, data, 1, nil)
	defer cleanup()
	want := []int32{0, 1, 2, 3, 4, 5}
	for _, idx := range []int64{5, 1, 4, 0, 3, 2} {
		require.NoError(t, rr.SeekToRow(idx))
		rec, err := rr.Read()
		require.NoError(t, err)
		require.Equal(t, want[idx], rec.Column(0).(*array.Int32).Value(0))
	}

	rr2, cleanup2 := openSeekRecordReader(t, mem, data, 1, []int{1, 0, 4, 5, 2})
	defer cleanup2()
	want2 := []int32{0, 1, 5, 2, 3, 4}
	for idx := range want2 {
		require.NoError(t, rr2.SeekToRow(int64(idx)))
		rec, err := rr2.Read()
		require.NoError(t, err)
		require.Equal(t, want2[idx], rec.Column(0).(*array.Int32).Value(0))
	}
	require.ErrorContains(t, rr2.SeekToRow(6), "invalid row index 6, file only has 6 rows")
}

func TestRecordReaderRowRangesManyRowGroups(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	const groups = 64
	sizes := make([]int, groups)
	var ranges []pqarrow.RowRange
	var want []int32
	for g := range sizes {
		sizes[g] = 2
		start := int64(g * 2)
		ranges = append(ranges, pqarrow.RowRange{Start: start, End: start + 1})
		want = append(want, int32(start))
	}
	data := writeSeekRowGroupFile(t, mem, sizes)

	pf, err := file.NewParquetReader(bytes.NewReader(data),
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 2}, mem)
	require.NoError(t, err)
	rr, err := fr.GetRecordReaderWithRowRanges(context.Background(), []int{0}, nil, ranges)
	require.NoError(t, err)
	defer rr.Release()

	var got []int32
	for rr.Next() {
		col := rr.RecordBatch().Column(0).(*array.Int32)
		for i := 0; i < col.Len(); i++ {
			got = append(got, col.Value(i))
		}
	}
	require.NoError(t, rr.Err())
	require.Equal(t, want, got)
}
