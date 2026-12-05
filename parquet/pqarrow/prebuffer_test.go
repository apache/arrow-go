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
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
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

type readSpan struct {
	off int64
	ln  int64
}

type countingSource struct {
	*bytes.Reader
	mu    sync.Mutex
	spans []readSpan
	count atomic.Int64
}

func newCountingSource(data []byte) *countingSource {
	return &countingSource{Reader: bytes.NewReader(data)}
}

func (c *countingSource) ReadAt(p []byte, off int64) (int, error) {
	c.count.Add(1)
	c.mu.Lock()
	c.spans = append(c.spans, readSpan{off: off, ln: int64(len(p))})
	c.mu.Unlock()
	return c.Reader.ReadAt(p, off)
}

func (c *countingSource) reset() {
	c.count.Store(0)
	c.mu.Lock()
	c.spans = nil
	c.mu.Unlock()
}

func (c *countingSource) snapshotSpans() []readSpan {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]readSpan, len(c.spans))
	copy(out, c.spans)
	return out
}

func buildWideParquet(t *testing.T, mem memory.Allocator, numCols, numRGs, rowsPerRG int, codec compress.Compression) []byte {
	t.Helper()
	fields := make([]arrow.Field, numCols)
	for c := range numCols {
		if c%2 == 0 {
			fields[c] = arrow.Field{Name: fmt.Sprintf("i_%d", c), Type: arrow.PrimitiveTypes.Int64, Nullable: true}
		} else {
			fields[c] = arrow.Field{Name: fmt.Sprintf("s_%d", c), Type: arrow.BinaryTypes.String, Nullable: true}
		}
	}
	sc := arrow.NewSchema(fields, nil)

	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(
			parquet.WithCompression(codec),
			parquet.WithMaxRowGroupLength(int64(rowsPerRG)),
		),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)

	for rg := range numRGs {
		rb := array.NewRecordBuilder(mem, sc)
		for r := range rowsPerRG {
			for c := range numCols {
				if c%2 == 0 {
					rb.Field(c).(*array.Int64Builder).Append(int64(rg*100000 + c*1000 + r))
				} else {
					rb.Field(c).(*array.StringBuilder).Append(fmt.Sprintf("rg%d-c%d-r%d", rg, c, r))
				}
			}
		}
		rec := rb.NewRecordBatch()
		require.NoError(t, w.WriteBuffered(rec))
		rec.Release()
		rb.Release()
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func readAllBatches(t *testing.T, rr pqarrow.RecordReader) []arrow.RecordBatch {
	t.Helper()
	var out []arrow.RecordBatch
	for rr.Next() {
		rec := rr.RecordBatch()
		rec.Retain()
		out = append(out, rec)
	}
	require.NoError(t, rr.Err())
	return out
}

func releaseBatches(recs []arrow.RecordBatch) {
	for _, r := range recs {
		r.Release()
	}
}

func assertBatchesEqual(t *testing.T, want, got []arrow.RecordBatch) {
	t.Helper()
	require.Equal(t, len(want), len(got))
	for i := range want {
		assert.True(t, array.RecordEqual(want[i], got[i]), "batch %d mismatch", i)
	}
}

func TestPreBufferRecordReaderDenseAndSparse(t *testing.T) {
	t.Parallel()

	for _, numCols := range []int{16, 64} {
		t.Run(fmt.Sprintf("cols_%d", numCols), func(t *testing.T) {
			t.Parallel()
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			const (
				numRGs    = 3
				rowsPerRG = 128
			)
			raw := buildWideParquet(t, mem, numCols, numRGs, rowsPerRG, compress.Codecs.Zstd)

			for _, parallel := range []bool{false, true} {
				t.Run(fmt.Sprintf("parallel_%v", parallel), func(t *testing.T) {
					t.Parallel()
					alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer alloc.AssertSize(t, 0)

					// Baseline: PreBuffer = false.
					baseSrc := newCountingSource(raw)
					basePq, err := file.NewParquetReader(baseSrc)
					require.NoError(t, err)
					baseFr, err := pqarrow.NewFileReader(basePq, pqarrow.ArrowReadProperties{
						Parallel:  parallel,
						BatchSize: rowsPerRG,
					}, alloc)
					require.NoError(t, err)
					baseSrc.reset()
					baseRR, err := baseFr.GetRecordReader(context.Background(), nil, nil)
					require.NoError(t, err)
					want := readAllBatches(t, baseRR)
					defer releaseBatches(want)
					baseRR.Release()
					require.NoError(t, basePq.Close())
					assert.Equal(t, int64(numRGs*numCols), baseSrc.count.Load())

					// PreBuffer = true.
					pbSrc := newCountingSource(raw)
					pbPq, err := file.NewParquetReader(pbSrc)
					require.NoError(t, err)
					pbFr, err := pqarrow.NewFileReader(pbPq, pqarrow.ArrowReadProperties{
						Parallel:  parallel,
						BatchSize: rowsPerRG,
						PreBuffer: true,
					}, alloc)
					require.NoError(t, err)
					pbSrc.reset()
					pbRR, err := pbFr.GetRecordReader(context.Background(), nil, nil)
					require.NoError(t, err)
					got := readAllBatches(t, pbRR)
					defer releaseBatches(got)
					pbRR.Release()
					require.NoError(t, pbPq.Close())

					assertBatchesEqual(t, want, got)
					assert.Equal(t, int64(numRGs), pbSrc.count.Load())
				})
			}
		})
	}

	t.Run("sparse_hole_limit", func(t *testing.T) {
		t.Parallel()
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer alloc.AssertSize(t, 0)

		const (
			numRGs    = 2
			rowsPerRG = 256
		)
		raw := buildWideParquet(t, alloc, 32, numRGs, rowsPerRG, compress.Codecs.Zstd)
		cols := []int{0, 15, 31}

		smallSrc := newCountingSource(raw)
		smallPq, err := file.NewParquetReader(smallSrc)
		require.NoError(t, err)
		smallFr, err := pqarrow.NewFileReader(smallPq, pqarrow.ArrowReadProperties{
			BatchSize:    rowsPerRG,
			PreBuffer:    true,
			CacheOptions: parquet.CacheOptions{HoleSizeLimit: 1},
		}, alloc)
		require.NoError(t, err)
		smallSrc.reset()
		smallRR, err := smallFr.GetRecordReader(context.Background(), cols, nil)
		require.NoError(t, err)
		smallRecs := readAllBatches(t, smallRR)
		defer releaseBatches(smallRecs)
		smallRR.Release()
		require.NoError(t, smallPq.Close())

		largeSrc := newCountingSource(raw)
		largePq, err := file.NewParquetReader(largeSrc)
		require.NoError(t, err)
		largeFr, err := pqarrow.NewFileReader(largePq, pqarrow.ArrowReadProperties{
			BatchSize:    rowsPerRG,
			PreBuffer:    true,
			CacheOptions: parquet.CacheOptions{HoleSizeLimit: 1 << 20},
		}, alloc)
		require.NoError(t, err)
		largeSrc.reset()
		largeRR, err := largeFr.GetRecordReader(context.Background(), cols, nil)
		require.NoError(t, err)
		largeRecs := readAllBatches(t, largeRR)
		defer releaseBatches(largeRecs)
		largeRR.Release()
		require.NoError(t, largePq.Close())

		assertBatchesEqual(t, smallRecs, largeRecs)
		assert.Equal(t, int64(numRGs*len(cols)), smallSrc.count.Load())
		assert.Equal(t, int64(numRGs), largeSrc.count.Load())
	})
}

func TestPreBufferRecordReaderNestedAndMap(t *testing.T) {
	t.Parallel()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "nested", Type: arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
		), Nullable: true},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
		{Name: "attrs", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64), Nullable: true},
	}, nil)

	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(32)),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(alloc)))
	require.NoError(t, err)

	for rg := range 2 {
		rb := array.NewRecordBuilder(alloc, sc)
		idB := rb.Field(0).(*array.Int64Builder)
		stB := rb.Field(1).(*array.StructBuilder)
		stA := stB.FieldBuilder(0).(*array.Int32Builder)
		stS := stB.FieldBuilder(1).(*array.StringBuilder)
		lstB := rb.Field(2).(*array.ListBuilder)
		lstV := lstB.ValueBuilder().(*array.StringBuilder)
		mapB := rb.Field(3).(*array.MapBuilder)
		mapK := mapB.KeyBuilder().(*array.StringBuilder)
		mapV := mapB.ItemBuilder().(*array.Int64Builder)

		for r := range 32 {
			idB.Append(int64(rg*100 + r))
			stB.Append(true)
			stA.Append(int32(r))
			stS.Append(fmt.Sprintf("s-%d-%d", rg, r))
			lstB.Append(true)
			lstV.Append(fmt.Sprintf("t1-%d", r))
			lstV.Append(fmt.Sprintf("t2-%d", r))
			mapB.Append(true)
			mapK.Append("k1")
			mapV.Append(int64(r * 10))
		}
		rec := rb.NewRecordBatch()
		require.NoError(t, w.WriteBuffered(rec))
		rec.Release()
		rb.Release()
	}
	require.NoError(t, w.Close())
	raw := buf.Bytes()

	// Leaf columns: 0=id, 1=nested.a, 2=nested.b, 3=tags.elem, 4=attrs.key, 5=attrs.value.
	// Test both full projection and partial map projection (col 4 only; col 5 is unplanned and falls back).
	for _, tc := range []struct {
		name string
		cols []int
	}{
		{name: "all_cols", cols: nil},
		{name: "partial_map_leaf_fallback", cols: []int{0, 4}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			basePq, err := file.NewParquetReader(bytes.NewReader(raw))
			require.NoError(t, err)
			baseFr, err := pqarrow.NewFileReader(basePq, pqarrow.ArrowReadProperties{Parallel: true, BatchSize: 32}, mem)
			require.NoError(t, err)
			baseRR, err := baseFr.GetRecordReader(context.Background(), tc.cols, nil)
			require.NoError(t, err)
			want := readAllBatches(t, baseRR)
			defer releaseBatches(want)
			baseRR.Release()
			require.NoError(t, basePq.Close())

			pbPq, err := file.NewParquetReader(bytes.NewReader(raw))
			require.NoError(t, err)
			pbFr, err := pqarrow.NewFileReader(pbPq, pqarrow.ArrowReadProperties{Parallel: true, BatchSize: 32, PreBuffer: true}, mem)
			require.NoError(t, err)
			pbRR, err := pbFr.GetRecordReader(context.Background(), tc.cols, nil)
			require.NoError(t, err)
			got := readAllBatches(t, pbRR)
			defer releaseBatches(got)
			pbRR.Release()
			require.NoError(t, pbPq.Close())

			assertBatchesEqual(t, want, got)
		})
	}
}

func TestPreBufferSeekToRowAndRowRanges(t *testing.T) {
	t.Parallel()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	const (
		numRGs    = 4
		numCols   = 8
		rowsPerRG = 100
	)
	raw := buildWideParquet(t, alloc, numCols, numRGs, rowsPerRG, compress.Codecs.Zstd)

	// Compute byte ranges of RG 1 and RG 2 so we can verify zero ReadAt calls touch them.
	metaPq, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	rgBounds := func(rgIdx int) (int64, int64) {
		rgMeta := metaPq.MetaData().RowGroup(rgIdx)
		var minOff, maxEnd int64 = -1, -1
		for c := range numCols {
			cc, err := rgMeta.ColumnChunk(c)
			require.NoError(t, err)
			start := cc.DataPageOffset()
			if cc.HasDictionaryPage() && cc.DictionaryPageOffset() > 0 && start > cc.DictionaryPageOffset() {
				start = cc.DictionaryPageOffset()
			}
			end := start + cc.TotalCompressedSize()
			if minOff == -1 || start < minOff {
				minOff = start
			}
			if end > maxEnd {
				maxEnd = end
			}
		}
		return minOff, maxEnd
	}
	rg1Start, rg1End := rgBounds(1)
	rg2Start, rg2End := rgBounds(2)
	require.NoError(t, metaPq.Close())

	overlaps := func(sp readSpan, start, end int64) bool {
		return sp.off < end && sp.off+sp.ln > start
	}

	t.Run("seek_skips_middle_row_groups", func(t *testing.T) {
		t.Parallel()
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		src := newCountingSource(raw)
		pqRdr, err := file.NewParquetReader(src)
		require.NoError(t, err)
		fr, err := pqarrow.NewFileReader(pqRdr, pqarrow.ArrowReadProperties{
			Parallel:  true,
			BatchSize: rowsPerRG,
			PreBuffer: true,
		}, mem)
		require.NoError(t, err)

		src.reset()
		rr, err := fr.GetRecordReader(context.Background(), nil, nil)
		require.NoError(t, err)
		// Seek directly into RG 3 (row 350), skipping RG 1 and RG 2.
		require.NoError(t, rr.SeekToRow(350))
		recs := readAllBatches(t, rr)
		defer releaseBatches(recs)
		rr.Release()
		require.NoError(t, pqRdr.Close())

		var totalRows int64
		for _, r := range recs {
			totalRows += r.NumRows()
		}
		assert.Equal(t, int64(50), totalRows)

		for _, sp := range src.snapshotSpans() {
			assert.False(t, overlaps(sp, rg1Start, rg1End), "skipped RG 1 should not be read: %+v", sp)
			assert.False(t, overlaps(sp, rg2Start, rg2End), "skipped RG 2 should not be read: %+v", sp)
		}
		// Only RG 0 (initial open) and RG 3 (seek target) should have been fetched: 2 ReadAt calls.
		assert.Equal(t, int64(2), src.count.Load())
	})

	t.Run("row_ranges_skips_middle_row_groups", func(t *testing.T) {
		t.Parallel()
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		ranges := []pqarrow.RowRange{{Start: 0, End: 25}, {Start: 310, End: 330}}

		basePq, err := file.NewParquetReader(bytes.NewReader(raw))
		require.NoError(t, err)
		baseFr, err := pqarrow.NewFileReader(basePq, pqarrow.ArrowReadProperties{BatchSize: rowsPerRG}, mem)
		require.NoError(t, err)
		baseRR, err := baseFr.GetRecordReaderWithRowRanges(context.Background(), nil, nil, ranges)
		require.NoError(t, err)
		want := readAllBatches(t, baseRR)
		defer releaseBatches(want)
		baseRR.Release()
		require.NoError(t, basePq.Close())

		src := newCountingSource(raw)
		pbPq, err := file.NewParquetReader(src)
		require.NoError(t, err)
		pbFr, err := pqarrow.NewFileReader(pbPq, pqarrow.ArrowReadProperties{
			Parallel:  true,
			BatchSize: rowsPerRG,
			PreBuffer: true,
		}, mem)
		require.NoError(t, err)
		src.reset()
		pbRR, err := pbFr.GetRecordReaderWithRowRanges(context.Background(), nil, nil, ranges)
		require.NoError(t, err)
		got := readAllBatches(t, pbRR)
		defer releaseBatches(got)
		pbRR.Release()
		require.NoError(t, pbPq.Close())

		assertBatchesEqual(t, want, got)
		for _, sp := range src.snapshotSpans() {
			assert.False(t, overlaps(sp, rg1Start, rg1End), "skipped RG 1 should not be read: %+v", sp)
			assert.False(t, overlaps(sp, rg2Start, rg2End), "skipped RG 2 should not be read: %+v", sp)
		}
		assert.Equal(t, int64(2), src.count.Load())
	})
}

func TestPreBufferWithPageStreamingAndBufferedStream(t *testing.T) {
	t.Parallel()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { alloc.AssertSize(t, 0) })

	raw := buildWideParquet(t, alloc, 8, 2, 128, compress.Codecs.Zstd)

	basePq, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	baseFr, err := pqarrow.NewFileReader(basePq, pqarrow.ArrowReadProperties{BatchSize: 64}, alloc)
	require.NoError(t, err)
	baseRR, err := baseFr.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)
	want := readAllBatches(t, baseRR)
	t.Cleanup(func() { releaseBatches(want) })
	baseRR.Release()
	require.NoError(t, basePq.Close())

	for _, pageStreaming := range []bool{false, true} {
		for _, bufferedStream := range []bool{false, true} {
			for _, parallel := range []bool{false, true} {
				name := fmt.Sprintf("pageStream_%v_bufStream_%v_par_%v", pageStreaming, bufferedStream, parallel)
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					rprops := parquet.NewReaderProperties(mem)
					rprops.PageStreamingEnabled = pageStreaming
					rprops.BufferedStreamEnabled = bufferedStream

					src := newCountingSource(raw)
					pqRdr, err := file.NewParquetReader(src, file.WithReadProps(rprops))
					require.NoError(t, err)
					fr, err := pqarrow.NewFileReader(pqRdr, pqarrow.ArrowReadProperties{
						Parallel:  parallel,
						BatchSize: 64,
						PreBuffer: true,
					}, mem)
					require.NoError(t, err)
					src.reset()
					rr, err := fr.GetRecordReader(context.Background(), nil, nil)
					require.NoError(t, err)
					got := readAllBatches(t, rr)
					defer releaseBatches(got)
					rr.Release()
					require.NoError(t, pqRdr.Close())

					assertBatchesEqual(t, want, got)
					assert.Equal(t, int64(2), src.count.Load())
				})
			}
		}
	}
}

func TestPreBufferInvalidOptions(t *testing.T) {
	t.Parallel()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	raw := buildWideParquet(t, alloc, 4, 1, 16, compress.Codecs.Uncompressed)
	pqRdr, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	defer pqRdr.Close()

	fr, err := pqarrow.NewFileReader(pqRdr, pqarrow.ArrowReadProperties{
		PreBuffer:    true,
		CacheOptions: parquet.CacheOptions{HoleSizeLimit: -10},
	}, alloc)
	require.NoError(t, err)

	_, err = fr.GetRecordReader(context.Background(), nil, nil)
	require.Error(t, err)
}

type rgBounds struct {
	start, end int64
}

func computeRGBounds(t *testing.T, raw []byte) []rgBounds {
	t.Helper()
	pq, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	defer pq.Close()

	numRGs := pq.NumRowGroups()
	numCols := pq.MetaData().Schema.NumColumns()
	bounds := make([]rgBounds, numRGs)
	for rgIdx := range numRGs {
		rgMeta := pq.MetaData().RowGroup(rgIdx)
		var minOff, maxEnd int64 = -1, -1
		for c := range numCols {
			cc, err := rgMeta.ColumnChunk(c)
			require.NoError(t, err)
			start := cc.DataPageOffset()
			if cc.HasDictionaryPage() && cc.DictionaryPageOffset() > 0 && start > cc.DictionaryPageOffset() {
				start = cc.DictionaryPageOffset()
			}
			end := start + cc.TotalCompressedSize()
			if minOff == -1 || start < minOff {
				minOff = start
			}
			if end > maxEnd {
				maxEnd = end
			}
		}
		bounds[rgIdx] = rgBounds{start: minOff, end: maxEnd}
	}
	return bounds
}

func spanRowGroup(sp readSpan, bounds []rgBounds) int {
	for rgIdx, b := range bounds {
		if sp.off < b.end && sp.off+sp.ln > b.start {
			return rgIdx
		}
	}
	return -1
}

type failOnRangeSource struct {
	*countingSource
	failStart int64
	failEnd   int64
	failErr   error
}

func (f *failOnRangeSource) ReadAt(p []byte, off int64) (int, error) {
	if off < f.failEnd && off+int64(len(p)) > f.failStart {
		return 0, f.failErr
	}
	return f.countingSource.ReadAt(p, off)
}

func TestPreBufferSpanningBatchBoundsActiveRowGroups(t *testing.T) {
	t.Parallel()

	const (
		numRGs    = 4
		rowsPerRG = 256
		numCols   = 16
		dictCol   = 1
	)

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { alloc.AssertSize(t, 0) })

	// Build 4 RGs x 256 rows x 16 cols with int64, string, and low-cardinality
	// dictionary-encoded strings (distinct per RG to exercise dictionary unification).
	fields := make([]arrow.Field, numCols)
	for c := range numCols {
		if c%2 == 0 {
			fields[c] = arrow.Field{Name: fmt.Sprintf("i_%d", c), Type: arrow.PrimitiveTypes.Int64, Nullable: true}
		} else {
			fields[c] = arrow.Field{Name: fmt.Sprintf("s_%d", c), Type: arrow.BinaryTypes.String, Nullable: true}
		}
	}
	sc := arrow.NewSchema(fields, nil)

	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(
			parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithMaxRowGroupLength(rowsPerRG),
			parquet.WithDictionaryFor(fmt.Sprintf("s_%d", dictCol), true),
		),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(alloc)))
	require.NoError(t, err)

	for rg := range numRGs {
		rb := array.NewRecordBuilder(alloc, sc)
		for r := range rowsPerRG {
			for c := range numCols {
				switch {
				case c%2 == 0:
					rb.Field(c).(*array.Int64Builder).Append(int64(rg*100000 + c*1000 + r))
				case c == dictCol:
					rb.Field(c).(*array.StringBuilder).Append(fmt.Sprintf("dict-rg%d-k%d", rg, r%8))
				default:
					rb.Field(c).(*array.StringBuilder).Append(fmt.Sprintf("rg%d-c%d-r%d", rg, c, r))
				}
			}
		}
		rec := rb.NewRecordBatch()
		require.NoError(t, w.WriteBuffered(rec))
		rec.Release()
		rb.Release()
	}
	require.NoError(t, w.Close())
	raw := buf.Bytes()
	bounds := computeRGBounds(t, raw)

	batchCounts := func(recs []arrow.RecordBatch) []int64 {
		out := make([]int64, len(recs))
		for i, r := range recs {
			out[i] = r.NumRows()
		}
		return out
	}

	spanRGs := func(spans []readSpan) []int {
		out := make([]int, len(spans))
		for i, sp := range spans {
			out[i] = spanRowGroup(sp, bounds)
		}
		return out
	}

	for _, tc := range []struct {
		name      string
		batchSize int64
		wantRows  []int64
	}{
		{name: "default_batch_size", batchSize: 0, wantRows: []int64{numRGs * rowsPerRG}},
		{name: "oversized_batch_600", batchSize: 600, wantRows: []int64{600, 424}},
	} {
		for _, parallel := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s_parallel_%v", tc.name, parallel), func(t *testing.T) {
				t.Parallel()
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				baseProps := pqarrow.ArrowReadProperties{
					Parallel:  parallel,
					BatchSize: tc.batchSize,
				}
				baseProps.SetReadDict(dictCol, true)

				basePq, err := file.NewParquetReader(bytes.NewReader(raw))
				require.NoError(t, err)
				baseFr, err := pqarrow.NewFileReader(basePq, baseProps, mem)
				require.NoError(t, err)
				baseRR, err := baseFr.GetRecordReader(context.Background(), nil, nil)
				require.NoError(t, err)
				want := readAllBatches(t, baseRR)
				defer releaseBatches(want)
				baseRR.Release()
				require.NoError(t, basePq.Close())

				pbProps := baseProps
				pbProps.PreBuffer = true

				src := newCountingSource(raw)
				pbPq, err := file.NewParquetReader(src)
				require.NoError(t, err)
				pbFr, err := pqarrow.NewFileReader(pbPq, pbProps, mem)
				require.NoError(t, err)

				src.reset()
				pbRR, err := pbFr.GetRecordReader(context.Background(), nil, nil)
				require.NoError(t, err)

				// Only RG 0 is fetched during initial open.
				assert.Equal(t, []int{0}, spanRGs(src.snapshotSpans()))

				var got []arrow.RecordBatch
				for pbRR.Next() {
					rec := pbRR.RecordBatch()
					rec.Retain()
					got = append(got, rec)
					if tc.batchSize == 600 && len(got) == 1 {
						// Batch 1 (600 rows) spans RG 0..2; RG 3 must not be fetched yet.
						assert.Equal(t, []int{0, 1, 2}, spanRGs(src.snapshotSpans()))
					}
				}
				require.NoError(t, pbRR.Err())
				defer releaseBatches(got)
				pbRR.Release()
				require.NoError(t, pbPq.Close())

				assert.Equal(t, tc.wantRows, batchCounts(got))
				assertBatchesEqual(t, want, got)
				assert.Equal(t, int64(numRGs), src.count.Load())
				assert.Equal(t, []int{0, 1, 2, 3}, spanRGs(src.snapshotSpans()))
			})
		}
	}

	t.Run("seek_middle_rg1_spanning", func(t *testing.T) {
		t.Parallel()
		for _, parallel := range []bool{false, true} {
			t.Run(fmt.Sprintf("parallel_%v", parallel), func(t *testing.T) {
				t.Parallel()
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				const seekRow = 300 // row 44 of RG 1

				baseProps := pqarrow.ArrowReadProperties{
					Parallel:  parallel,
					BatchSize: 600,
				}
				baseProps.SetReadDict(dictCol, true)

				basePq, err := file.NewParquetReader(bytes.NewReader(raw))
				require.NoError(t, err)
				baseFr, err := pqarrow.NewFileReader(basePq, baseProps, mem)
				require.NoError(t, err)
				baseRR, err := baseFr.GetRecordReader(context.Background(), nil, nil)
				require.NoError(t, err)
				require.NoError(t, baseRR.SeekToRow(seekRow))
				want := readAllBatches(t, baseRR)
				defer releaseBatches(want)
				baseRR.Release()
				require.NoError(t, basePq.Close())

				pbProps := baseProps
				pbProps.PreBuffer = true

				src := newCountingSource(raw)
				pbPq, err := file.NewParquetReader(src)
				require.NoError(t, err)
				pbFr, err := pqarrow.NewFileReader(pbPq, pbProps, mem)
				require.NoError(t, err)
				pbRR, err := pbFr.GetRecordReader(context.Background(), nil, nil)
				require.NoError(t, err)

				// Reset after initial open so we observe only reads triggered by SeekToRow and Next.
				src.reset()
				require.NoError(t, pbRR.SeekToRow(seekRow))
				got := readAllBatches(t, pbRR)
				defer releaseBatches(got)
				pbRR.Release()
				require.NoError(t, pbPq.Close())

				assert.Equal(t, []int64{600, 124}, batchCounts(got))
				assertBatchesEqual(t, want, got)
				assert.Equal(t, []int{1, 2, 3}, spanRGs(src.snapshotSpans()))
			})
		}
	})

	t.Run("spanning_error_releases_chunks", func(t *testing.T) {
		t.Parallel()
		for _, parallel := range []bool{false, true} {
			t.Run(fmt.Sprintf("parallel_%v", parallel), func(t *testing.T) {
				t.Parallel()
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				injected := errors.New("injected rg2 read failure")
				src := &failOnRangeSource{
					countingSource: newCountingSource(raw),
					failStart:      bounds[2].start,
					failEnd:        bounds[2].end,
					failErr:        injected,
				}
				pqRdr, err := file.NewParquetReader(src)
				require.NoError(t, err)
				props := pqarrow.ArrowReadProperties{
					Parallel:  parallel,
					BatchSize: 600,
					PreBuffer: true,
				}
				props.SetReadDict(dictCol, true)
				fr, err := pqarrow.NewFileReader(pqRdr, props, mem)
				require.NoError(t, err)
				rr, err := fr.GetRecordReader(context.Background(), nil, nil)
				require.NoError(t, err)

				assert.False(t, rr.Next())
				require.ErrorIs(t, rr.Err(), injected)
				rr.Release()
				require.NoError(t, pqRdr.Close())
			})
		}
	})

	// Verify that RG k+1 is never fetched before all columns of RG k finish
	// reading. Projecting only the map key leaf leaves the map value leaf
	// unplanned so its GetStream ReadAt fires during RG k's column read;
	// monotonic RG order [0, 0, 1, 1, 2, 2, 3, 3] proves RG k completes first.
	t.Run("rg_k_completes_before_rg_k_plus_1_fetched", func(t *testing.T) {
		t.Parallel()
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		mapSc := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "attrs", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64), Nullable: true},
		}, nil)

		var mapBuf bytes.Buffer
		mw, err := pqarrow.NewFileWriter(mapSc, &mapBuf,
			parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(32)),
			pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
		require.NoError(t, err)
		for rg := range numRGs {
			rb := array.NewRecordBuilder(mem, mapSc)
			idB := rb.Field(0).(*array.Int64Builder)
			mapB := rb.Field(1).(*array.MapBuilder)
			mapK := mapB.KeyBuilder().(*array.StringBuilder)
			mapV := mapB.ItemBuilder().(*array.Int64Builder)
			for r := range 32 {
				idB.Append(int64(rg*100 + r))
				mapB.Append(true)
				mapK.Append("k")
				mapV.Append(int64(r))
			}
			rec := rb.NewRecordBatch()
			require.NoError(t, mw.WriteBuffered(rec))
			rec.Release()
			rb.Release()
		}
		require.NoError(t, mw.Close())
		mapRaw := mapBuf.Bytes()
		mapBounds := computeRGBounds(t, mapRaw)

		for _, batchSize := range []int64{0, 75} {
			for _, parallel := range []bool{false, true} {
				src := newCountingSource(mapRaw)
				pqRdr, err := file.NewParquetReader(src)
				require.NoError(t, err)
				fr, err := pqarrow.NewFileReader(pqRdr, pqarrow.ArrowReadProperties{
					Parallel:  parallel,
					BatchSize: batchSize,
					PreBuffer: true,
				}, mem)
				require.NoError(t, err)

				src.reset()
				// Leaf 0 = id, leaf 1 = attrs.key (planned); leaf 2 = attrs.value (unplanned fallback).
				rr, err := fr.GetRecordReader(context.Background(), []int{0, 1}, nil)
				require.NoError(t, err)
				recs := readAllBatches(t, rr)
				releaseBatches(recs)
				rr.Release()
				require.NoError(t, pqRdr.Close())

				spans := src.snapshotSpans()
				rgs := make([]int, len(spans))
				for i, sp := range spans {
					rgs[i] = spanRowGroup(sp, mapBounds)
				}
				assert.Equal(t, []int{0, 0, 1, 1, 2, 2, 3, 3}, rgs,
					"batchSize=%d parallel=%v: RG k+1 fetched before RG k finished", batchSize, parallel)
			}
		}
	})
}

var _ io.ReaderAt = (*countingSource)(nil)
