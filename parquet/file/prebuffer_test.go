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

package file

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingReaderAtSeeker struct {
	*bytes.Reader
	mu       sync.Mutex
	reads    []readRange
	readCnt  atomic.Int64
	failNext atomic.Bool
	failErr  error
}

func newCountingReader(data []byte) *countingReaderAtSeeker {
	return &countingReaderAtSeeker{Reader: bytes.NewReader(data)}
}

func (c *countingReaderAtSeeker) ReadAt(p []byte, off int64) (int, error) {
	c.readCnt.Add(1)
	c.mu.Lock()
	c.reads = append(c.reads, readRange{offset: off, length: int64(len(p))})
	c.mu.Unlock()
	if c.failNext.Load() {
		return 0, c.failErr
	}
	return c.Reader.ReadAt(p, off)
}

func (c *countingReaderAtSeeker) resetCount() {
	c.readCnt.Store(0)
	c.mu.Lock()
	c.reads = nil
	c.mu.Unlock()
}

func (c *countingReaderAtSeeker) count() int64 {
	return c.readCnt.Load()
}

// fixedReaderAt reports a read that is shortBy bytes shorter than requested.
type fixedReaderAt struct {
	shortBy int
	err     error
	calls   atomic.Int64
}

func (f *fixedReaderAt) ReadAt(p []byte, off int64) (int, error) {
	f.calls.Add(1)
	return len(p) - f.shortBy, f.err
}

var errInjectedRange = errors.New("injected range read failure")

// countingFailReaderAt fails armed reads, either all of them or only the one at
// failOff, and counts the failures. Inspect readCnt to observe how many range
// reads a failed fetch let through.
type countingFailReaderAt struct {
	*bytes.Reader
	armed   atomic.Bool
	failAll bool
	failOff int64
	readCnt atomic.Int64
}

func (c *countingFailReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if !c.armed.Load() {
		return c.Reader.ReadAt(p, off)
	}
	c.readCnt.Add(1)
	if c.failAll || off == c.failOff {
		return 0, errInjectedRange
	}
	return c.Reader.ReadAt(p, off)
}

// arm enables failures. Call it after setting failAll and failOff; the store
// publishes those fields to concurrent ReadAt callers.
func (c *countingFailReaderAt) arm() {
	c.armed.Store(true)
}

func writeTestParquetFile(t *testing.T, numRGs, numCols, rowsPerRG int, props ...parquet.WriterProperty) []byte {
	t.Helper()
	fields := make(schema.FieldList, numCols)
	for c := range numCols {
		fields[c] = schema.NewInt64Node(fmt.Sprintf("col_%d", c), parquet.Repetitions.Required, -1)
	}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)
	sc := schema.NewSchema(root)

	var buf bytes.Buffer
	w := NewParquetWriter(&buf, sc.Root(), WithWriterProps(parquet.NewWriterProperties(props...)))
	vals := make([]int64, rowsPerRG)
	for rg := range numRGs {
		rgw := w.AppendRowGroup()
		for c := range numCols {
			cw, err := rgw.NextColumn()
			require.NoError(t, err)
			for r := range rowsPerRG {
				vals[r] = int64(rg*100000 + c*1000 + r)
			}
			_, err = cw.(*Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
			require.NoError(t, err)
			require.NoError(t, cw.Close())
		}
		require.NoError(t, rgw.Close())
	}
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func readAllInt64Cols(t *testing.T, rdr *Reader, rgs, cols []int) map[[2]int][]int64 {
	t.Helper()
	out := make(map[[2]int][]int64, len(rgs)*len(cols))
	for _, rgIdx := range rgs {
		rg := rdr.RowGroup(rgIdx)
		n := int(rg.NumRows())
		for _, colIdx := range cols {
			col, err := rg.Column(colIdx)
			require.NoError(t, err)
			ic := col.(*Int64ColumnChunkReader)
			vals := make([]int64, n)
			total, valuesRead, err := ic.ReadBatch(int64(n), vals, nil, nil)
			require.NoError(t, err)
			require.Equal(t, int64(n), total)
			require.Equal(t, n, valuesRead)
			out[[2]int{rgIdx, colIdx}] = vals
		}
	}
	return out
}

func TestCoalesceRanges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		in             []readRange
		holeSizeLimit  int64
		rangeSizeLimit int64
		want           []readRange
	}{
		{
			name:           "empty",
			in:             nil,
			holeSizeLimit:  100,
			rangeSizeLimit: 1000,
			want:           nil,
		},
		{
			name:           "single",
			in:             []readRange{{10, 20}},
			holeSizeLimit:  100,
			rangeSizeLimit: 1000,
			want:           []readRange{{10, 20}},
		},
		{
			name:           "adjacent_and_within_hole",
			in:             []readRange{{100, 50}, {0, 20}, {20, 30}, {60, 10}},
			holeSizeLimit:  30,
			rangeSizeLimit: 1000,
			want:           []readRange{{0, 150}},
		},
		{
			name:           "hole_exceeds_limit",
			in:             []readRange{{0, 10}, {100, 10}, {120, 10}},
			holeSizeLimit:  20,
			rangeSizeLimit: 1000,
			want:           []readRange{{0, 10}, {100, 30}},
		},
		{
			name:           "range_exceeds_limit",
			in:             []readRange{{0, 60}, {60, 60}, {120, 40}},
			holeSizeLimit:  10,
			rangeSizeLimit: 100,
			want:           []readRange{{0, 60}, {60, 100}},
		},
		{
			name:           "single_chunk_larger_than_range_limit",
			in:             []readRange{{0, 200}, {0, 200}, {50, 20}, {200, 50}},
			holeSizeLimit:  10,
			rangeSizeLimit: 100,
			want:           []readRange{{0, 200}, {200, 50}},
		},
		{
			name:           "overlapping_parquet816",
			in:             []readRange{{0, 150}, {50, 150}, {150, 100}},
			holeSizeLimit:  0,
			rangeSizeLimit: 1000,
			want:           []readRange{{0, 250}},
		},
		{
			name:           "duplicates_deduplicated",
			in:             []readRange{{10, 50}, {10, 50}, {10, 20}},
			holeSizeLimit:  0,
			rangeSizeLimit: 10,
			want:           []readRange{{10, 50}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := coalesceRanges(tc.in, tc.holeSizeLimit, tc.rangeSizeLimit)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestCoalesceRangesMaxLimits(t *testing.T) {
	t.Parallel()

	in := []readRange{
		{offset: 0, length: 10},
		{offset: 10, length: 5},
		{offset: 100, length: 1},
		{offset: 1 << 40, length: 1},
	}
	// Max limits merge every gap as long as the merged length fits in int64.
	got := coalesceRanges(in, math.MaxInt64, math.MaxInt64)
	assert.Equal(t, []readRange{{offset: 0, length: 1<<40 + 1}}, got)

	// Arithmetic near MaxInt64 must not overflow.
	got = coalesceRanges([]readRange{
		{offset: math.MaxInt64 - 10, length: 4},
		{offset: math.MaxInt64 - 5, length: 5},
	}, math.MaxInt64, math.MaxInt64)
	assert.Equal(t, []readRange{{offset: math.MaxInt64 - 10, length: 10}}, got)
}

func TestReadExactAt(t *testing.T) {
	t.Parallel()

	t.Run("full_read_with_eof", func(t *testing.T) {
		r := &fixedReaderAt{err: io.EOF}
		buf, err := readExactAt(r, 0, 3)
		require.NoError(t, err)
		assert.Len(t, buf, 3)
		assert.Equal(t, int64(1), r.calls.Load())
	})

	t.Run("short_read_with_eof", func(t *testing.T) {
		r := &fixedReaderAt{shortBy: 1, err: io.EOF}
		_, err := readExactAt(r, 0, 3)
		require.ErrorIs(t, err, io.EOF)
		assert.Contains(t, err.Error(), "prebuffer read at offset 0")
	})

	t.Run("short_read_without_error", func(t *testing.T) {
		r := &fixedReaderAt{shortBy: 1}
		_, err := readExactAt(r, 0, 3)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "short read")
	})

	t.Run("zero_length", func(t *testing.T) {
		src := newCountingReader([]byte("abc"))
		buf, err := readExactAt(src, 0, 0)
		require.NoError(t, err)
		assert.Empty(t, buf)
		assert.Equal(t, int64(0), src.count())
	})

	t.Run("negative_length", func(t *testing.T) {
		src := newCountingReader([]byte("abc"))
		_, err := readExactAt(src, 0, -1)
		require.Error(t, err)
		assert.Equal(t, int64(0), src.count())
	})
}

func TestColumnChunkRangeSourceSizeBounds(t *testing.T) {
	t.Parallel()

	t.Run("modern_exceeding_source_size", func(t *testing.T) {
		t.Parallel()

		data := writeTestParquetFile(t, 1, 2, 32)
		rdr, err := NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer rdr.Close()

		meta := rdr.MetaData()
		require.False(t, meta.WriterVersion().LessThan(metadata.Parquet816FixedVersion))
		require.Greater(t, meta.GetSourceFileSize(), int64(0))

		cc, err := meta.RowGroup(0).ColumnChunk(0)
		require.NoError(t, err)
		start, length, err := columnChunkRange(meta, cc, rdr.sourceSize)
		require.NoError(t, err)

		meta.SetSourceFileSize(start + length - 1)
		_, _, err = columnChunkRange(meta, cc, rdr.sourceSize)
		require.ErrorContains(t, err, "exceed source size")

		// PreBuffer must surface the same error instead of panicking on the slice.
		require.Error(t, rdr.PreBuffer([]int{0}, []int{0, 1}, parquet.DefaultCacheOptions()))
	})

	t.Run("legacy_816_exceeding_source_size", func(t *testing.T) {
		t.Parallel()

		data := writeTestParquetFile(t, 1, 2, 32, parquet.WithCreatedBy("parquet-mr version 1.2.8 (build 123)"))
		rdr, err := NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer rdr.Close()

		meta := rdr.MetaData()
		require.True(t, meta.WriterVersion().LessThan(metadata.Parquet816FixedVersion))

		cc, err := meta.RowGroup(0).ColumnChunk(0)
		require.NoError(t, err)
		rawStart, rawLen := cc.DataPageOffset(), cc.TotalCompressedSize()
		if cc.HasDictionaryPage() && cc.DictionaryPageOffset() > 0 && rawStart > cc.DictionaryPageOffset() {
			rawStart = cc.DictionaryPageOffset()
		}

		start, length, err := columnChunkRange(meta, cc, rdr.sourceSize)
		require.NoError(t, err)
		require.Equal(t, rawStart, start)
		require.GreaterOrEqual(t, length, rawLen, "PARQUET-816 padding must not shrink the chunk")

		// A source size inside the chunk must not shrink the length through
		// negative padding.
		meta.SetSourceFileSize(rawStart + rawLen - 1)
		_, _, err = columnChunkRange(meta, cc, rdr.sourceSize)
		require.ErrorContains(t, err, "exceed source size")
	})
}

func FuzzCoalesceRanges(f *testing.F) {
	f.Add(int64(0), int64(1), []byte{0, 10, 10, 20, 35, 15})
	f.Add(int64(16), int64(64), []byte{100, 50, 0, 20, 20, 30, 60, 10})
	f.Add(int64(0), int64(1000), []byte{0, 150, 50, 150, 150, 100})
	f.Add(int64(1), int64(10), []byte{0, 200, 0, 200, 50, 20, 200, 50})

	f.Fuzz(func(t *testing.T, holeLimit, rangeLimit int64, raw []byte) {
		// uint64 conversion avoids the MinInt64 negation overflow.
		holeLimit = int64(uint64(holeLimit) % (1 << 20))
		// Keep limits well below MaxInt64 to avoid meaningless test-harness overflow.
		rangeLimit = int64(uint64(rangeLimit)%(1<<20)) + 1

		var in []readRange
		for i := 0; i+1 < len(raw); i += 2 {
			off := int64(raw[i]) * 4
			ln := int64(raw[i+1]) * 4
			in = append(in, readRange{offset: off, length: ln})
		}

		out := coalesceRanges(in, holeLimit, rangeLimit)
		if len(in) == 0 {
			require.Nil(t, out)
			return
		}
		require.NotEmpty(t, out)

		// Output must be sorted by strictly increasing offset and strictly increasing end.
		for i := 1; i < len(out); i++ {
			prev := out[i-1]
			cur := out[i]
			require.Greater(t, cur.offset, prev.offset)
			prevEnd := prev.offset + prev.length
			curEnd := cur.offset + cur.length
			require.Greater(t, curEnd, prevEnd)

			// Consecutive outputs could not be merged: either gap > holeLimit or merged length > rangeLimit.
			gap := cur.offset - prevEnd
			mergedLen := curEnd - prev.offset
			require.True(t, gap > holeLimit || mergedLen > rangeLimit,
				"consecutive outputs %v and %v should have merged (hole=%d, range=%d)", prev, cur, holeLimit, rangeLimit)
		}

		// Every input range must be completely contained in at least one output range.
		inputs := make(map[readRange]struct{}, len(in))
		for _, r := range in {
			inputs[r] = struct{}{}
			covered := false
			for _, o := range out {
				if o.offset <= r.offset && o.offset+o.length >= r.offset+r.length {
					covered = true
					break
				}
			}
			require.True(t, covered, "input range %v not covered by %v", r, out)
		}

		// A range over rangeLimit can only be an unmerged input passed through verbatim.
		for _, o := range out {
			if o.length > rangeLimit {
				_, verbatim := inputs[o]
				require.True(t, verbatim, "output range %v exceeds rangeLimit=%d and is not an input range", o, rangeLimit)
			}
		}
	})
}

func TestPreBufferValidation(t *testing.T) {
	t.Parallel()

	data := writeTestParquetFile(t, 2, 4, 16)
	rdr, err := NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer rdr.Close()

	require.Error(t, rdr.PreBuffer([]int{0}, []int{0}, parquet.CacheOptions{HoleSizeLimit: -1}))
	require.Error(t, rdr.PreBuffer([]int{0}, []int{0}, parquet.CacheOptions{RangeSizeLimit: -1}))
	require.Error(t, rdr.PreBuffer([]int{0}, []int{0}, parquet.CacheOptions{MaxConcurrency: -1}))
	require.Error(t, rdr.PreBuffer([]int{-1}, []int{0}, parquet.DefaultCacheOptions()))
	require.Error(t, rdr.PreBuffer([]int{2}, []int{0}, parquet.DefaultCacheOptions()))
	require.Error(t, rdr.PreBuffer([]int{0}, []int{-1}, parquet.DefaultCacheOptions()))
	require.Error(t, rdr.PreBuffer([]int{0}, []int{4}, parquet.DefaultCacheOptions()))

	require.NoError(t, rdr.PreBuffer([]int{0}, []int{0, 1}, parquet.CacheOptions{}))
	require.NotEmpty(t, rdr.chunkCache.rgs)

	// Empty rowGroups or columns clears any prior plan cleanly.
	require.NoError(t, rdr.PreBuffer(nil, []int{0}, parquet.CacheOptions{}))
	require.Nil(t, rdr.chunkCache.rgs)
	require.NoError(t, rdr.PreBuffer([]int{0}, nil, parquet.CacheOptions{}))
	require.Nil(t, rdr.chunkCache.rgs)
}

func readRowGroupInt64Cols(t *testing.T, rg *RowGroupReader, cols []int) map[int][]int64 {
	t.Helper()
	n := int(rg.NumRows())
	out := make(map[int][]int64, len(cols))
	for _, colIdx := range cols {
		col, err := rg.Column(colIdx)
		require.NoError(t, err)
		ic := col.(*Int64ColumnChunkReader)
		vals := make([]int64, n)
		total, valuesRead, err := ic.ReadBatch(int64(n), vals, nil, nil)
		require.NoError(t, err)
		require.Equal(t, int64(n), total)
		require.Equal(t, n, valuesRead)
		out[colIdx] = vals
	}
	return out
}

func TestPreBufferAfterRowGroupCreated(t *testing.T) {
	t.Parallel()

	const numCols = 8
	data := writeTestParquetFile(t, 1, numCols, 64, parquet.WithCompression(compress.Codecs.Zstd))
	cols := make([]int, numCols)
	for i := range cols {
		cols[i] = i
	}

	baseRdr, err := NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer baseRdr.Close()
	want := readRowGroupInt64Cols(t, baseRdr.RowGroup(0), cols)

	src := newCountingReader(data)
	rdr, err := NewParquetReader(src)
	require.NoError(t, err)
	defer rdr.Close()

	// Create the RowGroupReader before registering PreBuffer.
	rg := rdr.RowGroup(0)
	src.resetCount()
	require.NoError(t, rdr.PreBuffer([]int{0}, cols, parquet.DefaultCacheOptions()))
	require.Equal(t, int64(0), src.count())

	got := readRowGroupInt64Cols(t, rg, cols)
	assert.Equal(t, want, got)
	assert.Equal(t, int64(1), src.count())
}

func TestPreBufferReplacedAfterRowGroupCreated(t *testing.T) {
	t.Parallel()

	const numCols = 8
	data := writeTestParquetFile(t, 2, numCols, 64, parquet.WithCompression(compress.Codecs.Zstd))
	cols := make([]int, numCols)
	for i := range cols {
		cols[i] = i
	}

	baseRdr, err := NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer baseRdr.Close()
	wantRG0 := readRowGroupInt64Cols(t, baseRdr.RowGroup(0), cols)
	wantRG1 := readRowGroupInt64Cols(t, baseRdr.RowGroup(1), cols)

	src := newCountingReader(data)
	rdr, err := NewParquetReader(src)
	require.NoError(t, err)
	defer rdr.Close()

	rg0 := rdr.RowGroup(0)
	rg1 := rdr.RowGroup(1)

	require.NoError(t, rdr.PreBuffer([]int{0}, cols, parquet.DefaultCacheOptions()))
	require.NoError(t, rdr.PreBuffer([]int{1}, cols, parquet.DefaultCacheOptions()))

	// RG 0's plan was replaced, so reading rg0 must fall back to GetStream.
	src.resetCount()
	gotRG0 := readRowGroupInt64Cols(t, rg0, cols)
	assert.Equal(t, wantRG0, gotRG0)
	assert.Equal(t, int64(numCols), src.count())

	// RG 1's new plan must be visible to the already-created rg1 reader.
	src.resetCount()
	gotRG1 := readRowGroupInt64Cols(t, rg1, cols)
	assert.Equal(t, wantRG1, gotRG1)
	assert.Equal(t, int64(1), src.count())
}

func TestPreBufferRequestCountAndDataEquivalence(t *testing.T) {
	t.Parallel()

	const (
		numRGs    = 3
		numCols   = 16
		rowsPerRG = 128
	)
	data := writeTestParquetFile(t, numRGs, numCols, rowsPerRG, parquet.WithCompression(compress.Codecs.Zstd))

	allRGs := []int{0, 1, 2}
	allCols := make([]int, numCols)
	for i := range numCols {
		allCols[i] = i
	}

	// Baseline without PreBuffer.
	baseSrc := newCountingReader(data)
	baseRdr, err := NewParquetReader(baseSrc)
	require.NoError(t, err)
	baseSrc.resetCount()
	want := readAllInt64Cols(t, baseRdr, allRGs, allCols)
	baseReads := baseSrc.count()
	require.Equal(t, int64(numRGs*numCols), baseReads)
	require.NoError(t, baseRdr.Close())

	// With PreBuffer: all 16 columns in each RG coalesce into 1 ReadAt per RG.
	for _, maxConc := range []int{0, 1, 8} {
		t.Run(fmt.Sprintf("max_conc_%d", maxConc), func(t *testing.T) {
			t.Parallel()
			src := newCountingReader(data)
			rdr, err := NewParquetReader(src)
			require.NoError(t, err)
			defer rdr.Close()

			src.resetCount()
			require.NoError(t, rdr.PreBuffer(allRGs, allCols, parquet.CacheOptions{MaxConcurrency: maxConc}))
			// PreBuffer itself must perform zero I/O.
			require.Equal(t, int64(0), src.count())

			got := readAllInt64Cols(t, rdr, allRGs, allCols)
			assert.Equal(t, want, got)
			assert.Equal(t, int64(numRGs), src.count())
		})
	}

	// Sparse projection: small HoleSizeLimit keeps separate reads; large HoleSizeLimit coalesces.
	sparseCols := []int{0, 8, 15}
	t.Run("sparse_small_vs_large_hole", func(t *testing.T) {
		t.Parallel()

		smallSrc := newCountingReader(data)
		smallRdr, err := NewParquetReader(smallSrc)
		require.NoError(t, err)
		defer smallRdr.Close()
		smallSrc.resetCount()
		require.NoError(t, smallRdr.PreBuffer(allRGs, sparseCols, parquet.CacheOptions{HoleSizeLimit: 1}))
		smallGot := readAllInt64Cols(t, smallRdr, allRGs, sparseCols)
		assert.Equal(t, int64(numRGs*len(sparseCols)), smallSrc.count())

		largeSrc := newCountingReader(data)
		largeRdr, err := NewParquetReader(largeSrc)
		require.NoError(t, err)
		defer largeRdr.Close()
		largeSrc.resetCount()
		require.NoError(t, largeRdr.PreBuffer(allRGs, sparseCols, parquet.CacheOptions{HoleSizeLimit: 1 << 20}))
		largeGot := readAllInt64Cols(t, largeRdr, allRGs, sparseCols)
		assert.Equal(t, int64(numRGs), largeSrc.count())
		assert.Equal(t, smallGot, largeGot)
	})
}

func TestPreBufferErrorPropagation(t *testing.T) {
	t.Parallel()

	data := writeTestParquetFile(t, 1, 8, 64)
	src := newCountingReader(data)
	injected := errors.New("simulated object store failure")
	src.failErr = injected

	rdr, err := NewParquetReader(src)
	require.NoError(t, err)
	defer rdr.Close()

	cols := []int{0, 1, 2, 3, 4, 5, 6, 7}
	require.NoError(t, rdr.PreBuffer([]int{0}, cols, parquet.DefaultCacheOptions()))
	src.resetCount()
	src.failNext.Store(true)

	rg := rdr.RowGroup(0)
	var wg sync.WaitGroup
	errs := make([]error, len(cols))
	for i, c := range cols {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = rg.GetColumnPageReader(c)
		}()
	}
	wg.Wait()

	for i, err := range errs {
		require.ErrorIs(t, err, injected, "column %d must receive injected fetch error", i)
	}
	// Only a single ReadAt attempt should have been issued (no silent fallback to GetStream).
	assert.Equal(t, int64(1), src.count())
}

func TestPreBufferConcurrentRangeError(t *testing.T) {
	t.Parallel()

	const numCols = 8

	// HoleSizeLimit and RangeSizeLimit of 1 keep every column chunk in its own
	// range, so the row group always plans one range per column.
	opts := parquet.CacheOptions{HoleSizeLimit: 1, RangeSizeLimit: 1, MaxConcurrency: 2}

	// planSingleRangePerColumn pre-buffers one row group whose fetch is armed as
	// configured on src. The returned count is the planned range count.
	planSingleRangePerColumn := func(t *testing.T, src *countingFailReaderAt) (*Reader, int) {
		t.Helper()
		src.Reader = bytes.NewReader(writeTestParquetFile(t, 1, numCols, 64))
		rdr, err := NewParquetReader(src)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, rdr.Close()) })

		cols := make([]int, numCols)
		for i := range cols {
			cols[i] = i
		}
		require.NoError(t, rdr.PreBuffer([]int{0}, cols, opts))
		return rdr, len(rdr.chunkCache.rgs[0].ranges)
	}

	// readColumnsConcurrently fetches every column page reader of row group 0
	// from its own goroutine and returns the errors in column order.
	readColumnsConcurrently := func(t *testing.T, rdr *Reader) []error {
		t.Helper()
		rg := rdr.RowGroup(0)
		errs := make([]error, numCols)
		var wg sync.WaitGroup
		for i := range numCols {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[i] = rg.GetColumnPageReader(i)
			}()
		}
		wg.Wait()
		return errs
	}

	t.Run("short_circuits_queued_ranges", func(t *testing.T) {
		src := &countingFailReaderAt{failAll: true}
		rdr, numRanges := planSingleRangePerColumn(t, src)
		require.Equal(t, numCols, numRanges, "need one range per column to exercise short-circuiting")
		src.arm()

		// errgroup calls g.cancel(err) before g.done() releases its semaphore
		// permit, so a range beyond the initial MaxConcurrency only gets a
		// permit once gctx.Err() is already set and returns without reading.
		for i, err := range readColumnsConcurrently(t, rdr) {
			require.ErrorIs(t, err, errInjectedRange, "column %d must receive the range read error", i)
		}
		assert.LessOrEqual(t, src.readCnt.Load(), int64(opts.MaxConcurrency),
			"at most MaxConcurrency of %d ranges may be read", numRanges)
	})

	t.Run("mixed_success_and_failure_propagates_to_all_columns", func(t *testing.T) {
		src := &countingFailReaderAt{}
		rdr, numRanges := planSingleRangePerColumn(t, src)
		require.Equal(t, numCols, numRanges)
		// Fail only the first range; every other range reads successfully.
		src.failOff = rdr.chunkCache.rgs[0].ranges[0].offset
		src.arm()

		// No planned column may fall back to GetStream or see partial data just
		// because an unrelated range of the same row group failed.
		for i, err := range readColumnsConcurrently(t, rdr) {
			require.ErrorIs(t, err, errInjectedRange, "column %d must receive the range read error", i)
		}
	})
}

type weakCaptureReader struct {
	*bytes.Reader
	mu    sync.Mutex
	armed bool
	ptrs  []weak.Pointer[byte]
}

func (r *weakCaptureReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.Reader.ReadAt(p, off)
	if len(p) > 0 {
		r.mu.Lock()
		if r.armed {
			r.ptrs = append(r.ptrs, weak.Make(&p[0]))
		}
		r.mu.Unlock()
	}
	return n, err
}

func (r *weakCaptureReader) arm() {
	r.mu.Lock()
	r.armed = true
	r.mu.Unlock()
}

func (r *weakCaptureReader) snapshot() []weak.Pointer[byte] {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]weak.Pointer[byte](nil), r.ptrs...)
}

func TestPreBufferGCRelease(t *testing.T) {
	// Not parallel: triggers runtime.GC to assert weak.Pointer collection deterministically.
	const (
		numRGs  = 2
		numCols = 4
	)
	data := writeTestParquetFile(t, numRGs, numCols, 512)

	t.Run("evicts_after_rg_consumed", func(t *testing.T) {
		src := &weakCaptureReader{Reader: bytes.NewReader(data)}
		rdr, err := NewParquetReader(src)
		require.NoError(t, err)
		defer rdr.Close()

		cols := []int{0, 1, 2, 3}
		require.NoError(t, rdr.PreBuffer([]int{0, 1}, cols, parquet.DefaultCacheOptions()))
		src.arm()

		// Consume all columns of RG 0 and drop their page readers.
		func() {
			rg0 := rdr.RowGroup(0)
			for _, c := range cols {
				pr, err := rg0.GetColumnPageReader(c)
				require.NoError(t, err)
				require.True(t, pr.Next())
				require.NoError(t, pr.Close())
			}
		}()

		rg0Ptrs := src.snapshot()
		require.NotEmpty(t, rg0Ptrs)

		// RG 0 must already be evicted while RG 1 remains planned.
		rdr.chunkCache.mu.Lock()
		_, hasRG0 := rdr.chunkCache.rgs[0]
		_, hasRG1 := rdr.chunkCache.rgs[1]
		rdr.chunkCache.mu.Unlock()
		assert.False(t, hasRG0, "RG 0 should be evicted once all its columns are taken")
		assert.True(t, hasRG1, "RG 1 should still be planned before reading")

		collected := false
		for range 10 {
			runtime.GC()
			allNil := true
			for _, wp := range rg0Ptrs {
				if wp.Value() != nil {
					allNil = false
					break
				}
			}
			if allNil {
				collected = true
				break
			}
		}
		assert.True(t, collected, "RG 0 pre-buffered slices should be garbage-collected before RG 1 is read")
	})

	t.Run("close_releases_unconsumed", func(t *testing.T) {
		src := &weakCaptureReader{Reader: bytes.NewReader(data)}
		rdr, err := NewParquetReader(src)
		require.NoError(t, err)

		cols := []int{0, 1, 2, 3}
		require.NoError(t, rdr.PreBuffer([]int{0, 1}, cols, parquet.DefaultCacheOptions()))
		src.arm()

		// Fetch RG 0 by reading only column 0, leaving columns 1..3 unconsumed.
		func() {
			rg0 := rdr.RowGroup(0)
			pr, err := rg0.GetColumnPageReader(0)
			require.NoError(t, err)
			require.NoError(t, pr.Close())
		}()
		rg0Ptrs := src.snapshot()
		require.NotEmpty(t, rg0Ptrs)

		cache := &rdr.chunkCache
		require.NoError(t, rdr.Close())
		assert.Nil(t, cache.rgs, "Close() should drop the pre-buffer plans")

		collected := false
		for range 10 {
			runtime.GC()
			allNil := true
			for _, wp := range rg0Ptrs {
				if wp.Value() != nil {
					allNil = false
					break
				}
			}
			if allNil {
				collected = true
				break
			}
		}
		assert.True(t, collected, "Close() should release unconsumed pre-buffered slices for GC")
		// The reader and its former cache stay reachable: only Close() can have
		// dropped the slices.
		runtime.KeepAlive(rdr)
		runtime.KeepAlive(cache)
	})
}

func TestPreBufferParquet816Overlapping(t *testing.T) {
	t.Parallel()

	// Legacy parquet-mr < 1.2.9 triggers 100-byte dictionary header padding,
	// making adjacent column chunk ranges overlap.
	raw := writeTestParquetFile(t, 1, 4, 32, parquet.WithCreatedBy("parquet-mr version 1.2.8 (build 123)"))

	src := newCountingReader(raw)
	rdr, err := NewParquetReader(src)
	require.NoError(t, err)
	defer rdr.Close()

	require.True(t, rdr.WriterVersion().LessThan(metadata.Parquet816FixedVersion))

	cols := []int{0, 1, 2, 3}
	// Verify the padded ranges genuinely overlap.
	rgMeta := rdr.MetaData().RowGroup(0)
	prevEnd := int64(-1)
	overlapped := false
	for _, c := range cols {
		cc, err := rgMeta.ColumnChunk(c)
		require.NoError(t, err)
		start, length, err := columnChunkRange(rdr.MetaData(), cc, rdr.sourceSize)
		require.NoError(t, err)
		if prevEnd > start {
			overlapped = true
		}
		prevEnd = start + length
	}
	require.True(t, overlapped, "expected PARQUET-816 padding to produce overlapping column chunk ranges")

	// Read baseline without PreBuffer.
	baseRdr, err := NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	defer baseRdr.Close()
	want := readAllInt64Cols(t, baseRdr, []int{0}, cols)

	src.resetCount()
	require.NoError(t, rdr.PreBuffer([]int{0}, cols, parquet.CacheOptions{HoleSizeLimit: 1}))
	got := readAllInt64Cols(t, rdr, []int{0}, cols)
	assert.Equal(t, want, got)
	assert.Equal(t, int64(1), src.count())
}

func TestPreBufferFixtures(t *testing.T) {
	t.Parallel()

	dataDir := os.Getenv("PARQUET_TEST_DATA")
	if dataDir == "" {
		t.Skip("PARQUET_TEST_DATA not set")
	}

	t.Run("dict_page_offset_zero", func(t *testing.T) {
		t.Parallel()
		p := filepath.Join(dataDir, "dict-page-offset-zero.parquet")
		raw, err := os.ReadFile(p)
		if errors.Is(err, os.ErrNotExist) {
			t.Skip("dict-page-offset-zero.parquet not present")
		}
		require.NoError(t, err)

		src := newCountingReader(raw)
		rdr, err := NewParquetReader(src)
		require.NoError(t, err)
		defer rdr.Close()

		rgs := make([]int, rdr.NumRowGroups())
		for i := range rgs {
			rgs[i] = i
		}
		cols := make([]int, rdr.MetaData().Schema.NumColumns())
		for i := range cols {
			cols[i] = i
		}

		src.resetCount()
		require.NoError(t, rdr.PreBuffer(rgs, cols, parquet.DefaultCacheOptions()))
		for _, rgIdx := range rgs {
			rg := rdr.RowGroup(rgIdx)
			for _, colIdx := range cols {
				pr, err := rg.GetColumnPageReader(colIdx)
				require.NoError(t, err)
				for pr.Next() {
				}
				require.NoError(t, pr.Err())
				require.NoError(t, pr.Close())
			}
		}
		assert.LessOrEqual(t, src.count(), int64(len(rgs)))
	})

	t.Run("encrypted_columns_and_footer", func(t *testing.T) {
		t.Parallel()
		p := filepath.Join(dataDir, "encrypt_columns_and_footer.parquet.encrypted")
		raw, err := os.ReadFile(p)
		if errors.Is(err, os.ErrNotExist) {
			t.Skip("encrypt_columns_and_footer.parquet.encrypted not present")
		}
		require.NoError(t, err)

		kr := make(encryption.StringKeyIDRetriever)
		kr.PutKey("kf", "0123456789012345")
		kr.PutKey("kc1", "1234567890123450")
		kr.PutKey("kc2", "1234567890123451")

		props := parquet.NewReaderProperties(nil)
		props.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithKeyRetriever(kr))

		src := newCountingReader(raw)
		rdr, err := NewParquetReader(src, WithReadProps(props))
		require.NoError(t, err)
		defer rdr.Close()

		rgs := make([]int, rdr.NumRowGroups())
		for i := range rgs {
			rgs[i] = i
		}
		cols := make([]int, rdr.MetaData().Schema.NumColumns())
		for i := range cols {
			cols[i] = i
		}

		src.resetCount()
		require.NoError(t, rdr.PreBuffer(rgs, cols, parquet.DefaultCacheOptions()))
		for _, rgIdx := range rgs {
			rg := rdr.RowGroup(rgIdx)
			for _, colIdx := range cols {
				pr, err := rg.GetColumnPageReader(colIdx)
				require.NoError(t, err)
				for pr.Next() {
				}
				require.NoError(t, pr.Err())
				require.NoError(t, pr.Close())
			}
		}
		assert.Equal(t, int64(len(rgs)), src.count())
	})
}

var _ io.ReaderAt = (*countingReaderAtSeeker)(nil)
