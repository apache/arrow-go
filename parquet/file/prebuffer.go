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
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"sync"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"golang.org/x/sync/errgroup"
)

type readRange struct {
	offset int64
	length int64
}

type chunkSlice struct {
	rangeIdx  int
	relOffset int64
	length    int64
}

type rgPreBufferPlan struct {
	r              io.ReaderAt
	maxConcurrency int
	ranges         []readRange
	chunks         map[int]chunkSlice

	once     sync.Once
	fetchErr error

	mu    sync.Mutex
	ready map[int][]byte
}

func (p *rgPreBufferPlan) fetch() {
	bufs := make([][]byte, len(p.ranges))
	if len(p.ranges) == 1 || p.maxConcurrency == 1 {
		for i, rng := range p.ranges {
			buf, err := readExactAt(p.r, rng.offset, rng.length)
			if err != nil {
				p.fetchErr = err
				return
			}
			bufs[i] = buf
		}
	} else {
		g, gctx := errgroup.WithContext(context.Background())
		g.SetLimit(p.maxConcurrency)
		for i, rng := range p.ranges {
			if gctx.Err() != nil {
				break
			}
			g.Go(func() error {
				if err := gctx.Err(); err != nil {
					return err
				}
				buf, err := readExactAt(p.r, rng.offset, rng.length)
				if err != nil {
					return err
				}
				bufs[i] = buf
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			p.fetchErr = err
			return
		}
	}

	ready := make(map[int][]byte, len(p.chunks))
	for colIdx, cs := range p.chunks {
		if cs.length == 0 {
			ready[colIdx] = []byte{}
			continue
		}
		ready[colIdx] = bufs[cs.rangeIdx][cs.relOffset : cs.relOffset+cs.length : cs.relOffset+cs.length]
	}
	p.mu.Lock()
	p.ready = ready
	p.mu.Unlock()
}

type chunkCache struct {
	mu  sync.Mutex
	rgs map[int]*rgPreBufferPlan
}

func (c *chunkCache) take(rgIdx, colIdx int) ([]byte, bool, error) {
	c.mu.Lock()
	plan, ok := c.rgs[rgIdx]
	c.mu.Unlock()
	if !ok {
		return nil, false, nil
	}
	if _, planned := plan.chunks[colIdx]; !planned {
		return nil, false, nil
	}

	plan.once.Do(plan.fetch)
	if plan.fetchErr != nil {
		return nil, false, plan.fetchErr
	}

	plan.mu.Lock()
	data, ok := plan.ready[colIdx]
	if ok {
		delete(plan.ready, colIdx)
	}
	empty := len(plan.ready) == 0
	plan.mu.Unlock()

	if !ok {
		return nil, false, nil
	}
	if empty {
		c.mu.Lock()
		if c.rgs[rgIdx] == plan {
			delete(c.rgs, rgIdx)
		}
		c.mu.Unlock()
	}
	return data, true, nil
}

func (c *chunkCache) replace(rgs map[int]*rgPreBufferPlan) {
	if c == nil {
		return
	}
	c.mu.Lock()
	plans := c.rgs
	c.rgs = rgs
	c.mu.Unlock()
	for _, p := range plans {
		p.mu.Lock()
		p.ready = nil
		p.mu.Unlock()
	}
}

func (c *chunkCache) clear() {
	c.replace(nil)
}

func normalizeCacheOptions(opts parquet.CacheOptions) (parquet.CacheOptions, error) {
	if opts.HoleSizeLimit < 0 {
		return parquet.CacheOptions{}, fmt.Errorf("parquet: HoleSizeLimit must be non-negative, got %d", opts.HoleSizeLimit)
	}
	if opts.RangeSizeLimit < 0 {
		return parquet.CacheOptions{}, fmt.Errorf("parquet: RangeSizeLimit must be non-negative, got %d", opts.RangeSizeLimit)
	}
	if opts.MaxConcurrency < 0 {
		return parquet.CacheOptions{}, fmt.Errorf("parquet: MaxConcurrency must be non-negative, got %d", opts.MaxConcurrency)
	}
	if opts.HoleSizeLimit == 0 {
		opts.HoleSizeLimit = parquet.DefaultPreBufferHoleSizeLimit
	}
	if opts.RangeSizeLimit == 0 {
		opts.RangeSizeLimit = parquet.DefaultPreBufferRangeSizeLimit
	}
	if opts.MaxConcurrency == 0 {
		opts.MaxConcurrency = parquet.DefaultPreBufferMaxConcurrency
	}
	return opts, nil
}

func coalesceRanges(ranges []readRange, holeSizeLimit, rangeSizeLimit int64) []readRange {
	if len(ranges) == 0 {
		return nil
	}

	sorted := slices.Clone(ranges)
	slices.SortFunc(sorted, func(a, b readRange) int {
		if c := cmp.Compare(a.offset, b.offset); c != 0 {
			return c
		}
		return cmp.Compare(b.length, a.length)
	})

	merged := make([]readRange, 0, len(sorted))
	cur := sorted[0]
	for _, next := range sorted[1:] {
		curEnd := cur.offset + cur.length
		nextEnd := next.offset + next.length
		if nextEnd <= curEnd {
			continue
		}
		gap := next.offset - curEnd
		mergedLen := nextEnd - cur.offset
		if gap <= holeSizeLimit && mergedLen <= rangeSizeLimit {
			cur.length = mergedLen
			continue
		}
		merged = append(merged, cur)
		cur = next
	}
	merged = append(merged, cur)
	return merged
}

func readExactAt(r io.ReaderAt, offset, length int64) ([]byte, error) {
	if length == 0 {
		return nil, nil
	}
	if length < 0 || uint64(length) > uint64(math.MaxInt) {
		return nil, fmt.Errorf("parquet: prebuffer read at offset %d: invalid length %d", offset, length)
	}
	buf := make([]byte, length)
	n, err := r.ReadAt(buf, offset)
	if err != nil && (!errors.Is(err, io.EOF) || int64(n) != length) {
		return nil, fmt.Errorf("parquet: prebuffer read at offset %d (len %d): %w", offset, length, err)
	}
	if int64(n) != length {
		return nil, fmt.Errorf("parquet: prebuffer short read at offset %d: expected %d bytes, got %d", offset, length, n)
	}
	return buf, nil
}

// PreBuffer registers a lazy, per-row-group coalesced read plan for the
// specified row groups and leaf columns.
//
// No I/O is performed by PreBuffer itself. Each planned row group is fetched
// once on the first GetColumnPageReader call for any of its planned columns,
// issuing at most opts.MaxConcurrency concurrent merged ReadAt requests. Each
// column slice is handed off once and removed from the cache so memory is
// released as columns are consumed; unplanned or skipped row groups perform no
// I/O. If a row group's fetch fails, that error is retained in the plan for
// that row group and returned by subsequent reads of its planned columns until
// PreBuffer is called again.
//
// Calling PreBuffer replaces any existing plan on the reader (and clears it
// when rowGroups or columns is empty). RowGroupReader instances already created
// from this Reader read row groups or columns outside the active plan directly,
// one column at a time.
func (f *Reader) PreBuffer(rowGroups, columns []int, opts parquet.CacheOptions) error {
	norm, err := normalizeCacheOptions(opts)
	if err != nil {
		return err
	}

	numRGs := f.NumRowGroups()
	numCols := f.metadata.Schema.NumColumns()
	for _, rg := range rowGroups {
		if rg < 0 || rg >= numRGs {
			return fmt.Errorf("parquet: invalid row group index %d (file has %d row groups)", rg, numRGs)
		}
	}
	for _, col := range columns {
		if col < 0 || col >= numCols {
			return fmt.Errorf("parquet: invalid column index %d (schema has %d columns)", col, numCols)
		}
	}

	if len(rowGroups) == 0 || len(columns) == 0 {
		f.chunkCache.clear()
		return nil
	}

	uniqueCols := make([]int, 0, len(columns))
	seenCols := make(map[int]struct{}, len(columns))
	for _, col := range columns {
		if _, ok := seenCols[col]; !ok {
			seenCols[col] = struct{}{}
			uniqueCols = append(uniqueCols, col)
		}
	}

	plans := make(map[int]*rgPreBufferPlan, len(rowGroups))
	for _, rgIdx := range rowGroups {
		if _, exists := plans[rgIdx]; exists {
			continue
		}

		rgMeta := metadata.NewRowGroupMetaData(f.metadata.RowGroups[rgIdx], f.metadata.Schema, f.WriterVersion(), f.fileDecryptor)
		type colSpan struct {
			colIdx int
			rng    readRange
		}
		spans := make([]colSpan, 0, len(uniqueCols))
		rawRanges := make([]readRange, 0, len(uniqueCols))
		for _, colIdx := range uniqueCols {
			col, err := rgMeta.ColumnChunk(colIdx)
			if err != nil {
				return err
			}
			start, length, err := columnChunkRange(f.metadata, col, f.sourceSize)
			if err != nil {
				return err
			}
			rng := readRange{offset: start, length: length}
			spans = append(spans, colSpan{colIdx: colIdx, rng: rng})
			rawRanges = append(rawRanges, rng)
		}

		merged := coalesceRanges(rawRanges, norm.HoleSizeLimit, norm.RangeSizeLimit)
		chunks := make(map[int]chunkSlice, len(spans))
		for _, sp := range spans {
			// merged has strictly increasing offsets and end positions, so the
			// last merged range starting at or before sp.rng.offset contains sp.rng.
			idx := sort.Search(len(merged), func(i int) bool {
				return merged[i].offset > sp.rng.offset
			}) - 1
			chunks[sp.colIdx] = chunkSlice{
				rangeIdx:  idx,
				relOffset: sp.rng.offset - merged[idx].offset,
				length:    sp.rng.length,
			}
		}

		plans[rgIdx] = &rgPreBufferPlan{
			r:              f.r,
			maxConcurrency: norm.MaxConcurrency,
			ranges:         merged,
			chunks:         chunks,
		}
	}

	f.chunkCache.replace(plans)
	return nil
}
