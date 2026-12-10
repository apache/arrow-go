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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pqarrow_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// trackingReaderAt counts concurrent column reads and can hold reads on a
// test-controlled gate inside a synctest bubble.
type trackingReaderAt struct {
	*bytes.Reader
	enabled atomic.Bool

	// dataEnd is the end of the last column chunk. Reads at or past it are
	// footer metadata and are neither counted nor failed.
	dataEnd int64

	failStart int64
	failEnd   int64
	failErr   error

	mu        sync.Mutex
	active    int32
	maxActive int32
	gate      chan struct{}
}

func newTrackingReaderAt(data []byte) *trackingReaderAt {
	return &trackingReaderAt{
		Reader: bytes.NewReader(data),
	}
}

func (r *trackingReaderAt) ArmGate() chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.active = 0
	r.maxActive = 0
	r.gate = make(chan struct{})
	return r.gate
}

func (r *trackingReaderAt) ReleaseGate(gate chan struct{}) {
	r.mu.Lock()
	if r.gate == gate {
		r.gate = nil
	}
	r.mu.Unlock()
	close(gate)
}

func (r *trackingReaderAt) MaxActive() int32 {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.maxActive
}

func (r *trackingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if r.enabled.Load() && off < r.dataEnd {
		r.mu.Lock()
		r.active++
		if r.active > r.maxActive {
			r.maxActive = r.active
		}
		gate := r.gate
		r.mu.Unlock()

		defer func() {
			r.mu.Lock()
			r.active--
			r.mu.Unlock()
		}()

		if gate != nil {
			<-gate
		}

		if r.failErr != nil && off >= r.failStart && off < r.failEnd {
			return 0, r.failErr
		}
	}

	return r.Reader.ReadAt(p, off)
}

func columnChunkStart(c *metadata.ColumnChunkMetaData) int64 {
	start := c.DataPageOffset()
	if c.HasDictionaryPage() && c.DictionaryPageOffset() > 0 {
		start = min(start, c.DictionaryPageOffset())
	}
	return start
}

func parquetDataEnd(t *testing.T, pf *file.Reader) int64 {
	t.Helper()

	md := pf.MetaData()
	var end int64
	for rg := range md.NumRowGroups() {
		group := md.RowGroup(rg)
		for col := range group.NumColumns() {
			chunk, err := group.ColumnChunk(col)
			require.NoError(t, err)
			end = max(end, columnChunkStart(chunk)+chunk.TotalCompressedSize())
		}
	}
	return end
}

func rowGroupDataStart(t *testing.T, pf *file.Reader, rg int) int64 {
	t.Helper()

	group := pf.MetaData().RowGroup(rg)
	start := int64(math.MaxInt64)
	for col := range group.NumColumns() {
		chunk, err := group.ColumnChunk(col)
		require.NoError(t, err)
		start = min(start, columnChunkStart(chunk))
	}
	require.Less(t, start, int64(math.MaxInt64))
	return start
}

func newTrackedParquetFile(t *testing.T, data []byte) (*trackingReaderAt, *file.Reader) {
	t.Helper()

	tr := newTrackingReaderAt(data)
	pf, err := file.NewParquetReader(tr)
	require.NoError(t, err)
	tr.dataEnd = parquetDataEnd(t, pf)
	return tr, pf
}

func runWithGate(t *testing.T, tr *trackingReaderAt, wantConc int, fn func() error) {
	t.Helper()

	gate := tr.ArmGate()
	tr.enabled.Store(true)

	errCh := make(chan error, 1)
	go func() {
		errCh <- fn()
	}()

	synctest.Wait()
	assert.Equal(t, int32(wantConc), tr.MaxActive(), "gated peak concurrency")

	tr.ReleaseGate(gate)
	require.NoError(t, <-errCh)
	assert.Equal(t, int32(wantConc), tr.MaxActive(), "post-completion peak concurrency")
}

func writeTableToParquetBytes(t *testing.T, tbl arrow.Table, rowGroupSize int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, rowGroupSize, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema())))
	return buf.Bytes()
}

func makeFlatInt32Table(mem memory.Allocator, numCols, numRows int) arrow.Table {
	fields := make([]arrow.Field, numCols)
	cols := make([]arrow.Column, numCols)
	for c := range numCols {
		fields[c] = arrow.Field{Name: fmt.Sprintf("col_%d", c), Type: arrow.PrimitiveTypes.Int32}
		bldr := array.NewInt32Builder(mem)
		for r := range numRows {
			bldr.Append(int32(c*10000 + r))
		}
		arr := bldr.NewInt32Array()
		bldr.Release()
		cols[c] = arrow.NewColumnFromArr(fields[c], arr)
		arr.Release()
	}
	tbl := array.NewTable(arrow.NewSchema(fields, nil), cols, int64(numRows))
	for i := range cols {
		cols[i].Release()
	}
	return tbl
}

func makeMultiStructTable(mem memory.Allocator, numStructs, childrenPerStruct, numRows int) arrow.Table {
	fields := make([]arrow.Field, numStructs)
	cols := make([]arrow.Column, numStructs)
	for s := range numStructs {
		childFields := make([]arrow.Field, childrenPerStruct)
		for c := range childrenPerStruct {
			childFields[c] = arrow.Field{Name: fmt.Sprintf("f_%d_%d", s, c), Type: arrow.PrimitiveTypes.Int32}
		}
		structType := arrow.StructOf(childFields...)
		fields[s] = arrow.Field{Name: fmt.Sprintf("s_%d", s), Type: structType}

		sb := array.NewStructBuilder(mem, structType)
		for r := range numRows {
			sb.Append(true)
			for c := range childrenPerStruct {
				sb.FieldBuilder(c).(*array.Int32Builder).Append(int32(s*100000 + c*1000 + r))
			}
		}
		arr := sb.NewArray()
		sb.Release()
		cols[s] = arrow.NewColumnFromArr(fields[s], arr)
		arr.Release()
	}
	tbl := array.NewTable(arrow.NewSchema(fields, nil), cols, int64(numRows))
	for i := range cols {
		cols[i].Release()
	}
	return tbl
}

func makeDeeplyNestedStructsTable(mem memory.Allocator, numOuter, midPerOuter, leavesPerMid, numRows int) arrow.Table {
	fields := make([]arrow.Field, numOuter)
	cols := make([]arrow.Column, numOuter)
	for o := range numOuter {
		midFields := make([]arrow.Field, midPerOuter)
		for m := range midPerOuter {
			leafFields := make([]arrow.Field, leavesPerMid)
			for l := range leavesPerMid {
				leafFields[l] = arrow.Field{Name: fmt.Sprintf("l_%d_%d_%d", o, m, l), Type: arrow.PrimitiveTypes.Int32}
			}
			midFields[m] = arrow.Field{Name: fmt.Sprintf("m_%d_%d", o, m), Type: arrow.StructOf(leafFields...)}
		}
		outerType := arrow.StructOf(midFields...)
		fields[o] = arrow.Field{Name: fmt.Sprintf("o_%d", o), Type: outerType}

		ob := array.NewStructBuilder(mem, outerType)
		for r := range numRows {
			ob.Append(true)
			for m := range midPerOuter {
				mb := ob.FieldBuilder(m).(*array.StructBuilder)
				mb.Append(true)
				for l := range leavesPerMid {
					mb.FieldBuilder(l).(*array.Int32Builder).Append(int32(o*100000 + m*10000 + l*100 + r))
				}
			}
		}
		arr := ob.NewArray()
		ob.Release()
		cols[o] = arrow.NewColumnFromArr(fields[o], arr)
		arr.Release()
	}
	tbl := array.NewTable(arrow.NewSchema(fields, nil), cols, int64(numRows))
	for i := range cols {
		cols[i].Release()
	}
	return tbl
}

func makeNestedSingleOuterStructTable(mem memory.Allocator, innerChildren, numRows int, withSkipped bool) arrow.Table {
	innerFields := make([]arrow.Field, innerChildren)
	for c := range innerChildren {
		innerFields[c] = arrow.Field{Name: fmt.Sprintf("inner_%d", c), Type: arrow.PrimitiveTypes.Int64}
	}
	innerType := arrow.StructOf(innerFields...)
	outerFields := []arrow.Field{{Name: "nested", Type: innerType}}
	if withSkipped {
		outerFields = append(outerFields, arrow.Field{Name: "skipped", Type: arrow.PrimitiveTypes.Int32})
	}
	outerType := arrow.StructOf(outerFields...)
	field := arrow.Field{Name: "root", Type: outerType}

	outerBldr := array.NewStructBuilder(mem, outerType)
	innerBldr := outerBldr.FieldBuilder(0).(*array.StructBuilder)
	for r := range numRows {
		outerBldr.Append(true)
		innerBldr.Append(true)
		for c := range innerChildren {
			innerBldr.FieldBuilder(c).(*array.Int64Builder).Append(int64(c*1000 + r))
		}
		if withSkipped {
			outerBldr.FieldBuilder(1).(*array.Int32Builder).Append(int32(r))
		}
	}
	arr := outerBldr.NewArray()
	outerBldr.Release()

	col := arrow.NewColumnFromArr(field, arr)
	arr.Release()
	tbl := array.NewTable(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Column{col}, int64(numRows))
	col.Release()
	return tbl
}

func makeListOfStructTable(mem memory.Allocator, numChildren, numRows, elemsPerRow int) arrow.Table {
	childFields := make([]arrow.Field, numChildren)
	for c := range numChildren {
		childFields[c] = arrow.Field{Name: fmt.Sprintf("lf_%d", c), Type: arrow.PrimitiveTypes.Int32}
	}
	structType := arrow.StructOf(childFields...)
	field := arrow.Field{Name: "list_col", Type: arrow.ListOf(structType)}

	lb := array.NewListBuilder(mem, structType)
	sb := lb.ValueBuilder().(*array.StructBuilder)
	for r := range numRows {
		lb.Append(true)
		for e := range elemsPerRow {
			sb.Append(true)
			for c := range numChildren {
				sb.FieldBuilder(c).(*array.Int32Builder).Append(int32(r*10000 + e*100 + c))
			}
		}
	}
	arr := lb.NewArray()
	lb.Release()

	col := arrow.NewColumnFromArr(field, arr)
	arr.Release()
	tbl := array.NewTable(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Column{col}, int64(numRows))
	col.Release()
	return tbl
}

func makeMapOfStructTable(mem memory.Allocator, numChildren, numRows, entriesPerRow int) arrow.Table {
	childFields := make([]arrow.Field, numChildren)
	for c := range numChildren {
		childFields[c] = arrow.Field{Name: fmt.Sprintf("mv_%d", c), Type: arrow.PrimitiveTypes.Int32}
	}
	structType := arrow.StructOf(childFields...)
	field := arrow.Field{Name: "map_col", Type: arrow.MapOf(arrow.BinaryTypes.String, structType)}

	mb := array.NewMapBuilder(mem, arrow.BinaryTypes.String, structType, false)
	kb := mb.KeyBuilder().(*array.StringBuilder)
	vb := mb.ItemBuilder().(*array.StructBuilder)
	for r := range numRows {
		mb.Append(true)
		for e := range entriesPerRow {
			kb.Append(fmt.Sprintf("k_%d_%d", r, e))
			vb.Append(true)
			for c := range numChildren {
				vb.FieldBuilder(c).(*array.Int32Builder).Append(int32(r*10000 + e*100 + c))
			}
		}
	}
	arr := mb.NewMapArray()
	mb.Release()

	col := arrow.NewColumnFromArr(field, arr)
	arr.Release()
	tbl := array.NewTable(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Column{col}, int64(numRows))
	col.Release()
	return tbl
}

func assertTableDataEqual(t *testing.T, expected, got arrow.Table) {
	t.Helper()
	require.Equal(t, expected.NumCols(), got.NumCols())
	require.Equal(t, expected.NumRows(), got.NumRows())
	for i := range int(expected.NumCols()) {
		ec, gc := expected.Column(i), got.Column(i)
		assert.Equal(t, ec.Field().Name, gc.Field().Name)
		assert.Truef(t, arrow.TypeEqual(ec.DataType(), gc.DataType()), "col %d type mismatch: %s vs %s", i, ec.DataType(), gc.DataType())
		assert.Truef(t, array.ChunkedEqual(ec.Data(), gc.Data()), "col %d data mismatch", i)
	}
}

func readAllBatchesAsTable(rr pqarrow.RecordReader) (arrow.Table, error) {
	var batches []arrow.RecordBatch
	defer func() {
		for _, b := range batches {
			b.Release()
		}
	}()
	for rr.Next() {
		rec := rr.RecordBatch()
		rec.Retain()
		batches = append(batches, rec)
	}
	if err := rr.Err(); err != nil {
		return nil, err
	}
	return array.NewTableFromRecords(rr.Schema(), batches), nil
}

func TestMaxConcurrencyFlatColumns(t *testing.T) {
	const (
		numRows      = 64
		rowGroupSize = 32
	)

	cases := []struct {
		name     string
		numCols  int
		props    pqarrow.ArrowReadProperties
		wantConc int
	}{
		{
			name:     "parallel_capped_4",
			numCols:  16,
			props:    pqarrow.ArrowReadProperties{Parallel: true, MaxConcurrency: 4, BatchSize: 32},
			wantConc: 4,
		},
		{
			name:     "parallel_capped_1_serial_path",
			numCols:  16,
			props:    pqarrow.ArrowReadProperties{Parallel: true, MaxConcurrency: 1, BatchSize: 32},
			wantConc: 1,
		},
		{
			name:     "parallel_false_overrides_max_concurrency",
			numCols:  16,
			props:    pqarrow.ArrowReadProperties{Parallel: false, MaxConcurrency: 4, BatchSize: 32},
			wantConc: 1,
		},
		{
			name:     "parallel_uncapped_zero",
			numCols:  16,
			props:    pqarrow.ArrowReadProperties{Parallel: true, MaxConcurrency: 0, BatchSize: 32},
			wantConc: 16,
		},
		{
			name:     "parallel_uncapped_negative",
			numCols:  16,
			props:    pqarrow.ArrowReadProperties{Parallel: true, MaxConcurrency: -1, BatchSize: 32},
			wantConc: 16,
		},
		{
			name:     "parallel_cap_exceeds_cols",
			numCols:  8,
			props:    pqarrow.ArrowReadProperties{Parallel: true, MaxConcurrency: 64, BatchSize: 32},
			wantConc: 8,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			expected := makeFlatInt32Table(mem, tc.numCols, numRows)
			defer expected.Release()
			data := writeTableToParquetBytes(t, expected, rowGroupSize)

			t.Run("GetRecordReader", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					tr, pf := newTrackedParquetFile(t, data)
					defer pf.Close()

					fr, err := pqarrow.NewFileReader(pf, tc.props, mem)
					require.NoError(t, err)

					var got arrow.Table
					runWithGate(t, tr, tc.wantConc, func() error {
						rr, err := fr.GetRecordReader(context.Background(), nil, nil)
						if err != nil {
							return err
						}
						defer rr.Release()

						got, err = readAllBatchesAsTable(rr)
						return err
					})
					defer got.Release()

					assertTableDataEqual(t, expected, got)
				})
			})

			t.Run("ReadRowGroups", func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					tr, pf := newTrackedParquetFile(t, data)
					defer pf.Close()

					fr, err := pqarrow.NewFileReader(pf, tc.props, mem)
					require.NoError(t, err)

					cols := make([]int, tc.numCols)
					for i := range cols {
						cols[i] = i
					}

					var got arrow.Table
					runWithGate(t, tr, tc.wantConc, func() error {
						var err error
						got, err = fr.ReadRowGroups(context.Background(), cols, []int{0, 1})
						return err
					})
					defer got.Release()

					assertTableDataEqual(t, expected, got)
				})
			})
		})
	}
}

func TestMaxConcurrencyNestedStructs(t *testing.T) {
	const (
		numRows      = 64
		rowGroupSize = 32
		maxConc      = 3
	)

	verifyReadPaths := func(t *testing.T, mem *memory.CheckedAllocator, expected arrow.Table, data []byte, colIndices []int, limit, wantConc int) {
		props := pqarrow.ArrowReadProperties{
			Parallel:       true,
			MaxConcurrency: limit,
			BatchSize:      rowGroupSize,
		}

		if colIndices == nil {
			pf, err := file.NewParquetReader(bytes.NewReader(data))
			require.NoError(t, err)
			numLeaves := pf.MetaData().Schema.NumColumns()
			require.NoError(t, pf.Close())
			colIndices = make([]int, numLeaves)
			for i := range colIndices {
				colIndices[i] = i
			}
		}
		allRGs := []int{0, 1}

		t.Run("GetFieldReaders", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr, pf := newTrackedParquetFile(t, data)
				defer pf.Close()

				fr, err := pqarrow.NewFileReader(pf, props, mem)
				require.NoError(t, err)

				runWithGate(t, tr, wantConc, func() error {
					rdrs, _, err := fr.GetFieldReaders(context.Background(), colIndices, allRGs)
					if err != nil {
						return err
					}
					for _, r := range rdrs {
						r.Release()
					}
					return nil
				})
			})
		})

		t.Run("GetRecordReader_Next_And_SeekToRow", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr, pf := newTrackedParquetFile(t, data)
				defer pf.Close()

				fr, err := pqarrow.NewFileReader(pf, props, mem)
				require.NoError(t, err)

				rr, err := fr.GetRecordReader(context.Background(), colIndices, nil)
				require.NoError(t, err)
				defer rr.Release()

				var got arrow.Table
				runWithGate(t, tr, wantConc, func() error {
					var err error
					got, err = readAllBatchesAsTable(rr)
					return err
				})
				defer got.Release()

				assertTableDataEqual(t, expected, got)

				runWithGate(t, tr, wantConc, func() error {
					return rr.SeekToRow(40)
				})

				// Seeking into the last row group leaves its single page buffered, so
				// these reads issue no further I/O to observe.
				require.True(t, rr.Next())
				assert.Equal(t, int64(numRows-40), rr.RecordBatch().NumRows())
				assert.False(t, rr.Next())
				require.NoError(t, rr.Err())
			})
		})

		t.Run("ReadRowGroups", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tr, pf := newTrackedParquetFile(t, data)
				defer pf.Close()

				fr, err := pqarrow.NewFileReader(pf, props, mem)
				require.NoError(t, err)

				var got arrow.Table
				runWithGate(t, tr, wantConc, func() error {
					var err error
					got, err = fr.ReadRowGroups(context.Background(), colIndices, allRGs)
					return err
				})
				defer got.Release()

				assertTableDataEqual(t, expected, got)
			})
		})
	}

	t.Run("single_top_level_struct_12_children", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		expected := makeMultiStructTable(mem, 1, 12, numRows)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		verifyReadPaths(t, mem, expected, data, nil, maxConc, maxConc)
	})

	t.Run("8_top_level_structs_x_4_children", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		expected := makeMultiStructTable(mem, 8, 4, numRows)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		verifyReadPaths(t, mem, expected, data, nil, maxConc, maxConc)
	})

	t.Run("single_outer_struct_wrapping_wide_inner_struct", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		expected := makeNestedSingleOuterStructTable(mem, 12, numRows, false)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		verifyReadPaths(t, mem, expected, data, nil, maxConc, maxConc)
	})

	t.Run("projected_single_child_struct_preserves_budget", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		full := makeNestedSingleOuterStructTable(mem, 12, numRows, true)
		defer full.Release()
		data := writeTableToParquetBytes(t, full, rowGroupSize)

		expected := makeNestedSingleOuterStructTable(mem, 12, numRows, false)
		defer expected.Release()

		// Only root.nested's 12 leaves are requested, so the unselected sibling must
		// not spend budget and nested still fans out to MaxConcurrency.
		nestedCols := make([]int, 12)
		for i := range nestedCols {
			nestedCols[i] = i
		}
		verifyReadPaths(t, mem, expected, data, nestedCols, maxConc, maxConc)
	})

	t.Run("both_outer_children_projected", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		expected := makeNestedSingleOuterStructTable(mem, 12, numRows, true)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		// root fans out across its 2 selected children with MaxConcurrency=3,
		// so each child gets 3/2 = 1 and peak concurrency is 2.
		verifyReadPaths(t, mem, expected, data, nil, maxConc, 2)
	})

	t.Run("list_of_struct_12_children", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		expected := makeListOfStructTable(mem, 12, numRows, 2)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		verifyReadPaths(t, mem, expected, data, nil, maxConc, maxConc)
	})

	t.Run("map_string_to_struct_12_children", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		expected := makeMapOfStructTable(mem, 12, numRows, 2)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		// A map's entry struct fans out across its 2 children (key and value) with
		// MaxConcurrency=3, so each child gets 3/2 = 1 and peak concurrency is 2.
		verifyReadPaths(t, mem, expected, data, nil, maxConc, 2)
	})

	t.Run("scalar_and_wide_struct_divides_budget", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		scalarTbl := makeFlatInt32Table(mem, 1, numRows)
		defer scalarTbl.Release()
		structTbl := makeMultiStructTable(mem, 1, 16, numRows)
		defer structTbl.Release()
		expected, err := scalarTbl.AddColumn(1, structTbl.Schema().Field(0), *structTbl.Column(0))
		require.NoError(t, err)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		// 2 top-level columns divide MaxConcurrency=8 into 4 per worker:
		// 1 scalar read + 4 concurrent struct child reads = 5 active reads (<= 8).
		verifyReadPaths(t, mem, expected, data, nil, 8, 5)
	})

	t.Run("deeply_nested_structs_respect_cap", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		// 2 outer structs x 2 mid structs x 4 leaves with MaxConcurrency=8:
		// budget divides 8 -> 4 -> 2 across levels, peaking at 2*2*2 = 8.
		expected := makeDeeplyNestedStructsTable(mem, 2, 2, 4, numRows)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		verifyReadPaths(t, mem, expected, data, nil, 8, 8)
	})

	t.Run("deeply_nested_structs_indivisible_budget", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		// 3 outer structs x 2 mid structs x 4 leaves with MaxConcurrency=8:
		// budget divides 8 -> 2 -> 1 across levels, peaking at 3*2*1 = 6 (<= 8).
		expected := makeDeeplyNestedStructsTable(mem, 3, 2, 4, numRows)
		defer expected.Release()
		data := writeTableToParquetBytes(t, expected, rowGroupSize)

		verifyReadPaths(t, mem, expected, data, nil, 8, 6)
	})
}

func TestMaxConcurrencyReadBatchErrorDoesNotHang(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const (
		numCols      = 16
		numRows      = 64
		rowGroupSize = 32
	)
	expected := makeFlatInt32Table(mem, numCols, numRows)
	defer expected.Release()
	data := writeTableToParquetBytes(t, expected, rowGroupSize)

	tr, pf := newTrackedParquetFile(t, data)
	defer pf.Close()

	injectedErr := errors.New("injected read failure on row group 1")
	tr.failStart = rowGroupDataStart(t, pf, 1)
	tr.failEnd = tr.dataEnd
	tr.failErr = injectedErr

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{
		Parallel:       true,
		MaxConcurrency: 2,
		BatchSize:      rowGroupSize,
	}, mem)
	require.NoError(t, err)

	rr, err := fr.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)

	tr.enabled.Store(true)

	// Row group 0 succeeds. Every row group 1 read fails, so both workers fail
	// on their first column while the other 14 indexes are still buffered.
	require.True(t, rr.Next())
	require.NoError(t, rr.Err())

	nextDone := make(chan bool, 1)
	go func() { nextDone <- rr.Next() }()
	select {
	case ok := <-nextDone:
		assert.False(t, ok)
	case <-time.After(5 * time.Second):
		t.Fatal("readBatch hung after a column read error")
	}
	require.ErrorIs(t, rr.Err(), injectedErr)
	assert.LessOrEqual(t, tr.MaxActive(), int32(2))

	rr.Release()
}

func TestMaxConcurrencyReadRowGroupsError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const (
		numCols      = 16
		numRows      = 64
		rowGroupSize = 32
	)
	expected := makeFlatInt32Table(mem, numCols, numRows)
	defer expected.Release()
	data := writeTableToParquetBytes(t, expected, rowGroupSize)

	allCols := make([]int, numCols)
	for i := range allCols {
		allCols[i] = i
	}

	cases := []struct {
		name     string
		rowGroup int
	}{
		{name: "row_group_0_fails_during_reader_setup", rowGroup: 0},
		{name: "row_group_1_fails_during_column_read", rowGroup: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tr, pf := newTrackedParquetFile(t, data)
			defer pf.Close()

			injectedErr := fmt.Errorf("injected read failure on row group %d", tc.rowGroup)
			tr.failStart = rowGroupDataStart(t, pf, tc.rowGroup)
			tr.failEnd = tr.dataEnd
			tr.failErr = injectedErr

			fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{
				Parallel:       true,
				MaxConcurrency: 2,
				BatchSize:      rowGroupSize,
			}, mem)
			require.NoError(t, err)

			tr.enabled.Store(true)
			tbl, err := fr.ReadRowGroups(context.Background(), allCols, []int{0, 1})
			require.ErrorIs(t, err, injectedErr)
			require.Nil(t, tbl)
		})
	}
}

func TestMaxConcurrencyRowRangesAndSeek(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const (
		numCols      = 12
		numRows      = 60
		rowGroupSize = 20
		maxConc      = 3
	)
	tbl := makeFlatInt32Table(mem, numCols, numRows)
	defer tbl.Release()
	data := writeTableToParquetBytes(t, tbl, rowGroupSize)

	ranges := []pqarrow.RowRange{
		{Start: 5, End: 15},
		{Start: 25, End: 42},
		{Start: 50, End: 58},
	}
	var expectedRows []int32
	for _, rg := range ranges {
		for r := rg.Start; r < rg.End; r++ {
			expectedRows = append(expectedRows, int32(r))
		}
	}

	synctest.Test(t, func(t *testing.T) {
		tr, pf := newTrackedParquetFile(t, data)
		defer pf.Close()

		fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{
			Parallel:       true,
			MaxConcurrency: maxConc,
			BatchSize:      7,
		}, mem)
		require.NoError(t, err)

		collectCol0 := func(rr pqarrow.RecordReader) ([]int32, error) {
			var got []int32
			for rr.Next() {
				rec := rr.RecordBatch()
				col0 := rec.Column(0).(*array.Int32)
				for i := range col0.Len() {
					got = append(got, col0.Value(i))
				}
				// Spot-check last column matches col0's row index.
				lastCol := rec.Column(numCols - 1).(*array.Int32)
				for i := range lastCol.Len() {
					assert.Equal(t, int32((numCols-1)*10000)+col0.Value(i), lastCol.Value(i))
				}
			}
			if err := rr.Err(); err != nil {
				return nil, err
			}
			return got, nil
		}

		var rr pqarrow.RecordReader
		var got []int32
		runWithGate(t, tr, maxConc, func() error {
			var err error
			rr, err = fr.GetRecordReaderWithRowRanges(context.Background(), nil, nil, ranges)
			if err != nil {
				return err
			}
			got, err = collectCol0(rr)
			return err
		})
		defer rr.Release()
		assert.Equal(t, expectedRows, got)

		runWithGate(t, tr, maxConc, func() error {
			if err := rr.SeekToRow(12); err != nil {
				return err
			}
			var err error
			got, err = collectCol0(rr)
			return err
		})
		assert.Equal(t, expectedRows[12:], got)
	})
}
