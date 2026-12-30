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

package pqarrow

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/arrio"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"golang.org/x/sync/errgroup"
)

type itrFactory func(int, *file.Reader) *columnIterator

type readerCtx struct {
	rdr            *file.Reader
	mem            memory.Allocator
	colFactory     itrFactory
	filterLeaves   bool
	includedLeaves map[int]bool
	props          ArrowReadProperties
}

func (r readerCtx) includesLeaf(idx int) bool {
	_, ok := r.includedLeaves[idx]
	return ok
}

// ReadTable is a convenience function to quickly and easily read a parquet file
// into an arrow table.
//
// The schema of the arrow table is generated based on the schema of the parquet file,
// including nested columns/lists/etc. in the same fashion as the FromParquetSchema
// function. This just encapsulates the logic of creating a separate file.Reader and
// pqarrow.FileReader to make a single easy function when you just want to construct
// a table from the entire parquet file rather than reading it piecemeal.
func ReadTable(ctx context.Context, r parquet.ReaderAtSeeker, props *parquet.ReaderProperties, arrProps ArrowReadProperties, mem memory.Allocator) (arrow.Table, error) {
	pf, err := file.NewParquetReader(r, file.WithReadProps(props))
	if err != nil {
		return nil, err
	}

	reader, err := NewFileReader(pf, arrProps, mem)
	if err != nil {
		return nil, err
	}

	return reader.ReadTable(ctx)
}

// FileReader is the base object for reading a parquet file into arrow object
// types.
//
// It provides utility functions for reading record batches, a table, subsets of
// columns / rowgroups, and so on.
type FileReader struct {
	mem memory.Allocator
	rdr *file.Reader

	Props    ArrowReadProperties
	Manifest *SchemaManifest
}

// NewFileReader constructs a reader for converting to Arrow objects from an existing
// parquet file reader object.
//
// Only returns an error if there is some error constructing the schema manifest from
// the parquet file metadata.
func NewFileReader(rdr *file.Reader, props ArrowReadProperties, mem memory.Allocator) (*FileReader, error) {
	manifest, err := NewSchemaManifest(rdr.MetaData().Schema, rdr.MetaData().KeyValueMetadata(), &props)
	if err != nil {
		return nil, err
	}

	return &FileReader{
		mem:      mem,
		rdr:      rdr,
		Props:    props,
		Manifest: manifest,
	}, nil
}

// NewFileReaderWithManifest constructs a FileReader using a pre-built
// SchemaManifest, avoiding repeated schema conversion and ARROW:schema IPC
// deserialization when reopening files with cached metadata.
//
// The manifest must match the Parquet schema of rdr; rdr's own ARROW:schema
// metadata is ignored. Callers must not mutate a shared SchemaManifest while
// any FileReader is using it, and must treat nested DataTypes and field
// metadata returned by Schema as read-only while the manifest is shared. Arrow
// field types and dictionary-read or force-large settings follow manifest;
// props controls read execution options such as Parallel, MaxConcurrency,
// BatchSize, PreAllocBinaryData, and PreBuffer.
func NewFileReaderWithManifest(rdr *file.Reader, manifest *SchemaManifest, props ArrowReadProperties, mem memory.Allocator) (*FileReader, error) {
	if rdr == nil || rdr.MetaData() == nil || rdr.MetaData().Schema == nil {
		return nil, fmt.Errorf("%w: parquet file reader and schema metadata must be non-nil", arrow.ErrInvalid)
	}
	if manifest == nil || manifest.descr == nil {
		return nil, fmt.Errorf("%w: schema manifest must be non-nil", arrow.ErrInvalid)
	}

	fileSchema := rdr.MetaData().Schema
	if manifest.descr != fileSchema && !manifest.descr.Root().Equals(fileSchema.Root()) {
		return nil, fmt.Errorf("%w: schema manifest does not match parquet file schema", arrow.ErrInvalid)
	}

	if mem == nil {
		mem = memory.DefaultAllocator
	}

	return &FileReader{
		mem:      mem,
		rdr:      rdr,
		Props:    props,
		Manifest: manifest,
	}, nil
}

// Schema returns the Arrow schema built from fr.Manifest at reader
// construction. Callers should treat returned nested DataTypes and field
// metadata as read-only.
func (fr *FileReader) Schema() (*arrow.Schema, error) {
	if sc := fr.Manifest.Schema(); sc != nil {
		return sc, nil
	}
	return FromParquet(fr.rdr.MetaData().Schema, &fr.Props, fr.rdr.MetaData().KeyValueMetadata())
}

type extensionReader struct {
	colReaderImpl

	fieldWithExt arrow.Field
}

func (er *extensionReader) Field() *arrow.Field {
	return &er.fieldWithExt
}

func (er *extensionReader) BuildArray(boundedLen int64) (*arrow.Chunked, error) {
	if er.colReaderImpl == nil {
		return nil, errors.New("extension reader has no underlying column reader implementation")
	}

	chkd, err := er.colReaderImpl.BuildArray(boundedLen)
	if err != nil {
		return nil, err
	}
	defer chkd.Release()

	extType := er.fieldWithExt.Type.(arrow.ExtensionType)

	newChunks := make([]arrow.Array, len(chkd.Chunks()))
	defer func() {
		for _, c := range newChunks {
			if c != nil {
				c.Release()
			}
		}
	}()
	for i, c := range chkd.Chunks() {
		newChunks[i] = array.NewExtensionArrayWithStorage(extType, c)
	}

	return arrow.NewChunked(extType, newChunks), nil
}

type colReaderImpl interface {
	LoadBatch(nrecs int64) error
	BuildArray(boundedLen int64) (*arrow.Chunked, error)
	GetDefLevels() ([]int16, error)
	GetRepLevels() ([]int16, error)
	Field() *arrow.Field
	SeekToRow(int64) error
	IsOrHasRepeatedChild() bool
	Retain()
	Release()
}

// ColumnReader is used for reading batches of data from a specific column
// across multiple row groups to return a chunked arrow array.
type ColumnReader struct {
	colReaderImpl
}

// NextBatch returns a chunked array after reading `size` values, potentially
// across multiple row groups.
func (c *ColumnReader) NextBatch(size int64) (*arrow.Chunked, error) {
	if err := c.LoadBatch(size); err != nil {
		return nil, err
	}
	return c.BuildArray(size)
}

type rdrCtxKey struct{}

func readerCtxFromContext(ctx context.Context) readerCtx {
	rdc := ctx.Value(rdrCtxKey{})
	if rdc != nil {
		return rdc.(readerCtx)
	}
	panic("no readerctx")
}

// ParquetReader returns the underlying parquet file reader that it was constructed with
func (fr *FileReader) ParquetReader() *file.Reader { return fr.rdr }

// GetColumn returns a reader for pulling the data of leaf column index i
// across all row groups in the file.
func (fr *FileReader) GetColumn(ctx context.Context, i int) (*ColumnReader, error) {
	return fr.getColumnReader(ctx, i, fr.allRowGroupFactory())
}

func rowGroupFactory(rowGroups []int) itrFactory {
	return func(i int, rdr *file.Reader) *columnIterator {
		return &columnIterator{
			index:     i,
			rdr:       rdr,
			schema:    rdr.MetaData().Schema,
			rowGroups: rowGroups,
		}
	}
}

func (fr *FileReader) allRowGroupFactory() itrFactory {
	rowGroups := make([]int, fr.rdr.NumRowGroups())
	for idx := range rowGroups {
		rowGroups[idx] = idx
	}
	return rowGroupFactory(rowGroups)
}

// GetFieldReader returns a reader for the entire Field of index i which could potentially include reading
// multiple columns from the underlying parquet file if that field is a nested field.
//
// IncludedLeaves and RowGroups are used to specify precisely which leaf indexes and row groups to read a subset of.
func (fr *FileReader) GetFieldReader(ctx context.Context, i int, includedLeaves map[int]bool, rowGroups []int) (*ColumnReader, error) {
	return fr.getFieldReader(ctx, i, includedLeaves, rowGroups, fr.Props)
}

func (fr *FileReader) getFieldReader(ctx context.Context, i int, includedLeaves map[int]bool, rowGroups []int, props ArrowReadProperties) (*ColumnReader, error) {
	if i < 0 || i >= len(fr.Manifest.Fields) {
		return nil, fmt.Errorf("%w: invalid field index chosen %d, there are only %d fields", arrow.ErrIndex, i, len(fr.Manifest.Fields))
	}
	if err := fr.checkRowGroups(rowGroups); err != nil {
		return nil, err
	}

	ctx = context.WithValue(ctx, rdrCtxKey{}, readerCtx{
		rdr:            fr.rdr,
		mem:            fr.mem,
		colFactory:     rowGroupFactory(rowGroups),
		filterLeaves:   true,
		includedLeaves: includedLeaves,
		props:          props,
	})
	return fr.getReader(ctx, &fr.Manifest.Fields[i], *fr.Manifest.Fields[i].Field)
}

// GetFieldReaders is for retrieving readers for multiple fields at one time for only the list
// of column indexes and rowgroups requested. It returns a slice of the readers and the corresponding
// arrow.Schema for those columns.
func (fr *FileReader) GetFieldReaders(ctx context.Context, colIndices, rowGroups []int) ([]*ColumnReader, *arrow.Schema, error) {
	fieldIndices, err := fr.Manifest.GetFieldIndices(colIndices)
	if err != nil {
		return nil, nil, err
	}

	includedLeaves := make(map[int]bool)
	for _, col := range colIndices {
		includedLeaves[col] = true
	}

	out := make([]*ColumnReader, len(fieldIndices))
	outFields := make([]arrow.Field, len(fieldIndices))

	conc := fr.Props.columnConcurrency(len(fieldIndices))
	if conc <= 1 {
		for idx, fidx := range fieldIndices {
			rdr, err := fr.getFieldReader(ctx, fidx, includedLeaves, rowGroups, fr.Props)
			if err != nil {
				for _, rdr := range out {
					if rdr != nil {
						rdr.Release()
					}
				}
				return nil, nil, err
			}
			outFields[idx] = *rdr.Field()
			out[idx] = rdr
		}

		return out, arrow.NewSchema(outFields, fr.Manifest.SchemaMeta), nil
	}

	// Divide MaxConcurrency across outer workers so nested struct readers can
	// use leftover budget without multiplying past the configured cap.
	childProps := fr.Props.childProps(conc)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(conc)
	for idx, fidx := range fieldIndices {
		g.Go(func() error {
			rdr, err := fr.getFieldReader(gctx, fidx, includedLeaves, rowGroups, childProps)
			if err != nil {
				return err
			}
			outFields[idx] = *rdr.Field()
			out[idx] = rdr
			return nil
		})
	}
	if err = g.Wait(); err != nil {
		for _, rdr := range out {
			if rdr != nil {
				rdr.Release()
			}
		}
		return nil, nil, err
	}

	return out, arrow.NewSchema(outFields, fr.Manifest.SchemaMeta), nil
}

// RowGroup creates a reader that will *only* read from the requested row group
func (fr *FileReader) RowGroup(idx int) RowGroupReader {
	return RowGroupReader{fr, idx}
}

// ReadColumn reads data to create a chunked array only from the requested row groups.
func (fr *FileReader) ReadColumn(rowGroups []int, rdr *ColumnReader) (*arrow.Chunked, error) {
	if err := fr.checkRowGroups(rowGroups); err != nil {
		return nil, err
	}

	return rdr.NextBatch(fr.numRowsInRowGroups(rowGroups))
}

func (fr *FileReader) numRowsInRowGroups(rowGroups []int) int64 {
	var rows int64
	for _, rg := range rowGroups {
		rows += fr.rdr.MetaData().RowGroups[rg].GetNumRows()
	}
	return rows
}

func (fr *FileReader) readColumn(rowGroups []int, rdr *ColumnReader) (data *arrow.Chunked, err error) {
	defer func() {
		if pErr := recover(); pErr != nil {
			err = utils.FormatRecoveredError("panic while reading", pErr)
		}
	}()
	return fr.ReadColumn(rowGroups, rdr)
}

// ReadTable reads the entire file into an array.Table
func (fr *FileReader) ReadTable(ctx context.Context) (arrow.Table, error) {
	var (
		cols = []int{}
		rgs  = []int{}
	)
	for i := 0; i < fr.rdr.MetaData().Schema.NumColumns(); i++ {
		cols = append(cols, i)
	}
	for i := 0; i < fr.rdr.NumRowGroups(); i++ {
		rgs = append(rgs, i)
	}
	return fr.ReadRowGroups(ctx, cols, rgs)
}

func (fr *FileReader) checkCols(indices []int) (err error) {
	for _, col := range indices {
		if col < 0 || col >= fr.rdr.MetaData().Schema.NumColumns() {
			err = fmt.Errorf("%w: invalid column index specified %d out of %d", arrow.ErrIndex, col, fr.rdr.MetaData().Schema.NumColumns())
			break
		}
	}
	return
}

func (fr *FileReader) checkRowGroups(indices []int) (err error) {
	for _, rg := range indices {
		if rg < 0 || rg >= fr.rdr.NumRowGroups() {
			err = fmt.Errorf("%w: invalid row group specified: %d, file only has %d row groups", arrow.ErrIndex, rg, fr.rdr.NumRowGroups())
			break
		}
	}
	return
}

type readerInfo struct {
	rdr *ColumnReader
	idx int
}

type resultPair struct {
	idx  int
	data *arrow.Chunked
	err  error
}

//! This is Super complicated.  I would simplify the pattern, but it works and hesitant to change what works.

// ReadRowGroups is for generating an array.Table from the file but filtering to only read the requested
// columns and row groups rather than the entire file which ReadTable does.
// An empty column selection preserves the row count of the requested row groups.
func (fr *FileReader) ReadRowGroups(ctx context.Context, indices, rowGroups []int) (arrow.Table, error) {
	if err := fr.checkRowGroups(rowGroups); err != nil {
		return nil, err
	}
	if err := fr.checkCols(indices); err != nil {
		return nil, err
	}

	// TODO(mtopol): add optimizations for pre-buffering data options

	readers, sc, err := fr.GetFieldReaders(ctx, indices, rowGroups)
	if err != nil {
		return nil, err
	}

	// NewTable infers the row count from the first column unless the projection is empty.
	nrows := int64(-1)
	if len(readers) == 0 {
		nrows = fr.numRowsInRowGroups(rowGroups)
	}

	np := fr.Props.columnConcurrency(len(readers))
	if np <= 1 {
		columns := make([]arrow.Column, sc.NumFields())
		defer releaseColumns(columns)
		defer func() {
			for _, rdr := range readers {
				rdr.Release()
			}
		}()

		for idx, rdr := range readers {
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			data, err := fr.readColumn(rowGroups, rdr)
			if err != nil {
				if data != nil {
					data.Release()
				}
				return nil, err
			}
			columns[idx] = *arrow.NewColumn(sc.Field(idx), data)
			data.Release()
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		return array.NewTable(sc, columns, nrows), nil
	}

	// producer-consumer parallelization
	var (
		wg      sync.WaitGroup
		ch      = make(chan readerInfo, len(readers))
		results = make(chan resultPair, 2)
	)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	wg.Add(np) // fan-out to np readers
	for i := 0; i < np; i++ {
		go func() {
			defer wg.Done()
			defer func() {
				if pErr := recover(); pErr != nil {
					err := utils.FormatRecoveredError("panic while reading", pErr)
					results <- resultPair{err: err}
				}
			}()

			for {
				select {
				case r, ok := <-ch:
					if !ok {
						return
					}

					chnked, err := fr.readColumn(rowGroups, r.rdr)
					// pass the result column data to the result channel
					// for the consumer goroutine to process
					results <- resultPair{r.idx, chnked, err}
				case <-ctx.Done(): // check if we cancelled
					return
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(results) // close the result channel when there's no more
	}()

	// pass pairs of reader and column index to the channel for the
	// goroutines to read the data
	for idx := range readers {
		defer readers[idx].Release()
		ch <- readerInfo{readers[idx], idx}
	}
	close(ch)

	// output slice of columns
	columns := make([]arrow.Column, sc.NumFields())
	defer releaseColumns(columns)
	for data := range results {
		if data.err != nil {
			if data.data != nil {
				data.data.Release()
			}
			err = data.err
			cancel()
			break
		}
		columns[data.idx] = *arrow.NewColumn(sc.Field(data.idx), data.data)
		data.data.Release()
	}

	// if the context is in error, but we haven't set an error yet, then it means that the parent context
	// was cancelled. In this case, we should exit early as some columns may not have been read yet.
	err = errors.Join(err, ctx.Err())
	if err != nil {
		// if we encountered an error, consume any waiting data on the channel
		// so the goroutines don't leak and so memory can get cleaned up. we already
		// cancelled the context, so we're just consuming anything that was already queued up.
		for data := range results {
			if data.data != nil {
				data.data.Release()
			}
		}
		return nil, err
	}

	return array.NewTable(sc, columns, nrows), nil
}

func (fr *FileReader) getColumnReader(ctx context.Context, i int, colFactory itrFactory) (*ColumnReader, error) {
	if i < 0 || i >= len(fr.Manifest.Fields) {
		return nil, fmt.Errorf("%w: invalid column index chosen %d, there are only %d columns", arrow.ErrIndex, i, len(fr.Manifest.Fields))
	}

	ctx = context.WithValue(ctx, rdrCtxKey{}, readerCtx{
		rdr:          fr.rdr,
		mem:          fr.mem,
		colFactory:   colFactory,
		filterLeaves: false,
		props:        fr.Props,
	})

	return fr.getReader(ctx, &fr.Manifest.Fields[i], *fr.Manifest.Fields[i].Field)
}

// RecordReader is a Record Batch Reader that meets the interfaces for both
// array.RecordReader and arrio.Reader to allow easy progressive reading
// of record batches from the parquet file. Ideal for streaming.
type RecordReader interface {
	array.RecordReader
	arrio.Reader
	// SeekToRow will shift the record reader so that subsequent calls to Read
	// or Next will begin from the specified row. A successful seek clears
	// the end-of-stream state so that reading can resume after EOF.
	//
	// If the record reader was constructed with a request for a subset of row
	// groups, then rows are counted across the requested row groups, not the
	// entire file. This prevents reading row groups that were requested to be
	// skipped, and allows treating the subset of row groups as a single collection
	// of rows. A reader constructed with GetRecordReaderWithRowRanges counts
	// only rows in the selected ranges.
	//
	// If the file contains Offset indexes for a given column, then it will be
	// utilized to skip pages as needed to find the requested row. Otherwise page
	// headers will have to still be read to find the right page to being reading
	// from.
	SeekToRow(int64) error
}

// GetRecordReader returns a record reader that reads only the requested column indexes and row groups.
//
// A nil slice selects all columns or all row groups, respectively. An empty, non-nil
// column slice returns batches with the selected row counts and no columns.
func (fr *FileReader) GetRecordReader(ctx context.Context, colIndices, rowGroups []int) (RecordReader, error) {
	return fr.getRecordReader(ctx, colIndices, rowGroups, nil)
}

func (fr *FileReader) getRecordReader(ctx context.Context, colIndices, rowGroups []int, ranges []RowRange) (RecordReader, error) {
	if err := fr.checkRowGroups(rowGroups); err != nil {
		return nil, err
	}

	if rowGroups == nil {
		rowGroups = make([]int, fr.rdr.NumRowGroups())
		for idx := range rowGroups {
			rowGroups[idx] = idx
		}
	}

	if err := fr.checkCols(colIndices); err != nil {
		return nil, err
	}

	if colIndices == nil {
		colIndices = make([]int, fr.rdr.MetaData().Schema.NumColumns())
		for idx := range colIndices {
			colIndices[idx] = idx
		}
	}

	nrows := fr.numRowsInRowGroups(rowGroups)

	selection, err := newRowRangeSelection(ranges, nrows)
	if err != nil {
		return nil, err
	}
	var hasRepeatedColumns bool
	if selection != nil {
		if len(selection.ranges) == 0 {
			rowGroups = []int{}
		}
		for _, col := range colIndices {
			if fr.rdr.MetaData().Schema.Column(col).MaxRepetitionLevel() > 0 {
				hasRepeatedColumns = true
				break
			}
		}
	}

	if fr.Props.PreBuffer {
		if err := fr.rdr.PreBuffer(rowGroups, colIndices, fr.Props.CacheOptions); err != nil {
			return nil, err
		}
	}

	readers, sc, err := fr.GetFieldReaders(ctx, colIndices, rowGroups)
	if err == nil && len(colIndices) != 0 && len(readers) == 0 {
		err = errors.New("no leaf column readers matched col indices")
	}
	if err != nil {
		if fr.Props.PreBuffer {
			// Drop slices buffered for row groups whose column readers were not built.
			_ = fr.rdr.PreBuffer(nil, nil, parquet.CacheOptions{})
		}
		return nil, err
	}

	var rgEnds []int64
	if hasRepeatedColumns || (fr.Props.PreBuffer && len(rowGroups) > 1) {
		rgEnds = make([]int64, 0, len(rowGroups))
		var end int64
		for _, rg := range rowGroups {
			if n := fr.rdr.MetaData().RowGroup(rg).NumRows(); n > 0 {
				end += n
				rgEnds = append(rgEnds, end)
			}
		}
		if hasRepeatedColumns {
			selection.repeatedGroupEnds = rgEnds
		}
		if !fr.Props.PreBuffer || len(rgEnds) <= 1 {
			rgEnds = nil
		}
	}

	var batchSize int64
	if fr.Props.BatchSize <= 0 {
		batchSize = nrows
	} else {
		batchSize = min(fr.Props.BatchSize, int64(bitutil.NextPowerOf2(int(nrows))))
	}
	rr := &recordReader{
		numRows:      nrows,
		batchSize:    batchSize,
		concurrency:  fr.Props.columnConcurrency(len(readers)),
		sc:           sc,
		fieldReaders: readers,
		mem:          fr.mem,
		selection:    selection,
		rgEnds:       rgEnds,
	}
	rr.refCount.Add(1)
	return rr, nil
}

// hasSelectedReader reports whether field holds a selected leaf. Maps are always
// built once reached, matching getReader's disabled leaf filtering for them.
func hasSelectedReader(field *SchemaField, rctx readerCtx) bool {
	if !rctx.filterLeaves {
		return true
	}
	if len(field.Children) == 0 {
		return field.IsLeaf() && rctx.includesLeaf(field.ColIndex)
	}
	if field.Field != nil {
		typ := field.Field.Type
		for {
			ext, ok := typ.(arrow.ExtensionType)
			if !ok {
				break
			}
			typ = ext.StorageType()
		}
		if _, ok := typ.(*arrow.MapType); ok {
			return true
		}
	}
	for i := range field.Children {
		if hasSelectedReader(&field.Children[i], rctx) {
			return true
		}
	}
	return false
}

func (fr *FileReader) getReader(ctx context.Context, field *SchemaField, arrowField arrow.Field) (out *ColumnReader, err error) {
	rctx := readerCtxFromContext(ctx)
	if len(field.Children) == 0 {
		if !field.IsLeaf() {
			return nil, errors.New("parquet non-leaf node has no children")
		}
		if rctx.filterLeaves && !rctx.includesLeaf(field.ColIndex) {
			return nil, nil
		}

		out, err = newLeafReader(&rctx, field.Field, rctx.colFactory(field.ColIndex, rctx.rdr), field.LevelInfo, rctx.props, fr.rdr.BufferPool())
		return
	}

	switch arrowField.Type.ID() {
	case arrow.EXTENSION:
		storageField := arrowField
		extType := arrowField.Type.(arrow.ExtensionType)
		storageField.Type = extType.StorageType()
		storageReader, err := fr.getReader(ctx, field, storageField)
		if err != nil {
			return nil, err
		}
		if storageReader == nil {
			return nil, nil
		}

		if rctx.filterLeaves && !arrow.TypeEqual(storageReader.Field().Type, storageField.Type) {
			storageReader.Release()
			return nil, fmt.Errorf("%w: reading field %q as extension %q requires its complete storage type; select all storage columns",
				arrow.ErrInvalid, arrowField.Name, extType.ExtensionName())
		}

		return &ColumnReader{&extensionReader{colReaderImpl: storageReader, fieldWithExt: arrowField}}, nil
	case arrow.STRUCT:

		childReaders := make([]*ColumnReader, len(field.Children))
		childFields := make([]arrow.Field, len(field.Children))

		conc := rctx.props.columnConcurrency(len(field.Children))
		if conc > 1 && rctx.filterLeaves {
			selectedChildren := 0
			for i := range field.Children {
				if hasSelectedReader(&field.Children[i], rctx) {
					selectedChildren++
				}
			}
			conc = rctx.props.columnConcurrency(selectedChildren)
		}
		if conc <= 1 {
			// Serial reads build the child readers in order, without a goroutine per child.
			// A single selected subtree keeps the full budget instead of being downgraded.
			for n, child := range field.Children {
				var reader *ColumnReader
				reader, err = fr.getReader(ctx, &child, *child.Field)
				if err != nil {
					break
				}
				if reader == nil {
					continue
				}
				childFields[n] = *reader.Field()
				childReaders[n] = reader
			}
		} else {
			childRctx := rctx
			childRctx.props = rctx.props.childProps(conc)
			childCtx := context.WithValue(ctx, rdrCtxKey{}, childRctx)

			g, gctx := errgroup.WithContext(childCtx)
			g.SetLimit(conc)
			for n, child := range field.Children {
				g.Go(func() error {
					reader, err := fr.getReader(gctx, &child, *child.Field)
					if err != nil {
						return err
					}
					if reader == nil {
						return nil
					}
					childFields[n] = *reader.Field()
					childReaders[n] = reader
					return nil
				})
			}
			err = g.Wait()
		}
		if err != nil {
			for _, rdr := range childReaders {
				if rdr != nil {
					rdr.Release()
				}
			}
			return nil, err
		}

		// getReader returns nil for children with no selected leaves, so prune them
		childReaders = slices.DeleteFunc(childReaders,
			func(r *ColumnReader) bool { return r == nil })
		childFields = slices.DeleteFunc(childFields,
			func(f arrow.Field) bool { return f.Type == nil })
		if len(childFields) == 0 {
			return nil, nil
		}
		filtered := arrow.Field{
			Name: arrowField.Name, Nullable: arrowField.Nullable,
			Metadata: arrowField.Metadata, Type: arrow.StructOf(childFields...),
		}
		out = newStructReader(&rctx, &filtered, field.LevelInfo, childReaders, rctx.props)
	case arrow.LIST, arrow.LARGE_LIST, arrow.FIXED_SIZE_LIST, arrow.MAP:
		child := field.Children[0]

		// For maps, we must read BOTH key and value columns, regardless of column selection.
		// Map arrays require a complete key-value struct with exactly 2 fields.
		// Disable leaf filtering when reading a map's key-value struct.
		childCtx := ctx
		if _, isMap := arrowField.Type.(*arrow.MapType); isMap {
			mapRctx := rctx
			mapRctx.filterLeaves = false // Don't filter leaves for map key-value struct
			childCtx = context.WithValue(ctx, rdrCtxKey{}, mapRctx)
		}

		childReader, err := fr.getReader(childCtx, &child, *child.Field)
		if err != nil {
			return nil, err
		}
		if childReader == nil {
			return nil, nil
		}
		defer childReader.Release()

		switch dt := arrowField.Type.(type) {
		case *arrow.MapType:
			if len(child.Children) != 2 {
				arrowField.Type = arrow.ListOf(childReader.Field().Type)
			}
			out = newListReader(&rctx, &arrowField, field.LevelInfo, childReader, rctx.props)
		case *arrow.ListType:
			arrowField.Type = arrow.ListOfField(listElemField(dt.ElemField(), childReader))
			out = newListReader(&rctx, &arrowField, field.LevelInfo, childReader, rctx.props)
		case *arrow.LargeListType:
			arrowField.Type = arrow.LargeListOfField(listElemField(dt.ElemField(), childReader))
			out = newListReader(&rctx, &arrowField, field.LevelInfo, childReader, rctx.props)
		case *arrow.FixedSizeListType:
			arrowField.Type = arrow.FixedSizeListOfField(dt.Len(), listElemField(dt.ElemField(), childReader))
			out = newFixedSizeListReader(&rctx, &arrowField, field.LevelInfo, childReader, rctx.props)
		default:
			return nil, fmt.Errorf("unknown list type: %s", field.Field.String())
		}
	}
	return
}

// listElemField returns elem with the type read by childReader, which leaves
// out any nested fields that were not selected.
func listElemField(elem arrow.Field, childReader *ColumnReader) arrow.Field {
	elem.Type = childReader.Field().Type
	return elem
}

// RowGroupReader is a reader for getting data only from a single row group of the file
// rather than having to repeatedly pass the index to functions on the reader.
type RowGroupReader struct {
	impl *FileReader
	idx  int
}

// ReadTable provides an array.Table consisting only of the columns requested for this rowgroup
func (rgr RowGroupReader) ReadTable(ctx context.Context, colIndices []int) (arrow.Table, error) {
	return rgr.impl.ReadRowGroups(ctx, colIndices, []int{rgr.idx})
}

// Column creates a reader for just the requested column chunk in only this row group.
func (rgr RowGroupReader) Column(idx int) ColumnChunkReader {
	return ColumnChunkReader{rgr.impl, idx, rgr.idx}
}

// ColumnChunkReader is a reader that reads only a single column chunk from a single
// column in a single row group
type ColumnChunkReader struct {
	impl     *FileReader
	idx      int
	rowGroup int
}

func (ccr ColumnChunkReader) Read(ctx context.Context) (*arrow.Chunked, error) {
	rdr, err := ccr.impl.getColumnReader(ctx, ccr.idx, rowGroupFactory([]int{ccr.rowGroup}))
	if err != nil {
		return nil, err
	}
	return ccr.impl.ReadColumn([]int{ccr.rowGroup}, rdr)
}

type columnIterator struct {
	index     int
	rdr       *file.Reader
	schema    *schema.Schema
	rowGroups []int

	rgIdx  int
	rgEnds []int64 // cumulative ends of groups already traversed by seeks
}

func (c *columnIterator) FindChunkForRow(rowIdx int64) (file.PageReader, int64, error) {
	if len(c.rowGroups) == 0 {
		return nil, 0, nil
	}

	if rowIdx < 0 {
		return nil, 0, fmt.Errorf("%w: negative row index %d", arrow.ErrInvalid, rowIdx)
	}

	// Search the known prefix, extending it only as far as this seek needs.
	// Empty row groups share the previous end and must be skipped.
	i := sort.Search(len(c.rgEnds), func(i int) bool { return c.rgEnds[i] > rowIdx })
	var start int64
	if i > 0 {
		start = c.rgEnds[i-1]
	}
	groups := c.rdr.MetaData().RowGroups
	for i < len(c.rowGroups) {
		rg := c.rowGroups[i]
		end := start + groups[rg].GetNumRows()
		if rowIdx < end {
			c.rgIdx = i + 1
			pr, err := c.rdr.RowGroup(rg).GetColumnPageReader(c.index)
			if err != nil {
				return nil, 0, err
			}
			return pr, rowIdx - start, nil
		}
		c.rgEnds = append(c.rgEnds, end)
		start = end
		i++
	}
	return nil, 0, fmt.Errorf("%w: invalid row index %d, row group subset only has %d total rows", arrow.ErrInvalid, rowIdx, start)
}

func (c *columnIterator) NextChunk() (file.PageReader, int64, int64, error) {
	if len(c.rowGroups) == 0 || c.rgIdx >= len(c.rowGroups) {
		return nil, 0, 0, nil
	}

	rgr := c.rdr.RowGroup(c.rowGroups[c.rgIdx])
	numRows := rgr.NumRows()

	var uncompressedBytes int64
	if colMeta, err := rgr.MetaData().ColumnChunk(c.index); err == nil {
		uncompressedBytes = colMeta.TotalUncompressedSize()
	}

	c.rgIdx++
	pr, err := rgr.GetColumnPageReader(c.index)
	return pr, uncompressedBytes, numRows, err
}

func (c *columnIterator) Descr() *schema.Column { return c.schema.Column(c.index) }

// implementation of arrio.Reader for streaming record batches
// from the parquet data.
type recordReader struct {
	numRows      int64
	batchSize    int64
	concurrency  int
	sc           *arrow.Schema
	fieldReaders []*ColumnReader
	cur          arrow.RecordBatch
	err          error
	mem          memory.Allocator
	selection    *rowRangeSelection
	rgEnds       []int64
	curRow       int64

	refCount atomic.Int64
}

func (r *recordReader) SeekToRow(row int64) error {
	if r.selection != nil {
		return r.seekToSelectedRow(row)
	}
	if err := r.seekToInputRow(row); err != nil {
		return err
	}
	r.err = nil
	return nil
}

func (r *recordReader) seekToInputRow(row int64) error {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}

	if row < 0 || row >= r.numRows {
		return fmt.Errorf("invalid row index %d, file only has %d rows", row, r.numRows)
	}

	if r.concurrency <= 1 {
		for _, fr := range r.fieldReaders {
			if err := fr.SeekToRow(row); err != nil {
				return err
			}
		}
		r.curRow = row
		return nil
	}

	var g errgroup.Group
	g.SetLimit(r.concurrency)
	for _, fr := range r.fieldReaders {
		g.Go(func() error { return fr.SeekToRow(row) })
	}

	if err := g.Wait(); err != nil {
		return err
	}
	r.curRow = row
	return nil
}

func (r *recordReader) Retain() {
	r.refCount.Add(1)
}

func (r *recordReader) Release() {
	if r.refCount.Add(-1) == 0 {
		if r.cur != nil {
			r.cur.Release()
			r.cur = nil
		}
		if r.fieldReaders == nil {
			return
		}
		for _, fr := range r.fieldReaders {
			fr.Release()
		}
		r.fieldReaders = nil
	}
}

func (r *recordReader) Schema() *arrow.Schema { return r.sc }

func (r *recordReader) remainingInCurrentRG() int64 {
	if len(r.rgEnds) == 0 || r.curRow >= r.numRows {
		return 0
	}
	idx := sort.Search(len(r.rgEnds), func(i int) bool {
		return r.rgEnds[i] > r.curRow
	})
	if idx >= len(r.rgEnds) {
		return 0
	}
	return r.rgEnds[idx] - r.curRow
}

func (r *recordReader) readBatchCols(batchSize int64) ([]arrow.Array, error) {
	cols := make([]arrow.Array, len(r.sc.Fields()))
	readField := func(idx int, rdr *ColumnReader) error {
		data, err := rdr.NextBatch(batchSize)
		if err != nil {
			return err
		}
		defer data.Release()

		if data.Len() == 0 {
			return io.EOF
		}

		arrdata, err := chunksToSingle(data, r.mem)
		if err != nil {
			return err
		}
		defer arrdata.Release()

		cols[idx] = array.MakeFromData(arrdata)
		return nil
	}

	if r.concurrency <= 1 {
		for idx, rdr := range r.fieldReaders {
			if err := readField(idx, rdr); err != nil {
				releaseArrays(cols)
				return nil, err
			}
		}

		return cols, nil
	}

	var (
		wg sync.WaitGroup
		// Buffer all field indices so sending never blocks if workers exit early on error.
		ch    = make(chan int, len(r.fieldReaders))
		errch = make(chan error, r.concurrency)
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	wg.Add(r.concurrency)
	for i := 0; i < r.concurrency; i++ {
		go func() {
			defer wg.Done()
			for {
				select {
				case idx, ok := <-ch:
					if !ok {
						return
					}

					if err := readField(idx, r.fieldReaders[idx]); err != nil {
						errch <- err
						cancel()
						return
					}

				case <-ctx.Done():
					return
				}
			}
		}()
	}

	for idx := range r.fieldReaders {
		ch <- idx
	}
	close(ch)
	wg.Wait()
	close(errch)

	if err, ok := <-errch; ok {
		for range errch {
		}
		releaseArrays(cols)
		return nil, err
	}

	return cols, nil
}

func (r *recordReader) readBatch(batchSize int64) bool {
	if len(r.fieldReaders) == 0 {
		// With no columns, only the row group metadata can tell us when to stop.
		rows := min(batchSize, r.numRows-r.curRow)
		if rows <= 0 {
			r.err = io.EOF
			return false
		}
		r.cur = array.NewRecordBatch(r.sc, nil, rows)
		r.curRow += rows
		return true
	}

	if rem := r.remainingInCurrentRG(); rem == 0 || batchSize <= rem {
		cols, err := r.readBatchCols(batchSize)
		if err != nil {
			r.err = err
			return false
		}
		r.cur = array.NewRecordBatch(r.sc, cols, -1)
		releaseArrays(cols)
		r.curRow += r.cur.NumRows()
		return true
	}

	// Step one row group at a time so every column consumes and evicts the
	// active row group from the pre-buffer cache before the next group is fetched.
	numCols := len(r.sc.Fields())
	colChunks := make([][]arrow.Array, numCols)
	releaseColChunks := func() {
		for i := range colChunks {
			releaseArrays(colChunks[i])
			colChunks[i] = nil
		}
	}

	remaining := batchSize
	for remaining > 0 {
		step := min(remaining, r.remainingInCurrentRG())
		if step <= 0 {
			break
		}
		stepCols, err := r.readBatchCols(step)
		if err != nil {
			if err == io.EOF && len(colChunks[0]) > 0 {
				break
			}
			releaseColChunks()
			r.err = err
			return false
		}
		for i, c := range stepCols {
			colChunks[i] = append(colChunks[i], c)
		}
		stepRows := int64(stepCols[0].Len())
		r.curRow += stepRows
		remaining -= stepRows
		if stepRows < step {
			break
		}
	}

	if len(colChunks[0]) == 0 {
		r.err = io.EOF
		return false
	}

	finalCols := make([]arrow.Array, numCols)
	for i := range numCols {
		if len(colChunks[i]) == 1 {
			finalCols[i] = colChunks[i][0]
			colChunks[i][0] = nil
			continue
		}
		concat, err := array.Concatenate(colChunks[i], r.mem)
		releaseArrays(colChunks[i])
		colChunks[i] = nil
		if err != nil {
			releaseArrays(finalCols)
			releaseColChunks()
			r.err = err
			return false
		}
		finalCols[i] = concat
	}

	r.cur = array.NewRecordBatch(r.sc, finalCols, -1)
	releaseArrays(finalCols)
	return true
}

func (r *recordReader) Next() bool {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}

	if r.err != nil {
		return false
	}

	return r.next()
}

func (r *recordReader) next() bool {
	if r.selection != nil {
		return r.nextSelectedBatch()
	}
	return r.readBatch(r.batchSize)
}

func (r *recordReader) RecordBatch() arrow.RecordBatch { return r.cur }

// Deprecated: Use [RecordBatch] instead.
func (r *recordReader) Record() arrow.Record { return r.RecordBatch() }

func (r *recordReader) Err() error {
	if r.err == io.EOF {
		return nil
	}
	return r.err
}

func (r *recordReader) Read() (arrow.RecordBatch, error) {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}

	if !r.next() {
		return nil, r.err
	}

	return r.cur, nil
}
