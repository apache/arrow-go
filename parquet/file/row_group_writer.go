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
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/internal/zstdscope"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

var errRowGroupClosePanicked = errors.New("parquet: row group close panicked")

// BufferedStats reports the estimated byte sizes of data currently buffered
// in memory by open column writers that have not yet been serialized into
// data or dictionary pages.
type BufferedStats struct {
	// DefLevelBytes is the encoded definition level buffer size for the current page.
	DefLevelBytes int64
	// RepLevelBytes is the encoded repetition level buffer size for the current page.
	RepLevelBytes int64
	// ValueBytes is the estimated encoded value size for the current page
	// (RLE index bytes while dictionary encoding is active).
	ValueBytes int64
	// DictBytes is the encoded size of an active dictionary that has not yet
	// been written or fallen back to plain encoding.
	DictBytes int64
}

// Total returns the sum of all buffered byte estimates.
func (s BufferedStats) Total() int64 {
	return s.DefLevelBytes + s.RepLevelBytes + s.ValueBytes + s.DictBytes
}

// BufferedStatsProvider is implemented by row group and column writers
// that report estimated in-memory buffered byte counts. It supplements
// RowGroupWriter and ColumnChunkWriter without changing those interfaces.
type BufferedStatsProvider interface {
	// EstimatedBufferedStats returns the breakdown of unflushed encoder data
	// currently buffered in memory, excluding already-serialized buffered pages.
	// Returns zero after Close.
	EstimatedBufferedStats() BufferedStats
	// EstimatedBufferedBytes returns the estimated total bytes currently buffered
	// in memory, including buffered pages plus unflushed encoder data.
	// Returns 0 after Close.
	EstimatedBufferedBytes() int64
}

var _ BufferedStatsProvider = (*rowGroupWriter)(nil)

// ParallelRowGroupCloser is implemented by row group writers that can flush
// buffered column pages concurrently before writing them sequentially to the
// underlying sink. It supplements RowGroupWriter without changing that
// interface.
type ParallelRowGroupCloser interface {
	// CloseParallel flushes buffered column pages with up to maxConcurrency
	// concurrent workers, then writes all column chunks to the sink and
	// finalizes row group metadata sequentially in column order. Values <= 1
	// behave identically to Close.
	CloseParallel(maxConcurrency int) error
}

var _ ParallelRowGroupCloser = (*rowGroupWriter)(nil)

// RowGroupWriter is the base interface for writing rowgroups, the actual writer
// will be either the SerialRowGroupWriter or the BufferedRowGroupWriter
type RowGroupWriter interface {
	// Returns the number of columns for this row group writer
	NumColumns() int
	// returns the current number of rows that have been written.
	// Returns an error if they are unequal between columns that have been written so far
	NumRows() (int, error)
	// The total compressed bytes so
	TotalCompressedBytes() int64
	// the total bytes written and flushed out
	TotalBytesWritten() int64
	// Closes any unclosed columnwriters, and closes the rowgroup, writing out
	// the metadata. subsequent calls have no effect
	// returns an error if columns contain unequal numbers of rows.
	Close() error
	// Buffered returns true if it's a BufferedRowGroupWriter and false for a
	// SerialRowGroupWriter
	Buffered() bool
}

// SerialRowGroupWriter expects each column to be written one after the other,
// data is flushed every time NextColumn is called and will panic if there is
// an unequal number of rows written per column.
type SerialRowGroupWriter interface {
	RowGroupWriter
	NextColumn() (ColumnChunkWriter, error)
	// returns the current column being built, if buffered it will equal NumColumns
	// if serialized then it will return which column is currently being written
	CurrentColumn() int
}

// BufferedRowGroupWriter allows writing to multiple columns simultaneously, data
// will not be flushed to the underlying writer until closing the RowGroupWriter.
//
// All columns must have equal numbers of rows before closing the row group or it will panic.
type BufferedRowGroupWriter interface {
	RowGroupWriter
	Column(i int) (ColumnChunkWriter, error)
}

type rowGroupWriter struct {
	sink                   utils.WriterTell
	metadata               *metadata.RowGroupMetaDataBuilder
	schema                 *schema.Schema
	props                  *parquet.WriterProperties
	bytesWritten           int64
	compressedBytesWritten int64
	closed                 bool
	closeErr               error
	ordinal                int
	nextColumnIdx          int
	nrows                  int
	buffered               bool
	fileEncryptor          encryption.FileEncryptor
	pageIndexBuilder       *metadata.PageIndexBuilder
	zstd                   *zstdscope.Scope

	columnWriters []ColumnChunkWriter
	pager         PageWriter

	bloomFilters map[string]metadata.BloomFilterBuilder
}

func newRowGroupWriter(sink utils.WriterTell, rgMeta *metadata.RowGroupMetaDataBuilder, sc *schema.Schema, ordinal int, props *parquet.WriterProperties, buffered bool, fileEncryptor encryption.FileEncryptor, pageIdxBldr *metadata.PageIndexBuilder, zstd *zstdscope.Scope) (*rowGroupWriter, error) {
	ret := &rowGroupWriter{
		sink:             sink,
		metadata:         rgMeta,
		schema:           sc,
		props:            props,
		ordinal:          ordinal,
		buffered:         buffered,
		fileEncryptor:    fileEncryptor,
		pageIndexBuilder: pageIdxBldr,
		zstd:             zstd,
		bloomFilters:     make(map[string]metadata.BloomFilterBuilder),
	}

	if buffered {
		if err := ret.initColumns(); err != nil {
			return nil, err
		}
	} else {
		ret.columnWriters = []ColumnChunkWriter{nil}
	}
	return ret, nil
}

func (rg *rowGroupWriter) Buffered() bool { return rg.buffered }

func (rg *rowGroupWriter) checkRowsWritten() error {
	if len(rg.columnWriters) == 0 {
		return nil
	}

	if !rg.buffered && rg.columnWriters[0] != nil {
		current := rg.columnWriters[0].RowsWritten()
		if rg.nrows == 0 {
			rg.nrows = current
		} else if rg.nrows != current {
			return fmt.Errorf("row mismatch for unbuffered row group: %d, count expected: %d, actual: %d", rg.ordinal, current, rg.nrows)
		}
	} else if rg.buffered {
		current := rg.columnWriters[0].RowsWritten()
		for i, wr := range rg.columnWriters[1:] {
			if current != wr.RowsWritten() {
				return fmt.Errorf("row mismatch for buffered row group: %d, column: %d, count expected: %d, actual: %d", rg.ordinal, i+1, current, wr.RowsWritten())
			}
		}
		rg.nrows = current
	}
	return nil
}

func (rg *rowGroupWriter) NumColumns() int { return rg.metadata.NumColumns() }
func (rg *rowGroupWriter) NumRows() (int, error) {
	err := rg.checkRowsWritten()
	return rg.nrows, err
}

func (rg *rowGroupWriter) NextColumn() (ColumnChunkWriter, error) {
	if rg.buffered {
		panic("next column is not supported when a rowgroup is written by size")
	}
	if rg.columnWriters[0] != nil {
		if err := rg.checkRowsWritten(); err != nil {
			return nil, err
		}
	}

	// Check the type before requesting the next chunk, which advances metadata.
	if next := rg.metadata.CurrentColumn() + 1; next < rg.NumColumns() {
		if err := validateDictionarySizeFallback(rg.schema.Column(next), rg.props); err != nil {
			return nil, err
		}
	}

	// throw an error if more columns are being written
	colMeta := rg.metadata.NextColumnChunk()
	if rg.columnWriters[0] != nil {
		if err := rg.columnWriters[0].Close(); err != nil {
			return nil, err
		}
		rg.bytesWritten += rg.columnWriters[0].TotalBytesWritten()
		rg.compressedBytesWritten += rg.columnWriters[0].TotalCompressedBytes()
	}
	rg.nextColumnIdx++

	path := colMeta.Descr().Path()
	var (
		columnOrdinal = rg.nextColumnIdx - 1
		metaEncryptor encryption.Encryptor
		dataEncryptor encryption.Encryptor
		colIdxBldr    metadata.ColumnIndexBuilder
		offsetIdxBldr *metadata.OffsetIndexBuilder
	)
	if rg.fileEncryptor != nil {
		metaEncryptor = rg.fileEncryptor.GetColumnMetaEncryptor(path)
		dataEncryptor = rg.fileEncryptor.GetColumnDataEncryptor(path)
	}
	if rg.pageIndexBuilder != nil && rg.props.PageIndexEnabledFor(path) {
		var err error
		if colIdxBldr, err = rg.pageIndexBuilder.GetColumnIndexBuilder(columnOrdinal); err != nil {
			return nil, err
		}
		if offsetIdxBldr, err = rg.pageIndexBuilder.GetOffsetIndexBuilder(columnOrdinal); err != nil {
			return nil, err
		}
	}

	if rg.pager == nil {
		var err error
		rg.pager, err = newPageWriter(rg.sink, rg.props.CompressionFor(path), rg.props.CompressionLevelFor(path), colMeta, int16(rg.ordinal), int16(columnOrdinal), rg.props.Allocator(), false, metaEncryptor, dataEncryptor, rg.zstd)
		if err != nil {
			return nil, err
		}
		rg.pager.SetIndexBuilders(colIdxBldr, offsetIdxBldr)
	} else {
		rg.pager.Reset(rg.sink, rg.props.CompressionFor(path), rg.props.CompressionLevelFor(path), colMeta, int16(rg.ordinal), int16(columnOrdinal), metaEncryptor, dataEncryptor)
		rg.pager.SetIndexBuilders(colIdxBldr, offsetIdxBldr)
	}

	rg.columnWriters[0] = newColumnChunkWriter(colMeta, rg.pager, rg.props, rg.ordinal, columnOrdinal)
	rg.bloomFilters[path] = rg.columnWriters[0].GetBloomFilter()
	return rg.columnWriters[0], nil
}

func (rg *rowGroupWriter) Column(i int) (ColumnChunkWriter, error) {
	if !rg.buffered {
		panic("column is only supported when a bufferedrowgroup is being written")
	}

	if i >= 0 && i < len(rg.columnWriters) {
		return rg.columnWriters[i], nil
	}
	return nil, fmt.Errorf("invalid column number requested: %d", i)
}

func (rg *rowGroupWriter) CurrentColumn() int { return rg.metadata.CurrentColumn() }
func (rg *rowGroupWriter) TotalCompressedBytes() int64 {
	total := int64(0)
	for _, wr := range rg.columnWriters {
		if wr != nil {
			total += wr.TotalCompressedBytes()
		}
	}
	return total + rg.compressedBytesWritten
}

func (rg *rowGroupWriter) TotalBytesWritten() int64 {
	total := int64(0)
	for _, wr := range rg.columnWriters {
		if wr != nil {
			total += wr.TotalBytesWritten()
		}
	}
	return total + rg.bytesWritten
}

func (rg *rowGroupWriter) EstimatedBufferedStats() BufferedStats {
	if rg.closed {
		return BufferedStats{}
	}
	var total BufferedStats
	for _, wr := range rg.columnWriters {
		if p, ok := wr.(BufferedStatsProvider); ok {
			s := p.EstimatedBufferedStats()
			total.DefLevelBytes += s.DefLevelBytes
			total.RepLevelBytes += s.RepLevelBytes
			total.ValueBytes += s.ValueBytes
			total.DictBytes += s.DictBytes
		}
	}
	return total
}

func (rg *rowGroupWriter) EstimatedBufferedBytes() int64 {
	if rg.closed {
		return 0
	}
	var total int64
	for _, wr := range rg.columnWriters {
		if p, ok := wr.(BufferedStatsProvider); ok {
			total += p.EstimatedBufferedBytes()
		}
	}
	return total
}

func (rg *rowGroupWriter) discard() {
	for _, wr := range rg.columnWriters {
		if d, ok := wr.(interface{ discard() }); ok {
			d.discard()
		}
	}
	// rg.bloomFilters is shared with FileBloomFilterBuilder; delete prevents double-release on file close.
	for k, bf := range rg.bloomFilters {
		if bf != nil {
			bf.Release()
		}
		delete(rg.bloomFilters, k)
	}
}

func (rg *rowGroupWriter) Close() error {
	return rg.closeWithConcurrency(1)
}

func (rg *rowGroupWriter) CloseParallel(maxConcurrency int) error {
	return rg.closeWithConcurrency(maxConcurrency)
}

func (rg *rowGroupWriter) closeWithConcurrency(maxConcurrency int) error {
	if !rg.closed {
		rg.closed = true
		completed := false
		defer func() {
			if !completed {
				if rg.closeErr == nil {
					rg.closeErr = errRowGroupClosePanicked
				}
				rg.discard()
				rg.columnWriters = nil
			}
		}()

		if err := rg.checkRowsWritten(); err != nil {
			rg.closeErr = err
			// the row group is invalid, so free the column writers
			// without flushing any of their pages to the sink
			rg.discard()
			rg.columnWriters = nil
			completed = true
			return err
		}

		if rg.buffered && maxConcurrency > 1 && len(rg.columnWriters) > 1 {
			// Return nil from fn so all remaining columns flush and the
			// sequential Close loop below selects rg.closeErr in column order.
			_ = utils.RunBounded(maxConcurrency, len(rg.columnWriters), func(idx int) error {
				if f, ok := rg.columnWriters[idx].(interface{ flushPagesForClose() error }); ok {
					_ = f.flushPagesForClose()
				}
				return nil
			})
		}

		// close every column writer so each releases its buffers,
		// even after an earlier one has failed
		for _, wr := range rg.columnWriters {
			if wr != nil {
				if err := wr.Close(); err != nil {
					if rg.closeErr == nil {
						rg.closeErr = err
					}
					continue
				}
				rg.bytesWritten += wr.TotalBytesWritten()
				rg.compressedBytesWritten += wr.TotalCompressedBytes()
			}
		}
		if rg.closeErr != nil {
			completed = true
			return rg.closeErr
		}

		rg.columnWriters = nil
		rg.metadata.SetNumRows(rg.nrows)
		if err := rg.metadata.Finish(rg.bytesWritten, int16(rg.ordinal)); err != nil {
			rg.closeErr = err
		}
		completed = true
	}
	return rg.closeErr
}

func validateDictionarySizeFallback(col *schema.Column, props *parquet.WriterProperties) error {
	enc := props.DictionarySizeFallbackFor(col.Path())
	typ := col.PhysicalType()
	switch enc {
	case parquet.Encodings.DeltaBinaryPacked:
		if typ != parquet.Types.Int32 && typ != parquet.Types.Int64 {
			return fmt.Errorf("parquet: %s dictionary fallback requires INT32 or INT64 for column %q, got %s", enc, col.Path(), typ)
		}
	case parquet.Encodings.DeltaByteArray, parquet.Encodings.DeltaLengthByteArray:
		if typ != parquet.Types.ByteArray {
			return fmt.Errorf("parquet: %s dictionary fallback requires BYTE_ARRAY for column %q, got %s", enc, col.Path(), typ)
		}
	}
	return nil
}

func (rg *rowGroupWriter) initColumns() (err error) {
	defer func() {
		if err != nil {
			rg.discard()
		}
	}()
	if rg.columnWriters == nil {
		rg.columnWriters = make([]ColumnChunkWriter, 0, rg.NumColumns())
	}
	for i := 0; i < rg.NumColumns(); i++ {
		colMeta := rg.metadata.NextColumnChunk()
		path := colMeta.Descr().Path()
		var (
			metaEncryptor encryption.Encryptor
			dataEncryptor encryption.Encryptor
			colIdxBldr    metadata.ColumnIndexBuilder
			offsetIdxBldr *metadata.OffsetIndexBuilder
		)
		if rg.fileEncryptor != nil {
			metaEncryptor = rg.fileEncryptor.GetColumnMetaEncryptor(path)
			dataEncryptor = rg.fileEncryptor.GetColumnDataEncryptor(path)
		}
		if rg.pageIndexBuilder != nil && rg.props.PageIndexEnabledFor(path) {
			var err error
			if colIdxBldr, err = rg.pageIndexBuilder.GetColumnIndexBuilder(rg.nextColumnIdx); err != nil {
				return err
			}
			if offsetIdxBldr, err = rg.pageIndexBuilder.GetOffsetIndexBuilder(rg.nextColumnIdx); err != nil {
				return err
			}
		}

		pager, err := newPageWriter(rg.sink, rg.props.CompressionFor(path), rg.props.CompressionLevelFor(path), colMeta, int16(rg.ordinal), int16(rg.nextColumnIdx), rg.props.Allocator(), rg.buffered, metaEncryptor, dataEncryptor, rg.zstd)
		if err != nil {
			return err
		}
		pager.SetIndexBuilders(colIdxBldr, offsetIdxBldr)

		cw := newColumnChunkWriter(colMeta, pager, rg.props, rg.ordinal, rg.nextColumnIdx)
		rg.nextColumnIdx++
		rg.columnWriters = append(rg.columnWriters, cw)
		rg.bloomFilters[path] = cw.GetBloomFilter()
	}
	return nil
}
