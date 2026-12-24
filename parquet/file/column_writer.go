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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

// ColumnChunkWriter is the base interface for all columnwriters. To directly write
// data to the column, you need to assert it to the correctly typed ColumnChunkWriter
// instance, such as Int32ColumnWriter.
type ColumnChunkWriter interface {
	// Close ends this column and returns the number of bytes written
	Close() error
	// Type returns the underlying physical parquet type for this column
	Type() parquet.Type
	// Descr returns the column information for this writer
	Descr() *schema.Column
	// RowsWritten returns the number of rows that have so far been written with this writer
	RowsWritten() int
	// TotalCompressedBytes returns the number of bytes, after compression, that have been written so far
	TotalCompressedBytes() int64
	// TotalBytesWritten includes the bytes for writing dictionary pages, while TotalCompressedBytes is
	// just the data and page headers
	TotalBytesWritten() int64
	// Properties returns the current WriterProperties in use for this writer
	Properties() *parquet.WriterProperties
	// CurrentEncoder returns the current encoder that is being used
	// to encode new data written to this column
	CurrentEncoder() encoding.TypedEncoder
	// FallbackToPlain forces a dictionary encoded column writer to
	// fallback to plain encoding, first flushing out any data it has
	// and then changing the encoder to use plain encoding from
	// here on out.
	//
	// Automatic size-limit fallback can select another encoding through
	// [parquet.WithDictionarySizeFallbackFor].
	//
	// Has no effect if the column is not currently dictionary encoded.
	FallbackToPlain()
	// PageStatistics returns the current page statistics for this
	// column writer. May be nil if stats are not enabled.
	PageStatistics() metadata.TypedStatistics
	// WriteDictIndices writes an arrow array of dictionary indices
	// to this column. This should only be called by pqarrow or
	// if you *really* know what you're doing.
	WriteDictIndices(arrow.Array, []int16, []int16) error

	LevelInfo() LevelInfo
	SetBitsBuffer(*memory.Buffer)
	HasBitsBuffer() bool

	GetBloomFilter() metadata.BloomFilterBuilder
}

func computeLevelInfo(descr *schema.Column) (info LevelInfo) {
	info.DefLevel = descr.MaxDefinitionLevel()
	info.RepLevel = descr.MaxRepetitionLevel()

	minSpacedDefLevel := descr.MaxDefinitionLevel()
	n := descr.SchemaNode()
	for n != nil && n.RepetitionType() != parquet.Repetitions.Repeated {
		if n.RepetitionType() == parquet.Repetitions.Optional {
			minSpacedDefLevel--
		}
		n = n.Parent()
	}
	info.RepeatedAncestorDefLevel = minSpacedDefLevel
	return
}

type columnWriter struct {
	metaData *metadata.ColumnChunkMetaDataBuilder
	descr    *schema.Column

	rowGroupOrdinal, columnOrdinal int

	// scratch buffer if validity bits need to be recalculated
	bitsBuffer *memory.Buffer
	levelInfo  LevelInfo
	pager      PageWriter
	hasDict    bool
	encoding   parquet.Encoding
	props      *parquet.WriterProperties
	defEncoder encoding.LevelEncoder
	repEncoder encoding.LevelEncoder
	mem        memory.Allocator

	pageStatistics  metadata.TypedStatistics
	chunkStatistics metadata.TypedStatistics
	dictStatsSeen   []uint64

	// geoStatistics holds the bounding box stats for GEOMETRY
	// columns, and is nil for all other columns. Since Geospatial
	// types have an UNKNOWN sort order, they never get typed
	// statistics and are stored separately from other statistics.
	// It is tracked once per column chunk (i.e. per row group), never per
	// page since Parquet format defines GeospatialStatistics only on
	// ColumnMetaData
	geoStatistics *metadata.GeoStatistics

	// countGeoNulls is set for GEOMETRY and GEOGRAPHY columns with
	// statistics enabled. Their sort order is undefined, so they have no
	// typed statistics, but the chunk still gets a Statistics block holding
	// only null_count (the spec forbids min/max for these types, but says
	// writers should still write null_count). Some readers, such as DuckDB,
	// ignore geospatial_statistics unless a Statistics block is present.
	countGeoNulls bool
	// geoNullCount is the number of null values written to this chunk,
	// counted from the definition levels when countGeoNulls is set.
	geoNullCount int64

	bloomFilter        metadata.BloomFilterBuilder
	dictBloomPopulated bool

	// total number of values stored in the current data page. this is the maximum
	// of the number of encoded def levels or encoded values. for
	// non-repeated, required columns, this is equal to the number of encoded
	// values. For repeated or optional values, there may be fewer data values
	// than levels, and this tells you how many encoded levels there are in that case
	numBufferedValues int64

	// total number of rows stored in the current data page. This may be larger
	// than numBufferedValues when writing a column with repeated values. This is
	// the number of rows written since the last time we flushed a page.
	numBufferedRows int

	// the total number of stored values in the current page. for repeated or optional
	// values. this number may be lower than numBuffered
	numDataValues int64

	// the number of levels in the current page below the maximum definition
	// level, which a V2 page header reports as num_nulls
	numBufferedNulls int64

	rowsWritten       int
	totalBytesWritten int64
	// records the current number of compressed bytes in a column
	totalCompressedBytes int64
	closed               bool
	writeErr             error
	fallbackToNonDict    bool
	dictPageWritten      bool
	// wroteDictIndices records that this chunk took dictionary indices from
	// an Arrow dictionary array. Those writes record no raw size, so the
	// first-page cost decision has nothing to compare and is skipped.
	wroteDictIndices bool

	pages []DataPage

	defLevelSink *encoding.PooledBufferWriter
	repLevelSink *encoding.PooledBufferWriter

	// Scratch for eagerly assembled pages. It retains the largest page until Close.
	uncompressedData bytes.Buffer
	compressedTemp   *bytes.Buffer

	currentEncoder encoding.TypedEncoder
}

func newColumnWriterBase(metaData *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties, traits encoding.EncoderTraits) columnWriter {
	ret := columnWriter{
		metaData:        metaData,
		descr:           metaData.Descr(),
		rowGroupOrdinal: -1,
		columnOrdinal:   -1,
		levelInfo:       computeLevelInfo(metaData.Descr()),
		pager:           pager,
		hasDict:         useDict,
		encoding:        enc,
		props:           props,
		mem:             props.Allocator(),
		defLevelSink:    encoding.NewPooledBufferWriter(0),
		repLevelSink:    encoding.NewPooledBufferWriter(0),
	}
	if pager.HasCompressor() {
		ret.compressedTemp = new(bytes.Buffer)
	}
	if props.StatisticsEnabledFor(ret.descr.Path()) && ret.descr.SortOrder() != schema.SortUNKNOWN {
		path := ret.descr.Path()
		maxStatsSize := int64(-1)
		if props.ColumnChunkBoundsObserver() == nil {
			truncateLen := props.StatsTruncateLengthFor(path)
			if ret.hasColumnIndex() {
				truncateLen = max(truncateLen, props.ColumnIndexTruncateLengthFor(path))
			}
			maxStatsSize = metadata.StatisticsCollectionLimit(ret.descr, props.MaxStatsSizeFor(path), truncateLen)
		}
		ret.pageStatistics = metadata.NewStatisticsWithSizeLimit(ret.descr, props.Allocator(), maxStatsSize)
		ret.chunkStatistics = metadata.NewStatisticsWithSizeLimit(ret.descr, props.Allocator(), maxStatsSize)
	}

	if props.StatisticsEnabledFor(ret.descr.Path()) && ret.descr.PhysicalType() == parquet.Types.ByteArray {
		switch ret.descr.LogicalType().(type) {
		case schema.GeometryLogicalType:
			ret.geoStatistics = metadata.NewGeoStatistics()
			ret.countGeoNulls = true
		case schema.GeographyLogicalType:
			ret.countGeoNulls = true
		}
	}

	ret.defEncoder.Init(parquet.Encodings.RLE, ret.descr.MaxDefinitionLevel(), ret.defLevelSink)
	ret.repEncoder.Init(parquet.Encodings.RLE, ret.descr.MaxRepetitionLevel(), ret.repLevelSink)

	ret.reset()

	ret.initBloomFilter()
	ret.currentEncoder = traits.Encoder(format.Encoding(enc), useDict, ret.descr, ret.mem)
	if alp, ok := ret.currentEncoder.(encoding.ALPEncoder); ok {
		// The writer properties have already validated the size.
		if err := alp.SetVectorSize(props.ALPVectorSizeFor(ret.descr.Path())); err != nil {
			panic(err)
		}
	}
	if useDict && ret.bloomFilter != nil {
		ret.currentEncoder.(encoding.DictEncoder).EnableDictionaryReferenceTracking()
	}
	return ret
}

func (w *columnWriter) CurrentEncoder() encoding.TypedEncoder    { return w.currentEncoder }
func (w *columnWriter) HasBitsBuffer() bool                      { return w.bitsBuffer != nil }
func (w *columnWriter) SetBitsBuffer(buf *memory.Buffer)         { w.bitsBuffer = buf }
func (w *columnWriter) PageStatistics() metadata.TypedStatistics { return w.pageStatistics }
func (w *columnWriter) LevelInfo() LevelInfo                     { return w.levelInfo }

func (w *columnWriter) Type() parquet.Type {
	return w.descr.PhysicalType()
}

func (w *columnWriter) Descr() *schema.Column {
	return w.descr
}

func (w *columnWriter) Properties() *parquet.WriterProperties {
	return w.props
}

func (w *columnWriter) TotalCompressedBytes() int64 {
	return w.totalCompressedBytes
}

func (w *columnWriter) TotalBytesWritten() int64 {
	bufferedPagesBytes := int64(0)
	for _, p := range w.pages {
		bufferedPagesBytes += int64(len(p.Data()))
	}

	return w.totalBytesWritten + bufferedPagesBytes
}

func (w *columnWriter) RowsWritten() int {
	return w.rowsWritten + w.numBufferedRows
}

func (w *columnWriter) WriteDataPage(page DataPage) error {
	written, err := w.pager.WriteDataPage(page)
	w.totalBytesWritten += written
	return w.recordError(err)
}

func (w *columnWriter) WriteDefinitionLevels(levels []int16) {
	if w.countGeoNulls {
		// every level below the max definition level is a null value, which
		// matches how typed statistics count nulls (levels minus values)
		maxDefLevel := w.descr.MaxDefinitionLevel()
		for _, v := range levels {
			if v < maxDefLevel {
				w.geoNullCount++
			}
		}
	}
	w.defEncoder.EncodeNoFlush(levels)
}

func (w *columnWriter) WriteRepetitionLevels(levels []int16) {
	w.repEncoder.EncodeNoFlush(levels)
}

func (w *columnWriter) reset() {
	w.defLevelSink.Reset(0)
	w.repLevelSink.Reset(0)

	if w.props.DataPageVersion() == parquet.DataPageV1 {
		// offset the buffers to make room to record the number of levels at the
		// beginning of each after we've encoded them with RLE
		if w.descr.MaxDefinitionLevel() > 0 {
			w.defLevelSink.SetOffset(arrow.Uint32SizeBytes)
		}
		if w.descr.MaxRepetitionLevel() > 0 {
			w.repLevelSink.SetOffset(arrow.Uint32SizeBytes)
		}
	}

	w.defEncoder.Reset(w.descr.MaxDefinitionLevel())
	w.repEncoder.Reset(w.descr.MaxRepetitionLevel())
}

func (w *columnWriter) concatBuffers(defLevelsSize, repLevelsSize int32, values []byte, wr io.Writer) {
	wr.Write(w.repLevelSink.Bytes()[:repLevelsSize])
	wr.Write(w.defLevelSink.Bytes()[:defLevelsSize])
	wr.Write(values)
}

var _ BufferedStatsProvider = (*columnWriter)(nil)

// EstimatedBufferedValueBytes returns the estimated encoded byte size of
// unflushed values buffered in the current encoder, or 0 when closed or empty.
func (w *columnWriter) EstimatedBufferedValueBytes() int64 {
	if w.closed || w.currentEncoder == nil || w.numBufferedValues == 0 {
		return 0
	}
	return w.currentEncoder.EstimatedDataEncodedSize()
}

// EstimatedBufferedStats returns the estimated byte breakdown of unflushed
// encoder data currently buffered in memory (excluding buffered pages), or
// zero when closed.
func (w *columnWriter) EstimatedBufferedStats() BufferedStats {
	if w.closed || w.currentEncoder == nil {
		return BufferedStats{}
	}
	var stats BufferedStats
	if w.numBufferedValues > 0 {
		stats.ValueBytes = w.currentEncoder.EstimatedDataEncodedSize()
		if w.descr.MaxDefinitionLevel() > 0 && w.defLevelSink != nil {
			stats.DefLevelBytes = int64(w.defLevelSink.Len())
		}
		if w.descr.MaxRepetitionLevel() > 0 && w.repLevelSink != nil {
			stats.RepLevelBytes = int64(w.repLevelSink.Len())
		}
	}
	if w.hasDict && !w.fallbackToNonDict && !w.dictPageWritten {
		if dictEnc, ok := w.currentEncoder.(encoding.DictEncoder); ok {
			stats.DictBytes = int64(dictEnc.DictEncodedSize())
		}
	}
	return stats
}

func (w *columnWriter) bufferedPageBytes() int64 {
	if w.closed {
		return 0
	}
	var total int64
	for _, p := range w.pages {
		total += int64(len(p.Data()))
	}
	if bw, ok := w.pager.(*bufferedPageWriter); ok && bw.inMemSink != nil {
		total += bw.inMemSink.Tell()
	}
	return total
}

// EstimatedBufferedBytes returns the estimated total bytes currently buffered
// in memory for this column, including buffered pages and unflushed encoder
// data, or 0 when closed.
func (w *columnWriter) EstimatedBufferedBytes() int64 {
	if w.closed {
		return 0
	}
	return w.bufferedPageBytes() + w.EstimatedBufferedStats().Total()
}

func (w *columnWriter) commitWrite(numLevels, numValues int64) {
	w.numBufferedValues += numLevels
	w.numDataValues += numValues
}

// Page and dictionary limits are checked only after a batch is encoded.
// Allow at least 4 MiB so the first dictionary cost check can see repeated
// large values, while keeping the existing 1 GiB safeguard for int32 page sizes.
func (w *columnWriter) binaryBatchByteLimit() int64 {
	return min(1<<30, max(4<<20, w.props.DataPageSize()))
}

func (w *columnWriter) checkPageSizeLimit() error {
	// While dictionary encoding is active we size pages by raw input bytes
	// instead of the RLE-indices' encoded size. Mirrors parquet-mr's
	// FallbackValuesWriter.getBufferedSize — it keeps dict pages roughly
	// the same raw-byte footprint as the PLAIN pages they'd otherwise be,
	// which also pulls the first-page compression check into the same
	// cadence parquet-mr uses and avoids committing dict pages that only
	// look cheap because their RLE indices are tiny.
	var bufferedSize int64
	if w.hasDict && !w.fallbackToNonDict {
		bufferedSize = w.currentEncoder.(encoding.DictEncoder).ObservedRawSize()
	} else {
		bufferedSize = w.currentEncoder.EstimatedDataEncodedSize()
	}
	if bufferedSize >= w.props.DataPageSize() {
		return w.FlushCurrentPage()
	}
	return nil
}

func (w *columnWriter) commitWriteAndCheckPageLimit(numLevels, numValues int64) error {
	w.commitWrite(numLevels, numValues)
	return w.checkPageSizeLimit()
}

// FlushCurrentPage keeps any failure (not only page writes) so a later Close
// cannot finish a chunk that is missing data.
func (w *columnWriter) FlushCurrentPage() error {
	return w.recordError(w.flushCurrentPage())
}

func (w *columnWriter) flushCurrentPage() error {
	if w.numBufferedValues == 0 {
		return nil
	}
	if err := w.decideDictionaryOnFirstPage(); err != nil {
		return err
	}

	var (
		defLevelsRLESize int32 = 0
		repLevelsRLESize int32 = 0
	)

	values, err := w.currentEncoder.FlushValues()
	if err != nil {
		return err
	}
	defer values.Release()

	isV1DataPage := w.props.DataPageVersion() == parquet.DataPageV1
	if w.descr.MaxDefinitionLevel() > 0 {
		w.defEncoder.Flush()
		w.defLevelSink.SetOffset(0)
		sz := w.defEncoder.Len()
		if isV1DataPage {
			sz += arrow.Uint32SizeBytes
			binary.LittleEndian.PutUint32(w.defLevelSink.Bytes(), uint32(w.defEncoder.Len()))
		}
		defLevelsRLESize = int32(sz)
	}

	if w.descr.MaxRepetitionLevel() > 0 {
		w.repEncoder.Flush()
		w.repLevelSink.SetOffset(0)
		if isV1DataPage {
			binary.LittleEndian.PutUint32(w.repLevelSink.Bytes(), uint32(w.repEncoder.Len()))
		}
		repLevelsRLESize = int32(w.repLevelSink.Len())
	}

	uncompressed64 := int64(defLevelsRLESize) + int64(repLevelsRLESize) + int64(values.Len())
	if uncompressed64 > math.MaxInt32 {
		return fmt.Errorf("parquet: uncompressed page size %d exceeds INT32_MAX (%d)",
			uncompressed64, int64(math.MaxInt32))
	}
	uncompressed := int32(uncompressed64)
	if isV1DataPage {
		err = w.buildDataPageV1(defLevelsRLESize, repLevelsRLESize, uncompressed, values.Bytes())
	} else {
		err = w.buildDataPageV2(defLevelsRLESize, repLevelsRLESize, uncompressed, values.Bytes())
	}

	w.reset()
	w.rowsWritten += w.numBufferedRows
	w.numBufferedValues, w.numDataValues, w.numBufferedRows, w.numBufferedNulls = 0, 0, 0, 0
	return err
}

func (w *columnWriter) buildDataPageV1(defLevelsRLESize, repLevelsRLESize, uncompressed int32, values []byte) error {
	// values is kept alive by flushCurrentPage's defer values.Release() until
	// after WriteDataPage returns (buffered pages copy before returning).
	uncompressedBytes := values
	if defLevelsRLESize != 0 || repLevelsRLESize != 0 {
		w.uncompressedData.Reset()
		w.uncompressedData.Grow(int(uncompressed))
		w.concatBuffers(defLevelsRLESize, repLevelsRLESize, values, &w.uncompressedData)
		uncompressedBytes = w.uncompressedData.Bytes()
	}

	pageStats, err := w.finalizePageStatistics()
	if err != nil {
		return err
	}

	var data []byte
	if w.pager.HasCompressor() {
		w.compressedTemp.Reset()
		data = w.pager.Compress(w.compressedTemp, uncompressedBytes)
	} else {
		data = uncompressedBytes
	}

	firstRowIndex := int64(w.rowsWritten)

	// write the page to sink eagerly if there's no dictionary or if dictionary encoding has fallen back
	if w.hasDict && !w.fallbackToNonDict {
		pageSlice := make([]byte, len(data))
		copy(pageSlice, data)
		page := NewDataPageV1WithConfig(memory.NewBufferBytes(pageSlice), parquet.Encodings.RLE, parquet.Encodings.RLE, DataPageConfig{
			Num:              int32(w.numBufferedValues),
			Encoding:         w.encoding,
			UncompressedSize: uncompressed,
			Stats:            pageStats,
			FirstRowIndex:    firstRowIndex,
		})
		w.totalCompressedBytes += int64(page.buf.Len()) // + size of Pageheader
		w.pages = append(w.pages, page)
	} else {
		w.totalCompressedBytes += int64(len(data))
		dp := NewDataPageV1WithConfig(memory.NewBufferBytes(data), parquet.Encodings.RLE, parquet.Encodings.RLE, DataPageConfig{
			Num:              int32(w.numBufferedValues),
			Encoding:         w.encoding,
			UncompressedSize: uncompressed,
			Stats:            pageStats,
			FirstRowIndex:    firstRowIndex,
		})
		defer dp.Release()
		return w.WriteDataPage(dp)
	}
	return nil
}

func (w *columnWriter) buildDataPageV2(defLevelsRLESize, repLevelsRLESize, uncompressed int32, values []byte) error {
	var data []byte
	if w.pager.HasCompressor() {
		w.compressedTemp.Reset()
		data = w.pager.Compress(w.compressedTemp, values)
	} else {
		data = values
	}

	// concatenate uncompressed levels and the possibly compressed values
	bufferedPage := w.hasDict && !w.fallbackToNonDict
	var combined []byte
	if defLevelsRLESize == 0 && repLevelsRLESize == 0 {
		if bufferedPage {
			combined = bytes.Clone(data)
		} else {
			// values is kept alive by flushCurrentPage's defer values.Release()
			// until after WriteDataPage returns.
			combined = data
		}
	} else {
		combinedSize := int(int64(defLevelsRLESize) + int64(repLevelsRLESize) + int64(len(data)))
		if bufferedPage {
			var owned bytes.Buffer
			owned.Grow(combinedSize)
			w.concatBuffers(defLevelsRLESize, repLevelsRLESize, data, &owned)
			combined = owned.Bytes()
		} else {
			w.uncompressedData.Reset()
			w.uncompressedData.Grow(combinedSize)
			w.concatBuffers(defLevelsRLESize, repLevelsRLESize, data, &w.uncompressedData)
			combined = w.uncompressedData.Bytes()
		}
	}

	pageStats, err := w.finalizePageStatistics()
	if err != nil {
		return err
	}

	numValues := int32(w.numBufferedValues)
	numRows := int32(w.numBufferedRows)
	nullCount := int32(w.numBufferedNulls)
	defLevelsByteLen := int32(defLevelsRLESize)
	repLevelsByteLen := int32(repLevelsRLESize)
	firstRowIndex := int64(w.rowsWritten)

	page := NewDataPageV2WithConfig(memory.NewBufferBytes(combined), nullCount, numRows, defLevelsByteLen, repLevelsByteLen,
		w.pager.HasCompressor(), DataPageConfig{
			Num:              numValues,
			Encoding:         w.encoding,
			UncompressedSize: uncompressed,
			Stats:            pageStats,
			FirstRowIndex:    firstRowIndex,
		})
	if bufferedPage {
		w.totalCompressedBytes += int64(page.buf.Len()) // + sizeof pageheader
		w.pages = append(w.pages, page)
	} else {
		w.totalCompressedBytes += int64(len(combined))
		defer page.Release()
		return w.WriteDataPage(page)
	}
	return nil
}

func (w *columnWriter) FlushBufferedDataPages() (err error) {
	if w.numBufferedValues > 0 {
		if err = w.FlushCurrentPage(); err != nil {
			return err
		}
	}
	return w.drainBufferedDataPages()
}

// drainBufferedDataPages writes out and releases any pages buffered while
// dictionary encoding was active. Unlike FlushBufferedDataPages, it does not
// touch the current encoder's unflushed values, so the caller can re-encode
// them as PLAIN during a dictionary fallback.
func (w *columnWriter) drainBufferedDataPages() (err error) {
	for i, p := range w.pages {
		defer p.Release()
		if err = w.WriteDataPage(p); err != nil {
			// To keep pages in consistent state,
			// remove the pages that will be released using above defer call.
			w.pages = w.pages[i+1:]
			return err
		}
	}
	w.pages = w.pages[:0]
	return
}

func (w *columnWriter) writeLevels(numValues int64, defLevels, repLevels []int16) int64 {
	toWrite := int64(0)
	maxDefLevel := w.descr.MaxDefinitionLevel()

	// if the field is required and non-repeated, no definition levels
	if defLevels != nil && maxDefLevel > 0 {
		for _, v := range defLevels[:numValues] {
			debug.Assert(v <= maxDefLevel, "columnwriter: invalid definition level")
			if v == maxDefLevel {
				toWrite++
			}
		}
		w.WriteDefinitionLevels(defLevels[:numValues])
		w.numBufferedNulls += numValues - toWrite
	} else {
		toWrite = numValues
	}

	if repLevels != nil && w.descr.MaxRepetitionLevel() > 0 {
		// a row could include more than one value
		//count the occasions where we start a new row
		for _, v := range repLevels[:numValues] {
			if v == 0 {
				w.numBufferedRows++
			}
		}

		w.WriteRepetitionLevels(repLevels[:numValues])
	} else {
		// each value is exactly 1 row
		w.numBufferedRows += int(numValues)
	}
	return toWrite
}

func (w *columnWriter) writeLevelsSpaced(numLevels int64, info batchWriteInfo, defLevels, repLevels []int16) {
	if w.descr.MaxDefinitionLevel() > 0 {
		w.numBufferedNulls += numLevels - info.batchNum
		w.WriteDefinitionLevels(defLevels[:numLevels])
	}

	if w.descr.MaxRepetitionLevel() > 0 {
		for _, v := range repLevels {
			if v == 0 {
				w.numBufferedRows++
			}
		}
		w.WriteRepetitionLevels(repLevels[:numLevels])
	} else {
		w.numBufferedRows += int(numLevels)
	}
}

func (w *columnWriter) WriteDictionaryPage() error {
	dictEncoder := w.currentEncoder.(encoding.DictEncoder)
	buffer := memory.NewResizableBuffer(w.mem)
	buffer.Resize(dictEncoder.DictEncodedSize())
	dictEncoder.WriteDict(buffer.Bytes())
	defer buffer.Release()
	if err := w.populateBloomFilterFromDictionary(dictEncoder, buffer.Bytes()); err != nil {
		return err
	}

	page := NewDictionaryPage(buffer, int32(dictEncoder.NumEntries()), w.props.DictionaryPageEncoding())
	written, err := w.pager.WriteDictionaryPage(page)
	w.totalBytesWritten += written
	w.dictPageWritten = err == nil
	return w.recordError(err)
}

func (w *columnWriter) populateBloomFilterFromEncoder(dictEncoder encoding.DictEncoder) error {
	if w.bloomFilter == nil || w.dictBloomPopulated {
		return nil
	}

	buffer := memory.NewResizableBuffer(w.mem)
	defer buffer.Release()
	buffer.Resize(dictEncoder.DictEncodedSize())
	dictEncoder.WriteDict(buffer.Bytes())
	return w.populateBloomFilterFromDictionary(dictEncoder, buffer.Bytes())
}

// populateBloomFilterFromDictionary hashes the PLAIN-encoded dictionary entries
// that are referenced by data pages. Repeated logical values therefore contribute
// one hash for the entire column chunk.
func (w *columnWriter) populateBloomFilterFromDictionary(dictEncoder encoding.DictEncoder, dictionary []byte) error {
	if w.bloomFilter == nil || w.dictBloomPopulated {
		return nil
	}

	referenced := dictEncoder.ReferencedDictionaryIndices()
	if len(referenced) == 0 {
		w.dictBloomPopulated = true
		return nil
	}

	hasher := w.bloomFilter.Hasher()
	insertFixedWidth := func(width int) error {
		for _, index := range referenced {
			start := int(index) * width
			end := start + width
			if index < 0 || start < 0 || end > len(dictionary) {
				return fmt.Errorf("parquet: referenced dictionary index %d out of bounds", index)
			}
			w.bloomFilter.InsertHash(hasher.Sum64(dictionary[start:end]))
		}
		return nil
	}

	var err error
	switch w.descr.PhysicalType() {
	case parquet.Types.Int32, parquet.Types.Float:
		err = insertFixedWidth(arrow.Int32SizeBytes)
	case parquet.Types.Int64, parquet.Types.Double:
		err = insertFixedWidth(arrow.Int64SizeBytes)
	case parquet.Types.Int96:
		err = insertFixedWidth(12)
	case parquet.Types.FixedLenByteArray:
		err = insertFixedWidth(w.descr.TypeLength())
	case parquet.Types.ByteArray:
		offset := 0
		for index := 0; index < dictEncoder.NumEntries(); index++ {
			if len(dictionary)-offset < arrow.Uint32SizeBytes {
				return fmt.Errorf("parquet: truncated byte-array dictionary length at index %d", index)
			}
			valueLen := int(binary.LittleEndian.Uint32(dictionary[offset:]))
			offset += arrow.Uint32SizeBytes
			if valueLen < 0 || valueLen > len(dictionary)-offset {
				return fmt.Errorf("parquet: truncated byte-array dictionary value at index %d", index)
			}
			if dictEncoder.DictionaryIndexReferenced(index) {
				w.bloomFilter.InsertHash(hasher.Sum64(dictionary[offset : offset+valueLen]))
			}
			offset += valueLen
		}
	default:
		err = fmt.Errorf("parquet: bloom filters are not supported for dictionary type %s", w.descr.PhysicalType())
	}
	if err != nil {
		return err
	}

	w.dictBloomPopulated = true
	return nil
}

type batchWriteInfo struct {
	batchNum  int64
	nullCount int64
}

func (b batchWriteInfo) numSpaced() int64 { return b.batchNum + b.nullCount }

// this will always update the three output params
// outValsToWrite, outSpacedValsToWrite, and NullCount. Additionally
// it will update the validity bitmap if required (i.e. if at least one
// level of nullable structs directly precede the leaf node)
func (w *columnWriter) maybeCalculateValidityBits(defLevels []int16, batchSize int64) (out batchWriteInfo) {
	if w.bitsBuffer == nil {
		if w.levelInfo.DefLevel == 0 {
			// in this case def levels should be null and we only
			// need to output counts which will always be equal to
			// the batch size passed in (max def level == 0 indicates
			// there cannot be repeated or null fields)
			out.batchNum = batchSize
			out.nullCount = 0
		} else {
			var (
				toWrite       int64
				spacedToWrite int64
			)
			for i := int64(0); i < batchSize; i++ {
				if defLevels[i] == w.levelInfo.DefLevel {
					toWrite++
				}
				if defLevels[i] >= w.levelInfo.RepeatedAncestorDefLevel {
					spacedToWrite++
				}
			}
			out.batchNum += toWrite
			out.nullCount = spacedToWrite - toWrite
		}
		return
	}

	// shrink to fit possible causes another allocation
	newBitmapSize := bitutil.BytesForBits(batchSize)
	if newBitmapSize != int64(w.bitsBuffer.Len()) {
		w.bitsBuffer.ResizeNoShrink(int(newBitmapSize))
	}

	io := ValidityBitmapInputOutput{
		ValidBits:      w.bitsBuffer.Bytes(),
		ReadUpperBound: batchSize,
	}
	DefLevelsToBitmap(defLevels[:batchSize], w.levelInfo, &io)
	out.batchNum = io.Read - io.NullCount
	out.nullCount = io.NullCount
	return
}

func (w *columnWriter) hasColumnIndex() bool {
	if p, ok := w.pager.(pageIndexState); ok {
		return p.hasColumnIndexBuilder()
	}
	return w.props.PageIndexEnabledFor(w.descr.Path())
}

func clampInt64ToInt(n int64) int {
	if n <= 0 {
		return 0
	}
	if n > int64(math.MaxInt) {
		return math.MaxInt
	}
	return int(n)
}

func (w *columnWriter) finalizePageStatistics() (metadata.EncodedStatistics, error) {
	if w.pageStatistics == nil {
		return metadata.EncodedStatistics{}, nil
	}
	path := w.descr.Path()
	truncateLen := w.props.StatsTruncateLengthFor(path)
	if w.hasColumnIndex() {
		truncateLen = w.props.ColumnIndexTruncateLengthFor(path)
	}
	pageStats, err := metadata.EncodeStatisticsWithTruncation(w.pageStatistics, clampInt64ToInt(truncateLen))
	if err != nil {
		return pageStats, err
	}
	pageStats.ApplyStatSizeLimits(clampInt64ToInt(w.props.MaxStatsSizeFor(path)))
	pageStats.Signed = schema.SortSIGNED == w.descr.SortOrder()
	w.chunkStatistics.Merge(w.pageStatistics)
	w.pageStatistics.Reset()
	clear(w.dictStatsSeen)
	return pageStats, nil
}

func (w *columnWriter) finalizeChunkStatistics() error {
	if w.chunkStatistics == nil || w.rowsWritten == 0 {
		return nil
	}
	path := w.descr.Path()
	truncateLen := clampInt64ToInt(w.props.StatsTruncateLengthFor(path))
	var (
		enc metadata.EncodedStatistics
		err error
	)
	if observe := w.props.ColumnChunkBoundsObserver(); observe != nil {
		// Observers receive the complete extrema before any truncation.
		enc, err = w.chunkStatistics.Encode()
		if err != nil {
			return err
		}
		if enc.HasMin && enc.HasMax {
			observe(parquet.ColumnChunkBounds{
				Path: w.descr.ColumnPath(), RowGroup: w.rowGroupOrdinal, Column: w.columnOrdinal,
				Min: enc.Min, Max: enc.Max,
			})
		}
		enc.Truncate(w.descr, truncateLen)
	} else {
		enc, err = metadata.EncodeStatisticsWithTruncation(w.chunkStatistics, truncateLen)
		if err != nil {
			return err
		}
	}
	enc.ApplyStatSizeLimits(clampInt64ToInt(w.props.MaxStatsSizeFor(path)))
	enc.Signed = schema.SortSIGNED == w.descr.SortOrder()
	if enc.IsSet() {
		w.metaData.SetStats(enc)
	}
	return nil
}

func (w *columnWriter) recordError(err error) error {
	if w.writeErr == nil {
		w.writeErr = err
	}
	return w.writeErr
}

func (w *columnWriter) flushPendingPages() error {
	// The first page may still be buffered here, and its dictionary decision
	// has to be made before the dictionary page is written.
	if w.numBufferedValues > 0 {
		if err := w.decideDictionaryOnFirstPage(); err != nil {
			return err
		}
	}
	if w.hasDict && !w.fallbackToNonDict && !w.dictPageWritten {
		if err := w.WriteDictionaryPage(); err != nil {
			return err
		}
	}
	return w.FlushBufferedDataPages()
}

func (w *columnWriter) flushPagesForClose() error {
	if w.closed || w.writeErr != nil {
		return w.writeErr
	}
	if err := w.flushPendingPages(); err != nil {
		return w.recordError(err)
	}
	return nil
}

func (w *columnWriter) Close() (err error) {
	if !w.closed {
		w.closed = true
		// release and reset everything even if a flush or the chunk
		// statistics handling fails
		defer func() {
			err = w.recordError(err)
			w.release()
		}()
		if w.writeErr != nil {
			return w.writeErr
		}

		if err = w.flushPendingPages(); err != nil {
			return err
		}

		if err = w.finalizeChunkStatistics(); err != nil {
			return err
		}
		if w.rowsWritten > 0 && w.countGeoNulls {
			// null_count only: min/max must not be written for a type whose
			// sort order is undefined
			var nullStats metadata.EncodedStatistics
			w.metaData.SetStats(*nullStats.SetNullCount(w.geoNullCount))
		}
		if w.rowsWritten > 0 && w.geoStatistics != nil {
			w.metaData.SetGeoStatistics(w.geoStatistics)
		}
		// Only advertise PLAIN_DICTIONARY / fallback encodings in the column
		// chunk's encoding list when a dictionary page was actually written.
		// When fallback discards the dictionary before any dict-encoded page
		// is flushed, the column contains only PLAIN data and the list should
		// reflect that unambiguously.
		advertiseDict := w.hasDict && w.dictPageWritten
		advertiseFallback := w.fallbackToNonDict && w.dictPageWritten
		err = w.pager.Close(advertiseDict, advertiseFallback)
		return err
	}
	return w.writeErr
}

// discard releases the writer's buffers without writing anything to the sink.
func (w *columnWriter) discard() {
	if w.closed {
		return
	}
	w.closed = true
	w.release()
}

func (w *columnWriter) release() {
	for _, p := range w.pages {
		p.Release()
	}
	w.pages = nil
	w.dictStatsSeen = nil
	if p, ok := w.pager.(interface{ release() }); ok {
		p.release()
	}
	w.uncompressedData = bytes.Buffer{}
	w.defLevelSink.Reset(0)
	w.repLevelSink.Reset(0)
	if w.bitsBuffer != nil {
		w.bitsBuffer.Release()
		w.bitsBuffer = nil
	}

	if w.currentEncoder != nil {
		w.currentEncoder.Release()
		w.currentEncoder = nil
	}
}

func (w *columnWriter) doBatches(total int64, repLevels []int16, action func(offset, batch int64)) {
	batchSize := w.props.WriteBatchSize()
	requiresRowAlignment := w.props.DataPageVersion() != parquet.DataPageV1 ||
		w.props.PageIndexEnabledFor(w.descr.Path())
	if !requiresRowAlignment || repLevels == nil || w.descr.MaxRepetitionLevel() == 0 {
		doBatches(total, batchSize, action)
		return
	}

	// if we get here that means we have repetition levels to write and we're writing
	// V2 data pages. since we check whether to flush after each batch we write
	// if we ensure all the batches begin and end on row boundaries we can avoid
	// complex logic inside of our flushing or batch writing functions.
	// the WriteBatch function recovers from panics so we can just panic here on a failure
	// and it'll get caught by the WriteBatch functions above it
	if int64(len(repLevels)) < total {
		// if we're writing repLevels there has to be at least enough in the slice
		// to write the total number that we're being asked to write
		panic("columnwriter: not enough repetition levels for batch to write")
	}

	// nothing to write: a non-nil but empty repLevels slice would index
	// repLevels[0] below and panic (recovered as an opaque error).
	if total == 0 {
		return
	}

	// drive the loop over exactly the number of levels we were asked to write.
	// a caller passing a repLevels slice longer than total must not spill the
	// extra levels into the column.
	repLevels = repLevels[:total]

	if repLevels[0] != 0 {
		panic("columnwriter: row-aligned batch writing must start at a row boundary")
	}

	// loop by batchSize, but make sure we're ending/starting each batch on a row boundary
	var (
		batchStart, batch int64
	)
	for batchStart = 0; batchStart+batchSize < int64(len(repLevels)); batchStart += batch {
		// batchStart <--> batch now begins and ends on a row boundary!
		batch = alignBatchToRowBoundary(repLevels, batchStart, batchSize)
		action(batchStart, batch)
	}
	// a grow-to-end alignment on an oversized final row can leave batchStart
	// already at len(repLevels); skip the trailing zero-length action.
	if batchStart < int64(len(repLevels)) {
		action(batchStart, int64(len(repLevels))-batchStart)
	}
}

func doBatches(total, batchSize int64, action func(offset, batch int64)) {
	numBatches := total / batchSize
	for i := int64(0); i < numBatches; i++ {
		action(i*batchSize, batchSize)
	}
	if total%batchSize > 0 {
		action(numBatches*batchSize, total%batchSize)
	}
}

// alignBatchToRowBoundary adjusts batch so that repLevels[offset+batch] lands on
// a row boundary (repetition level 0) or the end of the level slice. A repeated
// row must never span a row-aligned page boundary, so it first shrinks toward the
// previous boundary. If there is no boundary at or before the requested split -
// the current row is wider than batch - it grows forward to the next one so the
// whole row stays in a single batch and the caller keeps making progress rather
// than looping on a zero-length batch. offset must already sit on a boundary.
func alignBatchToRowBoundary(repLevels []int16, offset, batch int64) int64 {
	n := int64(len(repLevels))
	if offset+batch >= n {
		return batch
	}
	b := batch
	for b > 0 && repLevels[offset+b] != 0 {
		b--
	}
	if b > 0 {
		return b
	}
	for b = batch; offset+b < n && repLevels[offset+b] != 0; b++ {
	}
	return b
}

func levelSliceOrNil(rep []int16, offset, batch int64) []int16 {
	if rep == nil {
		return nil
	}
	return rep[offset : batch+offset]
}

// panicCause re-panics with the unwrapped cause of err (falling back to err
// itself), preserving the original panic value the deprecated spaced-write
// methods raised before they delegated to their *WithError variants.
func panicCause(err error) {
	if cause := errors.Unwrap(err); cause != nil {
		panic(cause)
	}
	panic(err)
}

//lint:ignore U1000 maybeReplaceValidity
func (w *columnWriter) maybeReplaceValidity(values arrow.Array, newNullCount int64) arrow.Array {
	if w.bitsBuffer == nil {
		values.Retain()
		return values
	}

	if len(values.Data().Buffers()) == 0 {
		values.Retain()
		return values
	}

	buffers := make([]*memory.Buffer, len(values.Data().Buffers()))
	copy(buffers, values.Data().Buffers())
	// bitsBuffer should already be the offset slice of the validity bits
	// we want so we don't need to manually slice the validity buffer
	buffers[0] = w.bitsBuffer

	if values.Data().Offset() > 0 {
		data := values.Data()
		elemSize := data.DataType().(arrow.FixedWidthDataType).Bytes()
		start := data.Offset() * elemSize
		end := start + data.Len()*elemSize
		buffers[1] = memory.NewBufferBytes(data.Buffers()[1].Bytes()[start:end])
	}

	data := array.NewData(values.DataType(), values.Len(), buffers, nil, int(newNullCount), 0)
	defer data.Release()
	return array.MakeFromData(data)
}

func (w *columnWriter) initBloomFilter() {
	path := w.descr.Path()
	if !w.props.BloomFilterEnabledFor(path) {
		return
	}

	maxFilterBytes := w.props.MaxBloomFilterBytes()
	ndv := w.props.BloomFilterNDVFor(path)
	fpp := w.props.BloomFilterFPPFor(path)
	// if user specified the column NDV, we can construct the bloom filter for it
	if ndv > 0 {
		w.bloomFilter = metadata.NewBloomFilterFromNDVAndFPP(uint32(ndv), fpp, maxFilterBytes, w.mem)
	} else if w.props.AdaptiveBloomFilterEnabledFor(path) {
		numCandidates := w.props.BloomFilterCandidatesFor(path)
		// construct adaptive bloom filter writer
		w.bloomFilter = metadata.NewAdaptiveBlockSplitBloomFilter(uint32(maxFilterBytes), numCandidates, fpp, w.descr, w.mem)
	} else {
		// construct a bloom filter using the max size
		w.bloomFilter = metadata.NewBloomFilter(uint32(maxFilterBytes), uint32(maxFilterBytes), w.mem)
	}
}

func (w *columnWriter) GetBloomFilter() metadata.BloomFilterBuilder {
	return w.bloomFilter
}
