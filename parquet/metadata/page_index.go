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

package metadata

import (
	"fmt"
	"io"
	"math"
	"runtime"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	shared_utils "github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/thrift"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

// BoundaryOrder identifies whether the min and max values are ordered and
// if so, which direction it is stored in.
type BoundaryOrder = format.BoundaryOrder

const (
	Unordered  BoundaryOrder = format.BoundaryOrder_UNORDERED
	Ascending  BoundaryOrder = format.BoundaryOrder_ASCENDING
	Descending BoundaryOrder = format.BoundaryOrder_DESCENDING
)

// ColumnIndex is an interface for reading optional statistics for
// each data page of a column chunk. Along with the OffsetIndex this
// forms the PageIndex for a column chunk.
type ColumnIndex interface {
	// GetNullPages returns a list of bools to determine the validity of the
	// corresponding min/max values. If the value is true, then that page
	// contains only null values.
	GetNullPages() []bool
	// IsSetNullCounts returns true if the null counts are set.
	IsSetNullCounts() bool
	// GetNullCounts returns the number of null values in each page. This is
	// only valid if IsSetNullCounts returns true.
	GetNullCounts() []int64
	// GetBoundaryOrder returns if the min/max values are ordered and if so,
	// what direction.
	GetBoundaryOrder() BoundaryOrder
	// GetMinValues returns the encoded minimum value for each page
	GetMinValues() [][]byte
	// GetMaxValues returns the encoded max value for each page
	GetMaxValues() [][]byte

	GetRepetitionLevelHistograms() []int64
	GetDefinitionLevelHistograms() []int64
}

// TypedColumnIndex expands the ColumnIndex interface to provide a
// type-safe accessor for the min/max values.
type TypedColumnIndex[T parquet.ColumnTypes] struct {
	ColumnIndex

	minvals            []T
	maxvals            []T
	nonNullPageIndices []int32
}

type typedDecoder[T parquet.ColumnTypes] interface {
	encoding.TypedDecoder
	Decode([]T) (int, error)
	DecodeSpaced([]T, int, []byte, int64) (int, error)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func mustArg[T any](val T, err error) T {
	must(err)
	return val
}

// NewColumnIndex uses the thrift serialized bytes to deserialize a column index, optionally decrypting it.
//
// The column descriptor is used to determine the physical type of the column to create a proper
// TypedColumnIndex.
func NewColumnIndex(descr *schema.Column, serializedIndex []byte, props *parquet.ReaderProperties, decryptor encryption.Decryptor) ColumnIndex {
	if decryptor != nil {
		serializedIndex = mustArg(decryptor.Decrypt(serializedIndex))
	}

	var colidx format.ColumnIndex
	if _, err := thrift.DeserializeThrift(&colidx, serializedIndex); err != nil {
		panic(err)
	}

	switch descr.PhysicalType() {
	case parquet.Types.Boolean:
		return newTypedColumnIndex[bool](descr, &colidx)
	case parquet.Types.Int32:
		return newTypedColumnIndex[int32](descr, &colidx)
	case parquet.Types.Int64:
		return newTypedColumnIndex[int64](descr, &colidx)
	case parquet.Types.Int96:
		return newTypedColumnIndex[parquet.Int96](descr, &colidx)
	case parquet.Types.Float:
		return newTypedColumnIndex[float32](descr, &colidx)
	case parquet.Types.Double:
		return newTypedColumnIndex[float64](descr, &colidx)
	case parquet.Types.ByteArray:
		return newTypedColumnIndex[parquet.ByteArray](descr, &colidx)
	case parquet.Types.FixedLenByteArray:
		return newTypedColumnIndex[parquet.FixedLenByteArray](descr, &colidx)
	}

	panic("unreachable: cannot make columnindex of unknown type")
}

func getDecoder[T parquet.ColumnTypes](descr *schema.Column) func([]byte) T {
	switch descr.PhysicalType() {
	case parquet.Types.ByteArray:
		var f any = func(data []byte) parquet.ByteArray {
			return parquet.ByteArray(data)
		}
		return f.(func([]byte) T)
	case parquet.Types.FixedLenByteArray:
		var f any = func(data []byte) parquet.FixedLenByteArray {
			return parquet.FixedLenByteArray(data)
		}
		return f.(func([]byte) T)
	default:
		decoder := encoding.NewDecoder(descr.PhysicalType(), parquet.Encodings.Plain, descr, nil).(typedDecoder[T])
		var buf [1]T
		return func(data []byte) T {
			must(decoder.SetData(1, data))
			mustArg(decoder.Decode(buf[:]))
			return buf[0]
		}
	}
}

func newTypedColumnIndex[T parquet.ColumnTypes](descr *schema.Column, colIdx *format.ColumnIndex) *TypedColumnIndex[T] {
	numPages := len(colIdx.NullPages)
	if numPages >= math.MaxInt32 ||
		len(colIdx.MinValues) != numPages ||
		len(colIdx.MaxValues) != numPages ||
		(colIdx.IsSetNullCounts() && len(colIdx.NullCounts) != numPages) {
		panic("invalid column index")
	}

	numNonNullPages := 0
	for _, page := range colIdx.NullPages {
		if !page {
			numNonNullPages++
		}
	}
	debug.Assert(numNonNullPages <= numPages, "invalid column index")

	minvals, maxvals := make([]T, numPages), make([]T, numPages)
	nonNullPageIndices := make([]int32, 0, numNonNullPages)

	dec := getDecoder[T](descr)
	for i := 0; i < numPages; i++ {
		if !colIdx.NullPages[i] {
			nonNullPageIndices = append(nonNullPageIndices, int32(i))
			minvals[i] = dec(colIdx.MinValues[i])
			maxvals[i] = dec(colIdx.MaxValues[i])
		}
	}
	debug.Assert(len(nonNullPageIndices) == numNonNullPages, "invalid column index")

	return &TypedColumnIndex[T]{
		ColumnIndex:        colIdx,
		minvals:            minvals,
		maxvals:            maxvals,
		nonNullPageIndices: nonNullPageIndices,
	}
}

func (idx *TypedColumnIndex[T]) MinValues() []T {
	return idx.minvals
}

func (idx *TypedColumnIndex[T]) MaxValues() []T {
	return idx.maxvals
}

func (idx *TypedColumnIndex[T]) NonNullPageIndices() []int32 {
	return idx.nonNullPageIndices
}

type (
	// PageLocation describes where in a file a particular page can be found,
	// along with the index within the rowgroup of the first row in the page
	PageLocation       = format.PageLocation
	PageIndexSelection struct {
		// specifies whether to read the column index
		ColumnIndex bool
		// specifies whether to read the offset index
		OffsetIndex bool
	}
)

// OffsetIndex forms the page index alongside a ColumnIndex,
// the OffsetIndex may be present even if a ColumnIndex is not.
type OffsetIndex interface {
	GetPageLocations() []*PageLocation
	GetUnencodedByteArrayDataBytes() []int64
}

func (p PageIndexSelection) String() string {
	return fmt.Sprintf("PageIndexSelection{column_index = %t, offset_index = %t}",
		p.ColumnIndex, p.OffsetIndex)
}

// NewOffsetIndex constructs an OffsetIndex object from the thrift serialized bytes,
// optionally decrypting it if it was encrypted.
func NewOffsetIndex(serializedIndex []byte, _ *parquet.ReaderProperties, decryptor encryption.Decryptor) OffsetIndex {
	if decryptor != nil {
		serializedIndex = mustArg(decryptor.Decrypt(serializedIndex))
	}

	var offsetIndex format.OffsetIndex
	if _, err := thrift.DeserializeThrift(&offsetIndex, serializedIndex); err != nil {
		panic(err)
	}

	return &offsetIndex
}

// recoverIndexDecodeError turns a panic from decoding a page index into an
// ErrInvalid error. Runtime errors are bugs rather than bad input, so they
// panic again. It must be deferred directly.
func recoverIndexDecodeError(err *error, what string) {
	recovered := recover()
	if recovered == nil {
		return
	}
	if _, ok := recovered.(runtime.Error); ok {
		panic(recovered)
	}
	*err = fmt.Errorf("%w: %w", arrow.ErrInvalid,
		shared_utils.FormatRecoveredError(what, recovered))
}

func deserializeColumnIndex(descr *schema.Column, serializedIndex []byte, props *parquet.ReaderProperties) (idx ColumnIndex, err error) {
	defer recoverIndexDecodeError(&err, "invalid column index")
	return NewColumnIndex(descr, serializedIndex, props, nil), nil
}

func deserializeOffsetIndex(serializedIndex []byte, props *parquet.ReaderProperties) (idx OffsetIndex, err error) {
	defer recoverIndexDecodeError(&err, "invalid offset index")
	return NewOffsetIndex(serializedIndex, props, nil), nil
}

type readRange struct {
	Offset, Length int64
}

func (r readRange) Contains(other readRange) bool {
	return r.Offset <= other.Offset && other.Offset+other.Length <= r.Offset+r.Length
}

func checkReadRange(loc IndexLocation, idxRange *readRange, rgOrdinal int32) error {
	if idxRange == nil {
		return fmt.Errorf("%w: missing page index read range of row group %d, it may not exist or has not been requested",
			arrow.ErrInvalid, rgOrdinal)
	}

	// coalesced read range is invalid
	if idxRange.Offset < 0 || idxRange.Length <= 0 {
		return fmt.Errorf("%w: invalid page index read range: offset %d, length %d",
			arrow.ErrInvalid, idxRange.Offset, idxRange.Length)
	}

	if loc.Offset < 0 || loc.Length <= 0 {
		return fmt.Errorf("%w: invalid page index location: offset %d, length %d",
			arrow.ErrInvalid, loc.Offset, loc.Length)
	}

	if loc.Offset < idxRange.Offset || loc.Offset+int64(loc.Length) > idxRange.Offset+idxRange.Length {
		return fmt.Errorf("%w: Page index location [offset:%d,length:%d] is out of range from previous WillNeed request [offset:%d,length:%d], row group: %d",
			arrow.ErrInvalid, loc.Offset, loc.Length, idxRange.Offset, idxRange.Length, rgOrdinal)
	}

	return nil
}

type rgIndexReadRange struct {
	ColIndex, OffsetIndex *readRange
}

type columnIndexCacheKey struct {
	offset   int64
	column   int32
	length   int32
	physType parquet.Type
}

type offsetIndexCacheKey struct {
	offset int64
	column int32
	length int32
}

type rgPageIndexCache struct {
	colIndexes    map[columnIndexCacheKey]ColumnIndex
	offsetIndexes map[offsetIndexCacheKey]OffsetIndex
}

// PageIndexCache caches parsed unencrypted ColumnIndex and OffsetIndex values
// for a single immutable Parquet file so they can be reused across RowGroup
// calls and reopened file.Reader instances. Callers must use a fresh cache if
// the underlying file contents change.
//
// PageIndexCache is safe for concurrent use by multiple goroutines. Callers
// must not mutate ColumnIndex or OffsetIndex values returned from readers
// backed by a PageIndexCache. The zero value is ready to use.
type PageIndexCache struct {
	mu         sync.RWMutex
	byRowGroup map[int32]*rgPageIndexCache
}

// NewPageIndexCache returns an empty PageIndexCache for a single immutable Parquet file.
func NewPageIndexCache() *PageIndexCache {
	return &PageIndexCache{}
}

func (c *PageIndexCache) rowGroupLocked(rgOrdinal int32) *rgPageIndexCache {
	if c.byRowGroup == nil {
		c.byRowGroup = make(map[int32]*rgPageIndexCache)
	}
	rg := c.byRowGroup[rgOrdinal]
	if rg == nil {
		rg = &rgPageIndexCache{}
		c.byRowGroup[rgOrdinal] = rg
	}
	return rg
}

func (c *PageIndexCache) getColumnIndex(rgOrdinal int32, key columnIndexCacheKey) (ColumnIndex, bool) {
	c.mu.RLock()
	var (
		idx ColumnIndex
		ok  bool
	)
	if rg := c.byRowGroup[rgOrdinal]; rg != nil {
		idx, ok = rg.colIndexes[key]
	}
	c.mu.RUnlock()
	return idx, ok
}

func (c *PageIndexCache) putColumnIndex(rgOrdinal int32, key columnIndexCacheKey, idx ColumnIndex) {
	c.mu.Lock()
	rg := c.rowGroupLocked(rgOrdinal)
	if rg.colIndexes == nil {
		rg.colIndexes = make(map[columnIndexCacheKey]ColumnIndex)
	}
	rg.colIndexes[key] = idx
	c.mu.Unlock()
}

func (c *PageIndexCache) getOffsetIndex(rgOrdinal int32, key offsetIndexCacheKey) (OffsetIndex, bool) {
	c.mu.RLock()
	var (
		idx OffsetIndex
		ok  bool
	)
	if rg := c.byRowGroup[rgOrdinal]; rg != nil {
		idx, ok = rg.offsetIndexes[key]
	}
	c.mu.RUnlock()
	return idx, ok
}

func (c *PageIndexCache) putOffsetIndex(rgOrdinal int32, key offsetIndexCacheKey, idx OffsetIndex) {
	c.mu.Lock()
	rg := c.rowGroupLocked(rgOrdinal)
	if rg.offsetIndexes == nil {
		rg.offsetIndexes = make(map[offsetIndexCacheKey]OffsetIndex)
	}
	rg.offsetIndexes[key] = idx
	c.mu.Unlock()
}

func (c *PageIndexCache) evictRowGroups(rgIndices []int32) {
	c.mu.Lock()
	if len(c.byRowGroup) > 0 {
		for _, rg := range rgIndices {
			delete(c.byRowGroup, rg)
		}
	}
	c.mu.Unlock()
}

// RowGroupPageIndexReader is a read-only object for retrieving column and offset
// indexes for a given row group.
type RowGroupPageIndexReader struct {
	input            parquet.ReaderAtSeeker
	rowGroupMetadata *RowGroupMetaData
	props            *parquet.ReaderProperties
	rgOrdinal        int32
	idxReadRange     rgIndexReadRange
	fileDecryptor    encryption.FileDecryptor
	cache            *PageIndexCache

	// buffers to hold raw bytes of page index
	// will be lazily set when the corresponding page index is accessed
	colIndexBuffer, offsetIndexBuffer []byte
	colIndexes                        map[int]ColumnIndex
	offsetIndices                     map[int]OffsetIndex
	mx                                sync.Mutex
}

func (r *RowGroupPageIndexReader) canCacheColumn(i int) bool {
	return r.cache != nil && r.fileDecryptor == nil && !r.rowGroupMetadata.rowGroup.Columns[i].IsSetCryptoMetadata()
}

func (r *RowGroupPageIndexReader) readSerializedIndex(i int, loc IndexLocation, idxRange *readRange, buf *[]byte, module int8, label string) ([]byte, error) {
	colChunk, err := r.rowGroupMetadata.ColumnChunk(i)
	if err != nil {
		return nil, err
	}

	if *buf == nil {
		raw := make([]byte, idxRange.Length)
		if _, err := r.input.ReadAt(raw, idxRange.Offset); err != nil {
			return nil, err
		}
		*buf = raw
	}

	bufferOffset := loc.Offset - idxRange.Offset
	decryptor, err := encryption.GetColumnMetaDecryptor(colChunk.CryptoMetadata(), r.fileDecryptor)
	if err != nil {
		return nil, err
	}

	serializedIndex := (*buf)[bufferOffset : bufferOffset+int64(loc.Length)]
	if decryptor != nil {
		encryption.UpdateDecryptor(decryptor, int16(r.rgOrdinal), int16(i), module)
		decrypted, err := decryptor.Decrypt(serializedIndex)
		if err != nil {
			*buf = nil
			return nil, fmt.Errorf("decrypting %s: %w", label, err)
		}
		return decrypted, nil
	}
	return serializedIndex, nil
}

func (r *RowGroupPageIndexReader) GetColumnIndex(i int) (ColumnIndex, error) {
	if i < 0 || i >= r.rowGroupMetadata.NumColumns() {
		return nil, fmt.Errorf("%w: invalid column index at column ordinal %d",
			arrow.ErrInvalid, i)
	}

	colIndexLocation, ok := r.rowGroupMetadata.ColumnIndexLocation(i)
	if !ok {
		return nil, nil
	}

	if err := checkReadRange(colIndexLocation, r.idxReadRange.ColIndex, r.rgOrdinal); err != nil {
		return nil, err
	}

	var (
		cacheKey columnIndexCacheKey
		useCache = r.canCacheColumn(i)
	)
	if useCache {
		cacheKey = columnIndexCacheKey{
			offset:   colIndexLocation.Offset,
			column:   int32(i),
			length:   colIndexLocation.Length,
			physType: r.rowGroupMetadata.Schema.Column(i).PhysicalType(),
		}
		if idx, ok := r.cache.getColumnIndex(r.rgOrdinal, cacheKey); ok {
			return idx, nil
		}
	}

	r.mx.Lock()
	defer r.mx.Unlock()

	if useCache {
		if idx, ok := r.cache.getColumnIndex(r.rgOrdinal, cacheKey); ok {
			return idx, nil
		}
	} else if idx, ok := r.colIndexes[i]; ok {
		return idx, nil
	}

	serializedIndex, err := r.readSerializedIndex(i, colIndexLocation, r.idxReadRange.ColIndex, &r.colIndexBuffer, encryption.ColumnIndexModule, "column index")
	if err != nil {
		return nil, err
	}

	idx, err := deserializeColumnIndex(r.rowGroupMetadata.Schema.Column(i), serializedIndex, r.props)
	if err != nil {
		r.colIndexBuffer = nil
		return nil, err
	}
	if useCache {
		r.cache.putColumnIndex(r.rgOrdinal, cacheKey, idx)
	} else {
		if r.colIndexes == nil {
			r.colIndexes = make(map[int]ColumnIndex)
		}
		r.colIndexes[i] = idx
	}
	return idx, nil
}

func (r *RowGroupPageIndexReader) GetOffsetIndex(i int) (OffsetIndex, error) {
	if i < 0 || i >= r.rowGroupMetadata.NumColumns() {
		return nil, fmt.Errorf("%w: invalid column index at column ordinal %d",
			arrow.ErrInvalid, i)
	}

	offsetIndexLocation, ok := r.rowGroupMetadata.OffsetIndexLocation(i)
	if !ok {
		return nil, nil
	}

	if err := checkReadRange(offsetIndexLocation, r.idxReadRange.OffsetIndex, r.rgOrdinal); err != nil {
		return nil, err
	}

	var (
		cacheKey offsetIndexCacheKey
		useCache = r.canCacheColumn(i)
	)
	if useCache {
		cacheKey = offsetIndexCacheKey{
			offset: offsetIndexLocation.Offset,
			column: int32(i),
			length: offsetIndexLocation.Length,
		}
		if idx, ok := r.cache.getOffsetIndex(r.rgOrdinal, cacheKey); ok {
			return idx, nil
		}
	}

	r.mx.Lock()
	defer r.mx.Unlock()

	if useCache {
		if idx, ok := r.cache.getOffsetIndex(r.rgOrdinal, cacheKey); ok {
			return idx, nil
		}
	} else if idx, ok := r.offsetIndices[i]; ok {
		return idx, nil
	}

	serializedIndex, err := r.readSerializedIndex(i, offsetIndexLocation, r.idxReadRange.OffsetIndex, &r.offsetIndexBuffer, encryption.OffsetIndexModule, "offset index")
	if err != nil {
		return nil, err
	}

	oidx, err := deserializeOffsetIndex(serializedIndex, r.props)
	if err != nil {
		r.offsetIndexBuffer = nil
		return nil, err
	}
	if useCache {
		r.cache.putOffsetIndex(r.rgOrdinal, cacheKey, oidx)
	} else {
		if r.offsetIndices == nil {
			r.offsetIndices = make(map[int]OffsetIndex)
		}
		r.offsetIndices[i] = oidx
	}
	return oidx, nil
}

type cachedReadRange struct {
	rgMeta *RowGroupMetaData
	rng    rgIndexReadRange
}

// PageIndexReader is a read-only object for retrieving the Column and Offset indexes
// for a particular parquet file.
//
// For unencrypted files, PageIndexReader caches parsed ColumnIndex and OffsetIndex
// values by default across RowGroup calls, bounded by the file's page indexes.
// Callers must not mutate returned ColumnIndex or OffsetIndex values or slices
// returned by their accessors. When Cache is nil, cached entries are released per
// row group with WillNotNeed or once the reader and its RowGroupPageIndexReader
// instances are discarded; file.Reader.Close does not clear them.
type PageIndexReader struct {
	Input        parquet.ReaderAtSeeker
	FileMetadata *FileMetaData
	Props        *parquet.ReaderProperties
	Decryptor    encryption.FileDecryptor
	// Cache optionally stores parsed unencrypted page indexes for reuse across
	// Reader opens of the same immutable Parquet file. Callers must use a fresh
	// cache if the underlying file contents change.
	Cache *PageIndexCache

	mu sync.RWMutex
	// coalesced read ranges of page index of row groups that have
	// been suggested by WillNeed(). key is the row group ordinal
	idxReadRanges map[int32]rgIndexReadRange
	defaultRanges map[int32]cachedReadRange
	localCache    PageIndexCache
}

func (r *PageIndexReader) canCache() bool {
	return r.Decryptor == nil && r.FileMetadata.FileDecryptor == nil && !r.FileMetadata.IsSetEncryptionAlgorithm()
}

func (r *PageIndexReader) activeCache() *PageIndexCache {
	if !r.canCache() {
		return nil
	}
	if r.Cache != nil {
		return r.Cache
	}
	return &r.localCache
}

func determinePageIndexRangesInRowGroup(rgMeta *RowGroupMetaData, cols []int32) (rng rgIndexReadRange, err error) {
	ciStart, oiStart := int64(math.MaxInt64), int64(math.MaxInt64)
	ciEnd, oiEnd := int64(-1), int64(-1)

	mergeRange := func(idxLocation *IndexLocation, start, end *int64) error {
		if idxLocation == nil {
			return nil
		}

		indexEnd, ok := shared_utils.Add(idxLocation.Offset, int64(idxLocation.Length))
		if idxLocation.Offset < 0 || idxLocation.Length <= 0 || !ok {
			return fmt.Errorf("%w: invalid page index location: offset %d length %d",
				arrow.ErrIndex, idxLocation.Offset, idxLocation.Length)
		}
		*start = min(*start, idxLocation.Offset)
		*end = max(*end, indexEnd)
		return nil
	}

	mergeCol := func(i int) error {
		if i < 0 || i >= rgMeta.NumColumns() {
			return fmt.Errorf("%w: invalid column ordinal %d", arrow.ErrIndex, i)
		}

		if colIdx, ok := rgMeta.ColumnIndexLocation(i); ok {
			if err := mergeRange(&colIdx, &ciStart, &ciEnd); err != nil {
				return err
			}
		}

		if offsetIdx, ok := rgMeta.OffsetIndexLocation(i); ok {
			if err := mergeRange(&offsetIdx, &oiStart, &oiEnd); err != nil {
				return err
			}
		}
		return nil
	}

	if len(cols) == 0 {
		for i := range rgMeta.NumColumns() {
			if err = mergeCol(i); err != nil {
				return
			}
		}
	} else {
		for _, i := range cols {
			if err = mergeCol(int(i)); err != nil {
				return
			}
		}
	}

	if ciEnd != -1 {
		rng.ColIndex = &readRange{Offset: ciStart, Length: ciEnd - ciStart}
	}

	if oiEnd != -1 {
		rng.OffsetIndex = &readRange{Offset: oiStart, Length: oiEnd - oiStart}
	}
	return
}

func (r *PageIndexReader) RowGroup(i int) (*RowGroupPageIndexReader, error) {
	if i < 0 || i >= r.FileMetadata.NumRowGroups() {
		return nil, fmt.Errorf("%w: invalid row group ordinal %d", arrow.ErrInvalid, i)
	}

	rgOrdinal := int32(i)
	rgmeta := r.FileMetadata.RowGroup(i)

	r.mu.RLock()
	idxReadRange, hasRange := r.idxReadRanges[rgOrdinal]
	if !hasRange {
		if cached, ok := r.defaultRanges[rgOrdinal]; ok && cached.rgMeta == rgmeta {
			idxReadRange = cached.rng
			hasRange = true
		}
	}
	r.mu.RUnlock()

	if !hasRange {
		var err error
		if idxReadRange, err = determinePageIndexRangesInRowGroup(rgmeta, nil); err != nil {
			return nil, err
		}
		if r.canCache() {
			r.mu.Lock()
			if r.defaultRanges == nil {
				r.defaultRanges = make(map[int32]cachedReadRange)
			}
			r.defaultRanges[rgOrdinal] = cachedReadRange{rgMeta: rgmeta, rng: idxReadRange}
			r.mu.Unlock()
		}
	}

	if idxReadRange.ColIndex == nil && idxReadRange.OffsetIndex == nil {
		return nil, nil
	}

	return &RowGroupPageIndexReader{
		input:            r.Input,
		rowGroupMetadata: rgmeta,
		props:            r.Props,
		rgOrdinal:        rgOrdinal,
		idxReadRange:     idxReadRange,
		fileDecryptor:    r.Decryptor,
		cache:            r.activeCache(),
	}, nil
}

func (r *PageIndexReader) WillNeed(rgIndices, colIndices []int32, selection PageIndexSelection) error {
	for _, ordinal := range rgIndices {
		if ordinal < 0 || int(ordinal) >= r.FileMetadata.NumRowGroups() {
			return fmt.Errorf("%w: row group ordinal %d out of range", arrow.ErrIndex, ordinal)
		}
	}

	ranges := make(map[int32]rgIndexReadRange, len(rgIndices))
	for _, ordinal := range rgIndices {
		readRange, err := determinePageIndexRangesInRowGroup(r.FileMetadata.RowGroup(int(ordinal)), colIndices)
		if err != nil {
			return err
		}

		if !selection.ColumnIndex || readRange.ColIndex == nil {
			// mark column index as not requested
			readRange.ColIndex = nil
		}

		if !selection.OffsetIndex || readRange.OffsetIndex == nil {
			// mark offset index as not requested
			readRange.OffsetIndex = nil
		}
		ranges[int32(ordinal)] = readRange
	}

	r.mu.Lock()
	if r.idxReadRanges == nil {
		r.idxReadRanges = make(map[int32]rgIndexReadRange)
	}
	for ordinal, readRange := range ranges {
		r.idxReadRanges[ordinal] = readRange
	}
	r.mu.Unlock()
	// TODO: possibly use read ranges to prefetch data of the input
	return nil
}

// WillNotNeed advises that page indexes for rgIndices are not needed, clearing
// any WillNeed selections and cached local entries for those row groups while
// leaving an explicit external Cache unchanged.
func (r *PageIndexReader) WillNotNeed(rgIndices []int32) {
	if len(rgIndices) == 0 {
		return
	}
	r.mu.Lock()
	for _, i := range rgIndices {
		delete(r.idxReadRanges, i)
		delete(r.defaultRanges, i)
	}
	r.mu.Unlock()
	r.localCache.evictRowGroups(rgIndices)
}

type builderState int8

const (
	stateCreated builderState = iota
	stateStarted
	stateFinished
	stateDiscarded
)

// ColumnIndexBuilder is an interface for constructing column indexes,
// with the concrete implementations being fully typed.
type ColumnIndexBuilder interface {
	AddPage(stats *EncodedStatistics) error
	Finish() error
	WriteTo(w io.Writer, encryptor encryption.Encryptor) (int, error)
	Build() ColumnIndex
}

type columnIndexBuilder[T parquet.ColumnTypes] struct {
	descr              *schema.Column
	colIndex           format.ColumnIndex
	nonNullPageIndices []int64
	state              builderState
}

// NewColumnIndexBuilder creates a new typed ColumnIndexBuilder for the given column descriptor.
func NewColumnIndexBuilder(descr *schema.Column) ColumnIndexBuilder {
	switch descr.PhysicalType() {
	case parquet.Types.Boolean:
		return newColumnIndexBuilder[bool](descr)
	case parquet.Types.Int32:
		return newColumnIndexBuilder[int32](descr)
	case parquet.Types.Int64:
		return newColumnIndexBuilder[int64](descr)
	case parquet.Types.Int96:
		return newColumnIndexBuilder[parquet.Int96](descr)
	case parquet.Types.Float:
		return newColumnIndexBuilder[float32](descr)
	case parquet.Types.Double:
		return newColumnIndexBuilder[float64](descr)
	case parquet.Types.ByteArray:
		return newColumnIndexBuilder[parquet.ByteArray](descr)
	case parquet.Types.FixedLenByteArray:
		return newColumnIndexBuilder[parquet.FixedLenByteArray](descr)
	case parquet.Types.Undefined:
		return nil
	}
	panic("unreachable: cannot make column index builder of unknown type")
}

func newColumnIndexBuilder[T parquet.ColumnTypes](descr *schema.Column) *columnIndexBuilder[T] {
	return &columnIndexBuilder[T]{
		descr: descr,
		colIndex: format.ColumnIndex{
			NullCounts:    make([]int64, 0),
			BoundaryOrder: Unordered,
		},
		nonNullPageIndices: make([]int64, 0),
		state:              stateCreated,
	}
}

func (b *columnIndexBuilder[T]) AddPage(stats *EncodedStatistics) error {
	switch b.state {
	case stateFinished:
		return fmt.Errorf("%w: cannot add page to finished ColumnIndexBuilder", arrow.ErrInvalid)
	case stateDiscarded:
		return nil
	}

	b.state = stateStarted

	switch {
	case stats.AllNullValue:
		b.colIndex.NullPages = append(b.colIndex.NullPages, true)
		// thrift deserializes nil byte slice or empty byte slice both as
		// an empty byte slice. So we should append an empty byte slice
		// instead of nil so that round trip comparisons are consistent.
		b.colIndex.MinValues = append(b.colIndex.MinValues, []byte{})
		b.colIndex.MaxValues = append(b.colIndex.MaxValues, []byte{})
	case stats.HasMin && stats.HasMax:
		pageOrdinal := len(b.colIndex.NullPages)
		b.nonNullPageIndices = append(b.nonNullPageIndices, int64(pageOrdinal))
		b.colIndex.MinValues = append(b.colIndex.MinValues, stats.Min)
		b.colIndex.MaxValues = append(b.colIndex.MaxValues, stats.Max)
		b.colIndex.NullPages = append(b.colIndex.NullPages, false)
	default:
		// this is a non-null page but it lacks meaningful min/max values
		// discard the column index
		b.state = stateDiscarded
		return nil
	}

	if b.colIndex.IsSetNullCounts() && stats.HasNullCount {
		b.colIndex.NullCounts = append(b.colIndex.NullCounts, stats.NullCount)
	} else {
		b.colIndex.NullCounts = nil
	}

	return nil
}

func (b *columnIndexBuilder[T]) Finish() error {
	switch b.state {
	case stateCreated:
		// no page added, discard the column index
		b.state = stateDiscarded
		return nil
	case stateFinished:
		return fmt.Errorf("%w: ColumnIndexBuilder is already finished", arrow.ErrInvalid)
	case stateDiscarded:
		// column index is discarded, do nothing
		return nil
	case stateStarted:
	}

	b.state = stateFinished
	// clear null counts vector because at least one page does not provide it
	if !b.colIndex.IsSetNullCounts() {
		b.colIndex.NullCounts = nil
	}

	// decode min/max values according to data type
	nonNullPageCnt := len(b.nonNullPageIndices)
	minVals, maxVals := make([]T, nonNullPageCnt), make([]T, nonNullPageCnt)
	dec := getDecoder[T](b.descr)
	for i, pageOrdinal := range b.nonNullPageIndices {
		minVals[i] = dec(b.colIndex.MinValues[pageOrdinal])
		maxVals[i] = dec(b.colIndex.MaxValues[pageOrdinal])
	}

	// decode the boundary order from decoded min/max vals
	b.colIndex.BoundaryOrder = b.determineBoundaryOrder(minVals, maxVals)
	return nil
}

func (b *columnIndexBuilder[T]) Build() ColumnIndex {
	if b.state != stateFinished {
		return nil
	}
	return newTypedColumnIndex[T](b.descr, &b.colIndex)
}

func (b *columnIndexBuilder[T]) WriteTo(w io.Writer, encryptor encryption.Encryptor) (int, error) {
	if b.state == stateFinished {
		return thrift.NewThriftSerializer().Serialize(&b.colIndex, w, encryptor)
	}
	return 0, nil
}

func (b *columnIndexBuilder[T]) determineBoundaryOrder(minVals, maxVals []T) BoundaryOrder {
	debug.Assert(len(minVals) == len(maxVals), "min/max values length mismatch")
	if len(minVals) == 0 {
		return Unordered
	}

	comp, err := NewTypedComparator[T](b.descr)
	if err != nil {
		return Unordered
	}

	// check if both minVals and maxVals are in ascending order
	isAsc := true
	for i := 1; i < len(minVals); i++ {
		if comp.Compare(minVals[i], minVals[i-1]) ||
			comp.Compare(maxVals[i], maxVals[i-1]) {
			isAsc = false
			break
		}
	}

	if isAsc {
		return Ascending
	}

	// check if both minVals and maxVals are in descending order
	isDesc := true
	for i := 1; i < len(minVals); i++ {
		if comp.Compare(minVals[i-1], minVals[i]) ||
			comp.Compare(maxVals[i-1], maxVals[i]) {
			isDesc = false
			break
		}
	}
	if isDesc {
		return Descending
	}

	return Unordered
}

// OffsetIndexBuilder provides a way to construct new OffsetIndexes while writing
// a parquet file.
type OffsetIndexBuilder struct {
	offsetIndex format.OffsetIndex
	state       builderState
}

func (o *OffsetIndexBuilder) AddPageLoc(pgloc PageLocation) error {
	return o.AddPage(pgloc.Offset, pgloc.FirstRowIndex, pgloc.CompressedPageSize)
}

func (o *OffsetIndexBuilder) AddPage(offset, firstRowIdx int64, compressedPgSize int32) error {
	switch o.state {
	case stateFinished:
		return fmt.Errorf("%w: cannot add page to finished OffsetIndexBuilder", arrow.ErrInvalid)
	case stateDiscarded:
		// offset index is discarded, do nothing
		return nil
	}

	o.state = stateStarted
	o.offsetIndex.PageLocations = append(o.offsetIndex.PageLocations, &PageLocation{
		Offset:             offset,
		FirstRowIndex:      firstRowIdx,
		CompressedPageSize: compressedPgSize,
	})
	return nil
}

func (o *OffsetIndexBuilder) Finish(finalPos int64) error {
	switch o.state {
	case stateCreated:
		o.state = stateDiscarded
	case stateStarted:
		// adjust page offsets according to final position
		if finalPos > 0 {
			for _, loc := range o.offsetIndex.PageLocations {
				loc.Offset += finalPos
			}
		}
		o.state = stateFinished
	case stateFinished, stateDiscarded:
		return fmt.Errorf("%w: OffsetIndexBuilder is already finished", arrow.ErrInvalid)
	}
	return nil
}

func (o *OffsetIndexBuilder) WriteTo(w io.Writer, encryptor encryption.Encryptor) (int, error) {
	if o.state == stateFinished {
		return thrift.NewThriftSerializer().Serialize(&o.offsetIndex, w, encryptor)
	}
	return 0, nil
}

func (o *OffsetIndexBuilder) Build() OffsetIndex {
	if o.state != stateFinished {
		return nil
	}

	return &o.offsetIndex
}

// PageIndexBuilder manages the creation of the entire PageIndex for a parquet file,
// managing the builders for each row group as they are added and providing getters
// to retrieve the particular builders for specific columns and row groups.
type PageIndexBuilder struct {
	Schema    *schema.Schema
	Encryptor encryption.FileEncryptor

	colIndexBuilders    [][]ColumnIndexBuilder
	offsetIndexBuilders [][]*OffsetIndexBuilder
	finished            bool
	writtenRowGroups    int
}

func (b *PageIndexBuilder) AppendRowGroup() error {
	if b.finished {
		return fmt.Errorf("%w: cannot append row group to finished PageIndexBuilder", arrow.ErrInvalid)
	}

	if b.Schema == nil {
		return fmt.Errorf("%w: schema is not set in PageIndexBuilder", arrow.ErrInvalid)
	}

	numColumns := b.Schema.NumColumns()
	b.colIndexBuilders = append(b.colIndexBuilders, make([]ColumnIndexBuilder, numColumns))
	b.offsetIndexBuilders = append(b.offsetIndexBuilders, make([]*OffsetIndexBuilder, numColumns))

	debug.Assert(len(b.colIndexBuilders) == len(b.offsetIndexBuilders), "column and offset index builders mismatch")
	return nil
}

func (b *PageIndexBuilder) GetColumnIndexBuilder(i int) (ColumnIndexBuilder, error) {
	if err := b.checkState(i); err != nil {
		return nil, err
	}

	bldr := &b.colIndexBuilders[len(b.colIndexBuilders)-1][i]
	if *bldr == nil {
		*bldr = NewColumnIndexBuilder(b.Schema.Column(i))
	}
	return *bldr, nil
}

func (b *PageIndexBuilder) GetOffsetIndexBuilder(i int) (*OffsetIndexBuilder, error) {
	if err := b.checkState(i); err != nil {
		return nil, err
	}

	bldr := &b.offsetIndexBuilders[len(b.offsetIndexBuilders)-1][i]
	if *bldr == nil {
		*bldr = &OffsetIndexBuilder{}
	}
	return *bldr, nil
}

func (b *PageIndexBuilder) Finish() { b.finished = true }

func (b *PageIndexBuilder) WriteTo(w utils.WriterTell, location *PageIndexLocation) error {
	if !b.finished {
		return fmt.Errorf("%w: PageIndexBuilder is not finished", arrow.ErrInvalid)
	}
	return b.writePending(w, location)
}

// FlushTo writes page indexes for row groups that have not yet been flushed.
// The builder remains appendable so callers can continue adding row groups.
func (b *PageIndexBuilder) FlushTo(w utils.WriterTell, location *PageIndexLocation) error {
	if b.finished {
		return fmt.Errorf("%w: PageIndexBuilder is finished", arrow.ErrInvalid)
	}
	return b.writePending(w, location)
}

func (b *PageIndexBuilder) writePending(w utils.WriterTell, location *PageIndexLocation) error {
	if b.writtenRowGroups > len(b.colIndexBuilders) {
		return fmt.Errorf("%w: invalid flushed row group count", arrow.ErrInvalid)
	}

	location.ColIndexLocation = make(map[uint64][]*IndexLocation)
	location.OffsetIndexLocation = make(map[uint64][]*IndexLocation)
	start := b.writtenRowGroups

	// serialize column index
	if err := serializeIndex(b.Schema, b.colIndexBuilders[start:], start, w, location.ColIndexLocation, encryption.ColumnIndexModule, b.getColumnMetaEncryptor); err != nil {
		return err
	}

	// serialize offset index
	if err := serializeIndex(b.Schema, b.offsetIndexBuilders[start:], start, w, location.OffsetIndexLocation, encryption.OffsetIndexModule, b.getColumnMetaEncryptor); err != nil {
		return err
	}

	b.writtenRowGroups = len(b.colIndexBuilders)
	return nil
}

func (b *PageIndexBuilder) checkState(col int) error {
	if b.finished {
		return fmt.Errorf("%w: cannot add page to finished PageIndexBuilder", arrow.ErrInvalid)
	}

	if col < 0 || col >= b.Schema.NumColumns() {
		return fmt.Errorf("%w: invalid column ordinal %d", arrow.ErrInvalid, col)
	}

	if len(b.colIndexBuilders) == 0 || len(b.offsetIndexBuilders) == 0 {
		return fmt.Errorf("%w: No row group appended to PageIndexBuilder", arrow.ErrInvalid)
	}
	return nil
}

func (b *PageIndexBuilder) getColumnMetaEncryptor(rgOrdinal, colOrdinal int, moduleType int8) encryption.Encryptor {
	if b.Encryptor == nil {
		return nil
	}

	colPath := b.Schema.Column(colOrdinal).Path()
	encryptor := b.Encryptor.GetColumnMetaEncryptor(colPath)
	if encryptor != nil {
		encryptor.UpdateAad(encryption.CreateModuleAad(
			encryptor.FileAad(), moduleType, int16(rgOrdinal),
			int16(colOrdinal), encryption.NonPageOrdinal))
	}
	return encryptor
}

func serializeIndex[T interface {
	comparable
	WriteTo(io.Writer, encryption.Encryptor) (int, error)
}](s *schema.Schema, bldrs [][]T, rgOffset int, w utils.WriterTell, location map[uint64][]*IndexLocation, moduleType int8, encFn func(int, int, int8) encryption.Encryptor) error {
	var (
		z       T
		numCols = s.NumColumns()
	)

	// serialize the same kind of page index, row group by row group
	for rg, idxBldrs := range bldrs {
		debug.Assert(len(idxBldrs) == numCols, "column index builders length mismatch")

		hasValidIndex := false
		locations := make([]*IndexLocation, numCols)

		// in the same row group, serialize the same kind of page index column by column
		for col, bldr := range idxBldrs {
			if bldr == z {
				continue
			}

			encryptor := encFn(rg+rgOffset, col, moduleType)
			posBefore := w.Tell()

			n, err := bldr.WriteTo(w, encryptor)
			if err != nil {
				return err
			}

			if n == 0 {
				continue
			}

			if n > math.MaxInt32 {
				return fmt.Errorf("%w: serialized page index size overflows INT32_MAX", arrow.ErrInvalid)
			}

			locations[col] = &IndexLocation{Offset: posBefore, Length: int32(n)}
			hasValidIndex = true
		}

		if hasValidIndex {
			location[uint64(rg+rgOffset)] = locations
		}
	}

	return nil
}
