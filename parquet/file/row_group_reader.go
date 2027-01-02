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
	"math"
	"sync"

	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/zstdscope"
	"github.com/apache/arrow-go/v18/parquet/metadata"
)

const (
	maxDictHeaderSize int64 = 100
)

// RowGroupReader is the primary interface for reading a single row group
type RowGroupReader struct {
	r             parquet.ReaderAtSeeker
	fileMetadata  *metadata.FileMetaData
	rgMetadata    *metadata.RowGroupMetaData
	rgIdx         int
	props         *parquet.ReaderProperties
	sourceSize    int64
	fileDecryptor encryption.FileDecryptor
	chunkCache    *chunkCache
	zstd          *zstdscope.Scope

	pageIndexReader   *metadata.PageIndexReader
	rgPageIndexReader func() (*metadata.RowGroupPageIndexReader, error)
	bufferPool        *sync.Pool
}

// MetaData returns the metadata of the current Row Group
func (r *RowGroupReader) MetaData() *metadata.RowGroupMetaData { return r.rgMetadata }

// NumColumns returns the number of columns of data as defined in the metadata of this row group
func (r *RowGroupReader) NumColumns() int { return r.rgMetadata.NumColumns() }

// NumRows returns the number of rows in just this row group
func (r *RowGroupReader) NumRows() int64 { return r.rgMetadata.NumRows() }

// ByteSize returns the full byte size of this row group as defined in its metadata
func (r *RowGroupReader) ByteSize() int64 { return r.rgMetadata.TotalByteSize() }

// Column returns a column reader for the requested (0-indexed) column
//
// panics if passed a column not in the range [0, NumColumns)
func (r *RowGroupReader) Column(i int) (ColumnChunkReader, error) {
	if i >= r.NumColumns() || i < 0 {
		return nil, fmt.Errorf("parquet: trying to read column index %d but row group metadata only has %d columns", i, r.rgMetadata.NumColumns())
	}

	descr := r.fileMetadata.Schema.Column(i)
	pageRdr, err := r.GetColumnPageReader(i)
	if err != nil {
		return nil, fmt.Errorf("parquet: unable to initialize page reader: %w", err)
	}
	return newTypedColumnChunkReader(columnChunkReader{
		descr:      descr,
		rdr:        pageRdr,
		mem:        r.props.Allocator(),
		bufferPool: r.bufferPool,
		decoders:   make(map[format.Encoding]encoding.TypedDecoder),
	}), nil
}

// columnChunkRange returns the byte range of col, bounded by sourceSz, the size
// of the source being read. Metadata may be supplied by the caller through
// WithMetadata, so its own recorded source size only tightens the bound.
func columnChunkRange(fileMeta *metadata.FileMetaData, col *metadata.ColumnChunkMetaData, sourceSz int64) (start, length int64, err error) {
	colStart := col.DataPageOffset()
	if col.HasDictionaryPage() && col.DictionaryPageOffset() > 0 && colStart > col.DictionaryPageOffset() {
		colStart = col.DictionaryPageOffset()
	}

	colLen := col.TotalCompressedSize()
	if colStart < 0 || colLen < 0 {
		return 0, 0, fmt.Errorf("invalid column chunk metadata, offset (%d) and length (%d) should both be positive", colStart, colLen)
	}
	if colStart > math.MaxInt64-colLen {
		return 0, 0, fmt.Errorf("invalid column chunk metadata, offset (%d) + length (%d) overflows int64", colStart, colLen)
	}

	if metaSz := fileMeta.GetSourceFileSize(); metaSz > 0 && metaSz < sourceSz {
		sourceSz = metaSz
	}
	legacy816 := fileMeta.WriterVersion().LessThan(metadata.Parquet816FixedVersion)
	// colLen > sourceSz-colStart also rejects colLen > sourceSz without overflow,
	// keeping the legacy padding below non-negative.
	if colStart > sourceSz || colLen > sourceSz-colStart {
		return 0, 0, fmt.Errorf("invalid column chunk metadata, offset (%d) and length (%d) exceed source size (%d)", colStart, colLen, sourceSz)
	}

	// PARQUET-816 workaround for old files created by older parquet-mr
	if legacy816 {
		// The Parquet MR writer had a bug in 1.2.8 and below where it didn't include the
		// dictionary page header size in total_compressed_size and total_uncompressed_size
		// (see IMPALA-694). We add padding to compensate.
		bytesRemain := sourceSz - (colStart + colLen)
		padding := utils.Min(maxDictHeaderSize, bytesRemain)
		colLen += padding
	}

	return colStart, colLen, nil
}

func (r *RowGroupReader) GetColumnPageReader(i int) (PageReader, error) {
	col, err := r.rgMetadata.ColumnChunk(i)
	if err != nil {
		return nil, err
	}

	rgIdxRdr, err := r.rgPageIndexReader()
	if err != nil {
		return nil, err
	}

	var stream parquet.BufferedReader
	if r.chunkCache != nil {
		data, hit, err := r.chunkCache.take(r.rgIdx, i)
		if err != nil {
			return nil, err
		}
		if hit {
			stream = utils.NewByteReader(data)
		}
	}
	if stream == nil {
		colStart, colLen, err := columnChunkRange(r.fileMetadata, col, r.sourceSize)
		if err != nil {
			return nil, err
		}
		stream, err = r.props.GetStream(r.r, colStart, colLen)
		if err != nil {
			return nil, err
		}
	}

	descr := r.fileMetadata.Schema.Column(i)
	// With the PARQUET-816 padding only an exact value count ends the chunk,
	// so seeks in a repeated column scan its pages instead of using the index.
	if descr.MaxRepetitionLevel() > 0 && r.fileMetadata.WriterVersion().LessThan(metadata.Parquet816FixedVersion) {
		rgIdxRdr = nil
	}
	cryptoMetadata := col.CryptoMetadata()
	if cryptoMetadata == nil {
		pr := &serializedPageReader{
			poolScratch:             r.fileDecryptor == nil && isGoAllocator(r.props.Allocator()),
			r:                       stream,
			ownsStream:              true,
			chunk:                   col,
			colIdx:                  i,
			pgIndexReader:           rgIdxRdr,
			maxPageHeaderSize:       defaultMaxPageHeaderSize,
			nrows:                   col.NumValues(),
			mem:                     r.props.Allocator(),
			zstd:                    r.zstd,
			maxCompressedPageSize:   r.props.GetMaxCompressedPageSize(),
			maxUncompressedPageSize: r.props.GetMaxUncompressedPageSize(),
			// Streaming (PageStreamingEnabled) inputs; only the unencrypted path is
			// ever streaming-eligible, so columnCanStream is left false elsewhere.
			columnCanStream: r.props.PageStreamingEnabled &&
				streamablePhysicalType(descr.PhysicalType()) &&
				streamableCodec(col.Compression()),
			maxRepLevel: descr.MaxRepetitionLevel(),
			maxDefLevel: descr.MaxDefinitionLevel(),
		}
		if err := pr.init(col.Compression(), nil); err != nil {
			pr.releaseStream()
			return nil, err
		}
		return pr, nil
	}

	if r.fileDecryptor == nil {
		releaseBufferedReader(stream)
		return nil, errors.New("column in rowgroup is encrypted, but no file decryptor")
	}

	const encryptedRowGroupsLimit = 32767
	if i > encryptedRowGroupsLimit {
		return nil, errors.New("encrypted files cannot contain more than 32767 column chunks")
	}

	if cryptoMetadata.IsSetENCRYPTION_WITH_FOOTER_KEY() {
		ctx := CryptoContext{
			StartDecryptWithDictionaryPage: col.HasDictionaryPage(),
			RowGroupOrdinal:                r.rgMetadata.Ordinal(),
			ColumnOrdinal:                  int16(i),
			MetaDecryptor:                  r.fileDecryptor.GetFooterDecryptorForColumnMeta(""),
			DataDecryptor:                  r.fileDecryptor.GetFooterDecryptorForColumnData(""),
		}
		pr := &serializedPageReader{
			r:                       stream,
			chunk:                   col,
			colIdx:                  i,
			pgIndexReader:           rgIdxRdr,
			maxPageHeaderSize:       defaultMaxPageHeaderSize,
			nrows:                   col.NumValues(),
			mem:                     r.props.Allocator(),
			zstd:                    r.zstd,
			maxCompressedPageSize:   r.props.GetMaxCompressedPageSize(),
			maxUncompressedPageSize: r.props.GetMaxUncompressedPageSize(),
			maxRepLevel:             descr.MaxRepetitionLevel(),
			maxDefLevel:             descr.MaxDefinitionLevel(),
			cryptoCtx:               ctx,
		}
		return pr, pr.init(col.Compression(), &ctx)
	}

	if !cryptoMetadata.IsSetENCRYPTION_WITH_COLUMN_KEY() {
		return nil, errors.New("parquet: column crypto metadata has neither footer key nor column key encryption set")
	}

	// column encrypted with its own key
	colKey := cryptoMetadata.GetENCRYPTION_WITH_COLUMN_KEY()
	columnKeyMeta := colKey.GetKeyMetadata()
	columnPath := colKey.GetPathInSchema()

	metaDecryptor, err := r.fileDecryptor.GetColumnMetaDecryptor(parquet.ColumnPath(columnPath).String(), string(columnKeyMeta), "")
	if err != nil {
		return nil, err
	}
	dataDecryptor, err := r.fileDecryptor.GetColumnDataDecryptor(parquet.ColumnPath(columnPath).String(), string(columnKeyMeta), "")
	if err != nil {
		return nil, err
	}

	ctx := CryptoContext{
		StartDecryptWithDictionaryPage: col.HasDictionaryPage(),
		RowGroupOrdinal:                r.rgMetadata.Ordinal(),
		ColumnOrdinal:                  int16(i),
		MetaDecryptor:                  metaDecryptor,
		DataDecryptor:                  dataDecryptor,
	}
	pr := &serializedPageReader{
		r:                       stream,
		chunk:                   col,
		colIdx:                  i,
		pgIndexReader:           rgIdxRdr,
		maxPageHeaderSize:       defaultMaxPageHeaderSize,
		nrows:                   col.NumValues(),
		mem:                     r.props.Allocator(),
		zstd:                    r.zstd,
		maxCompressedPageSize:   r.props.GetMaxCompressedPageSize(),
		maxUncompressedPageSize: r.props.GetMaxUncompressedPageSize(),
		maxRepLevel:             descr.MaxRepetitionLevel(),
		maxDefLevel:             descr.MaxDefinitionLevel(),
		cryptoCtx:               ctx,
	}
	return pr, pr.init(col.Compression(), &ctx)
}

func streamablePhysicalType(t parquet.Type) bool {
	switch t {
	case parquet.Types.ByteArray, parquet.Types.FixedLenByteArray:
		return true
	default:
		return false
	}
}

func streamableCodec(c compress.Compression) bool {
	switch c {
	case compress.Codecs.Uncompressed, compress.Codecs.Gzip, compress.Codecs.Brotli, compress.Codecs.Zstd:
		return true
	default:
		// Snappy/LZ4_RAW register as StreamingCodecs but use block framing, not a spec-compliant stream.
		return false
	}
}
