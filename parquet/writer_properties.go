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

package parquet

import (
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
)

// Constants for default property values used for the default reader, writer and column props.
const (
	// Default Buffer size used for the Reader
	DefaultBufSize int64 = 4096 * 4
	// Default data page size limit is 1M, it's not guaranteed, but we will try to
	// cut data pages off at this size where possible.
	DefaultDataPageSize int64 = 1024 * 1024
	// Default is for dictionary encoding to be turned on, use WithDictionaryDefault
	// writer property to change that.
	DefaultDictionaryEnabled = true
	// If the dictionary reaches the size of this limitation, the writer will use
	// the fallback encoding (usually plain) instead of continuing to build the
	// dictionary index.
	DefaultDictionaryPageSizeLimit = DefaultDataPageSize
	// In order to attempt to facilitate data page size limits for writing,
	// data is written in batches. Increasing the batch size may improve performance
	// but the larger the batch size, the easier it is to overshoot the datapage limit.
	DefaultWriteBatchSize int64 = 1024
	// Default maximum number of rows for a single row group
	DefaultMaxRowGroupLen int64 = 64 * 1024 * 1024
	// Default is to have stats enabled for all columns, use writer properties to
	// change the default, or to enable/disable for specific columns.
	DefaultStatsEnabled = true
	// If the stats are larger than 4K the writer will skip writing them out anyways.
	DefaultMaxStatsSize int64 = 4096
	// Default is to not write page indexes for columns
	DefaultPageIndexEnabled = false
	DefaultCreatedBy        = "parquet-go version " + arrow.PkgVersion
	DefaultRootName         = "schema"

	DefaultMaxBloomFilterBytes        = 1024 * 1024
	DefaultBloomFilterEnabled         = false
	DefaultBloomFilterFPP             = 0.01
	DefaultAdaptiveBloomFilterEnabled = false
	DefaultBloomFilterCandidates      = 5

	// DefaultALPEnabled is false because ALP is a preview encoding.
	DefaultALPEnabled = false
	// DefaultALPVectorSize is how many values an ALP vector holds unless
	// WithALPVectorSize says otherwise.
	DefaultALPVectorSize = 1024

	// DefaultPFOREnabled is false: PFOR is opt-in, because readers without
	// PFOR support cannot read its pages.
	DefaultPFOREnabled = false
	// DefaultPFORDeltaEnabled is true: the delta mode is part of PFOR, and
	// every PFOR reader handles it.
	DefaultPFORDeltaEnabled = true
	// DefaultPFORFastLanesDeltaEnabled is false: FastLanes delta vectors are in
	// packing mode 1, and a reader that predates it rejects the page.
	DefaultPFORFastLanesDeltaEnabled = false

	minALPVectorSize = 1 << 3
	maxALPVectorSize = 1 << 15

	minimumBloomFilterBytes = 32
	maximumBloomFilterBytes = 128 * 1024 * 1024
)

// ColumnProperties defines the encoding, codec, and so on for a given column.
type ColumnProperties struct {
	Encoding          Encoding
	Codec             compress.Compression
	DictionaryEnabled bool
	// DictionarySizeFallback selects the encoding used at the dictionary size limit.
	DictionarySizeFallback Encoding
	// DictionaryCostFallback overrides the codec-based default of the
	// pre-first-page cost-based dictionary fallback; nil keeps the default
	// (enabled only for columns written without page compression). See
	// WithDictionaryCostFallbackFor.
	DictionaryCostFallback     *bool
	StatsEnabled               bool
	PageIndexEnabled           bool
	MaxStatsSize               int64
	CompressionLevel           int
	BloomFilterEnabled         bool
	BloomFilterFPP             float64
	AdaptiveBloomFilterEnabled bool
	BloomFilterCandidates      int
	BloomFilterNDV             int64
	// ALPEnabled permits this column to use the preview ALP encoding.
	ALPEnabled bool
	// ALPVectorSize is how many values each ALP vector of this column holds.
	ALPVectorSize int
	// PFOREnabled permits this column to use the PFOR encoding.
	PFOREnabled bool
	// PFORDeltaEnabled lets a PFOR vector of this column pack the differences
	// between neighbors when that is smaller.
	PFORDeltaEnabled bool
	// PFORFastLanesDeltaEnabled stores the delta vectors of this column, when it
	// holds INT32 values, in FastLanes' FL_ORDER.
	PFORFastLanesDeltaEnabled bool
}

// DefaultColumnProperties returns the default properties which get utilized for writing.
//
// The default column properties are the following constants:
//
// Encoding:                   Encodings.Plain
// Codec:                      compress.Codecs.Uncompressed
// DictionaryEnabled:	       DefaultDictionaryEnabled
// StatsEnabled:               DefaultStatsEnabled
// PageIndexEnabled:           DefaultPageIndexEnabled
// MaxStatsSize:               DefaultMaxStatsSize
// CompressionLevel:           compress.DefaultCompressionLevel
// BloomFilterEnabled:         DefaultBloomFilterEnabled
// BloomFilterFPP:             DefaultBloomFilterFPP
// AdaptiveBloomFilterEnabled: DefaultAdaptiveBloomFilterEnabled
// BloomFilterCandidates:      DefaultBloomFilterCandidates
func DefaultColumnProperties() ColumnProperties {
	return ColumnProperties{
		Encoding:                   Encodings.Plain,
		Codec:                      compress.Codecs.Uncompressed,
		DictionaryEnabled:          DefaultDictionaryEnabled,
		DictionarySizeFallback:     Encodings.Plain,
		StatsEnabled:               DefaultStatsEnabled,
		PageIndexEnabled:           DefaultPageIndexEnabled,
		MaxStatsSize:               DefaultMaxStatsSize,
		CompressionLevel:           compress.DefaultCompressionLevel,
		BloomFilterEnabled:         DefaultBloomFilterEnabled,
		BloomFilterFPP:             DefaultBloomFilterFPP,
		AdaptiveBloomFilterEnabled: DefaultAdaptiveBloomFilterEnabled,
		BloomFilterCandidates:      DefaultBloomFilterCandidates,
		ALPEnabled:                 DefaultALPEnabled,
		ALPVectorSize:              DefaultALPVectorSize,
		PFOREnabled:                DefaultPFOREnabled,
		PFORDeltaEnabled:           DefaultPFORDeltaEnabled,
		PFORFastLanesDeltaEnabled:  DefaultPFORFastLanesDeltaEnabled,
	}
}

// CDCOptions configures content-defined chunking of data pages.
type CDCOptions struct {
	// MinChunkSize is the minimum chunk size in bytes, 256 KiB in
	// DefaultCDCOptions. The rolling hash is not updated until this size is
	// reached for each chunk. All data sent through the hash function counts
	// towards the chunk size, including the definition and repetition levels, as
	// 2 bytes each.
	MinChunkSize int64
	// MaxChunkSize is the maximum chunk size in bytes, 1 MiB in DefaultCDCOptions.
	// A new chunk is created whenever the chunk size reaches this value, but a
	// nested record is never split, so a chunk of a nested column can exceed it by
	// up to one record. The writer's DataPageSize limits the size of an encoded
	// data page as well: setting it below MaxChunkSize doesn't affect the chunking
	// effectiveness, but results in more small data pages.
	MaxChunkSize int64
	// NormLevel is the number of bits the gear hash mask is adjusted by, to center
	// the chunk size around the average size more aggressively, 0 by default.
	// Increasing it increases the probability of finding a chunk boundary, which
	// improves the deduplication ratio but also increases the number of small
	// chunks, resulting in many small data pages. Use 1 or 2 to reach a higher
	// deduplication ratio at the expense of fragmentation. Negative values reduce
	// the probability of finding a chunk boundary, resulting in larger chunks and
	// fewer data pages. Values outside [-3, 3] are not recommended.
	NormLevel int
}

// DefaultCDCOptions returns the default content-defined chunking options:
// MinChunkSize of 256 KiB, MaxChunkSize of 1 MiB and NormLevel 0.
func DefaultCDCOptions() CDCOptions {
	return CDCOptions{
		MinChunkSize: 256 * 1024,
		MaxChunkSize: 1024 * 1024,
		NormLevel:    0,
	}
}

// SortingColumn specifies a sort order within a rowgroup of a specific leaf column.
type SortingColumn = format.SortingColumn

type writerPropConfig struct {
	wr                         *WriterProperties
	encodings                  map[string]Encoding
	codecs                     map[string]compress.Compression
	compressLevel              map[string]int
	dictEnabled                map[string]bool
	dictCostFallback           map[string]bool
	dictSizeFallback           map[string]Encoding
	statsEnabled               map[string]bool
	indexEnabled               map[string]bool
	bloomFilterNDVs            map[string]int64
	bloomFilterFPPs            map[string]float64
	bloomFilterEnabled         map[string]bool
	adaptiveBloomFilterEnabled map[string]bool
	numBloomFilterCandidates   map[string]int
	alpEnabled                 map[string]bool
	alpVectorSize              map[string]int
	pforEnabled                map[string]bool
	pforDeltaEnabled           map[string]bool
	pforFastLanesDeltaEnabled  map[string]bool
}

// WriterProperty is used as the options for building a writer properties instance
type WriterProperty func(*writerPropConfig)

// WithAllocator specifies the writer to use the given allocator
func WithAllocator(mem memory.Allocator) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.mem = mem
	}
}

// WithDictionaryDefault sets the default value for whether to enable dictionary encoding
func WithDictionaryDefault(dict bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.DictionaryEnabled = dict
	}
}

// WithDictionaryFor allows enabling or disabling dictionary encoding for a given column path string
func WithDictionaryFor(path string, dict bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.dictEnabled[path] = dict
	}
}

// WithDictionaryPath is like WithDictionaryFor, but takes a ColumnPath type
func WithDictionaryPath(path ColumnPath, dict bool) WriterProperty {
	return WithDictionaryFor(path.String(), dict)
}

// WithDictionaryPageSizeLimit sets the size at which dictionary encoding falls
// back. The default fallback is PLAIN; see [WithDictionarySizeFallbackFor].
func WithDictionaryPageSizeLimit(limit int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.dictPagesize = limit
	}
}

// WithDictionarySizeFallbackFor selects the encoding used when the
// dictionary of an INT32 or INT64 column exceeds the size limit.
// PLAIN remains the default. DELTA_BINARY_PACKED requires Parquet version 2.
// The cost-based fallback still uses PLAIN. This option does not enable dictionary encoding.
func WithDictionarySizeFallbackFor(path string, enc Encoding) WriterProperty {
	return func(cfg *writerPropConfig) {
		if enc != Encodings.Plain && enc != Encodings.DeltaBinaryPacked {
			panic("parquet: unsupported dictionary size fallback encoding")
		}
		cfg.dictSizeFallback[path] = enc
	}
}

// WithDictionarySizeFallbackPath is like WithDictionarySizeFallbackFor, but
// takes a ColumnPath type.
func WithDictionarySizeFallbackPath(path ColumnPath, enc Encoding) WriterProperty {
	return WithDictionarySizeFallbackFor(path.String(), enc)
}

// WithDictionaryCostFallbackFor controls the cost-based dictionary fallback for the
// given column path: before the first data page of a column chunk is cut, the writer
// discards the dictionary and falls back to the plain encoding when the dictionary
// plus the encoded indices are not smaller than the raw values (mirroring
// parquet-mr's shouldFallBack). That comparison is done on uncompressed sizes, so by
// default it only runs for columns written without page compression — for columns
// with a codec configured the dictionary is kept, since near-incompressible
// dictionary indices routinely beat plain pages that compress well. This option
// overrides the codec-based default in either direction: false keeps an explicitly
// requested dictionary for an uncompressed column, true forces the check for a
// compressed one. The DictionaryPageSizeLimit fallback always stays in effect.
func WithDictionaryCostFallbackFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.dictCostFallback[path] = enabled
	}
}

// WithDictionaryCostFallbackPath is like WithDictionaryCostFallbackFor, but takes
// a ColumnPath type.
func WithDictionaryCostFallbackPath(path ColumnPath, enabled bool) WriterProperty {
	return WithDictionaryCostFallbackFor(path.String(), enabled)
}

// WithBatchSize specifies the number of rows to use for batch writes to columns
func WithBatchSize(batch int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.batchSize = batch
	}
}

// WithMaxRowGroupLength specifies the number of rows as the maximum number of rows for a given row group in the writer.
func WithMaxRowGroupLength(nrows int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.maxRowGroupLen = nrows
	}
}

// WithDataPageSize specifies the size to use for splitting data pages for column writing.
func WithDataPageSize(pgsize int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.pageSize = pgsize
	}
}

// WithDataPageVersion specifies whether to use Version 1 or Version 2 of the DataPage spec
func WithDataPageVersion(version DataPageVersion) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.dataPageVersion = version
	}
}

// WithVersion specifies which Parquet Spec version to utilize for writing.
func WithVersion(version Version) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.parquetVersion = version
	}
}

// WithCreatedBy specifies the "created by" string to use for the writer
func WithCreatedBy(createdby string) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.createdBy = createdby
	}
}

// WithRootName enables customization of the name used for the root schema node. This is required
// to maintain compatibility with other tools.
func WithRootName(name string) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.rootName = name
	}
}

// WithRootRepetition enables customization of the repetition used for the root schema node.
// This is required to maintain compatibility with other tools.
func WithRootRepetition(repetition Repetition) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.rootRepetition = repetition
	}
}

// WithEncoding sets the data-page encoding for columns written without a
// dictionary. To configure size-limit fallback, use [WithDictionarySizeFallbackFor].
func WithEncoding(encoding Encoding) WriterProperty {
	return func(cfg *writerPropConfig) {
		if encoding == Encodings.PlainDict || encoding == Encodings.RLEDict {
			panic("parquet: can't use dictionary encoding as fallback encoding")
		}
		cfg.wr.defColumnProps.Encoding = encoding
	}
}

// WithEncodingFor is like [WithEncoding], but for a specific column path.
func WithEncodingFor(path string, encoding Encoding) WriterProperty {
	return func(cfg *writerPropConfig) {
		if encoding == Encodings.PlainDict || encoding == Encodings.RLEDict {
			panic("parquet: can't use dictionary encoding as fallback encoding")
		}
		cfg.encodings[path] = encoding
	}
}

// WithEncodingPath is the same as WithEncodingFor but takes a ColumnPath directly.
func WithEncodingPath(path ColumnPath, encoding Encoding) WriterProperty {
	return WithEncodingFor(path.String(), encoding)
}

// WithALPEncoding permits all columns to use the preview ALP encoding. Readers
// without ALP support cannot read files that use it, so ALP is disabled by
// default.
//
// The option grants permission rather than selecting ALP. A column still asks for
// the encoding through WithEncodingFor or WithEncodingPath, and asking for it
// without this option panics, as asking for any unusable encoding does.
//
// ALP supports only FLOAT and DOUBLE columns. WithEncoding(Encodings.ALP) sets
// it for every column, so writing any other column without a dictionary
// (BOOLEAN and INT96 never use one) panics; prefer selecting it per column.
//
// A column reaches ALP only with dictionary encoding turned off. A dictionary
// takes precedence over the encoding a column asks for, and a writer that drops
// the dictionary falls back to PLAIN rather than to ALP, so pair the request with
// WithDictionaryDefault(false) or WithDictionaryFor(path, false).
//
// WithALPEncodingFor overrides this setting for one column.
func WithALPEncoding(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.ALPEnabled = enabled
	}
}

// WithALPEncodingFor permits or rejects ALP for one column. See WithALPEncoding
// for the requirements that apply when ALP is enabled.
func WithALPEncodingFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.alpEnabled[path] = enabled
	}
}

// WithALPEncodingPath is the same as WithALPEncodingFor but takes a ColumnPath.
func WithALPEncodingPath(path ColumnPath, enabled bool) WriterProperty {
	return WithALPEncodingFor(path.String(), enabled)
}

// WithPFOREncoding permits all columns to use the PFOR encoding.
// Readers without PFOR support cannot read files that use it, so PFOR is
// disabled by default.
//
// The option grants permission rather than selecting PFOR. A column still asks
// for the encoding through WithEncodingFor or WithEncodingPath, and asking for
// it without this option panics. PFOR supports only INT32 and INT64 columns, and
// like any non-dictionary encoding it is reached only with dictionary encoding
// turned off for the column.
//
// WithPFOREncodingFor overrides this setting for one column.
func WithPFOREncoding(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.PFOREnabled = enabled
	}
}

// WithPFOREncodingFor permits or rejects PFOR for one column. See
// WithPFOREncoding for the requirements that apply when PFOR is enabled.
func WithPFOREncodingFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.pforEnabled[path] = enabled
	}
}

// WithPFOREncodingPath is the same as WithPFOREncodingFor but takes a
// ColumnPath.
func WithPFOREncodingPath(path ColumnPath, enabled bool) WriterProperty {
	return WithPFOREncodingFor(path.String(), enabled)
}

// WithPFORDeltaEncoding sets whether PFOR vectors may pack the differences
// between neighbors, which they do only when that is smaller. It is on by
// default. Every PFOR reader handles both forms, so turning it off changes no
// reader requirement; it only saves the writer the work of deciding.
//
// WithPFORDeltaEncodingFor overrides this setting for one column.
func WithPFORDeltaEncoding(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.PFORDeltaEnabled = enabled
	}
}

// WithPFORDeltaEncodingFor sets the PFOR delta mode for one column. See
// WithPFORDeltaEncoding.
func WithPFORDeltaEncodingFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.pforDeltaEnabled[path] = enabled
	}
}

// WithPFORDeltaEncodingPath is the same as WithPFORDeltaEncodingFor but takes a
// ColumnPath.
func WithPFORDeltaEncodingPath(path ColumnPath, enabled bool) WriterProperty {
	return WithPFORDeltaEncodingFor(path.String(), enabled)
}

// WithPFORFastLanesDeltaEncoding sets whether the delta vectors of INT32 PFOR
// columns are stored in FastLanes' FL_ORDER, which lets a reader sum 32
// independent chains instead of one. It is off by default, because the page is
// then in packing mode 1, and a reader that predates it rejects the page. It
// has no effect on INT64 columns, or on a column whose delta mode is off, whose
// pages stay sequential.
//
// WithPFORFastLanesDeltaEncodingFor overrides this setting for one column.
func WithPFORFastLanesDeltaEncoding(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.PFORFastLanesDeltaEnabled = enabled
	}
}

// WithPFORFastLanesDeltaEncodingFor sets FastLanes delta for one column. See
// WithPFORFastLanesDeltaEncoding.
func WithPFORFastLanesDeltaEncodingFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.pforFastLanesDeltaEnabled[path] = enabled
	}
}

// WithPFORFastLanesDeltaEncodingPath is the same as
// WithPFORFastLanesDeltaEncodingFor but takes a ColumnPath.
func WithPFORFastLanesDeltaEncodingPath(path ColumnPath, enabled bool) WriterProperty {
	return WithPFORFastLanesDeltaEncodingFor(path.String(), enabled)
}

// WithALPVectorSize sets how many values each ALP vector holds for all
// columns. It must be a power of two from 8 to 32768; the default is
// DefaultALPVectorSize. Larger vectors amortize the per-vector header, while
// smaller ones let each vector pick the scaling that suits its values.
//
// It only affects columns written with the ALP encoding, and readers honor
// whatever size a page declares.
func WithALPVectorSize(size int) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.ALPVectorSize = size
	}
}

// WithALPVectorSizeFor sets the ALP vector size for one column. See
// WithALPVectorSize.
func WithALPVectorSizeFor(path string, size int) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.alpVectorSize[path] = size
	}
}

// WithALPVectorSizePath is the same as WithALPVectorSizeFor but takes a
// ColumnPath.
func WithALPVectorSizePath(path ColumnPath, size int) WriterProperty {
	return WithALPVectorSizeFor(path.String(), size)
}

// WithCompression specifies the default compression type to use for column writing.
func WithCompression(codec compress.Compression) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.Codec = codec
	}
}

// WithCompressionFor specifies the compression type for the given column.
func WithCompressionFor(path string, codec compress.Compression) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.codecs[path] = codec
	}
}

// WithCompressionPath is the same as WithCompressionFor but takes a ColumnPath directly.
func WithCompressionPath(path ColumnPath, codec compress.Compression) WriterProperty {
	return WithCompressionFor(path.String(), codec)
}

// WithMaxStatsSize sets a maximum size for the statistics before we decide not to include them.
func WithMaxStatsSize(maxStatsSize int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.MaxStatsSize = maxStatsSize
	}
}

// ColumnChunkBounds holds a column chunk's min and max in Parquet statistics
// encoding. Use the column's schema for its physical type and sort order.
//
// RowGroup and Column are zero-based indexes in the file's row groups and
// leaf columns. Both are -1 for standalone column writers outside a file writer.
// Path, Min, and Max are read-only and must be copied to retain them.
type ColumnChunkBounds struct {
	Path             ColumnPath
	RowGroup, Column int
	Min, Max         []byte
}

// WithColumnChunkBoundsObserver calls observe synchronously with each column
// chunk's min and max, before the statistics size limit is applied. Chunks
// without both bounds do not call the observer. Use the observed bounds only
// if writing the file succeeds.
//
// Different writers sharing these properties can call observe concurrently,
// so observe must be safe for concurrent use in that case.
// Pass nil to disable the observer.
func WithColumnChunkBoundsObserver(observe func(ColumnChunkBounds)) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.columnChunkBoundsObserver = observe
	}
}

// WithCompressionLevel specifies the default compression level for the compressor in every column.
//
// The provided compression level is compressor specific. The user would have to know what the available
// levels are for the selected compressor. If the compressor does not allow for selecting different
// compression levels, then this function will have no effect. Parquet and Arrow will not validate the
// passed compression level. If no level is selected by the user or if the special compress.DefaultCompressionLevel
// value is used, then parquet will select the compression level.
func WithCompressionLevel(level int) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.CompressionLevel = level
	}
}

// WithCompressionLevelFor is like WithCompressionLevel but only for the given column path.
func WithCompressionLevelFor(path string, level int) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.compressLevel[path] = level
	}
}

// WithCompressionLevelPath is the same as WithCompressionLevelFor but takes a ColumnPath
func WithCompressionLevelPath(path ColumnPath, level int) WriterProperty {
	return WithCompressionLevelFor(path.String(), level)
}

// WithStats specifies a default for whether or not to enable column statistics.
func WithStats(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.StatsEnabled = enabled
	}
}

// WithStatsFor specifies a per column value as to enable or disable statistics in the resulting file.
func WithStatsFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.statsEnabled[path] = enabled
	}
}

// WithStatsPath is the same as WithStatsFor but takes a ColumnPath
func WithStatsPath(path ColumnPath, enabled bool) WriterProperty {
	return WithStatsFor(path.String(), enabled)
}

// WithEncryptionProperties specifies the file level encryption handling for writing the file.
func WithEncryptionProperties(props *FileEncryptionProperties) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.encryptionProps = props
	}
}

// WithStoreDecimalAsInteger specifies whether to try using an int32/int64 for storing
// decimal data rather than fixed len byte arrays if the precision is low enough.
func WithStoreDecimalAsInteger(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.storeDecimalAsInt = enabled
	}
}

// WithContentDefinedChunking enables content-defined chunking of data pages with
// the given options, see CDCOptions. Content-defined chunking is experimental.
//
// Only pqarrow.FileWriter honors it: pqarrow.WriteArrowToColumn returns an error
// when it is enabled, and the column writers of the file package ignore it. The
// chunking state of each leaf column carries over across row groups and write
// calls for the life of the file, as in Arrow C++ 26.0.1 and later; earlier C++
// versions restart it at every row group.
//
// Unlike the C++ implementation, a dictionary fallback does not end the current page,
// and the cost-based dictionary fallback is only evaluated until the first page is cut,
// so pages forced by CDC end that window earlier.
//
// Invalid options make pqarrow.NewFileWriter return an error.
func WithContentDefinedChunking(opts CDCOptions) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.cdcEnabled = true
		cfg.wr.cdcOpts = opts
	}
}

// WithSortingColumns allow specifying the sorting columns in the written metadata.
// If this is set, the user should ensure that records are sorted by these columns,
// otherwise the sorting data will be inconsistent with the sorting_columns metadata.
func WithSortingColumns(cols []SortingColumn) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.sortingCols = cols
	}
}

// WithPageIndexEnabled specifies the default value for whether or not to write page indexes for columns
func WithPageIndexEnabled(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.PageIndexEnabled = enabled
	}
}

// WithPageIndexEnabled specifies a per column value as to enable or disable writing page indexes for the column
func WithPageIndexEnabledFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.indexEnabled[path] = enabled
	}
}

// WithPageIndexEnabledPath is like WithPageIndexEnabledFor, but takes a ColumnPath
func WithPageIndexEnabledPath(path ColumnPath, enabled bool) WriterProperty {
	return WithPageIndexEnabledFor(path.String(), enabled)
}

// WithMaxBloomFilterBytes sets the maximum size for a bloom filter, after which
// it is abandoned and not written to the file.
func WithMaxBloomFilterBytes(nbytes int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		if nbytes < minimumBloomFilterBytes || nbytes > maximumBloomFilterBytes {
			panic("parquet: maximum bloom filter size must be between 32 bytes and 128 MiB")
		}
		cfg.wr.maxBloomFilterBytes = nbytes
	}
}

// WithBloomFilterEnabled sets the default value for whether to enable writing bloom
// filters for columns. This is the default value for all columns, but can be overridden
// by using WithBloomFilterEnabledFor or WithBloomFilterEnabledPath.
func WithBloomFilterEnabled(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.BloomFilterEnabled = enabled
	}
}

// WithBloomFilterEnabledFor specifies a per column value as to enable or disable writing
// bloom filters for the column.
func WithBloomFilterEnabledFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.bloomFilterEnabled[path] = enabled
	}
}

// WithBloomFilterEnabledPath is like WithBloomFilterEnabledFor, but takes a ColumnPath
func WithBloomFilterEnabledPath(path ColumnPath, enabled bool) WriterProperty {
	return WithBloomFilterEnabledFor(path.String(), enabled)
}

// WithBloomFilterFPP sets the default value for the false positive probability for writing
// bloom filters.
func WithBloomFilterFPP(fpp float64) WriterProperty {
	return func(cfg *writerPropConfig) {
		validateBloomFilterFPP(fpp)
		cfg.wr.defColumnProps.BloomFilterFPP = fpp
	}
}

// WithBloomFilterFPPFor specifies a per column value for the false positive probability
// for writing bloom filters.
func WithBloomFilterFPPFor(path string, fpp float64) WriterProperty {
	return func(cfg *writerPropConfig) {
		validateBloomFilterFPP(fpp)
		cfg.bloomFilterFPPs[path] = fpp
	}
}

func validateBloomFilterFPP(fpp float64) {
	if fpp <= 0 || fpp >= 1 || math.IsNaN(fpp) {
		panic("parquet: bloom filter false-positive probability must be in (0, 1)")
	}
}

// WithBloomFilterFPPPath is like WithBloomFilterFPPFor, but takes a ColumnPath
func WithBloomFilterFPPPath(path ColumnPath, fpp float64) WriterProperty {
	return WithBloomFilterFPPFor(path.String(), fpp)
}

// WithAdaptiveBloomFilterEnabled sets the default value for whether to enable writing
// adaptive bloom filters for columns. This is the default value for all columns,
// but can be overridden by using WithAdaptiveBloomFilterEnabledFor or
// WithAdaptiveBloomFilterEnabledPath.
//
// Using an Adaptive Bloom filter will attempt to use multiple candidate bloom filters
// when building the column, with different expected distinct values. It will attempt
// to use the smallest candidate bloom filter that achieves the desired false positive
// probability. Dropping candidates bloom filters that are no longer viable.
func WithAdaptiveBloomFilterEnabled(enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.AdaptiveBloomFilterEnabled = enabled
	}
}

// WithAdaptiveBloomFilterEnabledFor specifies a per column value as to enable or disable writing
// adaptive bloom filters for the column.
func WithAdaptiveBloomFilterEnabledFor(path string, enabled bool) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.adaptiveBloomFilterEnabled[path] = enabled
	}
}

// WithAdaptiveBloomFilterEnabledPath is like WithAdaptiveBloomFilterEnabledFor, but takes a ColumnPath
func WithAdaptiveBloomFilterEnabledPath(path ColumnPath, enabled bool) WriterProperty {
	return WithAdaptiveBloomFilterEnabledFor(path.String(), enabled)
}

// WithBloomFilterCandidates sets the number of candidate bloom filters to use when building
// an adaptive bloom filter.
func WithBloomFilterCandidates(candidates int) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.BloomFilterCandidates = candidates
	}
}

// WithBloomFilterCandidatesFor specifies a per column value for the number of candidate
// bloom filters to use when building an adaptive bloom filter.
func WithBloomFilterCandidatesFor(path string, candidates int) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.numBloomFilterCandidates[path] = candidates
	}
}

// WithBloomFilterCandidatesPath is like WithBloomFilterCandidatesFor, but takes a ColumnPath
func WithBloomFilterCandidatesPath(path ColumnPath, candidates int) WriterProperty {
	return WithBloomFilterCandidatesFor(path.String(), candidates)
}

// WithBloomFilterNDV sets the default value for the expected number of distinct values
// to be written for the column. This is ignored when using adaptive bloom filters.
func WithBloomFilterNDV(ndv int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.wr.defColumnProps.BloomFilterNDV = ndv
	}
}

// WithBloomFilterNDVFor specifies a per column value for the expected number of distinct values
// to be written for the column. This is ignored when using adaptive bloom filters.
func WithBloomFilterNDVFor(path string, ndv int64) WriterProperty {
	return func(cfg *writerPropConfig) {
		cfg.bloomFilterNDVs[path] = ndv
	}
}

// WithBloomFilterNDVPath is like WithBloomFilterNDVFor, but takes a ColumnPath
func WithBloomFilterNDVPath(path ColumnPath, ndv int64) WriterProperty {
	return WithBloomFilterNDVFor(path.String(), ndv)
}

// WriterProperties is the collection of properties to use for writing a parquet file. The values are
// read only once it has been constructed.
type WriterProperties struct {
	mem                 memory.Allocator
	dictPagesize        int64
	batchSize           int64
	maxRowGroupLen      int64
	pageSize            int64
	parquetVersion      Version
	createdBy           string
	dataPageVersion     DataPageVersion
	rootName            string
	rootRepetition      Repetition
	storeDecimalAsInt   bool
	maxBloomFilterBytes int64
	cdcEnabled          bool
	cdcOpts             CDCOptions

	defColumnProps  ColumnProperties
	columnProps     map[string]*ColumnProperties
	encryptionProps *FileEncryptionProperties
	sortingCols     []SortingColumn

	columnChunkBoundsObserver func(ColumnChunkBounds)
}

func defaultWriterProperties() *WriterProperties {
	return &WriterProperties{
		mem:                 memory.DefaultAllocator,
		dictPagesize:        DefaultDictionaryPageSizeLimit,
		batchSize:           DefaultWriteBatchSize,
		maxRowGroupLen:      DefaultMaxRowGroupLen,
		pageSize:            DefaultDataPageSize,
		parquetVersion:      V2_LATEST,
		dataPageVersion:     DataPageV1,
		createdBy:           DefaultCreatedBy,
		rootName:            DefaultRootName,
		rootRepetition:      Repetitions.Repeated,
		maxBloomFilterBytes: DefaultMaxBloomFilterBytes,
		defColumnProps:      DefaultColumnProperties(),
		sortingCols:         []SortingColumn{},
	}
}

// NewWriterProperties takes a list of options for building the properties. If multiple options are used which conflict
// then the last option is the one which will take effect. If no WriterProperty options are provided, then the default
// properties will be utilized for writing.
//
// The Default properties use the following constants:
//
//	Allocator:          memory.DefaultAllocator
//	DictionaryPageSize: DefaultDictionaryPageSizeLimit
//	BatchSize:          DefaultWriteBatchSize
//	MaxRowGroupLength:  DefaultMaxRowGroupLen
//	PageSize:           DefaultDataPageSize
//	ParquetVersion:     V2_LATEST
//	DataPageVersion:    DataPageV1
//	CreatedBy:          DefaultCreatedBy
func NewWriterProperties(opts ...WriterProperty) *WriterProperties {
	cfg := writerPropConfig{
		wr:                         defaultWriterProperties(),
		encodings:                  make(map[string]Encoding),
		codecs:                     make(map[string]compress.Compression),
		compressLevel:              make(map[string]int),
		dictEnabled:                make(map[string]bool),
		dictCostFallback:           make(map[string]bool),
		dictSizeFallback:           make(map[string]Encoding),
		statsEnabled:               make(map[string]bool),
		indexEnabled:               make(map[string]bool),
		bloomFilterNDVs:            make(map[string]int64),
		bloomFilterFPPs:            make(map[string]float64),
		bloomFilterEnabled:         make(map[string]bool),
		adaptiveBloomFilterEnabled: make(map[string]bool),
		numBloomFilterCandidates:   make(map[string]int),
		alpEnabled:                 make(map[string]bool),
		alpVectorSize:              make(map[string]int),
		pforEnabled:                make(map[string]bool),
		pforDeltaEnabled:           make(map[string]bool),
		pforFastLanesDeltaEnabled:  make(map[string]bool),
	}
	for _, o := range opts {
		o(&cfg)
	}

	cfg.wr.columnProps = make(map[string]*ColumnProperties)
	get := func(key string) *ColumnProperties {
		if p, ok := cfg.wr.columnProps[key]; ok {
			return p
		}
		cfg.wr.columnProps[key] = new(ColumnProperties)
		*cfg.wr.columnProps[key] = cfg.wr.defColumnProps
		return cfg.wr.columnProps[key]
	}

	for key, value := range cfg.encodings {
		get(key).Encoding = value
	}

	for key, value := range cfg.codecs {
		get(key).Codec = value
	}

	for key, value := range cfg.compressLevel {
		get(key).CompressionLevel = value
	}

	for key, value := range cfg.dictEnabled {
		get(key).DictionaryEnabled = value
	}

	for key, value := range cfg.dictCostFallback {
		get(key).DictionaryCostFallback = &value
	}

	for key, value := range cfg.statsEnabled {
		get(key).StatsEnabled = value
	}

	for key, value := range cfg.indexEnabled {
		get(key).PageIndexEnabled = value
	}

	for key, value := range cfg.bloomFilterEnabled {
		get(key).BloomFilterEnabled = value
	}

	for key, value := range cfg.bloomFilterFPPs {
		get(key).BloomFilterFPP = value
	}

	for key, value := range cfg.bloomFilterNDVs {
		get(key).BloomFilterNDV = value
	}

	for key, value := range cfg.adaptiveBloomFilterEnabled {
		get(key).AdaptiveBloomFilterEnabled = value
	}

	for key, value := range cfg.numBloomFilterCandidates {
		get(key).BloomFilterCandidates = value
	}

	for key, value := range cfg.alpEnabled {
		get(key).ALPEnabled = value
	}
	for key, value := range cfg.alpVectorSize {
		get(key).ALPVectorSize = value
	}
	for key, value := range cfg.pforEnabled {
		get(key).PFOREnabled = value
	}
	for key, value := range cfg.pforDeltaEnabled {
		get(key).PFORDeltaEnabled = value
	}
	for key, value := range cfg.pforFastLanesDeltaEnabled {
		get(key).PFORFastLanesDeltaEnabled = value
	}

	// The check runs here rather than in the options, because an option that
	// selects ALP may be given before the one that allows it.
	if cfg.wr.defColumnProps.Encoding == Encodings.ALP && !cfg.wr.defColumnProps.ALPEnabled {
		panic("parquet: ALP encoding requires WithALPEncoding(true)")
	}
	checkALPVectorSize("", cfg.wr.defColumnProps.ALPVectorSize)
	if cfg.wr.defColumnProps.Encoding == Encodings.PFOR && !cfg.wr.defColumnProps.PFOREnabled {
		panic("parquet: PFOR encoding requires WithPFOREncoding(true)")
	}
	for path, props := range cfg.wr.columnProps {
		if props.Encoding == Encodings.ALP && !props.ALPEnabled {
			panic(fmt.Sprintf("parquet: ALP encoding for column %q requires WithALPEncoding(true) or WithALPEncodingFor(%q, true)",
				path, path))
		}
		checkALPVectorSize(path, props.ALPVectorSize)
		if props.Encoding == Encodings.PFOR && !props.PFOREnabled {
			panic(fmt.Sprintf("parquet: PFOR encoding for column %q requires WithPFOREncoding(true) or WithPFOREncodingFor(%q, true)",
				path, path))
		}
	}

	for key, enc := range cfg.dictSizeFallback {
		if enc == Encodings.DeltaBinaryPacked && cfg.wr.parquetVersion == V1_0 {
			panic("parquet: DELTA_BINARY_PACKED dictionary fallback requires Parquet version 2")
		}
		get(key).DictionarySizeFallback = enc
	}

	return cfg.wr
}

// ALPEncodingEnabled reports whether columns may use the ALP encoding by
// default. Use ALPEncodingEnabledFor for a specific column.
func (w *WriterProperties) ALPEncodingEnabled() bool { return w.defColumnProps.ALPEnabled }

// ALPVectorSize returns the default number of values in each ALP vector. Use
// ALPVectorSizeFor for a specific column.
func (w *WriterProperties) ALPVectorSize() int { return w.defColumnProps.ALPVectorSize }

// ALPEncodingEnabledFor reports whether the given column may be written with the
// ALP encoding, or the default value if the column was not separately specified.
func (w *WriterProperties) ALPEncodingEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.ALPEnabled
	}
	return w.defColumnProps.ALPEnabled
}

// ALPEncodingEnabledPath is the same as ALPEncodingEnabledFor but takes a
// ColumnPath object.
func (w *WriterProperties) ALPEncodingEnabledPath(path ColumnPath) bool {
	return w.ALPEncodingEnabledFor(path.String())
}

// ALPVectorSizeFor returns how many values each ALP vector of the given column
// holds, or the default if the column was not separately specified.
func (w *WriterProperties) ALPVectorSizeFor(path string) int {
	if p, ok := w.columnProps[path]; ok {
		return p.ALPVectorSize
	}
	return w.defColumnProps.ALPVectorSize
}

// ALPVectorSizePath is the same as ALPVectorSizeFor but takes a ColumnPath
// object.
func (w *WriterProperties) ALPVectorSizePath(path ColumnPath) int {
	return w.ALPVectorSizeFor(path.String())
}

// PFOREncodingEnabled reports whether columns may use the PFOR encoding by
// default. Use PFOREncodingEnabledFor for a specific column.
func (w *WriterProperties) PFOREncodingEnabled() bool { return w.defColumnProps.PFOREnabled }

// PFOREncodingEnabledFor reports whether the given column may be written with
// the PFOR encoding, or the default value if the column was not separately
// specified.
func (w *WriterProperties) PFOREncodingEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.PFOREnabled
	}
	return w.defColumnProps.PFOREnabled
}

// PFOREncodingEnabledPath is the same as PFOREncodingEnabledFor but takes a
// ColumnPath object.
func (w *WriterProperties) PFOREncodingEnabledPath(path ColumnPath) bool {
	return w.PFOREncodingEnabledFor(path.String())
}

// PFORDeltaEncodingEnabled reports whether PFOR vectors may use the delta mode
// by default. Use PFORDeltaEncodingEnabledFor for a specific column.
func (w *WriterProperties) PFORDeltaEncodingEnabled() bool { return w.defColumnProps.PFORDeltaEnabled }

// PFORDeltaEncodingEnabledFor reports whether PFOR vectors of the given column
// may use the delta mode, or the default value if the column was not separately
// specified.
func (w *WriterProperties) PFORDeltaEncodingEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.PFORDeltaEnabled
	}
	return w.defColumnProps.PFORDeltaEnabled
}

// PFORDeltaEncodingEnabledPath is the same as PFORDeltaEncodingEnabledFor but
// takes a ColumnPath object.
func (w *WriterProperties) PFORDeltaEncodingEnabledPath(path ColumnPath) bool {
	return w.PFORDeltaEncodingEnabledFor(path.String())
}

// PFORFastLanesDeltaEncodingEnabled reports whether INT32 PFOR delta vectors are
// stored in FL_ORDER by default. Use PFORFastLanesDeltaEncodingEnabledFor for a
// specific column.
func (w *WriterProperties) PFORFastLanesDeltaEncodingEnabled() bool {
	return w.defColumnProps.PFORFastLanesDeltaEnabled
}

// PFORFastLanesDeltaEncodingEnabledFor reports whether the delta vectors of the
// given column are stored in FL_ORDER, or the default value if the column was
// not separately specified.
func (w *WriterProperties) PFORFastLanesDeltaEncodingEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.PFORFastLanesDeltaEnabled
	}
	return w.defColumnProps.PFORFastLanesDeltaEnabled
}

// PFORFastLanesDeltaEncodingEnabledPath is the same as
// PFORFastLanesDeltaEncodingEnabledFor but takes a ColumnPath object.
func (w *WriterProperties) PFORFastLanesDeltaEncodingEnabledPath(path ColumnPath) bool {
	return w.PFORFastLanesDeltaEncodingEnabledFor(path.String())
}

func checkALPVectorSize(path string, size int) {
	if size >= minALPVectorSize && size <= maxALPVectorSize && size&(size-1) == 0 {
		return
	}
	target := "the ALP vector size"
	if path != "" {
		target += fmt.Sprintf(" of column %q", path)
	}
	panic(fmt.Sprintf("parquet: %s must be a power of two from %d to %d, got %d",
		target, minALPVectorSize, maxALPVectorSize, size))
}

// FileEncryptionProperties returns the current encryption properties that were
// used to create the writer properties.
func (w *WriterProperties) FileEncryptionProperties() *FileEncryptionProperties {
	return w.encryptionProps
}

func (w *WriterProperties) Allocator() memory.Allocator    { return w.mem }
func (w *WriterProperties) CreatedBy() string              { return w.createdBy }
func (w *WriterProperties) RootName() string               { return w.rootName }
func (w *WriterProperties) RootRepetition() Repetition     { return w.rootRepetition }
func (w *WriterProperties) WriteBatchSize() int64          { return w.batchSize }
func (w *WriterProperties) DataPageSize() int64            { return w.pageSize }
func (w *WriterProperties) DictionaryPageSizeLimit() int64 { return w.dictPagesize }

func (w *WriterProperties) Version() Version                 { return w.parquetVersion }
func (w *WriterProperties) DataPageVersion() DataPageVersion { return w.dataPageVersion }
func (w *WriterProperties) MaxRowGroupLength() int64         { return w.maxRowGroupLen }
func (w *WriterProperties) SortingColumns() []SortingColumn  { return w.sortingCols }

// Compression returns the default compression type that will be used for any columns that don't
// have a specific compression defined.
func (w *WriterProperties) Compression() compress.Compression { return w.defColumnProps.Codec }

// CompressionFor will return the compression type that is specified for the given column path, or
// the default compression codec if there isn't one specific to this column.
func (w *WriterProperties) CompressionFor(path string) compress.Compression {
	if p, ok := w.columnProps[path]; ok {
		return p.Codec
	}
	return w.defColumnProps.Codec
}

// CompressionPath is the same as CompressionFor but takes a ColumnPath
func (w *WriterProperties) CompressionPath(path ColumnPath) compress.Compression {
	return w.CompressionFor(path.String())
}

// CompressionLevel returns the default compression level that will be used for any column
// that doesn't have a compression level specified for it.
func (w *WriterProperties) CompressionLevel() int { return w.defColumnProps.CompressionLevel }

// CompressionLevelFor returns the compression level that will be utilized for the given column,
// or the default compression level if the column doesn't have a specific level specified.
func (w *WriterProperties) CompressionLevelFor(path string) int {
	if p, ok := w.columnProps[path]; ok {
		return p.CompressionLevel
	}
	return w.defColumnProps.CompressionLevel
}

// CompressionLevelPath is the same as CompressionLevelFor but takes a ColumnPath object
func (w *WriterProperties) CompressionLevelPath(path ColumnPath) int {
	return w.CompressionLevelFor(path.String())
}

// Encoding returns the default encoding that will be utilized for any columns which don't have a different value
// specified.
func (w *WriterProperties) Encoding() Encoding { return w.defColumnProps.Encoding }

// EncodingFor returns the encoding that will be used for the given column path, or the default encoding if there
// isn't one specified for this column.
func (w *WriterProperties) EncodingFor(path string) Encoding {
	if p, ok := w.columnProps[path]; ok {
		return p.Encoding
	}
	return w.defColumnProps.Encoding
}

// EncodingPath is the same as EncodingFor but takes a ColumnPath object
func (w *WriterProperties) EncodingPath(path ColumnPath) Encoding {
	return w.EncodingFor(path.String())
}

// DictionaryIndexEncoding returns which encoding will be used for the Dictionary Index values based on the
// parquet version. V1 uses PlainDict and V2 uses RLEDict
func (w *WriterProperties) DictionaryIndexEncoding() Encoding {
	if w.parquetVersion == V1_0 {
		return Encodings.PlainDict
	}
	return Encodings.RLEDict
}

// DictionaryPageEncoding returns the encoding that will be utilized for the DictionaryPage itself based on the parquet
// version. V1 uses PlainDict, v2 uses Plain
func (w *WriterProperties) DictionaryPageEncoding() Encoding {
	if w.parquetVersion == V1_0 {
		return Encodings.PlainDict
	}
	return Encodings.Plain
}

// DictionaryEnabled returns the default value as for whether or not dictionary encoding will be utilized for columns
// that aren't separately specified.
func (w *WriterProperties) DictionaryEnabled() bool { return w.defColumnProps.DictionaryEnabled }

// DictionaryEnabledFor returns whether or not dictionary encoding will be used for the specified column when writing
// or the default value if the column was not separately specified.
func (w *WriterProperties) DictionaryEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.DictionaryEnabled
	}
	return w.defColumnProps.DictionaryEnabled
}

// DictionarySizeFallbackFor returns the size-limit fallback for the given column path.
func (w *WriterProperties) DictionarySizeFallbackFor(path string) Encoding {
	if p, ok := w.columnProps[path]; ok {
		return p.DictionarySizeFallback
	}
	return w.defColumnProps.DictionarySizeFallback
}

// DictionaryCostFallbackEnabledFor returns whether the pre-first-page cost-based
// dictionary fallback applies for the given column path: an explicit per-column
// WithDictionaryCostFallbackFor setting wins, otherwise the fallback is enabled
// only when the column is written without page compression, since the cost
// comparison is done on uncompressed sizes.
func (w *WriterProperties) DictionaryCostFallbackEnabledFor(path string) bool {
	p, ok := w.columnProps[path]
	if !ok {
		return w.defColumnProps.Codec == compress.Codecs.Uncompressed
	}
	if p.DictionaryCostFallback != nil {
		return *p.DictionaryCostFallback
	}
	return p.Codec == compress.Codecs.Uncompressed
}

// DictionaryEnabledPath is the same as DictionaryEnabledFor but takes a ColumnPath object.
func (w *WriterProperties) DictionaryEnabledPath(path ColumnPath) bool {
	return w.DictionaryEnabledFor(path.String())
}

// StatisticsEnabled returns the default value for whether or not stats are enabled to be written for columns
// that aren't separately specified.
func (w *WriterProperties) StatisticsEnabled() bool { return w.defColumnProps.StatsEnabled }

// StatisticsEnabledFor returns whether stats will be written for the given column path, or the default value if
// it wasn't separately specified.
func (w *WriterProperties) StatisticsEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.StatsEnabled
	}
	return w.defColumnProps.StatsEnabled
}

// StatisticsEnabledPath is the same as StatisticsEnabledFor but takes a ColumnPath object.
func (w *WriterProperties) StatisticsEnabledPath(path ColumnPath) bool {
	return w.StatisticsEnabledFor(path.String())
}

// PageIndexEnabled returns the default value for whether or not page indexes will be written
func (w *WriterProperties) PageIndexEnabled() bool { return w.defColumnProps.PageIndexEnabled }

// PageIndexEnabledFor returns whether page index writing is enabled for the given column path, or
// the default value if it wasn't specified separately.
func (w *WriterProperties) PageIndexEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.PageIndexEnabled
	}
	return w.defColumnProps.PageIndexEnabled
}

// PageIndexEnabledPath is the same as PageIndexEnabledFor but takes a ColumnPath object
func (w *WriterProperties) PageIndexEnabledPath(path ColumnPath) bool {
	return w.PageIndexEnabledFor(path.String())
}

// MaxStatsSize returns the default maximum size for stats
func (w *WriterProperties) MaxStatsSize() int64 { return w.defColumnProps.MaxStatsSize }

// MaxStatsSizeFor returns the maximum stat size for the given column path
func (w *WriterProperties) MaxStatsSizeFor(path string) int64 {
	if p, ok := w.columnProps[path]; ok {
		return p.MaxStatsSize
	}
	return w.defColumnProps.MaxStatsSize
}

// MaxStatsSizePath is the same as MaxStatsSizeFor but takes a ColumnPath
func (w *WriterProperties) MaxStatsSizePath(path ColumnPath) int64 {
	return w.MaxStatsSizeFor(path.String())
}

// ColumnChunkBoundsObserver returns the callback configured by
// [WithColumnChunkBoundsObserver], or nil if none is configured.
func (w *WriterProperties) ColumnChunkBoundsObserver() func(ColumnChunkBounds) {
	return w.columnChunkBoundsObserver
}

// ColumnEncryptionProperties returns the specific properties for encryption that will be used for the given column path
func (w *WriterProperties) ColumnEncryptionProperties(path string) *ColumnEncryptionProperties {
	if w.encryptionProps != nil {
		return w.encryptionProps.ColumnEncryptionProperties(path)
	}
	return nil
}

// StoreDecimalAsInteger returns the config option controlling whether or not
// to try storing decimal data as an integer type if the precision is low enough
// (1 <= prec <= 18 can be stored as an int), otherwise it will be stored as
// a fixed len byte array.
func (w *WriterProperties) StoreDecimalAsInteger() bool {
	return w.storeDecimalAsInt
}

// ContentDefinedChunking returns the content-defined chunking options and whether
// content-defined chunking is enabled.
func (w *WriterProperties) ContentDefinedChunking() (CDCOptions, bool) {
	return w.cdcOpts, w.cdcEnabled
}

// MaxBloomFilterBytes returns the maximum number of bytes that a bloom filter can use
func (w *WriterProperties) MaxBloomFilterBytes() int64 {
	return w.maxBloomFilterBytes
}

// BloomFilterEnabled returns the default value for whether or not bloom filters are enabled
func (w *WriterProperties) BloomFilterEnabled() bool {
	return w.defColumnProps.BloomFilterEnabled
}

// BloomFilterEnabledFor returns whether or not bloom filters are enabled for the given column path
func (w *WriterProperties) BloomFilterEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.BloomFilterEnabled
	}
	return w.defColumnProps.BloomFilterEnabled
}

// BloomFilterEnabledPath is the same as BloomFilterEnabledFor but takes a ColumnPath
func (w *WriterProperties) BloomFilterEnabledPath(path ColumnPath) bool {
	return w.BloomFilterEnabledFor(path.String())
}

// BloomFilterFPP returns the default false positive probability for bloom filters
func (w *WriterProperties) BloomFilterFPP() float64 {
	return w.defColumnProps.BloomFilterFPP
}

// BloomFilterFPPFor returns the false positive probability for the given column path
func (w *WriterProperties) BloomFilterFPPFor(path string) float64 {
	if p, ok := w.columnProps[path]; ok {
		return p.BloomFilterFPP
	}
	return w.defColumnProps.BloomFilterFPP
}

// BloomFilterFPPPath is the same as BloomFilterFPPFor but takes a ColumnPath
func (w *WriterProperties) BloomFilterFPPPath(path ColumnPath) float64 {
	return w.BloomFilterFPPFor(path.String())
}

// AdaptiveBloomFilterEnabled returns the default value for whether or not adaptive bloom filters are enabled
func (w *WriterProperties) AdaptiveBloomFilterEnabled() bool {
	return w.defColumnProps.AdaptiveBloomFilterEnabled
}

// AdaptiveBloomFilterEnabledFor returns whether or not adaptive bloom filters are enabled for the given column path
func (w *WriterProperties) AdaptiveBloomFilterEnabledFor(path string) bool {
	if p, ok := w.columnProps[path]; ok {
		return p.AdaptiveBloomFilterEnabled
	}
	return w.defColumnProps.AdaptiveBloomFilterEnabled
}

// AdaptiveBloomFilterEnabledPath is the same as AdaptiveBloomFilterEnabledFor but takes a ColumnPath
func (w *WriterProperties) AdaptiveBloomFilterEnabledPath(path ColumnPath) bool {
	return w.AdaptiveBloomFilterEnabledFor(path.String())
}

// BloomFilterCandidates returns the default number of candidates to use for bloom filters
func (w *WriterProperties) BloomFilterCandidates() int {
	return w.defColumnProps.BloomFilterCandidates
}

// BloomFilterCandidatesFor returns the number of candidates to use for the given column path
func (w *WriterProperties) BloomFilterCandidatesFor(path string) int {
	if p, ok := w.columnProps[path]; ok {
		return p.BloomFilterCandidates
	}
	return w.defColumnProps.BloomFilterCandidates
}

// BloomFilterCandidatesPath is the same as BloomFilterCandidatesFor but takes a ColumnPath
func (w *WriterProperties) BloomFilterCandidatesPath(path ColumnPath) int {
	return w.BloomFilterCandidatesFor(path.String())
}

// BloomFilterNDV returns the default number of distinct values to use for bloom filters
func (w *WriterProperties) BloomFilterNDV() int64 {
	return w.defColumnProps.BloomFilterNDV
}

// BloomFilterNDVFor returns the number of distinct values to use for the given column path
func (w *WriterProperties) BloomFilterNDVFor(path string) int64 {
	if p, ok := w.columnProps[path]; ok {
		return p.BloomFilterNDV
	}
	return w.defColumnProps.BloomFilterNDV
}

// BloomFilterNDVPath is the same as BloomFilterNDVFor but takes a ColumnPath
func (w *WriterProperties) BloomFilterNDVPath(path ColumnPath) int64 {
	return w.BloomFilterNDVFor(path.String())
}
