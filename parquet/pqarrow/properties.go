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

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
)

// ArrowWriterProperties are used to determine how to manipulate the arrow data
// when writing it to a parquet file.
type ArrowWriterProperties struct {
	mem                      memory.Allocator
	timestampAsInt96         bool
	coerceTimestamps         bool
	coerceTimestampUnit      arrow.TimeUnit
	allowTruncatedTimestamps bool
	storeSchema              bool
	noMapLogicalType         bool
	writeFiniteVector        bool
	maxConcurrency           int
	// compliantNestedTypes     bool
}

// DefaultWriterProps returns the default properties for the arrow writer,
// which are to use memory.DefaultAllocator and coerceTimestampUnit: arrow.Second.
func DefaultWriterProps() ArrowWriterProperties {
	return ArrowWriterProperties{
		mem:                 memory.DefaultAllocator,
		coerceTimestampUnit: arrow.Second,
	}
}

type config struct {
	props ArrowWriterProperties
}

// WriterOption is a convenience for building up arrow writer properties
type WriterOption func(*config)

// NewArrowWriterProperties creates a new writer properties object by passing in
// a set of options to control the properties. Once created, an individual instance
// of ArrowWriterProperties is immutable.
func NewArrowWriterProperties(opts ...WriterOption) ArrowWriterProperties {
	cfg := config{DefaultWriterProps()}
	for _, o := range opts {
		o(&cfg)
	}
	return cfg.props
}

// WithAllocator specifies the allocator to be used by the writer whenever allocating
// buffers and memory.
func WithAllocator(mem memory.Allocator) WriterOption {
	return func(c *config) {
		c.props.mem = mem
	}
}

// WithDeprecatedInt96Timestamps allows specifying to enable conversion of arrow timestamps
// to int96 columns when constructing the schema. Since int96 is the impala standard, it's
// technically deprecated in terms of parquet files but is sometimes needed.
func WithDeprecatedInt96Timestamps(enabled bool) WriterOption {
	return func(c *config) {
		c.props.timestampAsInt96 = enabled
	}
}

// WithCoerceTimestamps enables coercing of timestamp units to a specific time unit
// when constructing the schema and writing data so that regardless of the unit used
// by the datatypes being written, they will be converted to the desired time unit.
func WithCoerceTimestamps(unit arrow.TimeUnit) WriterOption {
	return func(c *config) {
		c.props.coerceTimestamps = true
		c.props.coerceTimestampUnit = unit
	}
}

// WithTruncatedTimestamps called with true turns off the error that would be returned
// if coercing a timestamp unit would cause a loss of data such as converting from
// nanoseconds to seconds.
func WithTruncatedTimestamps(allow bool) WriterOption {
	return func(c *config) {
		c.props.allowTruncatedTimestamps = allow
	}
}

// WithStoreSchema enables writing a binary serialized arrow schema to the file in metadata
// to enable certain read options (like "read_dictionary") to be set automatically
//
// If called, the arrow schema is serialized and base64 encoded before being added to the
// metadata of the parquet file with the key "ARROW:schema". If the key exists when
// opening a file for read with pqarrow.FileReader, the schema will be used to choose
// types and options when constructing the arrow schema of the resulting data.
func WithStoreSchema() WriterOption {
	return func(c *config) {
		c.props.storeSchema = true
	}
}

// WithFiniteVectorLogicalType enables experimental FINITE_VECTOR writes for
// every eligible fixed-size list in the file. The option is off by default.
// A fixed-size list is eligible when its size is positive and its elements
// are booleans, integers, floats, or decimals. Other fixed-size lists are
// written as plain LIST. A present vector cannot contain null elements, NaN,
// or infinity.
//
// Write, WriteBuffered, and WriteTable check for invalid vectors before
// writing any data from the batch or table.
//
// WriteColumnData, WriteColumnChunked, and WriteArrowToColumn check vectors
// as they write each column. If they find an invalid vector after writing
// starts, the file may be left without the footer it needs to open.
//
// Older Arrow Go versions may panic when reading an unrecognized FINITE_VECTOR
// annotation. Arrow Go versions with the unknown logical type fix can skip
// the annotation. Readers that honor the legacy LIST tag can read the column
// as a plain list.
func WithFiniteVectorLogicalType() WriterOption {
	return func(c *config) {
		c.props.writeFiniteVector = true
	}
}

func WithNoMapLogicalType() WriterOption {
	return func(c *config) {
		c.props.noMapLogicalType = true
	}
}

// WithMaxConcurrency sets the maximum number of leaf columns processed
// concurrently during FileWriter.WriteBuffered calls and when compressing or
// encrypting buffered pages while closing a buffered row group. Values <= 1
// (including the default 0) keep encoding and row-group close serial with no
// goroutine overhead. Serial Write, WriteTable, WriteColumnChunked, and
// WriteColumnData remain sequential.
//
// When n > 1, both the Arrow writer allocator (WithAllocator) and the Parquet
// writer allocator (parquet.WithAllocator) must be safe for concurrent use
// (memory.DefaultAllocator, memory.GoAllocator, and memory.CheckedAllocator
// already are).
//
// Peak transient memory scales with n because up to min(n, leafColumns) workers
// convert and compress simultaneously. WriteArrowToColumn releases its
// dataBuffer as each leaf write finishes.
//
// Errors in WriteBuffered and buffered row-group close are reported
// deterministically in column order.
func WithMaxConcurrency(n int) WriterOption {
	return func(c *config) {
		c.props.maxConcurrency = n
	}
}

// func WithCompliantNestedTypes(enabled bool) WriterOption {
// 	return func(c *config) {
// 		c.props.compliantNestedTypes = enabled
// 	}
// }

type arrowWriteContext struct {
	props      ArrowWriterProperties
	dataBuffer *memory.Buffer
}

func (awc *arrowWriteContext) release() {
	if awc != nil && awc.dataBuffer != nil {
		awc.dataBuffer.Release()
		awc.dataBuffer = nil
	}
}

type arrowCtxKey struct{}

// NewArrowWriteContext is for creating a re-usable context object that contains writer properties
// and other re-usable buffers for writing. The resulting context should not be used to write
// multiple columns concurrently. If nil is passed, then DefaultWriterProps will be used.
func NewArrowWriteContext(ctx context.Context, props *ArrowWriterProperties) context.Context {
	if props == nil {
		p := DefaultWriterProps()
		props = &p
	}
	return context.WithValue(ctx, arrowCtxKey{}, &arrowWriteContext{props: *props})
}

func arrowCtxFromContext(ctx context.Context) *arrowWriteContext {
	awc := ctx.Value(arrowCtxKey{})
	if awc != nil {
		return awc.(*arrowWriteContext)
	}

	return &arrowWriteContext{
		props: DefaultWriterProps(),
	}
}

// ArrowReadProperties is the properties to define how to read a parquet file
// into arrow arrays.
type ArrowReadProperties struct {
	// If Parallel is true, then functions which read multiple columns will read
	// those columns in parallel from the file. Otherwise columns are read serially.
	Parallel bool
	// MaxConcurrency caps the number of concurrent column reads or decodes per
	// read operation (such as GetFieldReaders, ReadRowGroups, or a RecordReader)
	// when Parallel is true. Ignored when Parallel is false.
	// When <= 0, concurrency is uncapped (one goroutine per column/field).
	// When == 1, reads take the serial path without spawning goroutines.
	// At each fan-out level the budget is divided across sibling workers
	// so nested structs can use leftover concurrency without exceeding MaxConcurrency.
	// When PreBuffer is enabled, pre-buffering I/O is governed separately by CacheOptions.MaxConcurrency.
	MaxConcurrency int
	// BatchSize is the size used for calls to NextBatch when reading whole columns
	BatchSize int64
	// PreAllocBinaryData, if true, pre-allocates the BinaryBuilder data buffer at
	// the start of each batch using TotalUncompressedSize and NumRows from the
	// column chunk metadata. This reduces O(log n) realloc cycles per row group
	// for large binary/string columns. Disabled by default.
	PreAllocBinaryData bool
	// PreBuffer, when true, enables lazy per-row-group coalesced column-chunk
	// reads in GetRecordReader and GetRecordReaderWithRowRanges. The plan is
	// stored on the underlying Parquet file.Reader, so another GetRecordReader or
	// GetRecordReaderWithRowRanges call with PreBuffer on the same FileReader
	// replaces any earlier unconsumed plan, and ReadTable or ReadColumn on the
	// same FileReader consumes matching unconsumed columns from the active plan.
	// Disabled by default.
	PreBuffer bool
	// CacheOptions controls coalescing and concurrency when PreBuffer is true.
	// Zero-valued fields use parquet.DefaultCacheOptions defaults.
	CacheOptions parquet.CacheOptions
	// UseNarrowDecimals, if true, decodes Parquet DECIMAL columns with
	// precision <= 9 as Decimal32 and precision <= 18 as Decimal64 when no
	// stored ARROW:schema overrides the type and the physical
	// FIXED_LEN_BYTE_ARRAY width (if used) fits within the narrow type's byte
	// width (4 bytes for Decimal32, 8 bytes for Decimal64). Disabled by default.
	UseNarrowDecimals bool

	readDictIndices   map[int]struct{}
	forceLargeIndices map[int]struct{}
}

// SetForceLarge determines whether a particular column, if it is String or Binary,
// will use the LargeString/LargeBinary variants (with int64 offsets) instead of int32
// offsets. This is specifically useful if you know that particular columns contain more
// than 2GB worth of byte data which would prevent use of int32 offsets.
//
// Passing false will use the default variants while passing true will use the large
// variant. If the passed column index is not a string or binary column, then this will
// have no effect.
func (props *ArrowReadProperties) SetForceLarge(colIdx int, forceLarge bool) {
	if props.forceLargeIndices == nil {
		props.forceLargeIndices = make(map[int]struct{})
	}

	if forceLarge {
		props.forceLargeIndices[colIdx] = struct{}{}
	} else {
		delete(props.forceLargeIndices, colIdx)
	}
}

func (props *ArrowReadProperties) ForceLarge(colIdx int) bool {
	if props.forceLargeIndices == nil {
		return false
	}

	_, ok := props.forceLargeIndices[colIdx]
	return ok
}

// SetReadDict determines whether to read a particular column as dictionary
// encoded or not.
func (props *ArrowReadProperties) SetReadDict(colIdx int, readDict bool) {
	if props.readDictIndices == nil {
		props.readDictIndices = make(map[int]struct{})
	}

	if readDict {
		props.readDictIndices[colIdx] = struct{}{}
	} else {
		delete(props.readDictIndices, colIdx)
	}
}

func (props *ArrowReadProperties) ReadDict(colIdx int) bool {
	if props.readDictIndices == nil {
		return false
	}

	_, ok := props.readDictIndices[colIdx]
	return ok
}

func (props ArrowReadProperties) columnConcurrency(n int) int {
	if !props.Parallel || props.MaxConcurrency == 1 || n <= 1 {
		return 1
	}
	if props.MaxConcurrency <= 0 {
		return n
	}
	return min(n, props.MaxConcurrency)
}

func (props ArrowReadProperties) childProps(conc int) ArrowReadProperties {
	if props.MaxConcurrency <= 0 || conc <= 1 {
		return props
	}
	props.MaxConcurrency = max(1, props.MaxConcurrency/conc)
	return props
}
