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

package avro

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/internal/debug"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/tidwall/sjson"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

var ErrMismatchFields = errors.New("arrow/avro: number of records mismatch")

// Option configures an Avro reader/writer.
type (
	Option func(config)
	config *OCFReader
)

type schemaEdit struct {
	method string
	path   string
	value  any
}

// A saved edit owns its encoded value. An empty string denotes a deletion
// since even an empty JSON string has a non-empty encoding.
type savedSchemaEdit struct {
	path string
	raw  string
}

func (e schemaEdit) freeze() (savedSchemaEdit, error) {
	switch e.method {
	case "delete":
		return savedSchemaEdit{path: e.path}, nil
	case "set":
		// Use sjson's own encoding once, including its treatment of []byte
		// as a string. Only the surrounding array belongs to this wrapper.
		encoded, err := sjson.Set("[null]", "0", e.value)
		if err != nil {
			return savedSchemaEdit{}, err
		}
		return savedSchemaEdit{path: e.path, raw: encoded[1 : len(encoded)-1]}, nil
	default:
		return savedSchemaEdit{}, fmt.Errorf("%w: schema edit method must be 'set' or 'delete'", arrow.ErrInvalid)
	}
}

func (e savedSchemaEdit) apply(schema string) (string, error) {
	if e.raw == "" {
		return sjson.Delete(schema, e.path)
	}
	return sjson.SetRaw(schema, e.path, e.raw)
}

// OCFReader reads Avro OCF files and exposes them as array.RecordBatches.
type OCFReader struct {
	narrow          bool
	sourceSchema    string
	r               *ocf.Reader
	avroSchema      string
	avroSchemaEdits []schemaEdit
	savedEdits      []savedSchemaEdit
	schema          *arrow.Schema

	refs   atomic.Int64
	bld    *array.RecordBuilder
	bldMap *fieldPos
	ldr    *dataLoader
	cur    arrow.RecordBatch
	err    error
	errMu  sync.RWMutex
	readWG sync.WaitGroup

	primed     bool
	readerCtx  context.Context
	readCancel func()
	maxOCF     int
	maxRec     int

	avroChan       chan any
	avroDatumCount atomic.Int64
	avroChanSize   int
	recChan        chan arrow.RecordBatch

	bldDone chan struct{}

	recChanSize int
	chunk       int
	mem         memory.Allocator
}

// NewReader returns a reader that reads from an Avro OCF file and creates
// arrow.RecordBatches from the converted avro data.
func NewOCFReader(r io.Reader, opts ...Option) (*OCFReader, error) {
	ocfr, err := ocf.NewReader(r)
	if err != nil {
		return nil, fmt.Errorf("%w: could not create avro ocfreader", arrow.ErrInvalid)
	}

	rr := &OCFReader{
		r:            ocfr,
		chunk:        1,
		avroChanSize: 500,
		recChanSize:  10,
	}
	rr.refs.Add(1)

	for _, opt := range opts {
		opt(rr)
	}

	rr.avroChan = make(chan any, rr.avroChanSize)
	rr.recChan = make(chan arrow.RecordBatch, rr.recChanSize)
	rr.bldDone = make(chan struct{})
	schema, err := avro.Parse(string(ocfr.Metadata()["avro.schema"]))
	if err != nil {
		return nil, fmt.Errorf("%w: could not parse avro header", arrow.ErrInvalid)
	}
	rr.avroSchema = schema.String()
	if rr.narrow {
		rr.sourceSchema = rr.avroSchema
	}
	for _, e := range rr.avroSchemaEdits {
		if rr.narrow {
			edit, err := e.freeze()
			if err != nil {
				return nil, fmt.Errorf("%w: could not encode schema edit: %w", arrow.ErrInvalid, err)
			}
			rr.savedEdits = append(rr.savedEdits, edit)
			rr.avroSchema, err = edit.apply(rr.avroSchema)
			if err != nil {
				return nil, fmt.Errorf("%w: could not edit avro schema: %w", arrow.ErrInvalid, err)
			}
		} else if err := rr.editAvroSchema(e); err != nil {
			return nil, fmt.Errorf("%w: could not edit avro schema", arrow.ErrInvalid)
		}
	}
	rr.schema, err = readSchema(rr.avroSchema, rr.narrow)
	if err != nil {
		msg := "could not convert avro schema"
		if len(rr.avroSchemaEdits) > 0 {
			msg = "could not parse modified avro schema"
		}
		return nil, fmt.Errorf("%w: %s: %w", arrow.ErrInvalid, msg, err)
	}
	rr.avroSchemaEdits = nil
	if rr.mem == nil {
		rr.mem = memory.DefaultAllocator
	}
	rr.readerCtx, rr.readCancel = context.WithCancel(context.Background())
	rr.readWG.Add(1)
	go func() {
		defer rr.readWG.Done()
		rr.decodeOCFToChan()
	}()

	rr.initBuilder()
	rr.readWG.Add(1)
	go func() {
		defer rr.readWG.Done()
		rr.recordFactory()
	}()
	return rr, nil
}

// Reuse allows the OCFReader to be reused to read another Avro file provided the
// new Avro file has an identical schema. WithNarrowDecimals cannot be enabled
// during reuse. Narrow readers keep the edits supplied at construction and
// reject additional schema edits. A failed call leaves the reader closed
// with its previous settings, so Reuse can be called again.
func (rr *OCFReader) Reuse(r io.Reader, opts ...Option) error {
	rr.Close()
	rr.clearErr()
	ocfr, err := ocf.NewReader(r)
	if err != nil {
		return fmt.Errorf("%w: could not create avro ocfreader", arrow.ErrInvalid)
	}
	schema, err := avro.Parse(string(ocfr.Metadata()["avro.schema"]))
	if err != nil {
		return fmt.Errorf("%w: could not parse avro header", arrow.ErrInvalid)
	}
	// Compare the schemas by their parsing canonical form rather than the raw
	// JSON so that semantically identical schemas differing only in
	// whitespace, field ordering of non-essential attributes, or formatting
	// are still accepted for reuse.
	source := rr.avroSchema
	if rr.narrow {
		source = rr.sourceSchema
	}
	current, err := avro.Parse(source)
	if err != nil {
		return fmt.Errorf("%w: could not parse current avro schema", arrow.ErrInvalid)
	}
	if !bytes.Equal(current.Canonical(), schema.Canonical()) {
		return fmt.Errorf("%w: avro schema mismatch", arrow.ErrInvalid)
	}

	// Stage only the mutable options. Never copy reader locks or let an
	// option append to the live schema edit slice before validation.
	candidate := &OCFReader{
		narrow: rr.narrow, mem: rr.mem, chunk: rr.chunk,
		avroChanSize: rr.avroChanSize, recChanSize: rr.recChanSize,
	}
	for _, opt := range opts {
		opt(candidate)
	}
	if candidate.narrow != rr.narrow {
		return fmt.Errorf("%w: cannot change decimal width on reuse", arrow.ErrInvalid)
	}
	if rr.narrow {
		if len(candidate.avroSchemaEdits) != 0 {
			return fmt.Errorf("%w: cannot change schema edits on reuse", arrow.ErrInvalid)
		}
		// Parsing canonical form omits decimal precision and scale. Compare
		// the effective Arrow schema after replaying the original edits too.
		candidate.avroSchema = schema.String()
		for _, edit := range rr.savedEdits {
			candidate.avroSchema, err = edit.apply(candidate.avroSchema)
			if err != nil {
				return fmt.Errorf("%w: could not edit avro schema: %w", arrow.ErrInvalid, err)
			}
		}
		next, err := readSchema(candidate.avroSchema, true)
		if err != nil {
			return err
		}
		if !rr.schema.Equal(next) {
			return fmt.Errorf("%w: incompatible Arrow schema on reuse", arrow.ErrInvalid)
		}
	}
	rr.r = ocfr
	rr.chunk, rr.mem = candidate.chunk, candidate.mem
	rr.avroChanSize, rr.recChanSize = candidate.avroChanSize, candidate.recChanSize
	if rr.bld != nil {
		rr.bld.Release()
	}
	rr.initBuilder()

	rr.maxOCF = 0
	rr.maxRec = 0
	rr.avroDatumCount.Store(0)
	rr.primed = false

	rr.avroChan = make(chan any, rr.avroChanSize)
	rr.recChan = make(chan arrow.RecordBatch, rr.recChanSize)
	rr.bldDone = make(chan struct{})

	rr.readerCtx, rr.readCancel = context.WithCancel(context.Background())
	rr.readWG.Add(2)
	go func() {
		defer rr.readWG.Done()
		rr.decodeOCFToChan()
	}()
	go func() {
		defer rr.readWG.Done()
		rr.recordFactory()
	}()
	return nil
}

func (rr *OCFReader) initBuilder() {
	if rr.mem == nil {
		rr.mem = memory.DefaultAllocator
	}
	rr.bld = array.NewRecordBuilder(rr.mem, rr.schema)
	rr.bldMap = newFieldPos()
	rr.ldr = newDataLoader()
	for idx, fb := range rr.bld.Fields() {
		mapFieldBuilders(fb, rr.schema.Field(idx), rr.bldMap)
	}
	rr.ldr.drawTree(rr.bldMap)
}

// Err returns the last error encountered during the iteration over the
// underlying Avro file.
func (r *OCFReader) Err() error {
	r.errMu.RLock()
	defer r.errMu.RUnlock()
	return r.err
}

func (r *OCFReader) setErr(err error) {
	if err == nil {
		return
	}
	r.errMu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.errMu.Unlock()
}

func (r *OCFReader) clearErr() {
	r.errMu.Lock()
	r.err = nil
	r.errMu.Unlock()
}

// AvroSchema returns the Avro schema of the Avro OCF
func (r *OCFReader) AvroSchema() string { return r.avroSchema }

// Schema returns the converted Arrow schema of the Avro OCF
func (r *OCFReader) Schema() *arrow.Schema { return r.schema }

// RecordBatch returns the current record batch that has been extracted from the
// underlying Avro OCF file.
// It is valid until the next call to Next.
func (r *OCFReader) RecordBatch() arrow.RecordBatch { return r.cur }

// Record returns the current record that has been extracted from the
// underlying Avro OCF file.
// It is valid until the next call to Next.
//
// Deprecated: Use [RecordBatch] instead.
func (r *OCFReader) Record() arrow.Record { return r.RecordBatch() }

// Metrics returns the maximum queue depth of the Avro record read cache and of the
// converted Arrow record cache.
func (r *OCFReader) Metrics() string {
	return fmt.Sprintf("Max. OCF queue depth: %d/%d  Max. record queue depth: %d/%d", r.maxOCF, r.avroChanSize, r.maxRec, r.recChanSize)
}

// OCFRecordsReadCount returns the number of Avro datum that were read from the Avro file.
func (r *OCFReader) OCFRecordsReadCount() int64 { return r.avroDatumCount.Load() }

// Close closes the OCFReader's Avro record read cache and converted Arrow record cache. OCFReader must
// be closed if the Avro OCF's records have not been read to completion.
func (r *OCFReader) Close() {
	if r.readCancel == nil {
		return
	}
	r.readCancel()
	r.readWG.Wait()
	if r.Err() == nil {
		r.setErr(r.readerCtx.Err())
	}
	for rec := range r.recChan {
		if rec != nil {
			rec.Release()
		}
	}
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	r.readCancel = nil
}

func (r *OCFReader) editAvroSchema(e schemaEdit) error {
	var err error
	switch e.method {
	case "set":
		r.avroSchema, err = sjson.Set(r.avroSchema, e.path, e.value)
		if err != nil {
			return fmt.Errorf("%w: schema edit 'set %s = %v' failure - %v", arrow.ErrInvalid, e.path, e.value, err)
		}
	case "delete":
		r.avroSchema, err = sjson.Delete(r.avroSchema, e.path)
		if err != nil {
			return fmt.Errorf("%w: schema edit 'delete' failure - %v", arrow.ErrInvalid, err)
		}
	default:
		return fmt.Errorf("%w: schema edit method must be 'set' or 'delete'", arrow.ErrInvalid)
	}
	return nil
}

// Next returns whether a Record can be received from the converted record queue.
// The user should check Err() after call to Next that return false to check
// if an error took place.
func (r *OCFReader) Next() bool {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	if r.maxOCF < len(r.avroChan) {
		r.maxOCF = len(r.avroChan)
	}
	if r.maxRec < len(r.recChan) {
		r.maxRec = len(r.recChan)
	}
	select {
	case r.cur = <-r.recChan:
	case <-r.bldDone:
		if len(r.recChan) > 0 {
			r.cur = <-r.recChan
		}
	}
	if r.Err() != nil {
		return false
	}

	return r.cur != nil
}

// WithNarrowDecimals makes [NewOCFReader] use Decimal32 for precisions up to 9
// and Decimal64 for precisions 10 through 18, including in nested fields.
// Higher precisions keep their default Decimal128 or Decimal256 type.
// Without this option, precisions up to 18 also use Decimal128.
//
// Values must fit the selected narrow type's precision and scale exactly.
// The reader keeps this option across calls to [OCFReader.Reuse].
func WithNarrowDecimals() Option {
	return func(cfg config) {
		cfg.narrow = true
	}
}

// WithAllocator specifies the Arrow memory allocator used while building records.
func WithAllocator(mem memory.Allocator) Option {
	return func(cfg config) {
		cfg.mem = mem
	}
}

// WithReadCacheSize specifies the size of the OCF record decode queue, default value
// is 500.
func WithReadCacheSize(n int) Option {
	return func(cfg config) {
		if n < 1 {
			cfg.avroChanSize = 500
		} else {
			cfg.avroChanSize = n
		}
	}
}

// WithRecordCacheSize specifies the size of the converted Arrow record queue, default
// value is 1.
func WithRecordCacheSize(n int) Option {
	return func(cfg config) {
		if n < 1 {
			cfg.recChanSize = 1
		} else {
			cfg.recChanSize = n
		}
	}
}

// WithSchemaEdit specifies modifications to the Avro schema. Supported methods are 'set' and
// 'delete'. Set sets the value for the specified path. Delete deletes the value for the specified path.
// A path is in dot syntax, such as "fields.1" or "fields.0.type". The modified Avro schema is
// validated before conversion to Arrow schema - NewOCFReader will return an error if the modified schema
// cannot be parsed.
func WithSchemaEdit(method, path string, value any) Option {
	return func(cfg config) {
		var e schemaEdit
		e.method = method
		e.path = path
		e.value = value
		cfg.avroSchemaEdits = append(cfg.avroSchemaEdits, e)
	}
}

// WithChunk specifies the chunk size used while reading Avro OCF files.
//
// If n is zero or 1, no chunking will take place and the reader will create
// one record per row.
// If n is greater than 1, chunks of n rows will be read.
// If n is negative, the reader will load the whole Avro OCF file into memory and
// create one big record with all the rows.
func WithChunk(n int) Option {
	return func(cfg config) {
		cfg.chunk = n
	}
}

// Retain increases the reference count by 1.
// Retain may be called simultaneously from multiple goroutines.
func (r *OCFReader) Retain() {
	r.refs.Add(1)
}

// Release decreases the reference count by 1.
// When the reference count goes to zero, the memory is freed.
// Release may be called simultaneously from multiple goroutines.
func (r *OCFReader) Release() {
	debug.Assert(r.refs.Load() > 0, "too many releases")

	if r.refs.Add(-1) == 0 {
		r.Close()
		if r.bld != nil {
			r.bld.Release()
			r.bld = nil
		}
	}
}

var _ array.RecordReader = (*OCFReader)(nil)
