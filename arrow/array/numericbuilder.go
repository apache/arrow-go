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

package array

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/internal/debug"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/json"
)

// numericBuilder implements everything the numeric builders have in common.
// Each exported builder embeds it and adds its constructor and typed New*Array method.
type numericBuilder[T arrow.NumericType] struct {
	builder

	dtype   arrow.DataType
	parse   *numericParser[T]
	data    *memory.Buffer
	rawData []T
}

// initNumericBuilder initializes an already-allocated numericBuilder[T] in place,
// so that the embedded atomic refcount is never copied (see initNumericArray).
func initNumericBuilder[T arrow.NumericType](b *numericBuilder[T], mem memory.Allocator, dtype arrow.DataType, parse *numericParser[T]) {
	b.refCount.Add(1)
	b.mem = mem
	b.dtype = dtype
	b.parse = parse
}

func (b *numericBuilder[T]) Type() arrow.DataType {
	if b.dtype == nil { // declared without its constructor
		dtype, _ := numericDefaults[T]()
		return dtype
	}
	return b.dtype
}

func (b *numericBuilder[T]) parser() *numericParser[T] {
	if b.parse == nil { // declared without its constructor
		_, parse := numericDefaults[T]()
		return parse
	}
	return b.parse
}

// Release decreases the reference count by 1.
// When the reference count goes to zero, the memory is freed.
func (b *numericBuilder[T]) Release() {
	debug.Assert(b.refCount.Load() > 0, "too many releases")

	if b.refCount.Add(-1) == 0 {
		if b.nullBitmap != nil {
			b.nullBitmap.Release()
			b.nullBitmap = nil
		}
		if b.data != nil {
			b.data.Release()
			b.data = nil
			b.rawData = nil
		}
	}
}

func (b *numericBuilder[T]) Append(v T) {
	// Only call Reserve, which cannot be inlined, when there is something to do.
	if b.length >= b.capacity || b.nullBitmap == nil {
		b.Reserve(1)
	}
	b.UnsafeAppend(v)
}

func (b *numericBuilder[T]) AppendNull() {
	if b.length >= b.capacity || b.nullBitmap == nil {
		b.Reserve(1)
	}
	b.UnsafeAppendBoolToBitmap(false)
}

func (b *numericBuilder[T]) AppendNulls(n int) {
	if n <= 0 {
		return
	}
	if n == 1 {
		b.AppendNull()
		return
	}
	b.Reserve(n)
	b.unsafeAppendNulls(n)
}

func (b *numericBuilder[T]) AppendEmptyValue() {
	b.Append(0)
}

func (b *numericBuilder[T]) AppendEmptyValues(n int) {
	if n <= 0 {
		return
	}
	if n == 1 {
		b.AppendEmptyValue()
		return
	}
	b.Reserve(n)
	b.unsafeAppendEmptyValues(b.data.Bytes(), sizeOf[T](), n)
}

func (b *numericBuilder[T]) UnsafeAppend(v T) {
	bitutil.SetBit(b.nullBitmap.Bytes(), b.length)
	b.rawData[b.length] = v
	b.length++
}

func (b *numericBuilder[T]) UnsafeAppendBoolToBitmap(isValid bool) {
	if isValid {
		bitutil.SetBit(b.nullBitmap.Bytes(), b.length)
	} else {
		b.nulls++
	}
	b.length++
}

// AppendValues will append the values in the v slice. The valid slice determines which values
// in v are valid (not null). The valid slice must either be empty or be equal in length to v. If empty,
// all values in v are appended and considered valid.
func (b *numericBuilder[T]) AppendValues(v []T, valid []bool) {
	if len(v) != len(valid) && len(valid) != 0 {
		panic("len(v) != len(valid) && len(valid) != 0")
	}

	if len(v) == 0 {
		return
	}

	b.Reserve(len(v))
	copy(b.rawData[b.length:], v)
	b.builder.unsafeAppendBoolsToBitmap(valid, len(v))
}

func (b *numericBuilder[T]) init(capacity int) {
	b.builder.init(capacity)

	b.data = memory.NewResizableBuffer(b.mem)
	b.data.Resize(sizeOf[T]() * capacity)
	b.rawData = arrow.GetData[T](b.data.Bytes())
}

// Reserve ensures there is enough space for appending n elements
// by checking the capacity and calling Resize if necessary.
func (b *numericBuilder[T]) Reserve(n int) {
	b.builder.reserve(n, b.Resize)
}

// Resize adjusts the space allocated by b to n elements. If n is greater than b.Cap(),
// additional memory will be allocated. If n is smaller, the allocated memory may reduced.
func (b *numericBuilder[T]) Resize(n int) {
	nBuilder := n
	if n < minBuilderCapacity {
		n = minBuilderCapacity
	}

	if b.capacity == 0 {
		b.init(n)
	} else {
		b.builder.resize(nBuilder, b.init)
		b.data.Resize(sizeOf[T]() * n)
		b.rawData = arrow.GetData[T](b.data.Bytes())
	}
}

func (b *numericBuilder[T]) Value(i int) T {
	return b.rawData[i]
}

// NewArray creates an array from the memory buffers used by the builder and resets the builder
// so it can be used to build a new array.
func (b *numericBuilder[T]) NewArray() arrow.Array {
	return newArrayAndRelease(b.newData(), MakeFromData)
}

// newArrayAndRelease hands data over to the array returned by newArray.
func newArrayAndRelease[A arrow.Array](data *Data, newArray func(arrow.ArrayData) A) A {
	arr := newArray(data)
	data.Release()
	return arr
}

func (b *numericBuilder[T]) newData() (data *Data) {
	bytesRequired := sizeOf[T]() * b.length
	if bytesRequired > 0 && bytesRequired < b.data.Len() {
		// trim buffers
		b.data.Resize(bytesRequired)
	}
	data = NewData(b.Type(), b.length, []*memory.Buffer{b.nullBitmap, b.data}, nil, b.nulls, 0)
	b.reset()

	if b.data != nil {
		b.data.Release()
		b.data = nil
		b.rawData = nil
	}

	return
}

func (b *numericBuilder[T]) AppendValueFromString(s string) error {
	if s == NullValueStr {
		b.AppendNull()
		return nil
	}

	v, err := b.parser().text(s, b.Type())
	if err != nil {
		b.AppendNull()
		return err
	}
	b.Append(v)
	return nil
}

func (b *numericBuilder[T]) UnmarshalOne(dec *json.Decoder) error {
	t, err := dec.Token()
	if err != nil {
		return err
	}

	var val T
	switch v := t.(type) {
	case nil:
		b.AppendNull()
		return nil
	case float64:
		val = T(v)
	case string:
		val, err = b.parser().jsonString(v, b.Type())
	case json.Number:
		val, err = b.parser().jsonNumber(v.String(), b.Type())
	default:
		err = errors.New("unexpected JSON token")
	}

	if err != nil {
		return &json.UnmarshalTypeError{
			Value:  fmt.Sprint(t),
			Type:   reflect.TypeFor[T](),
			Offset: dec.InputOffset(),
		}
	}

	b.Append(val)
	return nil
}

func (b *numericBuilder[T]) Unmarshal(dec *json.Decoder) error {
	for dec.More() {
		if err := b.UnmarshalOne(dec); err != nil {
			return err
		}
	}
	return nil
}

func (b *numericBuilder[T]) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	t, err := dec.Token()
	if err != nil {
		return err
	}

	if delim, ok := t.(json.Delim); !ok || delim != '[' {
		return fmt.Errorf("binary builder must unpack from json array, found %s", delim)
	}

	return b.Unmarshal(dec)
}

func sizeOf[T arrow.NumericType]() int {
	var zero T
	return int(unsafe.Sizeof(zero))
}

// parseFunc converts text to a value of the given data type, which only
// matters to the types that have a time unit.
type parseFunc[T arrow.NumericType] func(s string, dtype arrow.DataType) (T, error)

// numericParser holds the conversions that differ between the numeric types.
type numericParser[T arrow.NumericType] struct {
	text       parseFunc[T] // AppendValueFromString
	jsonString parseFunc[T] // quoted JSON values
	jsonNumber parseFunc[T] // bare JSON numbers
}

// numericDefaults returns what a builder for T uses when it was declared without
// its constructor. Types with a unit then have no usable data type.
func numericDefaults[T arrow.NumericType]() (dtype arrow.DataType, _ *numericParser[T]) {
	var (
		zero  T
		parse any
	)
	switch any(zero).(type) {
	case int8:
		dtype, parse = arrow.PrimitiveTypes.Int8, &int8Parser
	case int16:
		dtype, parse = arrow.PrimitiveTypes.Int16, &int16Parser
	case int32:
		dtype, parse = arrow.PrimitiveTypes.Int32, &int32Parser
	case int64:
		dtype, parse = arrow.PrimitiveTypes.Int64, &int64Parser
	case uint8:
		dtype, parse = arrow.PrimitiveTypes.Uint8, &uint8Parser
	case uint16:
		dtype, parse = arrow.PrimitiveTypes.Uint16, &uint16Parser
	case uint32:
		dtype, parse = arrow.PrimitiveTypes.Uint32, &uint32Parser
	case uint64:
		dtype, parse = arrow.PrimitiveTypes.Uint64, &uint64Parser
	case float32:
		dtype, parse = arrow.PrimitiveTypes.Float32, &float32Parser
	case float64:
		dtype, parse = arrow.PrimitiveTypes.Float64, &float64Parser
	case arrow.Date32:
		dtype, parse = arrow.PrimitiveTypes.Date32, &date32Parser
	case arrow.Date64:
		dtype, parse = arrow.PrimitiveTypes.Date64, &date64Parser
	case arrow.Time32:
		dtype, parse = (*arrow.Time32Type)(nil), &time32Parser
	case arrow.Time64:
		dtype, parse = (*arrow.Time64Type)(nil), &time64Parser
	case arrow.Duration:
		dtype, parse = (*arrow.DurationType)(nil), &durationParser
	}
	return dtype, parse.(*numericParser[T])
}

// The parsers are never modified, so all builders share them.
var (
	int8Parser     = intParser[int8]()
	int16Parser    = intParser[int16]()
	int32Parser    = intParser[int32]()
	int64Parser    = intParser[int64]()
	uint8Parser    = uintParser[uint8]()
	uint16Parser   = uintParser[uint16]()
	uint32Parser   = uintParser[uint32]()
	uint64Parser   = uintParser[uint64]()
	float32Parser  = floatParser[float32]()
	float64Parser  = floatParser[float64]()
	date32Parser   = temporalParser(parseDate32)
	date64Parser   = temporalParser(parseDate64)
	time32Parser   = temporalParser(parseTime32)
	time64Parser   = temporalParser(parseTime64)
	durationParser = numericParser[arrow.Duration]{
		text: parseDuration, jsonString: parseJSONDuration, jsonNumber: parseInt[arrow.Duration],
	}
)

func intParser[T arrow.IntType]() numericParser[T] {
	return numericParser[T]{text: parseInt[T], jsonString: parseJSONInt[T], jsonNumber: parseJSONInt[T]}
}

func uintParser[T arrow.UintType]() numericParser[T] {
	return numericParser[T]{text: parseUint[T], jsonString: parseJSONUint[T], jsonNumber: parseJSONUint[T]}
}

func floatParser[T float32 | float64]() numericParser[T] {
	return numericParser[T]{text: parseFloat[T], jsonString: parseFloat[T], jsonNumber: parseFloat[T]}
}

// temporalParser is for dates and times: text goes through parse, JSON numbers must be integers.
func temporalParser[T arrow.IntType](parse parseFunc[T]) numericParser[T] {
	return numericParser[T]{text: parse, jsonString: parse, jsonNumber: parseInt[T]}
}

func parseInt[T arrow.IntType](s string, _ arrow.DataType) (T, error) {
	v, err := strconv.ParseInt(s, 10, sizeOf[T]()*8)
	return T(v), err
}

func parseUint[T arrow.UintType](s string, _ arrow.DataType) (T, error) {
	v, err := strconv.ParseUint(s, 10, sizeOf[T]()*8)
	return T(v), err
}

func parseFloat[T float32 | float64](s string, _ arrow.DataType) (T, error) {
	v, err := strconv.ParseFloat(s, sizeOf[T]()*8)
	return T(v), err
}

// parseJSONInt tries ParseInt first to keep the full precision of large values,
// then falls back to whole numbers in float notation such as "1e3" or "1.0".
func parseJSONInt[T arrow.IntType](s string, dtype arrow.DataType) (T, error) {
	if v, err := parseInt[T](s, dtype); err == nil {
		return v, nil
	}
	limit := math.Ldexp(1, sizeOf[T]()*8-1)
	f, err := parseWholeFloat(s, -limit, limit)
	return T(f), err
}

// parseJSONUint is parseJSONInt for unsigned types.
func parseJSONUint[T arrow.UintType](s string, dtype arrow.DataType) (T, error) {
	if v, err := parseUint[T](s, dtype); err == nil {
		return v, nil
	}
	f, err := parseWholeFloat(s, 0, math.Ldexp(1, sizeOf[T]()*8))
	return T(f), err
}

// parseWholeFloat parses a float that has no fractional part and lies in [lo, hi),
// so that converting it to an integer type with that range is exact.
func parseWholeFloat(s string, lo, hi float64) (float64, error) {
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, err
	}
	// Beyond 2^53, float64 cannot represent every integer exactly, so input like
	// "9.007199254740993e15" may have been silently rounded. Reject conservatively.
	const maxExact = 1 << 53
	// NaN fails every comparison and infinities are out of range.
	if f >= lo && f < hi && math.Abs(f) < maxExact && f == math.Trunc(f) {
		return f, nil
	}
	return 0, strconv.ErrRange
}

func parseDate32(s string, dtype arrow.DataType) (arrow.Date32, error) {
	if v, err := parseInt[arrow.Date32](s, dtype); err == nil {
		return v, nil
	}
	tm, err := time.Parse("2006-01-02", s)
	return arrow.Date32FromTime(tm), err
}

func parseDate64(s string, dtype arrow.DataType) (arrow.Date64, error) {
	if v, err := parseInt[arrow.Date64](s, dtype); err == nil {
		return v, nil
	}
	tm, err := time.Parse("2006-01-02", s)
	return arrow.Date64FromTime(tm), err
}

func parseTime32(s string, dtype arrow.DataType) (arrow.Time32, error) {
	if v, err := parseInt[arrow.Time32](s, dtype); err == nil {
		return v, nil
	}
	return arrow.Time32FromString(s, dtype.(timeType).TimeUnit())
}

func parseTime64(s string, dtype arrow.DataType) (arrow.Time64, error) {
	if v, err := parseInt[arrow.Time64](s, dtype); err == nil {
		return v, nil
	}
	return arrow.Time64FromString(s, dtype.(timeType).TimeUnit())
}

// parseDuration accepts integers in the unit of dtype and forms like 3h2m0.5s,
// which are converted to that unit.
func parseDuration(s string, dtype arrow.DataType) (arrow.Duration, error) {
	if v, err := parseInt[arrow.Duration](s, dtype); err == nil {
		return v, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, err
	}
	return arrow.Duration(d / dtype.(timeType).TimeUnit().Multiplier()), nil
}

// parseJSONDuration is parseDuration that also accepts an integer followed by
// the unit of dtype when it is too large for time.ParseDuration.
func parseJSONDuration(s string, dtype arrow.DataType) (arrow.Duration, error) {
	if v, err := parseInt[arrow.Duration](s, dtype); err == nil {
		return v, nil
	}
	unit := dtype.(timeType).TimeUnit()
	d, err := time.ParseDuration(s)
	if err != nil {
		if count, ok := strings.CutSuffix(s, unit.String()); ok {
			return parseInt[arrow.Duration](count, dtype)
		}
		return 0, err
	}
	if unit == arrow.Second {
		// Unlike the division in parseDuration, Seconds can round up the last
		// nanoseconds of a second in durations of more than about 190 days.
		return arrow.Duration(d.Seconds()), nil
	}
	return arrow.Duration(d / unit.Multiplier()), nil
}

type Int64Builder struct {
	numericBuilder[int64]
}

func NewInt64Builder(mem memory.Allocator) *Int64Builder {
	b := &Int64Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Int64, &int64Parser)
	return b
}

func (b *Int64Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Int64 }

// NewInt64Array creates a Int64 array from the memory buffers used by the builder and resets the Int64Builder
// so it can be used to build a new array.
func (b *Int64Builder) NewInt64Array() *Int64 {
	return newArrayAndRelease(b.newData(), NewInt64Data)
}

type Uint64Builder struct {
	numericBuilder[uint64]
}

func NewUint64Builder(mem memory.Allocator) *Uint64Builder {
	b := &Uint64Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Uint64, &uint64Parser)
	return b
}

func (b *Uint64Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Uint64 }

// NewUint64Array creates a Uint64 array from the memory buffers used by the builder and resets the Uint64Builder
// so it can be used to build a new array.
func (b *Uint64Builder) NewUint64Array() *Uint64 {
	return newArrayAndRelease(b.newData(), NewUint64Data)
}

type Int32Builder struct {
	numericBuilder[int32]
}

func NewInt32Builder(mem memory.Allocator) *Int32Builder {
	b := &Int32Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Int32, &int32Parser)
	return b
}

func (b *Int32Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Int32 }

// NewInt32Array creates a Int32 array from the memory buffers used by the builder and resets the Int32Builder
// so it can be used to build a new array.
func (b *Int32Builder) NewInt32Array() *Int32 {
	return newArrayAndRelease(b.newData(), NewInt32Data)
}

type Uint32Builder struct {
	numericBuilder[uint32]
}

func NewUint32Builder(mem memory.Allocator) *Uint32Builder {
	b := &Uint32Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Uint32, &uint32Parser)
	return b
}

func (b *Uint32Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Uint32 }

// NewUint32Array creates a Uint32 array from the memory buffers used by the builder and resets the Uint32Builder
// so it can be used to build a new array.
func (b *Uint32Builder) NewUint32Array() *Uint32 {
	return newArrayAndRelease(b.newData(), NewUint32Data)
}

type Int16Builder struct {
	numericBuilder[int16]
}

func NewInt16Builder(mem memory.Allocator) *Int16Builder {
	b := &Int16Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Int16, &int16Parser)
	return b
}

func (b *Int16Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Int16 }

// NewInt16Array creates a Int16 array from the memory buffers used by the builder and resets the Int16Builder
// so it can be used to build a new array.
func (b *Int16Builder) NewInt16Array() *Int16 {
	return newArrayAndRelease(b.newData(), NewInt16Data)
}

type Uint16Builder struct {
	numericBuilder[uint16]
}

func NewUint16Builder(mem memory.Allocator) *Uint16Builder {
	b := &Uint16Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Uint16, &uint16Parser)
	return b
}

func (b *Uint16Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Uint16 }

// NewUint16Array creates a Uint16 array from the memory buffers used by the builder and resets the Uint16Builder
// so it can be used to build a new array.
func (b *Uint16Builder) NewUint16Array() *Uint16 {
	return newArrayAndRelease(b.newData(), NewUint16Data)
}

type Int8Builder struct {
	numericBuilder[int8]
}

func NewInt8Builder(mem memory.Allocator) *Int8Builder {
	b := &Int8Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Int8, &int8Parser)
	return b
}

func (b *Int8Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Int8 }

// NewInt8Array creates a Int8 array from the memory buffers used by the builder and resets the Int8Builder
// so it can be used to build a new array.
func (b *Int8Builder) NewInt8Array() *Int8 {
	return newArrayAndRelease(b.newData(), NewInt8Data)
}

type Uint8Builder struct {
	numericBuilder[uint8]
}

func NewUint8Builder(mem memory.Allocator) *Uint8Builder {
	b := &Uint8Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Uint8, &uint8Parser)
	return b
}

func (b *Uint8Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Uint8 }

// NewUint8Array creates a Uint8 array from the memory buffers used by the builder and resets the Uint8Builder
// so it can be used to build a new array.
func (b *Uint8Builder) NewUint8Array() *Uint8 {
	return newArrayAndRelease(b.newData(), NewUint8Data)
}

type Float64Builder struct {
	numericBuilder[float64]
}

func NewFloat64Builder(mem memory.Allocator) *Float64Builder {
	b := &Float64Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Float64, &float64Parser)
	return b
}

func (b *Float64Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Float64 }

// NewFloat64Array creates a Float64 array from the memory buffers used by the builder and resets the Float64Builder
// so it can be used to build a new array.
func (b *Float64Builder) NewFloat64Array() *Float64 {
	return newArrayAndRelease(b.newData(), NewFloat64Data)
}

type Float32Builder struct {
	numericBuilder[float32]
}

func NewFloat32Builder(mem memory.Allocator) *Float32Builder {
	b := &Float32Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Float32, &float32Parser)
	return b
}

func (b *Float32Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Float32 }

// NewFloat32Array creates a Float32 array from the memory buffers used by the builder and resets the Float32Builder
// so it can be used to build a new array.
func (b *Float32Builder) NewFloat32Array() *Float32 {
	return newArrayAndRelease(b.newData(), NewFloat32Data)
}

type Date32Builder struct {
	numericBuilder[arrow.Date32]
}

func NewDate32Builder(mem memory.Allocator) *Date32Builder {
	b := &Date32Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Date32, &date32Parser)
	return b
}

func (b *Date32Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Date32 }

// NewDate32Array creates a Date32 array from the memory buffers used by the builder and resets the Date32Builder
// so it can be used to build a new array.
func (b *Date32Builder) NewDate32Array() *Date32 {
	return newArrayAndRelease(b.newData(), NewDate32Data)
}

type Date64Builder struct {
	numericBuilder[arrow.Date64]
}

func NewDate64Builder(mem memory.Allocator) *Date64Builder {
	b := &Date64Builder{}
	initNumericBuilder(&b.numericBuilder, mem, arrow.PrimitiveTypes.Date64, &date64Parser)
	return b
}

func (b *Date64Builder) Type() arrow.DataType { return arrow.PrimitiveTypes.Date64 }

// NewDate64Array creates a Date64 array from the memory buffers used by the builder and resets the Date64Builder
// so it can be used to build a new array.
func (b *Date64Builder) NewDate64Array() *Date64 {
	return newArrayAndRelease(b.newData(), NewDate64Data)
}

type Time32Builder struct {
	numericBuilder[arrow.Time32]
}

func NewTime32Builder(mem memory.Allocator, dtype *arrow.Time32Type) *Time32Builder {
	b := &Time32Builder{}
	initNumericBuilder(&b.numericBuilder, mem, dtype, &time32Parser)
	return b
}

// NewTime32Array creates a Time32 array from the memory buffers used by the builder and resets the Time32Builder
// so it can be used to build a new array.
func (b *Time32Builder) NewTime32Array() *Time32 {
	return newArrayAndRelease(b.newData(), NewTime32Data)
}

type Time64Builder struct {
	numericBuilder[arrow.Time64]
}

func NewTime64Builder(mem memory.Allocator, dtype *arrow.Time64Type) *Time64Builder {
	b := &Time64Builder{}
	initNumericBuilder(&b.numericBuilder, mem, dtype, &time64Parser)
	return b
}

// NewTime64Array creates a Time64 array from the memory buffers used by the builder and resets the Time64Builder
// so it can be used to build a new array.
func (b *Time64Builder) NewTime64Array() *Time64 {
	return newArrayAndRelease(b.newData(), NewTime64Data)
}

type DurationBuilder struct {
	numericBuilder[arrow.Duration]
}

func NewDurationBuilder(mem memory.Allocator, dtype *arrow.DurationType) *DurationBuilder {
	b := &DurationBuilder{}
	initNumericBuilder(&b.numericBuilder, mem, dtype, &durationParser)
	return b
}

// NewDurationArray creates a Duration array from the memory buffers used by the builder and resets the DurationBuilder
// so it can be used to build a new array.
func (b *DurationBuilder) NewDurationArray() *Duration {
	return newArrayAndRelease(b.newData(), NewDurationData)
}

// AppendValueFromString differs from the other numeric builders in that
// it does not append a null when s cannot be parsed.
func (b *DurationBuilder) AppendValueFromString(s string) error {
	if s == NullValueStr {
		b.AppendNull()
		return nil
	}

	v, err := parseDuration(s, b.Type())
	if err != nil {
		return err
	}
	b.Append(v)
	return nil
}

var (
	_ Builder = (*Int64Builder)(nil)
	_ Builder = (*Uint64Builder)(nil)
	_ Builder = (*Float64Builder)(nil)
	_ Builder = (*Int32Builder)(nil)
	_ Builder = (*Uint32Builder)(nil)
	_ Builder = (*Float32Builder)(nil)
	_ Builder = (*Int16Builder)(nil)
	_ Builder = (*Uint16Builder)(nil)
	_ Builder = (*Int8Builder)(nil)
	_ Builder = (*Uint8Builder)(nil)
	_ Builder = (*Time32Builder)(nil)
	_ Builder = (*Time64Builder)(nil)
	_ Builder = (*Date32Builder)(nil)
	_ Builder = (*Date64Builder)(nil)
	_ Builder = (*DurationBuilder)(nil)
)
