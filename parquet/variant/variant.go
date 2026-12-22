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

package variant

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/google/uuid"
)

//go:generate go tool stringer -type=BasicType -linecomment -output=basic_type_stringer.go
//go:generate go tool stringer -type=PrimitiveType -linecomment -output=primitive_type_stringer.go

// BasicType represents the fundamental type category of a variant value.
type BasicType int

const (
	BasicUndefined   BasicType = iota - 1 // Unknown
	BasicPrimitive                        // Primitive
	BasicShortString                      // ShortString
	BasicObject                           // Object
	BasicArray                            // Array
)

func basicTypeFromHeader(hdr byte) BasicType {
	// because we're doing hdr & 0x3, it is impossible for the result
	// to be outside of the range of BasicType. Therefore, we don't
	// need to perform any checks. The value will always be [0,3]
	return BasicType(hdr & basicTypeMask)
}

// PrimitiveType represents specific primitive data types within the variant format.
type PrimitiveType int

const (
	PrimitiveInvalid            PrimitiveType = iota - 1 // Unknown
	PrimitiveNull                                        // Null
	PrimitiveBoolTrue                                    // BoolTrue
	PrimitiveBoolFalse                                   // BoolFalse
	PrimitiveInt8                                        // Int8
	PrimitiveInt16                                       // Int16
	PrimitiveInt32                                       // Int32
	PrimitiveInt64                                       // Int64
	PrimitiveDouble                                      // Double
	PrimitiveDecimal4                                    // Decimal32
	PrimitiveDecimal8                                    // Decimal64
	PrimitiveDecimal16                                   // Decimal128
	PrimitiveDate                                        // Date
	PrimitiveTimestampMicros                             // Timestamp(micros)
	PrimitiveTimestampMicrosNTZ                          // TimestampNTZ(micros)
	PrimitiveFloat                                       // Float
	PrimitiveBinary                                      // Binary
	PrimitiveString                                      // String
	PrimitiveTimeMicrosNTZ                               // TimeNTZ(micros)
	PrimitiveTimestampNanos                              // Timestamp(nanos)
	PrimitiveTimestampNanosNTZ                           // TimestampNTZ(nanos)
	PrimitiveUUID                                        // UUID
)

func primitiveTypeFromHeader(hdr byte) PrimitiveType {
	return PrimitiveType((hdr >> basicTypeBits) & typeInfoMask)
}

// Type represents the high-level variant data type.
// This is what applications typically use to identify the type of a variant value.
type Type int

const (
	Object Type = iota
	Array
	Null
	Bool
	Int8
	Int16
	Int32
	Int64
	String
	Double
	Decimal4
	Decimal8
	Decimal16
	Date
	TimestampMicros
	TimestampMicrosNTZ
	Float
	Binary
	Time
	TimestampNanos
	TimestampNanosNTZ
	UUID
)

const (
	versionMask        uint8 = 0x0F
	sortedStrMask      uint8 = 0b10000
	basicTypeMask      uint8 = 0x3
	basicTypeBits      uint8 = 2
	typeInfoMask       uint8 = 0x3F
	hdrSizeBytes             = 1
	minOffsetSizeBytes       = 1
	maxOffsetSizeBytes       = 4

	// mask is applied after shift
	offsetSizeMask       uint8 = 0b11
	offsetSizeBitShift   uint8 = 6
	supportedVersion           = 1
	maxShortStringSize         = 0x3F
	metadataMaxSizeLimit       = 128 * 1024 * 1024 // 128MB
	maxValidationDepth         = 1024              // bounds memory used while validating nested values.
)

var (
	// EmptyMetadataBytes contains a minimal valid metadata section with no dictionary entries.
	EmptyMetadataBytes = [3]byte{0x1, 0, 0}

	ErrInvalidMetadata = errors.New("invalid variant metadata")
)

// Metadata represents the dictionary part of a variant value, which stores
// the keys used in object values.
type Metadata struct {
	data         []byte
	dictSize     uint32
	offsetSize   uint8
	sortedUnique bool
}

// NewMetadata creates a Metadata instance from a raw byte slice.
// It validates the metadata format and borrows data without copying;
// callers must not mutate data in place (use Clone to own a copy).
func NewMetadata(data []byte) (Metadata, error) {
	m := Metadata{data: data}
	if len(data) < hdrSizeBytes+minOffsetSizeBytes*2 {
		return m, fmt.Errorf("%w: too short: size=%d", ErrInvalidMetadata, len(data))
	}

	if m.Version() != supportedVersion {
		return m, fmt.Errorf("%w: unsupported version: %d", ErrInvalidMetadata, m.Version())
	}

	offsetSz := m.OffsetSize()
	if int(offsetSz+hdrSizeBytes) > len(data) {
		return m, fmt.Errorf("%w: too short for dictionary size", ErrInvalidMetadata)
	}

	dictSize := readLEU32(data[hdrSizeBytes : hdrSizeBytes+offsetSz])

	valuesStart := uint64(hdrSizeBytes) + (uint64(dictSize)+2)*uint64(offsetSz)
	if valuesStart > uint64(len(data)) {
		return m, fmt.Errorf("%w: offset table out of range: %d > %d",
			ErrInvalidMetadata, valuesStart, len(data))
	}

	// The table position can exceed 255 even when offsets use only two bytes.
	offsetWidth := int(offsetSz)
	offsetPos := hdrSizeBytes + offsetWidth
	if first := readLEU32(data[offsetPos : offsetPos+offsetWidth]); first != 0 {
		return m, fmt.Errorf("%w: first offset must be zero: %d", ErrInvalidMetadata, first)
	}

	sortedAndUnique := data[0]&sortedStrMask != 0
	var prevKey []byte
	offsetStart := uint32(0)
	for i := range dictSize {
		offsetPos += offsetWidth
		end := readLEU32(data[offsetPos : offsetPos+offsetWidth])
		if end < offsetStart {
			return m, fmt.Errorf("%w: offsets are not monotonic: %d < %d",
				ErrInvalidMetadata, end, offsetStart)
		}
		if valuesStart+uint64(end) > uint64(len(data)) {
			return m, fmt.Errorf("%w: string data out of range: %d + %d > %d",
				ErrInvalidMetadata, valuesStart, end, len(data))
		}

		if sortedAndUnique {
			curKey := data[valuesStart+uint64(offsetStart) : valuesStart+uint64(end)]
			if i > 0 && bytes.Compare(prevKey, curKey) >= 0 {
				// Ignore an inconsistent sorted_strings hint rather than failing
				// NewMetadata so files written by earlier releases (e.g., duplicate
				// keys via NewBuilderFromMeta) remain readable and fall back to a
				// linear IdFor scan.
				sortedAndUnique = false
			}
			prevKey = curKey
		}
		offsetStart = end
	}

	m.dictSize = dictSize
	m.offsetSize = offsetSz
	m.sortedUnique = sortedAndUnique
	return m, nil
}

// Clone creates a deep copy of the metadata.
func (m *Metadata) Clone() Metadata {
	clone := *m
	clone.data = bytes.Clone(m.data)
	return clone
}

func (m Metadata) keyBytesAt(id uint32) []byte {
	valuesStart := hdrSizeBytes + (int(m.dictSize)+2)*int(m.offsetSize)
	var start, end uint32
	switch m.offsetSize {
	case 1:
		pos := hdrSizeBytes + int(id) + 1
		start, end = uint32(m.data[pos]), uint32(m.data[pos+1])
	case 2:
		v := binary.LittleEndian.Uint32(m.data[hdrSizeBytes+(int(id)+1)*2:])
		start, end = v&0xFFFF, v>>16
	case 3:
		pos := hdrSizeBytes + (int(id)+1)*3
		b := m.data[pos : pos+6]
		start = uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16
		end = uint32(b[3]) | uint32(b[4])<<8 | uint32(b[5])<<16
	case 4:
		v := binary.LittleEndian.Uint64(m.data[hdrSizeBytes+(int(id)+1)*4:])
		start, end = uint32(v), uint32(v>>32)
	}
	return m.data[valuesStart+int(start) : valuesStart+int(end)]
}

// Bytes returns the raw byte representation of the metadata.
func (m Metadata) Bytes() []byte { return m.data }

// Version returns the metadata format version.
func (m Metadata) Version() uint8 { return m.data[0] & versionMask }

// SortedAndUnique returns whether the keys in the metadata dictionary are
// marked sorted_strings=1 and verified to be strictly sorted and unique.
func (m Metadata) SortedAndUnique() bool { return m.sortedUnique }

// OffsetSize returns the size in bytes used to store offsets in the metadata.
func (m Metadata) OffsetSize() uint8 {
	return ((m.data[0] >> offsetSizeBitShift) & offsetSizeMask) + 1
}

// DictionarySize returns the number of keys in the metadata dictionary.
func (m Metadata) DictionarySize() uint32 { return m.dictSize }

// SizeBytes returns the metadata's own byte length, so a caller can split a
// buffer that stores metadata concatenated with a value at data[m.SizeBytes():].
func (m Metadata) SizeBytes() int {
	if len(m.data) == 0 {
		return 0
	}

	offsetSz := uint64(m.OffsetSize())
	if uint64(len(m.data)) < uint64(hdrSizeBytes)+offsetSz {
		return len(m.data)
	}

	dictSize := uint64(readLEU32(m.data[hdrSizeBytes : hdrSizeBytes+int(offsetSz)]))
	// Final offset (index dictSize) is the string-region length; it starts at valuesStart.
	lastOffsetPos := uint64(hdrSizeBytes) + offsetSz*(1+dictSize)
	valuesStart := lastOffsetPos + offsetSz
	if valuesStart > uint64(len(m.data)) {
		return len(m.data)
	}

	size := valuesStart + uint64(readLEU32(m.data[lastOffsetPos:valuesStart]))
	if size > uint64(len(m.data)) {
		return len(m.data)
	}
	return int(size)
}

// KeyAt returns the string key at the given dictionary ID.
// Returns an error if the ID is out of range.
func (m Metadata) KeyAt(id uint32) (string, error) {
	if id >= m.dictSize {
		return "", fmt.Errorf("invalid variant metadata: id out of range: %d >= %d",
			id, m.dictSize)
	}

	key := m.keyBytesAt(id)
	return unsafe.String(unsafe.SliceData(key), len(key)), nil
}

// IdFor returns the dictionary IDs for the given key.
// If the metadata is sorted and unique, this performs a binary search.
// Otherwise, it performs a linear search.
//
// If the metadata is not sorted and unique, then it's possible that multiple
// IDs will be returned for the same key.
func (m Metadata) IdFor(key string) []uint32 {
	k := unsafe.Slice(unsafe.StringData(key), len(key))

	if m.SortedAndUnique() {
		idx, found := sort.Find(int(m.dictSize), func(i int) int {
			return bytes.Compare(k, m.keyBytesAt(uint32(i)))
		})
		if found {
			return []uint32{uint32(idx)}
		}
		return nil
	}

	var ret []uint32
	offsetWidth := int(m.offsetSize)
	valuesStart := hdrSizeBytes + (int(m.dictSize)+2)*offsetWidth
	pos := hdrSizeBytes + offsetWidth
	start := uint32(0)
	for i := range m.dictSize {
		pos += offsetWidth
		end := readLEU32(m.data[pos : pos+offsetWidth])
		if bytes.Equal(m.data[valuesStart+int(start):valuesStart+int(end)], k) {
			ret = append(ret, i)
		}
		start = end
	}

	return ret
}

// DecimalValue represents a decimal number with a specified scale.
// The generic parameter T can be any supported variant decimal type (Decimal32, Decimal64, Decimal128).
type DecimalValue[T decimal.DecimalTypes] struct {
	Scale uint8
	Value decimal.Num[T]
}

// MarshalJSON implements the json.Marshaler interface for DecimalValue.
func (v DecimalValue[T]) MarshalJSON() ([]byte, error) {
	return []byte(v.Value.ToString(int32(v.Scale))), nil
}

// ArrayValue represents an array of variant values.
type ArrayValue struct {
	value []byte
	meta  Metadata

	numElements uint32
	dataStart   uint64
	offsetSize  uint8
	offsetStart uint64
}

// Len returns the number of elements in the array.
func (v ArrayValue) Len() uint32 { return v.numElements }

// Values returns an iterator for the elements in the array, allowing
// for lazy evaluation of the offsets (for the situation where not all elements
// are iterated).
func (v ArrayValue) Values() iter.Seq[Value] {
	return func(yield func(Value) bool) {
		for i := range v.numElements {
			if !yield(v.element(i)) {
				return
			}
		}
	}
}

// Value returns the Value at the specified index.
// Returns an error if the index is out of range.
func (v ArrayValue) Value(i uint32) (Value, error) {
	if i >= v.numElements {
		return Value{}, fmt.Errorf("%w: invalid array value: index out of range: %d >= %d",
			arrow.ErrIndex, i, v.numElements)
	}

	return v.element(i), nil
}

func (v ArrayValue) element(i uint32) Value {
	width := uint64(v.offsetSize)
	idx := v.offsetStart + uint64(i)*width
	start := v.dataStart + uint64(readLEU32(v.value[idx:idx+width]))
	end := v.dataStart + uint64(readLEU32(v.value[idx+width:idx+2*width]))
	return trimValue(v.meta, v.value[start:end])
}

// ObjectValue represents an object (map/dictionary) of key-value pairs.
type ObjectValue struct {
	*objectValueData
}

// An object's field offsets are listed in key order, but the encoding does not
// require the values themselves to be laid out in that order. A field's value
// therefore ends at the next larger offset in the object, which is the next
// field's offset only when the offsets increase with the key order.
type objectValueData struct {
	objectValueView

	// fieldEndsState records which of the fieldEnds* states below applies.
	// It is shared by every copy of the ObjectValue and updated atomically,
	// since lookups on one value may run concurrently.
	fieldEndsState atomic.Uint32
	// fieldEndsOnce guards building fieldEnds for an unordered object.
	fieldEndsOnce sync.Once
	// fieldEnds holds the end offset of each field's value, by field index.
	// It is only set in the fieldEndsIndexed state.
	fieldEnds []uint32
}

// Validation and JSON streaming use the view without allocating a field-end cache.
type objectValueView struct {
	value []byte
	meta  Metadata
	compoundLayout
}

const (
	// fieldEndsUnknown: no lookup has scanned the offsets yet. The first lookup
	// scans them once to find its own field's end and picks the next state.
	fieldEndsUnknown uint32 = iota
	// fieldEndsOrdered: offsets increase with the field index, so field i
	// ends where field i+1 starts.
	fieldEndsOrdered
	// fieldEndsUnordered: offsets are out of order. The next lookup builds
	// fieldEnds and moves to fieldEndsIndexed.
	fieldEndsUnordered
	// fieldEndsIndexed: fieldEnds holds every field's end offset.
	fieldEndsIndexed
)

// ObjectField represents a key-value pair in an object.
type ObjectField struct {
	Key   string
	Value Value
}

// NumElements returns the number of fields in the object.
func (v ObjectValue) NumElements() uint32 {
	if v.objectValueData == nil {
		return 0
	}
	return v.numElements
}

// ValueByKey returns the field with the specified key.
// Returns arrow.ErrNotFound if the key doesn't exist.
func (v ObjectValue) ValueByKey(key string) (ObjectField, error) {
	if v.objectValueData == nil {
		return ObjectField{}, arrow.ErrNotFound
	}
	i, err := v.findKey(key)
	if err != nil {
		return ObjectField{}, err
	}
	return ObjectField{Key: key, Value: v.fieldValue(i)}, nil
}

// findKey returns the index of the field with the specified key.
// Returns arrow.ErrNotFound if the key doesn't exist.
func (v *objectValueView) findKey(key string) (uint32, error) {
	n := v.numElements

	// if total list size is smaller than threshold, linear search will
	// likely be faster than a binary search
	const binarySearchThreshold = 32
	if n < binarySearchThreshold {
		for i := range n {
			k, err := v.fieldKey(i)
			if err != nil {
				return 0, err
			}
			if k == key {
				return i, nil
			}
		}
		return 0, arrow.ErrNotFound
	}

	i, j := uint32(0), n
	for i < j {
		mid := (i + j) >> 1
		k, err := v.fieldKey(mid)
		if err != nil {
			return 0, err
		}

		switch strings.Compare(k, key) {
		case -1:
			i = mid + 1
		case 0:
			return mid, nil
		case 1:
			j = mid
		}
	}

	return 0, arrow.ErrNotFound
}

// valueByKeyOnce looks up a single field without building the field-end
// cache, so it does not allocate. Use ObjectValue for repeated lookups.
func (v *objectValueView) valueByKeyOnce(key string) (Value, error) {
	i, err := v.findKey(key)
	if err != nil {
		return Value{}, err
	}
	start := v.fieldOffsetAt(i)
	end, _ := v.scanFieldEnd(i, start)
	return trimValue(v.meta, v.value[v.dataStart+uint64(start):v.dataStart+uint64(end)]), nil
}

// FieldAt returns the field at the specified index.
// Returns an error if the index is out of range.
func (v ObjectValue) FieldAt(i uint32) (ObjectField, error) {
	if n := v.NumElements(); i >= n {
		return ObjectField{}, fmt.Errorf("%w: invalid object value: index out of range: %d >= %d",
			arrow.ErrIndex, i, n)
	}

	key, err := v.fieldKey(i)
	if err != nil {
		return ObjectField{}, err
	}
	return ObjectField{Key: key, Value: v.fieldValue(i)}, nil
}

func (v *objectValueView) fieldKey(i uint32) (string, error) {
	key, err := v.meta.KeyAt(v.fieldIDAt(i))
	if err != nil {
		idx := v.idStart + uint64(i)*uint64(v.idSize)
		return "", fmt.Errorf("invalid object value: fieldID at idx %d is not in metadata", idx)
	}
	return key, nil
}

func (v *objectValueView) fieldIDAt(i uint32) uint32 {
	pos := v.idStart + uint64(i)*uint64(v.idSize)
	return readLEU32(v.value[pos : pos+uint64(v.idSize)])
}

func (v *objectValueView) fieldOffsetAt(i uint32) uint32 {
	pos := v.offsetStart + uint64(i)*uint64(v.offsetSize)
	return readLEU32(v.value[pos : pos+uint64(v.offsetSize)])
}

func (v ObjectValue) fieldValue(i uint32) Value {
	start := v.fieldOffsetAt(i)
	end := v.fieldEnd(i, start)
	return trimValue(v.meta, v.value[v.dataStart+uint64(start):v.dataStart+uint64(end)])
}

func (v ObjectValue) fieldEnd(i, start uint32) uint32 {
	switch v.fieldEndsState.Load() {
	case fieldEndsOrdered:
		return v.fieldOffsetAt(i + 1)
	case fieldEndsUnknown:
		// A single lookup only needs one field boundary, not an index.
		end, state := v.scanFieldEnd(i, start)
		v.fieldEndsState.CompareAndSwap(fieldEndsUnknown, state)
		return end
	case fieldEndsUnordered:
		v.fieldEndsOnce.Do(func() {
			v.fieldEnds = v.indexUnorderedFieldEnds()
			v.fieldEndsState.Store(fieldEndsIndexed)
		})
	}
	return v.fieldEnds[i]
}

func (v *objectValueView) scanFieldEnd(i, start uint32) (end, state uint32) {
	end = v.fieldOffsetAt(v.numElements)
	state = fieldEndsOrdered
	var previous uint32
	for j := range v.numElements {
		offset := v.fieldOffsetAt(j)
		if j != 0 && offset <= previous {
			state = fieldEndsUnordered
		}
		previous = offset
		if j != i && offset >= start && offset < end {
			end = offset
		}
	}
	return end, state
}

func (v ObjectValue) indexUnorderedFieldEnds() []uint32 {
	type fieldPosition struct {
		offset uint32
		index  uint32
	}
	var inline [64]fieldPosition
	positions := inline[:0]
	if v.numElements > uint32(cap(positions)) {
		positions = make([]fieldPosition, 0, v.numElements)
	}
	for i := range v.numElements {
		positions = append(positions, fieldPosition{offset: v.fieldOffsetAt(i), index: i})
	}
	slices.SortFunc(positions, func(a, b fieldPosition) int {
		return cmp.Compare(a.offset, b.offset)
	})

	// Associate each physical end with its field's index in key order.
	ends := make([]uint32, v.numElements)
	end := v.fieldOffsetAt(v.numElements)
	for i := len(positions) - 1; i >= 0; i-- {
		field := positions[i]
		if i > 0 && positions[i-1].offset == field.offset {
			// Fields with duplicate offsets do not have separate ranges.
			end = field.offset
		}
		ends[field.index] = end
		end = field.offset
	}
	return ends
}

// Values returns an iterator over all key-value pairs in the object.
func (v ObjectValue) Values() iter.Seq2[string, Value] {
	return func(yield func(string, Value) bool) {
		for i := range v.NumElements() {
			key, err := v.fieldKey(i)
			if err != nil {
				return
			}
			if !yield(key, v.fieldValue(i)) {
				return
			}
		}
	}
}

var NullValue = Value{meta: Metadata{data: EmptyMetadataBytes[:]}, value: []byte{0}}

// Value represents a variant value of any type.
type Value struct {
	value []byte
	meta  Metadata
}

func trimValue(meta Metadata, value []byte) Value {
	value = value[:len(value):len(value)]
	var size uint64
	switch kind := basicTypeFromHeader(value[0]); kind {
	case BasicPrimitive:
		n, err := validatePrimitiveValue(value)
		if err != nil {
			panic(err)
		}
		size = uint64(n)
	case BasicShortString:
		size = 1 + uint64(value[0]>>basicTypeBits)
	case BasicArray, BasicObject:
		layout, err := readCompoundLayout(value, kind)
		if err != nil {
			panic(err)
		}
		size = layout.encodedSize(value)
	}
	// Use the wide size for slicing so a malformed size cannot wrap on 32-bit systems.
	return Value{value: value[:size:size], meta: meta}
}

type compoundLayout struct {
	numElements uint32
	idStart     uint64
	idSize      uint8
	offsetStart uint64
	offsetSize  uint8
	dataStart   uint64
}

func readCompoundLayout(value []byte, kind BasicType) (compoundLayout, error) {
	typeInfo := value[0] >> basicTypeBits
	var idSize uint8
	largeBit := byte(1 << 2)
	container := "array"
	if kind == BasicObject {
		idSize = ((typeInfo >> 2) & 0b11) + 1
		largeBit = 1 << 4
		container = "object"
	}

	idStart := uint64(2)
	if typeInfo&largeBit != 0 {
		idStart = 5
	}
	if idStart > uint64(len(value)) {
		return compoundLayout{}, fmt.Errorf("invalid variant value: %s size requires %d bytes, got %d", container, idStart, len(value))
	}
	numElements := readLEU32(value[1:idStart])
	offsetSize := (typeInfo & 0b11) + 1
	offsetStart := idStart + uint64(numElements)*uint64(idSize)
	dataStart := offsetStart + (uint64(numElements)+1)*uint64(offsetSize)
	if dataStart > uint64(len(value)) {
		return compoundLayout{}, fmt.Errorf("invalid variant value: %s offset table ends at %d, got %d bytes", container, dataStart, len(value))
	}
	return compoundLayout{
		numElements: numElements,
		idStart:     idStart,
		idSize:      idSize,
		offsetStart: offsetStart,
		offsetSize:  offsetSize,
		dataStart:   dataStart,
	}, nil
}

func (l compoundLayout) encodedSize(value []byte) uint64 {
	// The terminal offset gives the logical end of the compound value.
	dataSize := readLEU32(value[l.dataStart-uint64(l.offsetSize) : l.dataStart])
	return l.dataStart + uint64(dataSize)
}

func parseArrayHeader(value []byte) (numElements uint32, offsetSize uint8, offsetStart, dataStart uint64, err error) {
	layout, err := readCompoundLayout(value, BasicArray)
	return layout.numElements, layout.offsetSize, layout.offsetStart, layout.dataStart, err
}

func parseObjectView(meta Metadata, value []byte) (objectValueView, error) {
	layout, err := readCompoundLayout(value, BasicObject)
	if err != nil {
		return objectValueView{}, err
	}
	return objectValueView{value: value, meta: meta, compoundLayout: layout}, nil
}

func parseObjectHeader(meta Metadata, value []byte) (ObjectValue, error) {
	view, err := parseObjectView(meta, value)
	if err != nil {
		return ObjectValue{}, err
	}
	return ObjectValue{objectValueData: &objectValueData{objectValueView: view}}, nil
}

// NewWithMetadata creates a Value with the provided metadata and value bytes.
func NewWithMetadata(meta Metadata, value []byte) (Value, error) {
	if len(value) == 0 {
		return Value{}, errors.New("invalid variant value: empty")
	}
	if err := validateValueBytes(meta, value); err != nil {
		return Value{}, err
	}

	return Value{value: value, meta: meta}, nil
}

func validateValueBytes(meta Metadata, value []byte) error {
	size, err := validateValue(meta, value)
	if err != nil {
		return err
	}
	if size != len(value) {
		return fmt.Errorf("invalid variant value: trailing bytes")
	}
	return nil
}

func validatePrimitiveValue(value []byte) (int, error) {
	primitiveType := primitiveTypeFromHeader(value[0])
	want := 0
	switch primitiveType {
	case PrimitiveNull, PrimitiveBoolTrue, PrimitiveBoolFalse:
		want = 1
	case PrimitiveInt8:
		want = 2
	case PrimitiveInt16:
		want = 3
	case PrimitiveInt32, PrimitiveDate, PrimitiveFloat:
		want = 5
	case PrimitiveInt64, PrimitiveDouble, PrimitiveTimeMicrosNTZ,
		PrimitiveTimestampMicros, PrimitiveTimestampMicrosNTZ,
		PrimitiveTimestampNanos, PrimitiveTimestampNanosNTZ:
		want = 9
	case PrimitiveDecimal4:
		want = 6
	case PrimitiveDecimal8:
		want = 10
	case PrimitiveDecimal16:
		want = 18
	case PrimitiveUUID:
		want = 17
	case PrimitiveBinary, PrimitiveString:
		if len(value) < 5 {
			return 0, fmt.Errorf("invalid variant value: %s length prefix requires 5 bytes, got %d", primitiveType, len(value))
		}
		dataLen := uint64(binary.LittleEndian.Uint32(value[1:5]))
		if dataLen > uint64(len(value)-5) {
			return 0, fmt.Errorf("invalid variant value: %s data requires %d bytes, got %d", primitiveType, dataLen, len(value)-5)
		}
		return 5 + int(dataLen), nil
	default:
		return 0, fmt.Errorf("invalid variant value: unknown primitive type %d", primitiveType)
	}

	if len(value) < want {
		return 0, fmt.Errorf("invalid variant value: %s requires %d bytes, got %d", primitiveType, want, len(value))
	}
	return want, nil
}

type validationRange struct {
	start uint64
	end   uint64
	field int
}

type validationFrame struct {
	value               []byte
	size                uint64
	dataSize            uint32
	dataStart           uint64
	offsetStart         uint64
	numChildren         uint32
	nextChild           uint32
	pendingIndex        uint32
	pendingStart        uint32
	pendingExpectedSize uint32
	rangeStart          uint32
	offsetSize          uint8
	kind                uint8
	initialized         bool
}

const (
	validationStackInlineCapacity = 32
	// Values that exceed the inline stack commonly need only a modest amount
	// of additional depth, so avoid allocating the maximum stack for them.
	validationStackIntermediateCapacity = 128
	// The root value is at depth zero, so the stack needs one more frame than
	// the maximum allowed nesting depth. Keeping this storage fixed prevents
	// untrusted values from growing the validation stack on the heap.
	validationStackCapacity       = maxValidationDepth + 1
	validationRangeInlineCapacity = 64
)

// validateValue walks compound values with an explicit stack so valid values
// do not consume the Go call stack. Nesting is bounded to keep validation
// memory usage independent of attacker-controlled input depth.
func validateValue(meta Metadata, value []byte) (int, error) {
	var stackStorage [validationStackInlineCapacity]validationFrame
	stack := stackStorage[:1]
	stack[0].value = value

	var rangeStorage [validationRangeInlineCapacity]validationRange
	ranges := rangeStorage[:0]
	return validateValueLoop(meta, value, stack, ranges, 0)
}

func validateValueLoop(meta Metadata, value []byte, stack []validationFrame, ranges []validationRange, rangeTop int) (int, error) {
	var (
		resultSize int
		resultErr  error
		hasResult  bool
	)

	for len(stack) > 0 {
		frame := &stack[len(stack)-1]
		if hasResult {
			hasResult = false

			if resultErr != nil {
				switch BasicType(frame.kind) {
				case BasicArray:
					return 0, fmt.Errorf("invalid variant value: array element %d: %w", frame.pendingIndex, resultErr)
				case BasicObject:
					return 0, fmt.Errorf("invalid variant value: object field %d: %w", frame.pendingIndex, resultErr)
				default:
					return 0, resultErr
				}
			}

			switch BasicType(frame.kind) {
			case BasicArray:
				if uint64(resultSize) != uint64(frame.pendingExpectedSize) {
					return 0, fmt.Errorf("invalid variant value: array element %d has trailing bytes", frame.pendingIndex)
				}
			case BasicObject:
				end := uint64(frame.pendingStart) + uint64(resultSize)
				if end > uint64(frame.dataSize) {
					return 0, fmt.Errorf("invalid variant value: object field %d extends beyond data", frame.pendingIndex)
				}
				if rangeTop < len(ranges) {
					ranges[rangeTop] = validationRange{
						start: uint64(frame.pendingStart),
						end:   end,
						field: int(frame.pendingIndex),
					}
				} else {
					ranges = append(ranges, validationRange{
						start: uint64(frame.pendingStart),
						end:   end,
						field: int(frame.pendingIndex),
					})
				}
				rangeTop++
			}
			continue
		}

		if !frame.initialized {
			frame.initialized = true
			if err := prepareValidationFrame(meta, frame); err != nil {
				stack = stack[:len(stack)-1]
				if len(stack) == 0 {
					return 0, err
				}
				resultErr = err
				hasResult = true
				continue
			}
			if BasicType(frame.kind) == BasicObject {
				frame.rangeStart = uint32(rangeTop)
			}
		}

		if frame.kind == uint8(BasicArray) || frame.kind == uint8(BasicObject) {
			if frame.nextChild < frame.numChildren {
				if len(stack) == validationStackCapacity {
					return 0, fmt.Errorf("invalid variant value: maximum nesting depth exceeded")
				}
				if len(stack) == cap(stack) {
					if cap(stack) == validationStackInlineCapacity {
						return validateValueIntermediate(meta, value, stack, ranges, rangeTop)
					}
					return validateValueDeep(meta, value, stack, ranges, rangeTop)
				}

				child, index, start, expectedSize, err := nextValidationChild(frame)
				if err != nil {
					stack = stack[:len(stack)-1]
					if len(stack) == 0 {
						return 0, err
					}
					resultErr = err
					hasResult = true
					continue
				}

				frame.nextChild++
				frame.pendingIndex = uint32(index)
				frame.pendingStart = uint32(start)
				frame.pendingExpectedSize = uint32(expectedSize)
				stack = append(stack, validationFrame{value: child})
				continue
			}

			if err := finishValidationFrame(frame, ranges[int(frame.rangeStart):rangeTop]); err != nil {
				if BasicType(frame.kind) == BasicObject {
					rangeTop = int(frame.rangeStart)
				}
				stack = stack[:len(stack)-1]
				if len(stack) == 0 {
					return 0, err
				}
				resultErr = err
				hasResult = true
				continue
			}
			if BasicType(frame.kind) == BasicObject {
				rangeTop = int(frame.rangeStart)
			}
		}

		resultSize = int(frame.size)
		stack = stack[:len(stack)-1]
		if len(stack) == 0 {
			return resultSize, nil
		}
		hasResult = true
	}

	return 0, errors.New("invalid variant value: validation stack exhausted")
}

func validateValueIntermediate(meta Metadata, value []byte, initialStack []validationFrame, ranges []validationRange, rangeTop int) (int, error) {
	var stackStorage [validationStackIntermediateCapacity]validationFrame
	stack := stackStorage[:len(initialStack)]
	copy(stack, initialStack)
	return validateValueLoop(meta, value, stack, ranges, rangeTop)
}

func validateValueDeep(meta Metadata, value []byte, initialStack []validationFrame, ranges []validationRange, rangeTop int) (int, error) {
	var stackStorage [validationStackCapacity]validationFrame
	stack := stackStorage[:len(initialStack)]
	copy(stack, initialStack)
	return validateValueLoop(meta, value, stack, ranges, rangeTop)
}

func finishValidationFrame(frame *validationFrame, ranges []validationRange) error {
	if BasicType(frame.kind) != BasicObject {
		return nil
	}

	slices.SortFunc(ranges, func(a, b validationRange) int {
		switch {
		case a.start < b.start:
			return -1
		case a.start > b.start:
			return 1
		default:
			return 0
		}
	})

	var (
		next          uint64
		previousField int
	)
	for _, child := range ranges {
		switch {
		case child.start < next:
			return fmt.Errorf("invalid variant value: object fields %d and %d overlap", previousField, child.field)
		case child.start > next:
			return fmt.Errorf("invalid variant value: object data has a gap before field %d", child.field)
		}
		next = child.end
		previousField = child.field
	}
	if next != uint64(frame.dataSize) {
		return fmt.Errorf("invalid variant value: object data has trailing bytes")
	}
	return nil
}

func prepareValidationFrame(meta Metadata, frame *validationFrame) error {
	if len(frame.value) == 0 {
		return errors.New("invalid variant value: empty")
	}

	frame.kind = uint8(basicTypeFromHeader(frame.value[0]))
	switch BasicType(frame.kind) {
	case BasicShortString:
		want := 1 + int(frame.value[0]>>basicTypeBits)
		if len(frame.value) < want {
			return fmt.Errorf("invalid variant value: short string requires %d bytes, got %d", want, len(frame.value))
		}
		frame.size = uint64(want)
	case BasicObject:
		return prepareObjectValidationFrame(meta, frame)
	case BasicArray:
		return prepareArrayValidationFrame(frame)
	case BasicPrimitive:
		size, err := validatePrimitiveValue(frame.value)
		frame.size = uint64(size)
		return err
	default:
		return fmt.Errorf("invalid variant value: unknown basic type %d", BasicType(frame.kind))
	}
	return nil
}

func prepareArrayValidationFrame(frame *validationFrame) error {
	value := frame.value
	numElements, offsetSize, offsetStart, dataStart, err := parseArrayHeader(value)
	if err != nil {
		return err
	}

	var previousOffset uint32
	for i := uint64(0); i <= uint64(numElements); i++ {
		pos := offsetStart + i*uint64(offsetSize)
		offset := readLEU32(value[int(pos) : int(pos)+int(offsetSize)])
		if i == 0 && offset != 0 {
			return fmt.Errorf("invalid variant value: array first offset must be zero, got %d", offset)
		}
		if i > 0 && offset < previousOffset {
			return fmt.Errorf("invalid variant value: array offsets are not monotonic")
		}
		if dataStart+uint64(offset) > uint64(len(value)) {
			return fmt.Errorf("invalid variant value: array offset %d is out of range", offset)
		}
		previousOffset = offset
	}

	frame.dataStart = dataStart
	frame.offsetStart = offsetStart
	frame.offsetSize = offsetSize
	frame.numChildren = numElements
	frame.size = dataStart + uint64(previousOffset)
	return nil
}

func prepareObjectValidationFrame(meta Metadata, frame *validationFrame) error {
	obj, err := parseObjectView(meta, frame.value)
	if err != nil {
		return err
	}
	dataSize := obj.fieldOffsetAt(obj.numElements)
	if obj.dataStart+uint64(dataSize) > uint64(len(obj.value)) {
		return fmt.Errorf("invalid variant value: object data ends at %d, got %d bytes", obj.dataStart+uint64(dataSize), len(obj.value))
	}

	var (
		sortedMeta  = meta.SortedAndUnique()
		prevID      uint32
		previousKey []byte
	)
	for i := range obj.numElements {
		id := obj.fieldIDAt(i)
		if id >= meta.dictSize {
			_, err := meta.KeyAt(id)
			return fmt.Errorf("invalid variant value: object field %d has invalid field ID %d: %w", i, id, err)
		}
		if sortedMeta {
			if i > 0 && id <= prevID {
				return fmt.Errorf("invalid variant value: object field names are not strictly sorted at field %d", i)
			}
			prevID = id
		} else {
			key := meta.keyBytesAt(id)
			if i > 0 && bytes.Compare(previousKey, key) >= 0 {
				return fmt.Errorf("invalid variant value: object field names are not strictly sorted at field %d", i)
			}
			previousKey = key
		}

		offset := obj.fieldOffsetAt(i)
		if uint64(offset) > uint64(dataSize) {
			return fmt.Errorf("invalid variant value: object field %d offset %d is out of range", i, offset)
		}
	}

	frame.dataStart = obj.dataStart
	frame.offsetStart = obj.offsetStart
	frame.offsetSize = obj.offsetSize
	frame.numChildren = obj.numElements
	frame.dataSize = dataSize
	frame.size = obj.dataStart + uint64(dataSize)
	return nil
}

func nextValidationChild(frame *validationFrame) ([]byte, int, uint64, uint64, error) {
	index := int(frame.nextChild)
	position := frame.offsetStart + uint64(frame.nextChild)*uint64(frame.offsetSize)
	offset := readLEU32(frame.value[int(position) : int(position)+int(frame.offsetSize)])
	start := frame.dataStart + uint64(offset)

	if BasicType(frame.kind) == BasicArray {
		nextPosition := position + uint64(frame.offsetSize)
		nextOffset := readLEU32(frame.value[int(nextPosition) : int(nextPosition)+int(frame.offsetSize)])
		end := frame.dataStart + uint64(nextOffset)
		return frame.value[int(start):int(end)], index, 0, end - start, nil
	}

	if uint64(offset) > uint64(frame.dataSize) {
		return nil, index, 0, 0, fmt.Errorf("invalid variant value: object field %d offset %d is out of range", index, offset)
	}
	return frame.value[int(start):], index, uint64(offset), 0, nil
}

// New creates a Value by parsing both the metadata and value bytes.
func New(meta, value []byte) (Value, error) {
	m, err := NewMetadata(meta)
	if err != nil {
		return Value{}, err
	}

	return NewWithMetadata(m, value)
}

func (v Value) String() string {
	b, _ := v.MarshalJSON()
	return string(b)
}

// Bytes returns the raw byte representation of the value (excluding metadata).
func (v Value) Bytes() []byte { return v.value }

// Clone creates a deep copy of the value including its metadata.
func (v Value) Clone() Value {
	return Value{
		meta:  v.meta.Clone(),
		value: bytes.Clone(v.value),
	}
}

// Metadata returns the metadata associated with the value.
func (v Value) Metadata() Metadata { return v.meta }

// BasicType returns the fundamental type category of the value.
func (v Value) BasicType() BasicType {
	return basicTypeFromHeader(v.value[0])
}

// Type returns the specific data type of the value.
func (v Value) Type() Type {
	switch t := v.BasicType(); t {
	case BasicPrimitive:
		switch primType := primitiveTypeFromHeader(v.value[0]); primType {
		case PrimitiveNull:
			return Null
		case PrimitiveBoolTrue, PrimitiveBoolFalse:
			return Bool
		case PrimitiveInt8:
			return Int8
		case PrimitiveInt16:
			return Int16
		case PrimitiveInt32:
			return Int32
		case PrimitiveInt64:
			return Int64
		case PrimitiveDouble:
			return Double
		case PrimitiveDecimal4:
			return Decimal4
		case PrimitiveDecimal8:
			return Decimal8
		case PrimitiveDecimal16:
			return Decimal16
		case PrimitiveDate:
			return Date
		case PrimitiveTimestampMicros:
			return TimestampMicros
		case PrimitiveTimestampMicrosNTZ:
			return TimestampMicrosNTZ
		case PrimitiveFloat:
			return Float
		case PrimitiveBinary:
			return Binary
		case PrimitiveString:
			return String
		case PrimitiveTimeMicrosNTZ:
			return Time
		case PrimitiveTimestampNanos:
			return TimestampNanos
		case PrimitiveTimestampNanosNTZ:
			return TimestampNanosNTZ
		case PrimitiveUUID:
			return UUID
		default:
			panic(fmt.Errorf("invalid primitive type found: %d", primType))
		}
	case BasicShortString:
		return String
	case BasicObject:
		return Object
	case BasicArray:
		return Array
	default:
		panic(fmt.Errorf("invalid basic type found: %d", t))
	}
}

// Value returns the Go value representation of the variant.
// The returned type depends on the variant type:
//   - Null: nil
//   - Bool: bool
//   - Int8/16/32/64: corresponding int type
//   - Float/Double: float32/float64
//   - String: string
//   - Binary: []byte
//   - Decimal: DecimalValue
//   - Date: arrow.Date32
//   - Time: arrow.Time64
//   - Timestamp: arrow.Timestamp
//   - UUID: uuid.UUID
//   - Object: ObjectValue
//   - Array: ArrayValue
func (v Value) Value() any {
	v.value = v.value[:len(v.value):len(v.value)]
	switch t := v.BasicType(); t {
	case BasicPrimitive:
		switch primType := primitiveTypeFromHeader(v.value[0]); primType {
		case PrimitiveNull:
			return nil
		case PrimitiveBoolTrue:
			return true
		case PrimitiveBoolFalse:
			return false
		case PrimitiveInt8:
			return readExact[int8](v.value[1:])
		case PrimitiveInt16:
			return readExact[int16](v.value[1:])
		case PrimitiveInt32:
			return readExact[int32](v.value[1:])
		case PrimitiveInt64:
			return readExact[int64](v.value[1:])
		case PrimitiveDouble:
			return readExact[float64](v.value[1:])
		case PrimitiveFloat:
			return readExact[float32](v.value[1:])
		case PrimitiveDate:
			return arrow.Date32(readExact[int32](v.value[1:]))
		case PrimitiveTimestampMicros, PrimitiveTimestampMicrosNTZ,
			PrimitiveTimestampNanos, PrimitiveTimestampNanosNTZ:
			return arrow.Timestamp(readExact[int64](v.value[1:]))
		case PrimitiveTimeMicrosNTZ:
			return arrow.Time64(readExact[int64](v.value[1:]))
		case PrimitiveUUID:
			debug.Assert(len(v.value[1:]) == 16, "invalid UUID length")
			return uuid.Must(uuid.FromBytes(v.value[1:]))
		case PrimitiveBinary:
			sz := binary.LittleEndian.Uint32(v.value[1:5])
			return v.value[5:][:sz]
		case PrimitiveString:
			sz := binary.LittleEndian.Uint32(v.value[1:5])
			if sz > 0 {
				data := v.value[5:][:sz]
				return unsafe.String(unsafe.SliceData(data), int(sz))
			}
			return ""
		case PrimitiveDecimal4:
			scale := uint8(v.value[1])
			val := decimal.Decimal32(readExact[int32](v.value[2:]))
			return DecimalValue[decimal.Decimal32]{Scale: scale, Value: val}
		case PrimitiveDecimal8:
			scale := uint8(v.value[1])
			val := decimal.Decimal64(readExact[int64](v.value[2:]))
			return DecimalValue[decimal.Decimal64]{Scale: scale, Value: val}
		case PrimitiveDecimal16:
			scale := uint8(v.value[1])
			lowBits := readLEU64(v.value[2:10])
			highBits := readExact[int64](v.value[10:])
			return DecimalValue[decimal.Decimal128]{
				Scale: scale,
				Value: decimal.NewDecimal128(highBits, lowBits),
			}
		}
	case BasicShortString:
		sz := int(v.value[0] >> basicTypeBits)
		if sz > 0 {
			data := v.value[1:][:sz]
			return unsafe.String(unsafe.SliceData(data), len(data))
		}
		return ""
	// With asserts disabled, a truncated container header from an unvalidated
	// Value yields an empty object or array. Value.MarshalJSON returns the
	// parse error directly.
	case BasicObject:
		return v.asObject()
	case BasicArray:
		return v.asArray()
	}

	debug.Assert(false, "unsupported type")
	return nil
}

func (v Value) asObject() ObjectValue {
	view, ok := v.asObjectView()
	if !ok {
		return ObjectValue{}
	}
	return ObjectValue{objectValueData: &objectValueData{objectValueView: view}}
}

// asObjectView parses v's object header without allocating. ok is false when
// the header is invalid, which asserts in debug builds.
func (v Value) asObjectView() (view objectValueView, ok bool) {
	view, err := parseObjectView(v.meta, v.value)
	debug.Assert(err == nil, "invalid object value")
	if err != nil {
		return objectValueView{}, false
	}
	size := view.encodedSize(v.value)
	view.value = v.value[:size:size]
	return view, true
}

func (v Value) asArray() ArrayValue {
	layout, err := readCompoundLayout(v.value, BasicArray)
	debug.Assert(err == nil, "invalid array value")
	if err != nil {
		return ArrayValue{}
	}
	size := layout.encodedSize(v.value)
	return ArrayValue{
		value:       v.value[:size:size],
		meta:        v.meta,
		numElements: layout.numElements,
		dataStart:   layout.dataStart,
		offsetSize:  layout.offsetSize,
		offsetStart: layout.offsetStart,
	}
}
