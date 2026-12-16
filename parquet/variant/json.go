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
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal"
)

const hexDigits = "0123456789abcdef"

// invalidUTF8Replacement matches the active Go toolchain's encoding/json output
// for invalid UTF-8 bytes ("\ufffd" in json v1, literal U+FFFD in json v2).
var invalidUTF8Replacement = func() string {
	b, _ := json.Marshal("\xff")
	return string(b[1 : len(b)-1])
}()

// MarshalJSON implements the json.Marshaler interface for Value.
func (v Value) MarshalJSON() ([]byte, error) {
	if len(v.value) == 0 {
		return nil, errors.New("invalid variant value: empty")
	}
	dst := make([]byte, 0, estimateValueJSONCap(v.value))
	return appendValueJSON(dst, v.meta, v.value, 0)
}

// MarshalJSON implements the json.Marshaler interface for ArrayValue.
func (v ArrayValue) MarshalJSON() ([]byte, error) {
	var dst []byte
	if v.numElements > 0 {
		dst = make([]byte, 0, max(len(v.value)*2, 64))
	}
	return v.appendJSON(dst, 0)
}

// MarshalJSON implements the json.Marshaler interface for ObjectValue.
func (v ObjectValue) MarshalJSON() ([]byte, error) {
	var dst []byte
	if v.numElements > 0 {
		dst = make([]byte, 0, max(len(v.value)*2, 64))
	}
	return v.appendJSON(dst, 0)
}

func estimateValueJSONCap(value []byte) int {
	switch basicTypeFromHeader(value[0]) {
	case BasicShortString:
		return int(value[0]>>basicTypeBits) + 2
	case BasicObject, BasicArray:
		return max(len(value)*2, 64)
	case BasicPrimitive:
		switch primitiveTypeFromHeader(value[0]) {
		case PrimitiveNull, PrimitiveBoolTrue:
			return 4
		case PrimitiveBoolFalse:
			return 5
		case PrimitiveString:
			if len(value) >= 5 {
				sz := uint64(binary.LittleEndian.Uint32(value[1:5]))
				if sz <= uint64(len(value)-5) {
					return int(sz) + 2
				}
			}
			return 32
		case PrimitiveBinary:
			if len(value) >= 5 {
				sz := uint64(binary.LittleEndian.Uint32(value[1:5]))
				if sz <= uint64(len(value)-5) && sz <= math.MaxInt/2 {
					return base64.StdEncoding.EncodedLen(int(sz)) + 2
				}
			}
			return 32
		default:
			return 40
		}
	default:
		return 32
	}
}

func appendValueJSON(dst []byte, meta Metadata, value []byte, depth int) ([]byte, error) {
	if len(value) == 0 {
		return nil, errors.New("invalid variant value: empty")
	}
	if depth > maxValidationDepth {
		return nil, errors.New("invalid variant value: maximum nesting depth exceeded")
	}

	switch basicType := basicTypeFromHeader(value[0]); basicType {
	case BasicPrimitive:
		return appendPrimitiveJSON(dst, value)
	case BasicShortString:
		sz := int(value[0] >> basicTypeBits)
		if len(value) < 1+sz {
			return nil, fmt.Errorf("invalid variant value: short string requires %d bytes, got %d", 1+sz, len(value))
		}
		b := value[1 : 1+sz]
		return appendJSONString(dst, unsafe.String(unsafe.SliceData(b), len(b))), nil
	case BasicObject:
		obj, err := parseObjectHeader(meta, value)
		if err != nil {
			return nil, err
		}
		return obj.appendJSON(dst, depth)
	case BasicArray:
		arr, err := parseArrayHeader(meta, value)
		if err != nil {
			return nil, err
		}
		return arr.appendJSON(dst, depth)
	default:
		return nil, fmt.Errorf("invalid variant value: unknown basic type %d", basicType)
	}
}

func appendPrimitiveJSON(dst, value []byte) ([]byte, error) {
	size, err := validatePrimitiveValue(value)
	if err != nil {
		return nil, err
	}

	switch primType := primitiveTypeFromHeader(value[0]); primType {
	case PrimitiveNull:
		return append(dst, "null"...), nil
	case PrimitiveBoolTrue:
		return append(dst, "true"...), nil
	case PrimitiveBoolFalse:
		return append(dst, "false"...), nil
	case PrimitiveInt8:
		return strconv.AppendInt(dst, int64(int8(value[1])), 10), nil
	case PrimitiveInt16:
		return strconv.AppendInt(dst, int64(int16(binary.LittleEndian.Uint16(value[1:3]))), 10), nil
	case PrimitiveInt32:
		return strconv.AppendInt(dst, int64(int32(binary.LittleEndian.Uint32(value[1:5]))), 10), nil
	case PrimitiveInt64:
		return strconv.AppendInt(dst, int64(binary.LittleEndian.Uint64(value[1:9])), 10), nil
	case PrimitiveFloat:
		f := math.Float32frombits(binary.LittleEndian.Uint32(value[1:5]))
		if math.IsInf(float64(f), 0) || math.IsNaN(float64(f)) {
			_, err := json.Marshal(f)
			return nil, err
		}
		return appendJSONFloat(dst, float64(f), 32), nil
	case PrimitiveDouble:
		f := math.Float64frombits(binary.LittleEndian.Uint64(value[1:9]))
		if math.IsInf(f, 0) || math.IsNaN(f) {
			_, err := json.Marshal(f)
			return nil, err
		}
		return appendJSONFloat(dst, f, 64), nil
	case PrimitiveDate:
		d := arrow.Date32(int32(binary.LittleEndian.Uint32(value[1:5])))
		dst = append(dst, '"')
		dst = d.ToTime().AppendFormat(dst, "2006-01-02")
		return append(dst, '"'), nil
	case PrimitiveTimestampMicros, PrimitiveTimestampMicrosNTZ,
		PrimitiveTimestampNanos, PrimitiveTimestampNanosNTZ:
		ts := arrow.Timestamp(int64(binary.LittleEndian.Uint64(value[1:9])))
		unit, layout := arrow.Microsecond, "2006-01-02 15:04:05.999999Z0700"
		if primType == PrimitiveTimestampNanos || primType == PrimitiveTimestampNanosNTZ {
			unit, layout = arrow.Nanosecond, "2006-01-02 15:04:05.999999999Z0700"
		}
		tm := ts.ToTime(unit)
		if primType == PrimitiveTimestampMicrosNTZ || primType == PrimitiveTimestampNanosNTZ {
			tm = tm.In(time.Local)
		}
		dst = append(dst, '"')
		dst = tm.AppendFormat(dst, layout)
		return append(dst, '"'), nil
	case PrimitiveTimeMicrosNTZ:
		tm := arrow.Time64(int64(binary.LittleEndian.Uint64(value[1:9])))
		dst = append(dst, '"')
		dst = tm.ToTime(arrow.Microsecond).In(time.Local).AppendFormat(dst, "15:04:05.999999Z0700")
		return append(dst, '"'), nil
	case PrimitiveUUID:
		return appendJSONUUID(dst, value[1:17]), nil
	case PrimitiveBinary:
		b := value[5:size]
		if uint64(len(b)) > uint64(math.MaxInt/4)*3 {
			return nil, fmt.Errorf("invalid variant value: binary length %d exceeds base64 capacity", len(b))
		}
		dst = append(dst, '"')
		dst = base64.StdEncoding.AppendEncode(dst, b)
		return append(dst, '"'), nil
	case PrimitiveString:
		b := value[5:size]
		return appendJSONString(dst, unsafe.String(unsafe.SliceData(b), len(b))), nil
	case PrimitiveDecimal4:
		val := int64(int32(binary.LittleEndian.Uint32(value[2:6])))
		return appendDecimalInt64(dst, val, value[1]), nil
	case PrimitiveDecimal8:
		val := int64(binary.LittleEndian.Uint64(value[2:10]))
		return appendDecimalInt64(dst, val, value[1]), nil
	case PrimitiveDecimal16:
		scale := value[1]
		if scale > 38 {
			return nil, fmt.Errorf("invalid variant value: decimal16 scale %d out of range", scale)
		}
		lowBits := binary.LittleEndian.Uint64(value[2:10])
		highBits := int64(binary.LittleEndian.Uint64(value[10:18]))
		if (highBits == 0 && lowBits <= math.MaxInt64) || (highBits == -1 && lowBits >= 1<<63) {
			return appendDecimalInt64(dst, int64(lowBits), scale), nil
		}
		val := decimal.NewDecimal128(highBits, lowBits)
		return append(dst, val.ToString(int32(scale))...), nil
	default:
		return nil, fmt.Errorf("invalid variant value: unknown primitive type %d", primType)
	}
}

func parseObjectHeader(meta Metadata, value []byte) (ObjectValue, error) {
	valueHdr := value[0] >> basicTypeBits
	fieldOffsetSz := (valueHdr & 0b11) + 1
	fieldIdSz := ((valueHdr >> 2) & 0b11) + 1
	isLarge := ((valueHdr >> 4) & 0b1) == 1

	var nelemSize uint8 = 1
	if isLarge {
		nelemSize = 4
	}
	if len(value) < int(1+nelemSize) {
		return ObjectValue{}, fmt.Errorf("invalid variant value: object size requires %d bytes, got %d", 1+nelemSize, len(value))
	}

	numElements := readLEU32(value[1 : 1+nelemSize])
	idStart := uint64(1 + nelemSize)
	offsetStart := idStart + uint64(numElements)*uint64(fieldIdSz)
	dataStart := offsetStart + (uint64(numElements)+1)*uint64(fieldOffsetSz)
	if dataStart > uint64(len(value)) {
		return ObjectValue{}, fmt.Errorf("invalid variant value: object offset table ends at %d, got %d bytes", dataStart, len(value))
	}

	return ObjectValue{
		value:       value,
		meta:        meta,
		numElements: numElements,
		offsetStart: offsetStart,
		dataStart:   dataStart,
		idSize:      fieldIdSz,
		offsetSize:  fieldOffsetSz,
		idStart:     idStart,
	}, nil
}

func parseArrayHeader(meta Metadata, value []byte) (ArrayValue, error) {
	valueHdr := value[0] >> basicTypeBits
	fieldOffsetSz := (valueHdr & 0b11) + 1
	isLarge := ((valueHdr >> 2) & 0b1) == 1

	var (
		sz          uint32
		offsetStart uint64
	)
	if isLarge {
		if len(value) < 5 {
			return ArrayValue{}, fmt.Errorf("invalid variant value: array size requires 5 bytes, got %d", len(value))
		}
		sz, offsetStart = readLEU32(value[1:5]), 5
	} else {
		if len(value) < 2 {
			return ArrayValue{}, fmt.Errorf("invalid variant value: array size requires 2 bytes, got %d", len(value))
		}
		sz, offsetStart = uint32(value[1]), 2
	}

	dataStart := offsetStart + (uint64(sz)+1)*uint64(fieldOffsetSz)
	if dataStart > uint64(len(value)) {
		return ArrayValue{}, fmt.Errorf("invalid variant value: array offset table ends at %d, got %d bytes", dataStart, len(value))
	}

	return ArrayValue{
		value:       value,
		meta:        meta,
		numElements: sz,
		dataStart:   dataStart,
		offsetSize:  fieldOffsetSz,
		offsetStart: offsetStart,
	}, nil
}

func (v ArrayValue) appendJSON(dst []byte, depth int) ([]byte, error) {
	if depth > maxValidationDepth {
		return nil, errors.New("invalid variant value: maximum nesting depth exceeded")
	}
	if len(v.value) == 0 {
		if v.numElements == 0 {
			return append(dst, '[', ']'), nil
		}
		return nil, errors.New("invalid array value: empty buffer")
	}
	if v.offsetSize < minOffsetSizeBytes || v.offsetSize > maxOffsetSizeBytes {
		return nil, fmt.Errorf("invalid array value: offset size %d out of range", v.offsetSize)
	}
	offsetEnd := v.offsetStart + (uint64(v.numElements)+1)*uint64(v.offsetSize)
	if offsetEnd > uint64(len(v.value)) || v.dataStart > uint64(len(v.value)) {
		return nil, errors.New("invalid array value: offset table out of range")
	}
	finalPos := v.offsetStart + uint64(v.numElements)*uint64(v.offsetSize)
	dataSize := readLEU32(v.value[finalPos : finalPos+uint64(v.offsetSize)])
	if v.dataStart+uint64(dataSize) > uint64(len(v.value)) {
		return nil, fmt.Errorf("invalid array value: data size %d out of range", dataSize)
	}
	if v.numElements == 0 {
		return append(dst, '[', ']'), nil
	}
	data := v.value[v.dataStart : v.dataStart+uint64(dataSize)]

	dst = append(dst, '[')
	for i := range v.numElements {
		if i > 0 {
			dst = append(dst, ',')
		}
		idx := v.offsetStart + uint64(i)*uint64(v.offsetSize)
		offset := readLEU32(v.value[idx : idx+uint64(v.offsetSize)])
		nextOffset := readLEU32(v.value[idx+uint64(v.offsetSize) : idx+2*uint64(v.offsetSize)])
		if offset >= dataSize || nextOffset < offset || nextOffset > dataSize {
			return nil, fmt.Errorf("invalid array value: element %d offset %d out of range", i, offset)
		}
		var err error
		dst, err = appendValueJSON(dst, v.meta, data[offset:nextOffset], depth+1)
		if err != nil {
			return nil, err
		}
	}
	return append(dst, ']'), nil
}

func (v ObjectValue) fieldIDAt(i uint32) uint32 {
	pos := v.idStart + uint64(i)*uint64(v.idSize)
	return readLEU32(v.value[pos : pos+uint64(v.idSize)])
}

func (v ObjectValue) fieldOffsetAt(i uint32) uint32 {
	pos := v.offsetStart + uint64(i)*uint64(v.offsetSize)
	return readLEU32(v.value[pos : pos+uint64(v.offsetSize)])
}

func (v ObjectValue) inspectFields(dataSize uint32) (sortedKeys, monotonicOffsets bool, err error) {
	sortedKeys = true
	monotonicOffsets = true
	sortedMeta := v.meta.SortedAndUnique()
	dictSize := v.meta.DictionarySize()
	var (
		prevID  uint32
		prevKey string
		prevOff uint32
	)
	for i := range v.numElements {
		id := v.fieldIDAt(i)
		if sortedMeta {
			if id >= dictSize {
				return false, false, fmt.Errorf("invalid object value: fieldID %d is not in metadata", id)
			}
			if i > 0 && prevID >= id {
				sortedKeys = false
			}
			prevID = id
		} else {
			key, kerr := v.meta.KeyAt(id)
			if kerr != nil {
				return false, false, fmt.Errorf("invalid object value: field %d: %w", i, kerr)
			}
			if i > 0 && prevKey >= key {
				sortedKeys = false
			}
			prevKey = key
		}

		off := v.fieldOffsetAt(i)
		if off >= dataSize {
			return false, false, fmt.Errorf("invalid object value: field %d offset %d out of range", i, off)
		}
		if i > 0 && off <= prevOff {
			monotonicOffsets = false
		}
		prevOff = off
	}
	return sortedKeys, monotonicOffsets, nil
}

func (v ObjectValue) fillSortedFieldEnds(ends []uint32, dataSize uint32) error {
	for i := range v.numElements {
		ends[i] = v.fieldOffsetAt(i)
	}
	ends[v.numElements] = dataSize
	slices.Sort(ends)
	for i := 1; i < len(ends); i++ {
		if ends[i] == ends[i-1] {
			return fmt.Errorf("invalid object value: duplicate field offset %d", ends[i])
		}
	}
	return nil
}

func fieldEndOffset(offset uint32, sortedEnds []uint32) uint32 {
	idx, _ := slices.BinarySearch(sortedEnds, offset)
	return sortedEnds[idx+1]
}

func (v ObjectValue) appendJSON(dst []byte, depth int) ([]byte, error) {
	if depth > maxValidationDepth {
		return nil, errors.New("invalid variant value: maximum nesting depth exceeded")
	}
	if len(v.value) == 0 {
		if v.numElements == 0 {
			return append(dst, '{', '}'), nil
		}
		return nil, errors.New("invalid object value: empty buffer")
	}
	if v.idSize < minOffsetSizeBytes || v.idSize > maxOffsetSizeBytes ||
		v.offsetSize < minOffsetSizeBytes || v.offsetSize > maxOffsetSizeBytes {
		return nil, errors.New("invalid object value: table entry width out of range")
	}
	idEnd := v.idStart + uint64(v.numElements)*uint64(v.idSize)
	offsetEnd := v.offsetStart + (uint64(v.numElements)+1)*uint64(v.offsetSize)
	if idEnd > uint64(len(v.value)) || offsetEnd > uint64(len(v.value)) || v.dataStart > uint64(len(v.value)) {
		return nil, errors.New("invalid object value: table out of range")
	}
	dataSize := v.fieldOffsetAt(v.numElements)
	if v.dataStart+uint64(dataSize) > uint64(len(v.value)) {
		return nil, fmt.Errorf("invalid object value: data size %d out of range", dataSize)
	}
	if v.numElements == 0 {
		return append(dst, '{', '}'), nil
	}
	data := v.value[v.dataStart : v.dataStart+uint64(dataSize)]

	sortedKeys, monotonicOffsets, err := v.inspectFields(dataSize)
	if err != nil {
		return nil, err
	}
	var endsBuf [32]uint32
	var sortedEnds []uint32
	if !monotonicOffsets {
		n := int(v.numElements) + 1
		if n <= len(endsBuf) {
			sortedEnds = endsBuf[:n]
		} else {
			sortedEnds = make([]uint32, n)
		}
		if err := v.fillSortedFieldEnds(sortedEnds, dataSize); err != nil {
			return nil, err
		}
	}
	if !sortedKeys {
		return v.appendJSONUnsorted(dst, data, monotonicOffsets, sortedEnds, depth)
	}

	dst = append(dst, '{')
	for i := range v.numElements {
		if i > 0 {
			dst = append(dst, ',')
		}
		key, err := v.meta.KeyAt(v.fieldIDAt(i))
		if err != nil {
			return nil, fmt.Errorf("invalid object value: field %d: %w", i, err)
		}
		offset := v.fieldOffsetAt(i)
		var end uint32
		if monotonicOffsets {
			end = v.fieldOffsetAt(i + 1)
		} else {
			end = fieldEndOffset(offset, sortedEnds)
		}
		dst = appendJSONString(dst, key)
		dst = append(dst, ':')
		dst, err = appendValueJSON(dst, v.meta, data[offset:end], depth+1)
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

func (v ObjectValue) appendJSONUnsorted(dst, data []byte, monotonicOffsets bool, sortedEnds []uint32, depth int) ([]byte, error) {
	type fieldSpan struct {
		start uint32
		end   uint32
	}
	fields := make(map[string]fieldSpan, v.numElements)
	for i := range v.numElements {
		key, err := v.meta.KeyAt(v.fieldIDAt(i))
		if err != nil {
			return nil, fmt.Errorf("invalid object value: field %d: %w", i, err)
		}
		offset := v.fieldOffsetAt(i)
		var end uint32
		if monotonicOffsets {
			end = v.fieldOffsetAt(i + 1)
		} else {
			end = fieldEndOffset(offset, sortedEnds)
		}
		fields[key] = fieldSpan{start: offset, end: end}
	}

	keys := make([]string, 0, len(fields))
	for k := range fields {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	dst = append(dst, '{')
	for i, key := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		span := fields[key]
		dst = appendJSONString(dst, key)
		dst = append(dst, ':')
		var err error
		dst, err = appendValueJSON(dst, v.meta, data[span.start:span.end], depth+1)
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}

// TODO(go1.27): replace custom JSON float and string formatting below with
// encoding/json/jsontext.Encoder once the minimum Go version is 1.27.
func appendJSONFloat(dst []byte, f float64, bits int) []byte {
	abs := math.Abs(f)
	fmtByte := byte('f')
	if abs != 0 {
		if bits == 64 && (abs < 1e-6 || abs >= 1e21) || bits == 32 && (float32(abs) < 1e-6 || float32(abs) >= 1e21) {
			fmtByte = 'e'
		}
	}
	dst = strconv.AppendFloat(dst, f, fmtByte, -1, bits)
	if fmtByte == 'e' {
		// Match encoding/json: strip leading zero from single-digit negative exponent (e-09 -> e-9).
		n := len(dst)
		if n >= 4 && dst[n-4] == 'e' && dst[n-3] == '-' && dst[n-2] == '0' {
			dst[n-2] = dst[n-1]
			dst = dst[:n-1]
		}
	}
	return dst
}

func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); {
		if b := s[i]; b < utf8.RuneSelf {
			if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
				i++
				continue
			}
			dst = append(dst, s[start:i]...)
			switch b {
			case '\\', '"':
				dst = append(dst, '\\', b)
			case '\b':
				dst = append(dst, '\\', 'b')
			case '\f':
				dst = append(dst, '\\', 'f')
			case '\n':
				dst = append(dst, '\\', 'n')
			case '\r':
				dst = append(dst, '\\', 'r')
			case '\t':
				dst = append(dst, '\\', 't')
			default:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[b>>4], hexDigits[b&0xF])
			}
			i++
			start = i
			continue
		}

		c, size := utf8.DecodeRuneInString(s[i:])
		if c == utf8.RuneError && size == 1 {
			dst = append(dst, s[start:i]...)
			dst = append(dst, invalidUTF8Replacement...)
			i += size
			start = i
			continue
		}
		if c == '\u2028' || c == '\u2029' {
			dst = append(dst, s[start:i]...)
			dst = append(dst, '\\', 'u', '2', '0', '2', hexDigits[c&0xF])
			i += size
			start = i
			continue
		}
		i += size
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

func appendJSONUUID(dst, b []byte) []byte {
	var buf [38]byte
	buf[0] = '"'
	hex.Encode(buf[1:9], b[0:4])
	buf[9] = '-'
	hex.Encode(buf[10:14], b[4:6])
	buf[14] = '-'
	hex.Encode(buf[15:19], b[6:8])
	buf[19] = '-'
	hex.Encode(buf[20:24], b[8:10])
	buf[24] = '-'
	hex.Encode(buf[25:37], b[10:16])
	buf[37] = '"'
	return append(dst, buf[:]...)
}

func appendDecimalInt64(dst []byte, val int64, scale uint8) []byte {
	if scale == 0 {
		return strconv.AppendInt(dst, val, 10)
	}
	var buf [24]byte
	var u uint64
	if val < 0 {
		dst = append(dst, '-')
		u = -uint64(val)
	} else {
		u = uint64(val)
	}
	digits := strconv.AppendUint(buf[:0], u, 10)
	if len(digits) <= int(scale) {
		dst = append(dst, '0', '.')
		for range int(scale) - len(digits) {
			dst = append(dst, '0')
		}
		return append(dst, digits...)
	}
	split := len(digits) - int(scale)
	dst = append(dst, digits[:split]...)
	dst = append(dst, '.')
	return append(dst, digits[split:]...)
}
