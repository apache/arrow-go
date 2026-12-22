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
	"encoding/binary"
	"math"
)

// Equal reports whether v and other hold the same variant value. It compares
// values rather than encodings, so the metadata dictionaries, the layout of
// object field values, offset and field ID widths, and short versus long
// string encodings do not affect the result.
//
//   - Primitives are equal when their types and values are equal. Types are
//     not coerced: an Int8 never equals an Int16, decimals with different
//     scales are unequal, and timestamps of different precisions are unequal.
//     Float and Double compare bit patterns, so 0.0 and -0.0 are unequal,
//     except that every NaN equals every other NaN.
//   - Objects are equal when they have the same keys, each with an equal value.
//   - Arrays are equal when they have the same length and equal elements.
//
// Values nested deeper than [NewWithMetadata] accepts are unequal unless their
// metadata and value bytes are identical. Two zero Values are equal, and a zero
// Value is unequal to any other value.
//
// Equal expects well-formed values. Like [Value.Value], it can panic on
// malformed bytes, such as those embedded with [Builder.UnsafeAppendEncoded].
func (v Value) Equal(other Value) bool {
	if len(v.value) == 0 || len(other.value) == 0 {
		return len(v.value) == len(other.value)
	}
	// The metadata must match too: the same value bytes can name different
	// keys under different dictionaries.
	if bytes.Equal(v.value, other.value) && bytes.Equal(v.meta.data, other.meta.data) {
		return true
	}
	return equalValues(v, other, 0)
}

func equalValues(a, b Value, depth int) bool {
	if depth > maxValidationDepth {
		return false
	}

	t := a.Type()
	if t != b.Type() {
		return false
	}

	switch t {
	case String:
		return bytes.Equal(stringBytes(a.value), stringBytes(b.value))
	case Float:
		x := binary.LittleEndian.Uint32(a.value[1:])
		y := binary.LittleEndian.Uint32(b.value[1:])
		return x == y || (isNaN32(x) && isNaN32(y))
	case Double:
		x := binary.LittleEndian.Uint64(a.value[1:])
		y := binary.LittleEndian.Uint64(b.value[1:])
		return x == y || (math.IsNaN(math.Float64frombits(x)) && math.IsNaN(math.Float64frombits(y)))
	case Object:
		return equalObjects(a, b, depth)
	case Array:
		return equalArrays(a, b, depth)
	default:
		// Each remaining primitive type has one encoding per value, with a
		// fixed or explicit length, and the header tells true from false.
		return bytes.Equal(a.value, b.value)
	}
}

func isNaN32(bits uint32) bool {
	return math.IsNaN(float64(math.Float32frombits(bits)))
}

// stringBytes returns the content of a short or long string value.
func stringBytes(value []byte) []byte {
	if basicTypeFromHeader(value[0]) == BasicShortString {
		return value[1 : 1+int(value[0]>>basicTypeBits)]
	}
	sz := binary.LittleEndian.Uint32(value[1:5])
	return value[5 : 5+uint64(sz)]
}

func equalObjects(a, b Value, depth int) bool {
	oa, errA := parseObjectView(a.meta, a.value)
	ob, errB := parseObjectView(b.meta, b.value)
	if errA != nil || errB != nil || oa.numElements != ob.numElements {
		return false
	}

	// Field IDs are sorted by key name, so equal objects have the same key at
	// each index whatever their dictionaries look like. Compare the key bytes,
	// not the IDs, since the dictionaries can differ.
	for i := range oa.numElements {
		if !bytes.Equal(a.meta.keyBytesAt(oa.fieldIDAt(i)), b.meta.keyBytesAt(ob.fieldIDAt(i))) {
			return false
		}
	}
	for i := range oa.numElements {
		fa := trimValue(a.meta, a.value[oa.dataStart+uint64(oa.fieldOffsetAt(i)):])
		fb := trimValue(b.meta, b.value[ob.dataStart+uint64(ob.fieldOffsetAt(i)):])
		if !equalValues(fa, fb, depth+1) {
			return false
		}
	}
	return true
}

func equalArrays(a, b Value, depth int) bool {
	la, errA := readCompoundLayout(a.value, BasicArray)
	lb, errB := readCompoundLayout(b.value, BasicArray)
	if errA != nil || errB != nil || la.numElements != lb.numElements {
		return false
	}

	arrA := ArrayValue{value: a.value, meta: a.meta, numElements: la.numElements,
		dataStart: la.dataStart, offsetSize: la.offsetSize, offsetStart: la.offsetStart}
	arrB := ArrayValue{value: b.value, meta: b.meta, numElements: lb.numElements,
		dataStart: lb.dataStart, offsetSize: lb.offsetSize, offsetStart: lb.offsetStart}
	for i := range la.numElements {
		if !equalValues(arrA.element(i), arrB.element(i), depth+1) {
			return false
		}
	}
	return true
}
