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
	"encoding/base64"
	"encoding/binary"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/internal/json"
)

const (
	jsonHex     = "0123456789abcdef"
	jsonLongLen = 256
)

// jsonInvalidUTF8 is the replacement bytes of the active JSON backend.
var jsonInvalidUTF8 = func() []byte {
	b, _ := json.Marshal("\xff")
	return b[1 : len(b)-1]
}()

// jsonEscapeMask sets the high bit of each byte of v that is not printable
// ASCII or is one of '"', '\\', '<', '>', '&'.
func jsonEscapeMask(v uint64) uint64 {
	const lsb, msb, low = 0x0101010101010101, 0x8080808080808080, 0x2020202020202020
	q := (v | 0x0404040404040404) ^ 0x2626262626262626 // '"' and '&'
	l := (v | 0x0202020202020202) ^ 0x3e3e3e3e3e3e3e3e // '<' and '>'
	b := v ^ 0x5c5c5c5c5c5c5c5c                        // '\\'
	return v&msb | (v-low)&^v&msb | (q-lsb)&^q&msb | (l-lsb)&^l&msb | (b-lsb)&^b&msb
}

// appendJSONString appends s as a JSON string using the escaping rules of the
// active JSON backend with HTML escaping enabled.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	i := 0
	for i < len(s) {
		end := len(s)
		for i+8 <= len(s) {
			m := jsonEscapeMask(binary.LittleEndian.Uint64([]byte(s[i:])))
			if m == 0 {
				i += 8
				continue
			}
			if bits.OnesCount64(m) <= 3 {
				end = i + 8
			}
			break
		}
		for i < end {
			b := s[i]
			if b < utf8.RuneSelf {
				if b >= 0x20 && b != '"' && b != '\\' && b != '<' && b != '>' && b != '&' {
					i++
					continue
				}
				dst = append(dst, s[start:i]...)
				switch b {
				case '"', '\\':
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
					dst = append(dst, '\\', 'u', '0', '0', jsonHex[b>>4], jsonHex[b&0xF])
				}
				i++
				start = i
				continue
			}
			c, size := utf8.DecodeRuneInString(s[i:])
			if c == utf8.RuneError && size == 1 {
				dst = append(dst, s[start:i]...)
				dst = append(dst, jsonInvalidUTF8...)
				i++
				start = i
				continue
			}
			if c == '\u2028' || c == '\u2029' {
				dst = append(dst, s[start:i]...)
				dst = append(dst, '\\', 'u', '2', '0', '2', jsonHex[c&0xF])
				start = i + size
			}
			i += size
		}
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

func appendJSONBase64(dst []byte, src []byte) []byte {
	if src == nil {
		return append(dst, "null"...)
	}
	dst = append(dst, '"')
	dst = base64.StdEncoding.AppendEncode(dst, src)
	return append(dst, '"')
}

func appendJSONMarshal(dst []byte, v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return append(dst, b...), nil
}

// appendJSONEncoded writes rows [start, end) with the active encoder. Struct
// rows go one per line; other arrays are encoded in one call.
func appendJSONEncoded(dst []byte, arr arrow.Array, start, end int64) ([]byte, error) {
	if s, ok := arr.(*Struct); ok && dst == nil {
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		buf.WriteByte('[')
		for i := start; i < end; i++ {
			if i != start {
				buf.WriteByte(',')
			}
			if err := enc.Encode(s.GetOneForMarshal(int(i))); err != nil {
				return nil, err
			}
		}
		buf.WriteByte(']')
		return buf.Bytes(), nil
	}
	vals := make([]any, end-start)
	for i := start; i < end; i++ {
		vals[i-start] = arr.GetOneForMarshal(int(i))
	}
	b, err := json.Marshal(vals)
	if err != nil {
		return nil, err
	}
	if dst == nil {
		return b, nil
	}
	return append(dst, b...), nil
}

type jsonValueAppender interface {
	arrow.Array
	appendJSONValue(dst []byte, i int) []byte
}

// jsonScalar matches only exact in-package types, never embedded or external ones.
func jsonScalar(arr arrow.Array) (jsonValueAppender, bool) {
	switch arr.(type) {
	case *Null, *Boolean,
		*String, *LargeString, *StringView,
		*Binary, *LargeBinary, *BinaryView, *FixedSizeBinary,
		*Int8, *Int16, *Int32, *Int64, *Uint8, *Uint16, *Uint32, *Uint64,
		*Float32, *Float64:
		return arr.(jsonValueAppender), true
	}
	return nil, false
}

func jsonListLike(arr arrow.Array) (ListLike, bool) {
	switch arr.(type) {
	case *List, *LargeList, *ListView, *LargeListView, *Map, *FixedSizeList:
		return arr.(ListLike), true
	}
	return nil, false
}

func (a *Null) appendJSONValue(dst []byte, i int) []byte {
	return append(dst, "null"...)
}

func (a *Boolean) appendJSONValue(dst []byte, i int) []byte {
	if a.IsNull(i) {
		return append(dst, "null"...)
	}
	return strconv.AppendBool(dst, a.Value(i))
}

func (a *numericArray[T]) appendJSONValue(dst []byte, i int) []byte {
	if a.IsNull(i) {
		return append(dst, "null"...)
	}
	return appendNumericValue(dst, a.values[i])
}

func appendJSONStringElement[T interface {
	IsNull(int) bool
	Value(int) string
}](dst []byte, a T, i int) []byte {
	if a.IsNull(i) {
		return append(dst, "null"...)
	}
	return appendJSONString(dst, a.Value(i))
}

func (a *String) appendJSONValue(dst []byte, i int) []byte {
	return appendJSONStringElement(dst, a, i)
}

func (a *LargeString) appendJSONValue(dst []byte, i int) []byte {
	return appendJSONStringElement(dst, a, i)
}

func (a *StringView) appendJSONValue(dst []byte, i int) []byte {
	return appendJSONStringElement(dst, a, i)
}

func appendJSONBinaryElement[T interface {
	IsNull(int) bool
	Value(int) []byte
}](dst []byte, a T, i int) []byte {
	if a.IsNull(i) {
		return append(dst, "null"...)
	}
	return appendJSONBase64(dst, a.Value(i))
}

func (a *Binary) appendJSONValue(dst []byte, i int) []byte {
	return appendJSONBinaryElement(dst, a, i)
}

func (a *LargeBinary) appendJSONValue(dst []byte, i int) []byte {
	return appendJSONBinaryElement(dst, a, i)
}

func (a *BinaryView) appendJSONValue(dst []byte, i int) []byte {
	return appendJSONBinaryElement(dst, a, i)
}

func (a *FixedSizeBinary) appendJSONValue(dst []byte, i int) []byte {
	if a.IsNull(i) {
		return append(dst, "null"...)
	}
	return appendJSONBase64(dst, a.Value(i))
}

// jsonLong reports whether arr or a nested field holds long strings.
func jsonLong(arr arrow.Array) bool {
	switch a := arr.(type) {
	case *String:
		return jsonLongOffsets(a.offsets, a.data.offset, a.Len())
	case *LargeString:
		return jsonLongOffsets(a.offsets, a.data.offset, a.Len())
	case *StringView:
		for i := 0; i < min(a.Len(), 1024); i++ {
			if !a.IsNull(i) {
				return a.ValueLen(i) >= jsonLongLen
			}
		}
	case *Struct:
		for _, f := range a.fields {
			if f != nil && jsonLong(f) {
				return true
			}
		}
	case *Dictionary:
		return jsonLong(a.Dictionary())
	}
	return false
}

// jsonLongOffsets reports whether the average value of n rows reaches jsonLongLen.
func jsonLongOffsets[T int32 | int64](offsets []T, offset, n int) bool {
	if n <= 0 || n >= 1<<30 || offset < 0 || offset >= len(offsets) || n > len(offsets)-offset-1 {
		return false
	}
	return int64(offsets[offset+n])-int64(offsets[offset]) > int64(n)*jsonLongLen
}

// jsonArrayCapacity estimates the top-level output size. Count only visible
// values: a slice can share a very large backing buffer with its parent.
func jsonArrayCapacity(arr arrow.Array) int {
	const maxSize = math.MaxInt
	n := arr.Len()
	if n == 0 || n > (maxSize-1)/5 {
		return 0
	}
	// Start with brackets, commas and a null token per row. Replace each
	// non-null token with a quoted value, accounting for base64 padding.
	size := 1 + 5*n
	switch a := arr.(type) {
	case *String, *LargeString, *StringView:
		values := a.(arrow.TypedArray[string])
		// Estimate escaping from a bounded sample using the encoder itself.
		// An underestimate is safe because append grows the slice.
		var scratch [6*jsonLongLen + 2]byte
		var sampled, extra, padding int
		for i := 0; i < n; i++ {
			if a.IsNull(i) {
				continue
			}
			s := values.Value(i)
			if len(s) > maxSize-size {
				return 0
			}
			size += len(s) - 2
			if sampled < 16 && len(s) <= jsonLongLen {
				extra += len(appendJSONString(scratch[:0], s)) - len(s) - 2
				sampled++
				padding = (extra + sampled - 1) / sampled
			}
			if padding > 0 {
				// Each input byte expands to at most six bytes.
				add := min(padding, 5*min(len(s), jsonLongLen))
				if add > maxSize-size {
					return 0
				}
				size += add
			}
		}
	case *Binary, *LargeBinary, *BinaryView, *FixedSizeBinary:
		values := a.(arrow.TypedArray[[]byte])
		for i := 0; i < n; i++ {
			if a.IsNull(i) {
				continue
			}
			v := values.Value(i)
			if v == nil {
				continue
			}
			if len(v) > (maxSize-size)/4*3 {
				return 0
			}
			size += base64.StdEncoding.EncodedLen(len(v)) - 2
		}
	default:
		return 0
	}
	return size
}

func appendJSONArray(dst []byte, arr arrow.Array) ([]byte, error) {
	if s, ok := arr.(*Struct); ok {
		if jsonLong(s) {
			return appendJSONEncoded(dst, s, 0, int64(s.Len()))
		}
		return appendJSONRows(dst, s)
	}
	if a, ok := jsonListLike(arr); ok {
		return appendJSONListArray(dst, a)
	}
	return appendJSONRange(dst, arr, 0, int64(arr.Len()))
}

func appendJSONListArray(dst []byte, a ListLike) ([]byte, error) {
	return appendJSONLines(dst, a.Len(), func(dst []byte, i int) ([]byte, error) {
		return appendJSONListElement(dst, a, i)
	})
}

func appendJSONLines(dst []byte, n int, emit func([]byte, int) ([]byte, error)) ([]byte, error) {
	dst = append(dst, '[')
	for i := 0; i < n; i++ {
		if i > 0 {
			dst = append(dst, ',')
		}
		var err error
		if dst, err = emit(dst, i); err != nil {
			return nil, err
		}
		dst = append(dst, '\n') // one element per line
	}
	return append(dst, ']'), nil
}

func appendJSONListElement(dst []byte, a ListLike, i int) ([]byte, error) {
	if a.IsNull(i) {
		return append(dst, "null"...), nil
	}
	start, end := a.ValueOffsets(i)
	vals := a.ListValues()
	if start < 0 || end < start || end > int64(vals.Len()) {
		panic("arrow/array: index out of range")
	}
	return appendJSONRange(dst, vals, start, end)
}

func appendJSONRange(dst []byte, arr arrow.Array, start, end int64) ([]byte, error) {
	if a, ok := jsonScalar(arr); ok {
		if jsonLong(arr) {
			return appendJSONEncoded(dst, arr, start, end)
		}
		if dst == nil && start == 0 && end == int64(arr.Len()) {
			dst = make([]byte, 0, jsonArrayCapacity(arr))
		}
		dst = append(dst, '[')
		for i := start; i < end; i++ {
			if i > start {
				dst = append(dst, ',')
			}
			dst = a.appendJSONValue(dst, int(i))
		}
		return append(dst, ']'), nil
	}
	if a, ok := arr.(*Struct); ok {
		if jsonLong(a) {
			return appendJSONEncoded(dst, a, start, end)
		}
		fields := structJSONFields(a)
		dst = append(dst, '[')
		for i := start; i < end; i++ {
			if i > start {
				dst = append(dst, ',')
			}
			var err error
			if dst, err = appendJSONStructElement(dst, a, fields, int(i)); err != nil {
				return nil, err
			}
		}
		return append(dst, ']'), nil
	}
	if a, ok := arr.(*Dictionary); ok {
		return appendJSONEncoded(dst, a, start, end)
	}
	sub := NewSlice(arr, start, end)
	defer sub.Release()
	return appendJSONMarshal(dst, sub)
}

func appendJSONElement(dst []byte, arr arrow.Array, i int) ([]byte, error) {
	if a, ok := jsonScalar(arr); ok {
		return a.appendJSONValue(dst, i), nil
	}
	if a, ok := jsonListLike(arr); ok {
		return appendJSONListElement(dst, a, i)
	}
	return appendJSONMarshal(dst, arr.GetOneForMarshal(i))
}

type jsonField struct {
	key  string
	col  arrow.Array
	plan []jsonField
}

func structJSONFields(a *Struct) []jsonField {
	types := a.data.dtype.(*arrow.StructType).Fields()
	last := make(map[string]int, len(a.fields))
	for j := range a.fields {
		last[types[j].Name] = j
	}
	names := make([]string, 0, len(last))
	for name := range last {
		names = append(names, name)
	}
	slices.Sort(names)
	fields := make([]jsonField, len(names))
	for i, name := range names {
		col := a.fields[last[name]]
		key := appendJSONString(make([]byte, 0, len(name)+3), name)
		f := jsonField{key: string(append(key, ':')), col: col}
		if s, ok := col.(*Struct); ok {
			f.plan = structJSONFields(s)
		}
		fields[i] = f
	}
	return fields
}

func appendJSONRows(dst []byte, a *Struct) ([]byte, error) {
	fields := structJSONFields(a)
	return appendJSONLines(dst, a.Len(), func(dst []byte, i int) ([]byte, error) {
		return appendJSONStructElement(dst, a, fields, i)
	})
}

func appendJSONStructElement(dst []byte, a *Struct, fields []jsonField, i int) ([]byte, error) {
	if a.IsNull(i) {
		return append(dst, "null"...), nil
	}
	return appendJSONObject(dst, fields, i)
}

func appendJSONObject(dst []byte, fields []jsonField, i int) ([]byte, error) {
	dst = append(dst, '{')
	for k := range fields {
		f := &fields[k]
		if k > 0 {
			dst = append(dst, ',')
		}
		dst = append(dst, f.key...)
		var err error
		if f.plan != nil {
			dst, err = appendJSONStructElement(dst, f.col.(*Struct), f.plan, i)
		} else {
			dst, err = appendJSONElement(dst, f.col, i)
		}
		if err != nil {
			return nil, err
		}
	}
	return append(dst, '}'), nil
}
