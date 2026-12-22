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

package variant_test

import (
	"bytes"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildVariant(t *testing.T, fn func(b *variant.Builder) error) variant.Value {
	t.Helper()
	var b variant.Builder
	require.NoError(t, fn(&b))
	v, err := b.Build()
	require.NoError(t, err)
	return v
}

func newVariant(t *testing.T, meta, value []byte) variant.Value {
	t.Helper()
	v, err := variant.New(meta, value)
	require.NoError(t, err)
	return v
}

func appendLE(dst []byte, v, width int) []byte {
	for i := range width {
		dst = append(dst, byte(v>>(8*i)))
	}
	return dst
}

type rawField struct {
	id    int
	value []byte
}

// rawObject encodes an object whose fields are given in key order. The field
// values are written in the order of layout, given as indexes into fields, or
// in key order when layout is empty.
func rawObject(idSize, offsetSize int, large bool, fields []rawField, layout ...int) []byte {
	if len(layout) == 0 {
		for i := range fields {
			layout = append(layout, i)
		}
	}
	offsets := make([]int, len(fields))
	var data []byte
	for _, i := range layout {
		offsets[i] = len(data)
		data = append(data, fields[i].value...)
	}

	typeInfo, sizeWidth := byte(offsetSize-1)|byte(idSize-1)<<2, 1
	if large {
		typeInfo, sizeWidth = typeInfo|1<<4, 4
	}
	out := appendLE([]byte{typeInfo<<2 | byte(variant.BasicObject)}, len(fields), sizeWidth)
	for _, f := range fields {
		out = appendLE(out, f.id, idSize)
	}
	for _, off := range offsets {
		out = appendLE(out, off, offsetSize)
	}
	out = appendLE(out, len(data), offsetSize)
	return append(out, data...)
}

func rawArray(offsetSize int, large bool, elems ...[]byte) []byte {
	typeInfo, sizeWidth := byte(offsetSize-1), 1
	if large {
		typeInfo, sizeWidth = typeInfo|1<<2, 4
	}
	out := appendLE([]byte{typeInfo<<2 | byte(variant.BasicArray)}, len(elems), sizeWidth)
	off := 0
	for _, e := range elems {
		out = appendLE(out, off, offsetSize)
		off += len(e)
	}
	out = appendLE(out, off, offsetSize)
	for _, e := range elems {
		out = append(out, e...)
	}
	return out
}

func shortString(s string) []byte {
	return append([]byte{byte(len(s))<<2 | byte(variant.BasicShortString)}, s...)
}

func longString(s string) []byte {
	return append(appendLE([]byte{primitiveHeader(variant.PrimitiveString)}, len(s), 4), s...)
}

func TestValueEqualIgnoresEncoding(t *testing.T) {
	empty := variant.EmptyMetadataBytes[:]
	int8One := []byte{primitiveHeader(variant.PrimitiveInt8), 1}
	keysAB := encodeTestMetadata(1, true, []string{"a", "b"})
	fieldsAB := []rawField{{0, int8One}, {1, shortString("x")}}
	baseObject := rawObject(1, 1, false, fieldsAB)
	baseArray := rawArray(1, false, int8One, shortString("x"))

	type testCase struct {
		name          string
		metaA, valueA []byte
		metaB, valueB []byte
	}
	tests := []testCase{
		{
			name:  "unsorted dictionary",
			metaA: keysAB, valueA: baseObject,
			metaB:  encodeTestMetadata(1, false, []string{"b", "a"}),
			valueB: rawObject(1, 1, false, []rawField{{1, int8One}, {0, shortString("x")}}),
		},
		{
			name:  "unused dictionary key",
			metaA: keysAB, valueA: baseObject,
			metaB:  encodeTestMetadata(1, true, []string{"a", "unused", "b"}),
			valueB: rawObject(1, 1, false, []rawField{{0, int8One}, {2, shortString("x")}}),
		},
		{
			name:  "dictionary offset width",
			metaA: keysAB, valueA: baseObject,
			metaB: encodeTestMetadata(4, true, []string{"a", "b"}), valueB: baseObject,
		},
		{
			name:  "field value layout",
			metaA: keysAB, valueA: baseObject,
			metaB: keysAB, valueB: rawObject(1, 1, false, fieldsAB, 1, 0),
		},
		{
			name:  "large object header",
			metaA: keysAB, valueA: baseObject,
			metaB: keysAB, valueB: rawObject(1, 1, true, fieldsAB),
		},
		{
			name:  "large array header",
			metaA: empty, valueA: baseArray,
			metaB: empty, valueB: rawArray(1, true, int8One, shortString("x")),
		},
		{
			name:  "short and long string",
			metaA: empty, valueA: shortString("abc"),
			metaB: empty, valueB: longString("abc"),
		},
		{
			name:  "short and long string in object",
			metaA: keysAB, valueA: baseObject,
			metaB: keysAB, valueB: rawObject(1, 1, false, []rawField{{0, int8One}, {1, longString("x")}}),
		},
	}
	for idSize := 1; idSize <= 4; idSize++ {
		for offsetSize := 1; offsetSize <= 4; offsetSize++ {
			if idSize == 1 && offsetSize == 1 {
				continue
			}
			tests = append(tests, testCase{
				name:  fmt.Sprintf("object field ID width %d offset width %d", idSize, offsetSize),
				metaA: keysAB, valueA: baseObject,
				metaB: keysAB, valueB: rawObject(idSize, offsetSize, false, fieldsAB),
			})
		}
	}
	for offsetSize := 2; offsetSize <= 4; offsetSize++ {
		tests = append(tests, testCase{
			name:  fmt.Sprintf("array offset width %d", offsetSize),
			metaA: empty, valueA: baseArray,
			metaB: empty, valueB: rawArray(offsetSize, false, int8One, shortString("x")),
		})
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := newVariant(t, tt.metaA, tt.valueA)
			b := newVariant(t, tt.metaB, tt.valueB)
			require.False(t, bytes.Equal(tt.metaA, tt.metaB) && bytes.Equal(tt.valueA, tt.valueB),
				"test values must differ in their encoding")
			assert.True(t, a.Equal(b))
			assert.True(t, b.Equal(a))
		})
	}
}

func TestValueEqualNestedBuilderValues(t *testing.T) {
	value := map[string]any{
		"x": []any{1, map[string]any{"y": "z", "w": 2.5}},
		"a": nil,
		"s": strings.Repeat("long", 20),
	}
	a := buildVariant(t, func(b *variant.Builder) error { return b.Append(value) })
	b := buildVariant(t, func(b *variant.Builder) error {
		b.AddKey("unused")
		b.AddKey("y")
		return b.Append(value)
	})
	require.NotEqual(t, a.Metadata().Bytes(), b.Metadata().Bytes())

	assert.True(t, a.Equal(b))
	assert.True(t, b.Equal(a))
	assert.True(t, a.Equal(a))
	assert.True(t, a.Equal(a.Clone()))
}

func TestValueEqualDistinguishesValues(t *testing.T) {
	empty := variant.EmptyMetadataBytes[:]
	of := func(v any) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error { return b.Append(v) })
	}
	double := func(v float64) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error { return b.AppendFloat64(v) })
	}
	float := func(v float32) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error { return b.AppendFloat32(v) })
	}
	decimal4 := func(scale uint8, v int32) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error {
			return b.AppendDecimal4(scale, decimal.Decimal32(v))
		})
	}
	decimal8 := func(scale uint8, v int64) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error {
			return b.AppendDecimal8(scale, decimal.Decimal64(v))
		})
	}
	timestamp := func(v arrow.Timestamp, useMicros, useUTC bool) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error {
			return b.AppendTimestamp(v, useMicros, useUTC)
		})
	}
	// identical value bytes whose field IDs name different keys
	int8One := []byte{primitiveHeader(variant.PrimitiveInt8), 1}
	objectBytes := rawObject(1, 1, false, []rawField{{0, int8One}})

	tests := []struct {
		name string
		a, b variant.Value
	}{
		{"int8 and int16", newVariant(t, empty, int8One),
			newVariant(t, empty, []byte{primitiveHeader(variant.PrimitiveInt16), 1, 0})},
		{"int values", of(1), of(2)},
		{"bools", of(true), of(false)},
		{"null and false", of(nil), of(false)},
		{"strings", of("abc"), of("abd")},
		{"string prefix", of("abc"), of("ab")},
		{"string and binary", of("abc"), of([]byte("abc"))},
		{"decimal scale", decimal4(1, 10), decimal4(2, 100)},
		{"decimal4 and decimal8", decimal4(2, 100), decimal8(2, 100)},
		{"timestamp precision", timestamp(1_000, true, true), timestamp(1_000_000, false, true)},
		{"timestamp and timestamp ntz", timestamp(1_000, true, true), timestamp(1_000, true, false)},
		{"double signed zero", double(0), double(math.Copysign(0, -1))},
		{"float signed zero", float(0), float(float32(math.Copysign(0, -1)))},
		{"double values", double(1.5), double(2.5)},
		{"float and double", float(1.5), double(1.5)},
		{"object key", of(map[string]any{"a": 1}), of(map[string]any{"b": 1})},
		{"object key under another dictionary",
			newVariant(t, encodeTestMetadata(1, true, []string{"a"}), objectBytes),
			newVariant(t, encodeTestMetadata(1, true, []string{"b"}), objectBytes)},
		{"object value", of(map[string]any{"a": 1}), of(map[string]any{"a": 2})},
		{"object size", of(map[string]any{"a": 1}), of(map[string]any{"a": 1, "b": 1})},
		{"nested value", of(map[string]any{"a": []any{1, 2}}), of(map[string]any{"a": []any{1, 3}})},
		{"array length", of([]any{1}), of([]any{1, 1})},
		{"array order", of([]any{1, 2}), of([]any{2, 1})},
		{"array and object", of([]any{}), of(map[string]any{})},
		{"zero and null", variant.Value{}, variant.NullValue},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.False(t, tt.a.Equal(tt.b))
			assert.False(t, tt.b.Equal(tt.a))
		})
	}
}

func TestValueEqualNaN(t *testing.T) {
	double := func(bits uint64) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error {
			return b.AppendFloat64(math.Float64frombits(bits))
		})
	}
	float := func(bits uint32) variant.Value {
		return buildVariant(t, func(b *variant.Builder) error {
			return b.AppendFloat32(math.Float32frombits(bits))
		})
	}

	nan := double(0x7ff8000000000001)
	assert.True(t, nan.Equal(nan))
	assert.True(t, nan.Equal(nan.Clone()))
	assert.True(t, nan.Equal(double(0xfff8000000000002)), "NaNs with different payloads and signs")
	assert.True(t, float(0x7fc00001).Equal(float(0xffc00002)), "NaNs with different payloads and signs")
	assert.False(t, float(0x7fc00000).Equal(double(0x7ff8000000000000)), "float NaN and double NaN")
	assert.False(t, nan.Equal(double(math.Float64bits(math.Inf(1)))))
}

func TestValueEqualZeroValue(t *testing.T) {
	assert.True(t, variant.Value{}.Equal(variant.Value{}))
	assert.False(t, variant.Value{}.Equal(variant.NullValue))
}

func TestValueEqualNestingDepth(t *testing.T) {
	nested := func(depth int, extraKey bool) variant.Value {
		var v any = int64(1)
		for range depth {
			v = []any{v}
		}
		return buildVariant(t, func(b *variant.Builder) error {
			if extraKey {
				// changes the metadata bytes so Equal cannot take its fast path
				b.AddKey("unused")
			}
			return b.Append(v)
		})
	}

	// the deepest value the decoder accepts is compared in full
	deepest := nested(1024, false)
	_, err := variant.NewWithMetadata(deepest.Metadata(), deepest.Bytes())
	require.NoError(t, err)
	assert.True(t, deepest.Equal(nested(1024, true)))

	// the builder does not validate, so it can produce a value the decoder
	// rejects; such values are only equal when their encodings are identical
	tooDeep := nested(1025, false)
	_, err = variant.NewWithMetadata(tooDeep.Metadata(), tooDeep.Bytes())
	require.Error(t, err)
	assert.True(t, tooDeep.Equal(tooDeep))
	assert.False(t, tooDeep.Equal(nested(1025, true)))
}
