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
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func getVariantDir() string {
	variantDir := os.Getenv("PARQUET_TEST_DATA")
	if variantDir == "" {
		return ""
	}

	return filepath.Join(variantDir, "..", "variant")
}

func metadataTestFilename(test string) string {
	return test + ".metadata"
}

func valueTestFilename(test string) string {
	return test + ".value"
}

func TestBasicRead(t *testing.T) {
	dir := getVariantDir()
	if dir == "" {
		t.Skip("PARQUET_TEST_DATA not set")
	}

	tests := []string{
		// FIXME: null metadata is corrupt, see
		// https://github.com/apache/parquet-testing/issues/81
		// "primitive_null.metadata",
		"primitive_boolean_true.metadata",
		"primitive_boolean_false.metadata",
		"primitive_int8.metadata",
		"primitive_int16.metadata",
		"primitive_int32.metadata",
		"primitive_int64.metadata",
		"primitive_float.metadata",
		"primitive_double.metadata",
		"primitive_string.metadata",
		"primitive_binary.metadata",
		"primitive_date.metadata",
		"primitive_decimal4.metadata",
		"primitive_decimal8.metadata",
		"primitive_decimal16.metadata",
		"primitive_timestamp.metadata",
		"primitive_timestampntz.metadata",
	}

	for _, test := range tests {
		t.Run(test, func(t *testing.T) {
			fname := filepath.Join(dir, test)
			require.FileExists(t, fname, "file %s does not exist", fname)

			metadata, err := os.ReadFile(fname)
			require.NoError(t, err)

			m, err := variant.NewMetadata(metadata)
			require.NoError(t, err)
			assert.EqualValues(t, 1, m.Version())
			_, err = m.KeyAt(0)
			assert.Error(t, err)
		})
	}

	t.Run("object_primitive.metadata", func(t *testing.T) {
		fname := filepath.Join(dir, "object_primitive.metadata")
		require.FileExists(t, fname, "file %s does not exist", fname)

		metadata, err := os.ReadFile(fname)
		require.NoError(t, err)

		m, err := variant.NewMetadata(metadata)
		require.NoError(t, err)
		assert.EqualValues(t, 1, m.Version())

		keys := []string{
			"int_field", "double_field", "boolean_true_field",
			"boolean_false_field", "string_field", "null_field",
			"timestamp_field",
		}

		for i, k := range keys {
			key, err := m.KeyAt(uint32(i))
			require.NoError(t, err)
			assert.Equal(t, k, key)
			assert.Equal(t, uint32(i), m.IdFor(k)[0])
		}
	})
}

func TestMetadataEmptyKey(t *testing.T) {
	var b variant.Builder
	start := b.Offset()
	fields := []variant.FieldEntry{b.NextField(start, "")}
	require.NoError(t, b.AppendNull())
	require.NoError(t, b.FinishObject(start, fields))
	value, err := b.Build()
	require.NoError(t, err)
	metadata := value.Metadata()

	key, err := metadata.KeyAt(0)
	require.NoError(t, err)
	assert.Empty(t, key)
	assert.Equal(t, []uint32{0}, metadata.IdFor(""))
}

func TestMetadataCloneOwnsKeys(t *testing.T) {
	var b variant.Builder
	start := b.Offset()
	fields := []variant.FieldEntry{b.NextField(start, "key")}
	require.NoError(t, b.AppendNull())
	require.NoError(t, b.FinishObject(start, fields))
	value, err := b.Build()
	require.NoError(t, err)

	metadataBytes := bytes.Clone(value.Metadata().Bytes())
	metadata, err := variant.NewMetadata(metadataBytes)
	require.NoError(t, err)
	clone := metadata.Clone()
	clonedBytes := bytes.Clone(clone.Bytes())
	keyOffset := bytes.Index(metadataBytes, []byte("key"))
	require.NotEqual(t, -1, keyOffset)
	copy(metadataBytes[keyOffset:], "bad")

	key, err := clone.KeyAt(0)
	require.NoError(t, err)
	assert.Equal(t, "key", key)
	assert.Equal(t, []uint32{0}, clone.IdFor("key"))
	assert.Equal(t, clonedBytes, clone.Bytes())

	copy(metadataBytes[keyOffset:], "key")
	clone = metadata.Clone()
	copy(clone.Bytes()[keyOffset:], "bad")
	key, err = clone.KeyAt(0)
	require.NoError(t, err)
	assert.Equal(t, "bad", key)
	assert.Equal(t, []uint32{0}, clone.IdFor("bad"))
	key, err = metadata.KeyAt(0)
	require.NoError(t, err)
	assert.Equal(t, "key", key)
}

func loadVariant(t *testing.T, test string) variant.Value {
	dir := getVariantDir()
	if dir == "" {
		t.Skip("PARQUET_TEST_DATA not set")
	}

	fname := filepath.Join(dir, test)
	metadataPath := metadataTestFilename(fname)
	valuePath := valueTestFilename(fname)

	metaBytes, err := os.ReadFile(metadataPath)
	require.NoError(t, err)
	valueBytes, err := os.ReadFile(valuePath)
	require.NoError(t, err)

	v, err := variant.New(metaBytes, valueBytes)
	require.NoError(t, err)
	return v
}

func TestPrimitiveVariants(t *testing.T) {
	tests := []struct {
		name        string
		expected    any
		variantType variant.Type
		jsonStr     string
	}{
		{"primitive_boolean_true", true, variant.Bool, "true"},
		{"primitive_boolean_false", false, variant.Bool, "false"},
		{"primitive_int8", int8(42), variant.Int8, "42"},
		{"primitive_int16", int16(1234), variant.Int16, "1234"},
		{"primitive_int32", int32(123456), variant.Int32, "123456"},
		{"primitive_int64", int64(1234567890123456789), variant.Int64, "1234567890123456789"},
		{"primitive_float", float32(1234567940.0), variant.Float, "1234568000"},
		{"primitive_double", float64(1234567890.1234), variant.Double, "1234567890.1234"},
		{"primitive_string",
			`This string is longer than 64 bytes and therefore does not fit in a short_string and it also includes several non ascii characters such as 🐢, 💖, ♥️, 🎣 and 🤦!!`,
			variant.String, `"This string is longer than 64 bytes and therefore does not fit in a short_string and it also includes several non ascii characters such as 🐢, 💖, ♥️, 🎣 and 🤦!!"`},
		{"short_string", `Less than 64 bytes (❤️ with utf8)`, variant.String, `"Less than 64 bytes (❤️ with utf8)"`},
		// 031337deadbeefcafe
		{"primitive_binary", []byte{0x03, 0x13, 0x37, 0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe}, variant.Binary, `"AxM33q2+78r+"`},
		{"primitive_decimal4", variant.DecimalValue[decimal.Decimal32]{
			Scale: 2,
			Value: decimal.Decimal32(1234),
		}, variant.Decimal4, `12.34`},
		{"primitive_decimal8", variant.DecimalValue[decimal.Decimal64]{
			Scale: 2,
			Value: decimal.Decimal64(1234567890),
		}, variant.Decimal8, `12345678.90`},
		{"primitive_decimal16", variant.DecimalValue[decimal.Decimal128]{
			Scale: 2,
			Value: decimal128.FromU64(1234567891234567890),
		}, variant.Decimal16, `12345678912345678.90`},
		// // 2025-04-16
		{"primitive_date", arrow.Date32(20194), variant.Date, `"2025-04-16"`},
		{"primitive_timestamp", arrow.Timestamp(1744821296780000), variant.TimestampMicros, `"2025-04-16 16:34:56.78Z"`},
		{"primitive_timestampntz", arrow.Timestamp(1744806896780000), variant.TimestampMicrosNTZ, `"` + time.UnixMicro(1744806896780000).UTC().Format("2006-01-02 15:04:05.999999") + `"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v := loadVariant(t, tt.name)
			assert.Equal(t, tt.expected, v.Value())
			assert.Equal(t, tt.variantType, v.Type())

			out, err := json.Marshal(v)
			require.NoError(t, err)
			assert.Equal(t, tt.jsonStr, string(out))
		})
	}
}

func TestValueRejectsTruncatedEncodedLengths(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{"long string", []byte{primitiveHeader(variant.PrimitiveString), 40, 0, 0, 0, 'a'}},
		{"long string prefix", []byte{primitiveHeader(variant.PrimitiveString), 1, 0, 0}},
		{"short string", []byte{(4 << 2) | uint8(variant.BasicShortString), 'a'}},
		{"binary", []byte{primitiveHeader(variant.PrimitiveBinary), 40, 0, 0, 0, 'a'}},
		{"binary prefix", []byte{primitiveHeader(variant.PrimitiveBinary), 1, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b variant.Builder
			require.NoError(t, b.UnsafeAppendEncoded(tc.value))
			v, err := b.Build()
			require.NoError(t, err)
			_, err = variant.NewWithMetadata(v.Metadata(), v.Bytes())
			require.Error(t, err)
			require.Panics(t, func() { _ = v.Value() })
		})
	}
}

func TestCompoundValuesRejectTruncatedEncodedLengths(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value []byte
	}{
		{"short string", []byte{(4 << 2) | uint8(variant.BasicShortString), 'a'}},
		{"long string", []byte{primitiveHeader(variant.PrimitiveString), 4, 0, 0, 0, 'a'}},
		{"binary", []byte{primitiveHeader(variant.PrimitiveBinary), 4, 0, 0, 0, 'a'}},
		// Adding a uint32 maximum length or offset to the header size must not wrap on 32-bit.
		{"oversized long string", []byte{primitiveHeader(variant.PrimitiveString), 0xff, 0xff, 0xff, 0xff}},
		{"oversized binary", []byte{primitiveHeader(variant.PrimitiveBinary), 0xff, 0xff, 0xff, 0xff}},
		{"oversized array", []byte{(3 << 2) | uint8(variant.BasicArray), 0, 0xff, 0xff, 0xff, 0xff}},
		{"oversized object", []byte{(3 << 2) | uint8(variant.BasicObject), 0, 0xff, 0xff, 0xff, 0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, layout := range []struct {
				name        string
				withSibling bool
			}{
				{"last child", false},
				{"before another child", true},
			} {
				t.Run(layout.name, func(t *testing.T) {
					var b variant.Builder
					// Reuse a larger buffer so the last child has spare capacity.
					require.NoError(t, b.AppendString(strings.Repeat("x", 64)))
					b.Reset()

					t.Run("array", func(t *testing.T) {
						offsets := []int{b.NextElement(0)}
						require.NoError(t, b.UnsafeAppendEncoded(tc.value))
						if layout.withSibling {
							offsets = append(offsets, b.NextElement(0))
							require.NoError(t, b.AppendString("neighbor"))
						}
						require.NoError(t, b.FinishArray(0, offsets))
						v, err := b.Build()
						require.NoError(t, err)
						arr := v.Value().(variant.ArrayValue)

						// Check the bounds at extraction, without decoding the child.
						require.Panics(t, func() { _, _ = arr.Value(0) })
						require.Panics(t, func() {
							for range arr.Values() {
							}
						})
					})
					b.Reset()

					t.Run("object", func(t *testing.T) {
						fields := []variant.FieldEntry{b.NextField(0, "z")}
						require.NoError(t, b.UnsafeAppendEncoded(tc.value))
						if layout.withSibling {
							// The next physical field precedes "z" in key order.
							fields = append(fields, b.NextField(0, "a"))
							require.NoError(t, b.AppendString("neighbor"))
						}
						require.NoError(t, b.FinishObject(0, fields))
						v, err := b.Build()
						require.NoError(t, err)
						obj := v.Value().(variant.ObjectValue)

						require.Panics(t, func() { _, _ = obj.FieldAt(obj.NumElements() - 1) })
						require.Panics(t, func() { _, _ = obj.ValueByKey("z") })
						require.Panics(t, func() {
							for range obj.Values() {
							}
						})
					})
				})
			}
		})
	}
}

func primitiveHeader(p variant.PrimitiveType) uint8 {
	return (uint8(p) << 2)
}

func objectValueLayout(value []byte) (offsetStart, offsetSize, dataStart int) {
	typeInfo := value[0] >> 2
	numElements := int(value[1])
	idSize := int((typeInfo>>2)&0b11) + 1
	offsetSize = int(typeInfo&0b11) + 1
	offsetStart = 2 + numElements*idSize
	dataStart = offsetStart + (numElements+1)*offsetSize
	return
}

func twoFieldObject(t *testing.T) variant.Value {
	t.Helper()
	var b variant.Builder
	start := b.Offset()
	fields := []variant.FieldEntry{b.NextField(start, "a")}
	require.NoError(t, b.AppendInt(1))
	fields = append(fields, b.NextField(start, "b"))
	require.NoError(t, b.AppendInt(2))
	require.NoError(t, b.FinishObject(start, fields))
	v, err := b.Build()
	require.NoError(t, err)
	return v
}

func TestNullValue(t *testing.T) {
	emptyMeta := variant.EmptyMetadataBytes
	nullChars := []byte{primitiveHeader(variant.PrimitiveNull)}

	v, err := variant.New(emptyMeta[:], nullChars)
	require.NoError(t, err)

	assert.Equal(t, variant.Null, v.Type())

	out, err := json.Marshal(v)
	require.NoError(t, err)
	assert.Equal(t, "null", string(out))
}

func TestLongFormString(t *testing.T) {
	// Builder writes strings of up to 63 bytes in the short form, but the long form
	// (header 0x40 and a 4-byte length) is valid for any length, including zero.
	metadata := []byte{0x01, 0x00, 0x00}
	tests := []struct {
		name  string
		value []byte
		want  string
	}{
		{"empty", []byte{0x40, 0x00, 0x00, 0x00, 0x00}, ""},
		{"non-empty", []byte{0x40, 0x03, 0x00, 0x00, 0x00, 'a', 'b', 'c'}, "abc"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := variant.New(metadata, tt.value)
			require.NoError(t, err)
			assert.Equal(t, variant.String, v.Type())
			assert.Equal(t, tt.want, v.Value())
			assert.Equal(t, `"`+tt.want+`"`, v.String())
		})
	}
}

func TestSimpleInt64(t *testing.T) {
	metaBytes := variant.EmptyMetadataBytes[:]

	int64Bytes := []byte{primitiveHeader(variant.PrimitiveInt64),
		0xB1, 0x1C, 0x6C, 0xB1, 0xF4, 0x10, 0x22, 0x11}

	v, err := variant.New(metaBytes, int64Bytes)
	require.NoError(t, err)

	assert.Equal(t, variant.Int64, v.Type())
	assert.Equal(t, int64(1234567890987654321), v.Value())

	negInt64Bytes := []byte{primitiveHeader(variant.PrimitiveInt64),
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}

	v, err = variant.New(metaBytes, negInt64Bytes)
	require.NoError(t, err)

	assert.Equal(t, variant.Int64, v.Type())
	assert.Equal(t, int64(-1), v.Value())
}

func TestObjectValues(t *testing.T) {
	v := loadVariant(t, "object_primitive")
	assert.Equal(t, variant.Object, v.Type())

	obj := v.Value().(variant.ObjectValue)
	assert.EqualValues(t, 7, obj.NumElements())

	tests := []struct {
		field    string
		expected any
		typ      variant.Type
	}{
		{"int_field", int8(1), variant.Int8},
		{"double_field", variant.DecimalValue[decimal.Decimal32]{
			Scale: 8, Value: decimal.Decimal32(123456789)}, variant.Decimal4},
		{"boolean_true_field", true, variant.Bool},
		{"boolean_false_field", false, variant.Bool},
		{"string_field", "Apache Parquet", variant.String},
		{"null_field", nil, variant.Null},
		{"timestamp_field", "2025-04-16T12:34:56.78", variant.String},
	}

	for _, tt := range tests {
		t.Run(tt.field, func(t *testing.T) {
			v, err := obj.ValueByKey(tt.field)
			require.NoError(t, err)

			assert.Equal(t, tt.typ, v.Value.Type())
			assert.Equal(t, tt.expected, v.Value.Value())
		})
	}

	t.Run("json", func(t *testing.T) {
		out, err := json.Marshal(v)
		require.NoError(t, err)

		expected := `{
			"boolean_false_field":false,
			"boolean_true_field":true,
			"double_field":1.23456789,
			"int_field":1,
			"null_field":null,
			"string_field":"Apache Parquet",
			"timestamp_field":"2025-04-16T12:34:56.78"}`

		assert.JSONEq(t, expected, string(out))
	})

	t.Run("invalid_key", func(t *testing.T) {
		v, err := obj.ValueByKey("invalid_key")
		require.ErrorIs(t, err, arrow.ErrNotFound)
		assert.Zero(t, v)
	})

	t.Run("field by index", func(t *testing.T) {
		fieldOrder := []string{
			"boolean_false_field",
			"boolean_true_field",
			"double_field",
			"int_field",
			"null_field",
			"string_field",
			"timestamp_field",
		}

		for i := range obj.NumElements() {
			val, err := obj.FieldAt(i)
			require.NoError(t, err)

			assert.Equal(t, fieldOrder[i], val.Key)
		}
	})
}

func TestNestedObjectValues(t *testing.T) {
	v := loadVariant(t, "object_nested")
	assert.Equal(t, variant.Object, v.Type())
	obj := v.Value().(variant.ObjectValue)
	assert.EqualValues(t, 3, obj.NumElements())

	// trying to get the exists key
	id, err := obj.ValueByKey("id")
	require.NoError(t, err)
	assert.Equal(t, variant.Int8, id.Value.Type())
	assert.Equal(t, int8(1), id.Value.Value())

	observation, err := obj.ValueByKey("observation")
	require.NoError(t, err)
	assert.Equal(t, variant.Object, observation.Value.Type())

	species, err := obj.ValueByKey("species")
	require.NoError(t, err)
	assert.Equal(t, variant.Object, species.Value.Type())

	out, err := json.Marshal(v)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"id": 1,
		"observation": {
			"location": "In the Volcano",
			"time": "12:34:56",
			"value": {
				"humidity": 456,
				"temperature": 123
			}
		},
		"species": {
			"name": "lava monster",
			"population": 6789
		}
	}`, string(out))

	t.Run("inner object", func(t *testing.T) {
		speciesObj := species.Value.Value().(variant.ObjectValue)
		assert.EqualValues(t, 2, speciesObj.NumElements())

		name, err := speciesObj.ValueByKey("name")
		require.NoError(t, err)
		assert.Equal(t, variant.String, name.Value.Type())
		assert.Equal(t, "lava monster", name.Value.Value())

		population, err := speciesObj.ValueByKey("population")
		require.NoError(t, err)
		assert.Equal(t, variant.Int16, population.Value.Type())
		assert.Equal(t, int16(6789), population.Value.Value())
	})

	t.Run("inner key outside", func(t *testing.T) {
		// only observation should successfully retrieve key
		observationKeys := []string{"location", "time", "value"}
		observationObj := observation.Value.Value().(variant.ObjectValue)
		speciesObj := species.Value.Value().(variant.ObjectValue)
		for _, k := range observationKeys {
			inner, err := observationObj.ValueByKey(k)
			require.NoError(t, err)
			assert.Equal(t, k, inner.Key)

			_, err = obj.ValueByKey(k)
			require.ErrorIs(t, err, arrow.ErrNotFound)

			_, err = speciesObj.ValueByKey(k)
			require.ErrorIs(t, err, arrow.ErrNotFound)
		}
	})
}

func TestUUID(t *testing.T) {
	emptyMeta := variant.EmptyMetadataBytes[:]
	uuidBytes := []byte{primitiveHeader(variant.PrimitiveUUID),
		0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88,
		0x99, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF}

	v, err := variant.New(emptyMeta, uuidBytes)
	require.NoError(t, err)
	assert.Equal(t, variant.UUID, v.Type())
	assert.Equal(t, uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff"), v.Value())
}

func TestTimestampNanos(t *testing.T) {
	emptyMeta := variant.EmptyMetadataBytes[:]

	t.Run("ts nanos tz negative", func(t *testing.T) {
		data := []byte{primitiveHeader(variant.PrimitiveTimestampNanos),
			0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}
		v, err := variant.New(emptyMeta, data)
		require.NoError(t, err)
		assert.Equal(t, variant.TimestampNanos, v.Type())
		assert.Equal(t, arrow.Timestamp(-1), v.Value())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `"1969-12-31 23:59:59.999999999Z"`, string(out))
	})

	t.Run("ts nanos tz positive", func(t *testing.T) {
		data := []byte{primitiveHeader(variant.PrimitiveTimestampNanos),
			0x15, 0xC9, 0xBB, 0x86, 0xB4, 0x0C, 0x37, 0x18}
		v, err := variant.New(emptyMeta, data)
		require.NoError(t, err)
		assert.Equal(t, variant.TimestampNanos, v.Type())
		assert.Equal(t, arrow.Timestamp(1744877350123456789), v.Value())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `"2025-04-17 08:09:10.123456789Z"`, string(out))
	})

	t.Run("ts nanos ntz positive", func(t *testing.T) {
		data := []byte{primitiveHeader(variant.PrimitiveTimestampNanosNTZ),
			0x15, 0xC9, 0xBB, 0x86, 0xB4, 0x0C, 0x37, 0x18}
		v, err := variant.New(emptyMeta, data)
		require.NoError(t, err)
		assert.Equal(t, variant.TimestampNanosNTZ, v.Type())
		assert.Equal(t, arrow.Timestamp(1744877350123456789), v.Value())

		tm := time.Unix(1744877350123456789/int64(time.Second), 1744877350123456789%int64(time.Second)).UTC()
		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, tm.Format(`"2006-01-02 15:04:05.999999999"`), string(out))
	})
}

func TestArrayValues(t *testing.T) {
	t.Run("array primitive", func(t *testing.T) {
		v := loadVariant(t, "array_primitive")
		assert.Equal(t, variant.Array, v.Type())

		arr := v.Value().(variant.ArrayValue)
		assert.EqualValues(t, 4, arr.Len())

		elem0, err := arr.Value(0)
		require.NoError(t, err)
		assert.Equal(t, variant.Int8, elem0.Type())
		assert.Equal(t, int8(2), elem0.Value())

		elem1, err := arr.Value(1)
		require.NoError(t, err)
		assert.Equal(t, variant.Int8, elem1.Type())
		assert.Equal(t, int8(1), elem1.Value())

		elem2, err := arr.Value(2)
		require.NoError(t, err)
		assert.Equal(t, variant.Int8, elem2.Type())
		assert.Equal(t, int8(5), elem2.Value())

		elem3, err := arr.Value(3)
		require.NoError(t, err)
		assert.Equal(t, variant.Int8, elem3.Type())
		assert.Equal(t, int8(9), elem3.Value())

		_, err = arr.Value(4)
		require.ErrorIs(t, err, arrow.ErrIndex)

		out, err := json.Marshal(v)
		require.NoError(t, err)
		expected := `[2,1,5,9]`
		assert.JSONEq(t, expected, string(out))
	})

	t.Run("empty array", func(t *testing.T) {
		v := loadVariant(t, "array_empty")
		assert.Equal(t, variant.Array, v.Type())

		arr := v.Value().(variant.ArrayValue)
		assert.EqualValues(t, 0, arr.Len())
		_, err := arr.Value(0)
		require.ErrorIs(t, err, arrow.ErrIndex)
	})

	t.Run("array nested", func(t *testing.T) {
		v := loadVariant(t, "array_nested")
		assert.Equal(t, variant.Array, v.Type())

		arr := v.Value().(variant.ArrayValue)
		assert.EqualValues(t, 3, arr.Len())

		elem0, err := arr.Value(0)
		require.NoError(t, err)
		assert.Equal(t, variant.Object, elem0.Type())
		elemObj0 := elem0.Value().(variant.ObjectValue)
		assert.EqualValues(t, 2, elemObj0.NumElements())

		id, err := elemObj0.ValueByKey("id")
		require.NoError(t, err)
		assert.Equal(t, variant.Int8, id.Value.Type())
		assert.Equal(t, int8(1), id.Value.Value())

		elem1, err := arr.Value(1)
		require.NoError(t, err)
		assert.Equal(t, variant.Null, elem1.Type())

		elem2, err := arr.Value(2)
		require.NoError(t, err)
		assert.Equal(t, variant.Object, elem2.Type())
		elemObj2 := elem2.Value().(variant.ObjectValue)
		assert.EqualValues(t, 3, elemObj2.NumElements())
		id, err = elemObj2.ValueByKey("id")
		require.NoError(t, err)
		assert.Equal(t, variant.Int8, id.Value.Type())
		assert.Equal(t, int8(2), id.Value.Value())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		expected := `[
			{"id":1, "thing":{"names": ["Contrarian", "Spider"]}},
			null,
			{"id":2, "names": ["Apple", "Ray", null], "type": "if"}
		]`
		assert.JSONEq(t, expected, string(out))
	})
}

func TestIndexedValueRoundTrip(t *testing.T) {
	assertRoundTrip := func(t *testing.T, value variant.Value) {
		t.Helper()

		roundTripped, err := variant.NewWithMetadata(value.Metadata(), value.Bytes())
		require.NoError(t, err)
		assert.Equal(t, value.Bytes(), roundTripped.Bytes())
	}

	t.Run("array values", func(t *testing.T) {
		v, err := variant.ParseJSON(`[1, 2, {"nested": 3}]`, false)
		require.NoError(t, err)

		arr := v.Value().(variant.ArrayValue)
		for i := range arr.Len() {
			value, err := arr.Value(i)
			require.NoError(t, err)
			assertRoundTrip(t, value)
		}
	})

	t.Run("object values", func(t *testing.T) {
		v, err := variant.ParseJSON(`{"a": 1, "b": [2, 3]}`, false)
		require.NoError(t, err)

		obj := v.Value().(variant.ObjectValue)
		for _, key := range []string{"a", "b"} {
			field, err := obj.ValueByKey(key)
			require.NoError(t, err)
			assertRoundTrip(t, field.Value)
		}
		for i := range obj.NumElements() {
			field, err := obj.FieldAt(i)
			require.NoError(t, err)
			assertRoundTrip(t, field.Value)
		}
	})
}

func TestInvalidMetadata(t *testing.T) {
	tests := []struct {
		name     string
		metadata []byte
		errMsg   string
	}{
		{
			name:     "empty metadata",
			metadata: []byte{},
			errMsg:   "too short",
		},
		{
			name:     "unsupported version",
			metadata: []byte{0x02, 0x00, 0x00}, // Version != 1 is unsupported
			errMsg:   "unsupported version",
		},
		{
			name:     "truncated metadata",
			metadata: []byte{0x01, 0x05}, // Metadata too short for its header
			errMsg:   "too short",
		},
		{
			name:     "too short for dict size",
			metadata: []byte{0x81, 0x01, 0x00}, // Offset size is 3, not enough bytes
			errMsg:   "too short for dictionary",
		},
		{
			name:     "key count exceeds metadata size",
			metadata: []byte{0x01, 0xFF, 0x00}, // Claims to have many keys but doesn't
			errMsg:   "out of range",
		},
		{
			name:     "truncated offset table",
			metadata: []byte{0x01, 0x01, 0x00},
			errMsg:   "offset table out of range",
		},
		{
			name:     "dictionary size overflows offset table",
			metadata: []byte{0xC1, 0xFF, 0xFF, 0xFF, 0xFF},
			errMsg:   "offset table out of range",
		},
		{
			name:     "nonzero first offset",
			metadata: []byte{0x01, 0x01, 0x01, 0x01},
			errMsg:   "first offset must be zero",
		},
		{
			name:     "decreasing offsets",
			metadata: []byte{0x01, 0x02, 0x00, 0x02, 0x01, 'a', 'b'},
			errMsg:   "offsets are not monotonic",
		},
		{
			name:     "string data out of range",
			metadata: []byte{0x01, 0x01, 0x00, 0x05},
			errMsg:   "string data out of range",
		},
		{
			name:     "empty dictionary truncated two-byte offset table",
			metadata: []byte{0x41, 0x00, 0x00},
			errMsg:   "offset table out of range",
		},
		{
			name:     "empty dictionary truncated four-byte offset table",
			metadata: []byte{0xC1, 0x00, 0x00, 0x00, 0x00},
			errMsg:   "offset table out of range",
		},
		{
			name:     "empty dictionary nonzero first offset",
			metadata: []byte{0x01, 0x00, 0x05},
			errMsg:   "first offset must be zero",
		},
		{
			name:     "empty dictionary nonzero two-byte first offset",
			metadata: []byte{0x41, 0x00, 0x00, 0x05, 0x00},
			errMsg:   "first offset must be zero",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := variant.NewMetadata(tt.metadata)
			require.Error(t, err)
			assert.ErrorIs(t, err, variant.ErrInvalidMetadata)
			assert.Contains(t, err.Error(), tt.errMsg)

			_, err = variant.New(tt.metadata, []byte{})
			require.Error(t, err)
			assert.ErrorIs(t, err, variant.ErrInvalidMetadata)
			assert.Contains(t, err.Error(), tt.errMsg)
		})
	}
}

func TestInvalidValue(t *testing.T) {
	tests := []struct {
		name     string
		metadata []byte
		value    []byte
		errMsg   string
	}{
		{
			name:     "empty value",
			metadata: variant.EmptyMetadataBytes[:],
			value:    []byte{},
			errMsg:   "invalid variant value: empty",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := variant.New(tt.metadata, tt.value)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.errMsg)
		})
	}
}

func TestInvalidPrimitiveValue(t *testing.T) {
	tests := []struct {
		name  string
		value []byte
	}{
		{name: "unknown primitive", value: []byte{byte(63 << 2)}},
		{name: "truncated int32", value: []byte{byte(variant.PrimitiveInt32 << 2)}},
		{name: "truncated binary length", value: []byte{byte(variant.PrimitiveBinary << 2), 1}},
		{name: "truncated binary data", value: []byte{byte(variant.PrimitiveBinary << 2), 2, 0, 0, 0, 1}},
		{name: "truncated short string", value: []byte{byte(3<<2) | byte(variant.BasicShortString), 'a'}},
	}

	meta, err := variant.NewMetadata(variant.EmptyMetadataBytes[:])
	require.NoError(t, err)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := variant.NewWithMetadata(meta, tt.value)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "invalid variant value")
		})
	}
}

func TestInvalidCompoundValue(t *testing.T) {
	for _, input := range []string{`[1,2]`, `{"value":1}`} {
		t.Run(input, func(t *testing.T) {
			v, err := variant.ParseJSON(input, false)
			require.NoError(t, err)

			value := v.Bytes()
			_, err = variant.NewWithMetadata(v.Metadata(), value[:len(value)-1])
			require.Error(t, err)
			assert.Contains(t, err.Error(), "invalid variant value")
		})
	}
}

func TestValidateObjectPhysicalOffsets(t *testing.T) {
	var b variant.Builder
	start := b.Offset()
	fields := []variant.FieldEntry{b.NextField(start, "c")}
	require.NoError(t, b.AppendInt(3))
	fields = append(fields, b.NextField(start, "a"))
	require.NoError(t, b.AppendInt(1))
	fields = append(fields, b.NextField(start, "b"))
	require.NoError(t, b.AppendInt(2))
	require.NoError(t, b.FinishObject(start, fields))
	v, err := b.Build()
	require.NoError(t, err)

	// The fields are sorted by key, but their values were appended as c, a, b.
	// This produces offsets in key order of 2, 4, 0, which is valid Variant data.
	parsed, err := variant.NewWithMetadata(v.Metadata(), v.Bytes())
	require.NoError(t, err)
	obj := parsed.Value().(variant.ObjectValue)
	for _, tt := range []struct {
		key   string
		value int8
	}{
		{key: "a", value: 1},
		{key: "b", value: 2},
		{key: "c", value: 3},
	} {
		field, err := obj.ValueByKey(tt.key)
		require.NoError(t, err)
		assert.Equal(t, tt.value, field.Value.Value())

		leaf, found, err := parsed.GetByPath(variant.VariantPath{}.Field(tt.key))
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, tt.value, leaf.Value())
		assert.Equal(t, field.Value.Bytes(), leaf.Bytes())
	}
	out, err := json.Marshal(parsed)
	require.NoError(t, err)
	require.JSONEq(t, `{"a":1,"b":2,"c":3}`, string(out))
}

func TestConcurrentUnorderedObjectLookup(t *testing.T) {
	var b variant.Builder
	start := b.Offset()
	fields := []variant.FieldEntry{b.NextField(start, "c")}
	require.NoError(t, b.AppendInt(3))
	fields = append(fields, b.NextField(start, "a"))
	require.NoError(t, b.AppendInt(1))
	fields = append(fields, b.NextField(start, "b"))
	require.NoError(t, b.AppendInt(2))
	require.NoError(t, b.FinishObject(start, fields))
	v, err := b.Build()
	require.NoError(t, err)

	parsed, err := variant.NewWithMetadata(v.Metadata(), v.Bytes())
	require.NoError(t, err)
	obj := parsed.Value().(variant.ObjectValue)
	const workers = 16
	startReads := make(chan struct{})
	results := make(chan error, workers)
	for range workers {
		copyOfObject := obj
		go func() {
			<-startReads
			for range 128 {
				byKey, err := copyOfObject.ValueByKey("c")
				if err != nil {
					results <- err
					return
				}
				byIndex, err := copyOfObject.FieldAt(1)
				if err != nil {
					results <- err
					return
				}
				if byKey.Value.Value() != int8(3) || byIndex.Key != "b" || byIndex.Value.Value() != int8(2) {
					results <- fmt.Errorf("unexpected fields: by key %v, by index %v", byKey, byIndex)
					return
				}
			}
			results <- nil
		}()
	}
	close(startReads)
	for range workers {
		require.NoError(t, <-results)
	}
}

func TestValidateObjectMetadataAndRanges(t *testing.T) {
	base := twoFieldObject(t)
	offsetStart, offsetSize, dataStart := objectValueLayout(base.Bytes())

	t.Run("invalid field ID", func(t *testing.T) {
		value := append([]byte(nil), base.Bytes()...)
		value[2] = 0xff
		_, err := variant.NewWithMetadata(base.Metadata(), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid field ID")
	})

	t.Run("unsorted field names", func(t *testing.T) {
		value := append([]byte(nil), base.Bytes()...)
		value[2], value[3] = value[3], value[2]
		_, err := variant.NewWithMetadata(base.Metadata(), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not strictly sorted")
	})

	t.Run("duplicate field names", func(t *testing.T) {
		value := append([]byte(nil), base.Bytes()...)
		value[3] = value[2]
		_, err := variant.NewWithMetadata(base.Metadata(), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not strictly sorted")
	})

	t.Run("overlapping ranges", func(t *testing.T) {
		value := append([]byte(nil), base.Bytes()...)
		value[offsetStart+offsetSize] = 0
		_, err := variant.NewWithMetadata(base.Metadata(), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "overlap")
	})

	t.Run("gap between ranges", func(t *testing.T) {
		var b variant.Builder
		start := b.Offset()
		fields := []variant.FieldEntry{b.NextField(start, "a")}
		require.NoError(t, b.AppendInt(1))
		fields = append(fields, b.NextField(start, "b"))
		require.NoError(t, b.AppendInt(2))
		// Leave an otherwise valid value in the physical data region without
		// assigning it to a field.
		require.NoError(t, b.AppendInt(3))
		require.NoError(t, b.FinishObject(start, fields))
		v, err := b.Build()
		require.NoError(t, err)

		value := append([]byte(nil), v.Bytes()...)
		offsetStart, offsetSize, _ := objectValueLayout(value)
		value[offsetStart+offsetSize] = 4
		_, err = variant.NewWithMetadata(v.Metadata(), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "gap")
	})

	t.Run("offset into another value", func(t *testing.T) {
		value := append([]byte(nil), base.Bytes()...)
		value[offsetStart+offsetSize] = 1
		_, err := variant.NewWithMetadata(base.Metadata(), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "overlap")
	})

	t.Run("top-level trailing bytes", func(t *testing.T) {
		value := append(append([]byte(nil), base.Bytes()...), 0)
		_, err := variant.NewWithMetadata(base.Metadata(), value)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "trailing bytes")
	})

	t.Run("unsorted metadata rejects unsorted fields", func(t *testing.T) {
		unsortedMeta, err := variant.NewMetadata([]byte{0x01, 0x02, 0x00, 0x01, 0x02, 'b', 'a'})
		require.NoError(t, err)
		require.False(t, unsortedMeta.SortedAndUnique())
		// base has field IDs [0, 1] -> keys ["b", "a"] under unsortedMeta.
		_, err = variant.NewWithMetadata(unsortedMeta, base.Bytes())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not strictly sorted")
	})

	assert.Greater(t, dataStart, offsetStart)
}

func TestValidateDeeplyNestedValue(t *testing.T) {
	var nested any = int64(1)
	for range 1000 {
		nested = []any{nested}
	}

	var b variant.Builder
	require.NoError(t, b.Append(nested))
	v, err := b.Build()
	require.NoError(t, err)

	_, err = variant.NewWithMetadata(v.Metadata(), v.Bytes())
	require.NoError(t, err)
}

func TestRejectsExcessiveNesting(t *testing.T) {
	var nested any = int64(1)
	for range 1025 {
		nested = []any{nested}
	}

	var b variant.Builder
	require.NoError(t, b.Append(nested))
	v, err := b.Build()
	require.NoError(t, err)

	_, err = variant.NewWithMetadata(v.Metadata(), v.Bytes())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "maximum nesting depth exceeded")
}

func FuzzNewWithMetadataNeverPanics(f *testing.F) {
	f.Add([]byte{byte(variant.PrimitiveNull << 2)})
	f.Add([]byte{byte(variant.BasicShortString)})
	f.Add([]byte{byte(variant.BasicArray), 0, 0})
	f.Add([]byte{byte(variant.BasicObject), 0, 0})

	meta, err := variant.NewMetadata(variant.EmptyMetadataBytes[:])
	require.NoError(f, err)

	f.Fuzz(func(t *testing.T, value []byte) {
		_, _ = variant.NewWithMetadata(meta, value)
	})
}

func TestInvalidObjectAccess(t *testing.T) {
	v := loadVariant(t, "object_primitive")
	obj := v.Value().(variant.ObjectValue)

	t.Run("field_at_out_of_bounds", func(t *testing.T) {
		_, err := obj.FieldAt(obj.NumElements())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "out of range")
		assert.ErrorIs(t, err, arrow.ErrIndex)
	})

	t.Run("corrupt_id", func(t *testing.T) {
		// Create a corrupt variant with invalid field ID
		objBytes := v.Bytes()
		idPosition := 2 // Assumes field ID is at this position - adjust if needed

		// Make a copy so we don't modify the original
		corruptBytes := make([]byte, len(objBytes))
		copy(corruptBytes, objBytes)

		// Set field ID to an invalid value
		corruptBytes[idPosition] = 0xFF

		_, err := variant.NewWithMetadata(v.Metadata(), corruptBytes)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid field ID")
	})
}

func TestInvalidArrayAccess(t *testing.T) {
	v := loadVariant(t, "array_primitive")
	arr := v.Value().(variant.ArrayValue)

	t.Run("out_of_bounds", func(t *testing.T) {
		_, err := arr.Value(arr.Len())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "out of range")
		assert.ErrorIs(t, err, arrow.ErrIndex)
	})

	t.Run("negative_index", func(t *testing.T) {
		_, err := arr.Value(uint32(math.MaxUint32))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "out of range")
	})
}

func TestInvalidBuilderOperations(t *testing.T) {
	t.Run("invalid_object_size", func(t *testing.T) {
		var b variant.Builder
		start := b.Offset()

		// Move offset to before start to create invalid size
		b.AppendInt(123)
		fields := []variant.FieldEntry{{Key: "test", ID: 0, Offset: -10}}

		err := b.FinishObject(start+10, fields)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid object size")
	})

	t.Run("invalid_array_size", func(t *testing.T) {
		var b variant.Builder
		start := b.Offset()

		// Move offset to before start to create invalid size
		b.AppendInt(123)
		offsets := []int{-10}

		err := b.FinishArray(start+10, offsets)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid array size")
	})

}

func TestUnsupportedTypes(t *testing.T) {
	var b variant.Builder

	tests := []struct {
		name  string
		value interface{}
	}{
		{
			name:  "complex number",
			value: complex(1, 2),
		},
		{
			name:  "function",
			value: func() {},
		},
		{
			name:  "channel",
			value: make(chan int),
		},
		{
			name: "map with non-string keys",
			value: map[int]string{
				1: "test",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := b.Append(tt.value)
			require.Error(t, err)
		})
	}
}

func TestDuplicateKeys(t *testing.T) {
	t.Run("disallow_duplicates", func(t *testing.T) {
		var b variant.Builder
		b.SetAllowDuplicates(false) // default, but explicit for test clarity

		start := b.Offset()
		fields := make([]variant.FieldEntry, 0)

		fields = append(fields, b.NextField(start, "key"))
		require.NoError(t, b.AppendInt(1))

		fields = append(fields, b.NextField(start, "key"))
		require.NoError(t, b.AppendInt(2))

		err := b.FinishObject(start, fields)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "disallowed duplicate key")
	})

	t.Run("allow_duplicates", func(t *testing.T) {
		var b variant.Builder
		b.SetAllowDuplicates(true)

		start := b.Offset()
		fields := make([]variant.FieldEntry, 0)

		fields = append(fields, b.NextField(start, "key"))
		require.NoError(t, b.AppendInt(1))

		fields = append(fields, b.NextField(start, "key"))
		require.NoError(t, b.AppendInt(2))

		require.NoError(t, b.FinishObject(start, fields))

		v, err := b.Build()
		require.NoError(t, err)

		obj := v.Value().(variant.ObjectValue)
		field, err := obj.ValueByKey("key")
		require.NoError(t, err)
		assert.Equal(t, int8(2), field.Value.Value())
	})
}

func TestValueCloneConsistency(t *testing.T) {
	var b variant.Builder
	require.NoError(t, b.AppendString("test"))

	v, err := b.Build()
	require.NoError(t, err)

	cloned := v.Clone()

	// Reset should invalidate the original value's buffer
	b.Reset()
	require.NoError(t, b.AppendInt(123))

	// Original value's buffer is now used for something else
	// But the cloned value should still be valid
	assert.Equal(t, variant.String, cloned.Type())
	assert.Equal(t, "test", cloned.Value())
}

// test fix from github.com/apache/arrow-go/issues/623
func TestVariantJSONRoundTrip(t *testing.T) {
	jsonBytes := []byte(`{
  "object_array": [
    {
      "a_field_name_1": "some value AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
      "a_field_name_2": "some value AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
      "a_field_name_3": "some value",
      "a_field_name_4": "some value",
      "a_field_name_5": "some value",
      "a_field_name_6": "some value",
      "a_field_name_7": "some value",
      "a_field_name_8": "some value",
      "a_field_name_9": "some value",
      "a_field_name_10": "some value"
    }
  ]
}`)
	variantFromJSON, err := variant.ParseJSONBytes(jsonBytes, false)
	if err != nil {
		panic(err)
	}
	assert.JSONEq(t, string(jsonBytes), variantFromJSON.String())
}

func TestObjectBinarySearch(t *testing.T) {
	const numFields = 32
	for _, tc := range []struct {
		name         string
		reverseOrder bool
	}{
		{"ordered offsets", false},
		{"unordered offsets", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b variant.Builder
			fields := make([]variant.FieldEntry, numFields)
			for i := range fields {
				j := i
				if tc.reverseOrder {
					j = numFields - 1 - i
				}
				fields[i] = b.NextField(0, fmt.Sprintf("key%02d", j))
				require.NoError(t, b.AppendInt(int64(j)))
			}
			require.NoError(t, b.FinishObject(0, fields))
			v, err := b.Build()
			require.NoError(t, err)
			obj := v.Value().(variant.ObjectValue)

			for i := range fields {
				key := fmt.Sprintf("key%02d", i)
				byKey, err := obj.ValueByKey(key)
				require.NoError(t, err, "failed to find key: %s", key)
				assert.Equal(t, int8(i), byKey.Value.Value())

				byIndex, err := obj.FieldAt(uint32(i))
				require.NoError(t, err)
				assert.Equal(t, key, byIndex.Key)
				assert.Equal(t, int8(i), byIndex.Value.Value())
			}
		})
	}
}

func TestMetadataSizeBytes(t *testing.T) {
	t.Run("empty metadata", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.AppendNull())
		v, err := b.Build()
		require.NoError(t, err)
		m := v.Metadata()
		assert.Equal(t, len(m.Bytes()), m.SizeBytes())
		assert.Equal(t, len(variant.EmptyMetadataBytes), m.SizeBytes())
	})

	t.Run("object with keys", func(t *testing.T) {
		var b variant.Builder
		start := b.Offset()
		fields := []variant.FieldEntry{
			b.NextField(start, "a"),
		}
		require.NoError(t, b.AppendInt(1))
		fields = append(fields, b.NextField(start, "longer_key"))
		require.NoError(t, b.AppendString("hello"))
		require.NoError(t, b.FinishObject(start, fields))
		v, err := b.Build()
		require.NoError(t, err)

		m := v.Metadata()
		assert.Equal(t, len(m.Bytes()), m.SizeBytes())

		// Split a concatenated metadata++value buffer using SizeBytes.
		concat := append(append([]byte{}, m.Bytes()...), v.Bytes()...)
		parsed, err := variant.NewMetadata(concat)
		require.NoError(t, err)
		split := parsed.SizeBytes()
		assert.Equal(t, m.Bytes(), concat[:split])
		assert.Equal(t, v.Bytes(), concat[split:])

		rt, err := variant.New(concat[:split], concat[split:])
		require.NoError(t, err)
		assert.Equal(t, v.Bytes(), rt.Bytes())
	})
}

func TestMetadataSizeBytesMultiByteOffset(t *testing.T) {
	// A long key forces the metadata offset width above 1 byte, exercising the
	// offsetSize>1 arithmetic in SizeBytes.
	longKey := strings.Repeat("k", 300)
	var b variant.Builder
	start := b.Offset()
	fields := []variant.FieldEntry{b.NextField(start, longKey)}
	require.NoError(t, b.AppendInt(7))
	require.NoError(t, b.FinishObject(start, fields))
	v, err := b.Build()
	require.NoError(t, err)

	m := v.Metadata()
	require.Greater(t, m.OffsetSize(), uint8(1), "test must exercise multi-byte offsets")
	assert.Equal(t, len(m.Bytes()), m.SizeBytes())

	concat := append(append([]byte{}, m.Bytes()...), v.Bytes()...)
	parsed, err := variant.NewMetadata(concat)
	require.NoError(t, err)
	split := parsed.SizeBytes()
	assert.Equal(t, m.Bytes(), concat[:split])
	assert.Equal(t, v.Bytes(), concat[split:])
}

func TestMarshalJSONEmptyArrays(t *testing.T) {
	for _, input := range []string{`[]`, `[[],[1]]`, `{"tags":[]}`} {
		t.Run(input, func(t *testing.T) {
			v, err := variant.ParseJSON(input, false)
			require.NoError(t, err)
			out, err := v.MarshalJSON()
			require.NoError(t, err)
			assert.JSONEq(t, input, string(out))
		})
	}
}

func TestMetadataEmptyMultiByteOffsetValid(t *testing.T) {
	nullVal := []byte{primitiveHeader(variant.PrimitiveNull)}
	for _, tc := range []struct {
		name string
		raw  []byte
	}{
		{name: "offset_size_1", raw: []byte{0x01, 0x00, 0x00}},
		{name: "offset_size_2", raw: []byte{0x41, 0x00, 0x00, 0x00, 0x00}},
		{name: "offset_size_3", raw: []byte{0x81, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}},
		{name: "offset_size_4", raw: []byte{0xC1, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, err := variant.NewMetadata(tc.raw)
			require.NoError(t, err)
			assert.EqualValues(t, 0, m.DictionarySize())
			assert.Equal(t, len(tc.raw), m.SizeBytes())

			// Concatenated metadata+value splitting via SizeBytes must preserve exact boundaries.
			concat := append(append([]byte(nil), tc.raw...), nullVal...)
			parsed, err := variant.NewMetadata(concat)
			require.NoError(t, err)
			split := parsed.SizeBytes()
			assert.Equal(t, tc.raw, concat[:split])
			assert.Equal(t, nullVal, concat[split:])

			v, err := variant.New(concat[:split], concat[split:])
			require.NoError(t, err)
			assert.Equal(t, variant.Null, v.Type())
		})
	}
}

func TestMetadataZeroValueSizeBytes(t *testing.T) {
	var zero variant.Metadata
	assert.Equal(t, 0, zero.SizeBytes())
	assert.False(t, zero.SortedAndUnique())
	assert.Zero(t, zero.DictionarySize())
	_, err := zero.KeyAt(0)
	require.Error(t, err)
	assert.Nil(t, zero.IdFor("a"))
	assert.Zero(t, zero.Clone().DictionarySize())
}

func TestMetadataInconsistentSortedFlagFallsBackToLinearIdFor(t *testing.T) {
	t.Run("sorted_flag_with_unsorted_keys", func(t *testing.T) {
		raw := []byte{0x11, 0x02, 0x00, 0x01, 0x02, 'b', 'a'}
		rawCopy := bytes.Clone(raw)

		m, err := variant.NewMetadata(raw)
		require.NoError(t, err)
		assert.False(t, m.SortedAndUnique())
		assert.Equal(t, rawCopy, m.Bytes(), "raw metadata bytes must not be mutated")
		assert.Equal(t, []uint32{0}, m.IdFor("b"))
		assert.Equal(t, []uint32{1}, m.IdFor("a"))

		cloned := m.Clone()
		assert.False(t, cloned.SortedAndUnique())
		assert.Equal(t, []uint32{0}, cloned.IdFor("b"))
		assert.Equal(t, []uint32{1}, cloned.IdFor("a"))
	})

	t.Run("sorted_flag_with_duplicate_keys_legacy_compat", func(t *testing.T) {
		// Payloads written by earlier arrow-go releases via NewBuilderFromMeta on
		// duplicate keys could have sorted_strings=1 with ["a", "a"]. NewMetadata
		// must keep reading them while falling back to linear IdFor.
		raw := []byte{0x11, 0x02, 0x00, 0x01, 0x02, 'a', 'a'}
		m, err := variant.NewMetadata(raw)
		require.NoError(t, err)
		assert.False(t, m.SortedAndUnique())
		assert.Equal(t, []uint32{0, 1}, m.IdFor("a"))

		// Object value referencing duplicate dictionary ID 1 must still decode cleanly.
		var b variant.Builder
		start := b.Offset()
		fields := []variant.FieldEntry{{Key: "a", ID: 1, Offset: 0}}
		require.NoError(t, b.AppendInt(7))
		require.NoError(t, b.FinishObject(start, fields))
		v, err := variant.New(raw, b.BuildWithoutMeta())
		require.NoError(t, err)
		obj := v.Value().(variant.ObjectValue)
		f, err := obj.ValueByKey("a")
		require.NoError(t, err)
		assert.Equal(t, int8(7), f.Value.Value())
	})
}

func TestBuilderFromMetaDuplicateKeysAndIsolation(t *testing.T) {
	// Valid unsorted metadata (sorted_strings=0) containing duplicate key "a" at IDs 0 and 1.
	dupMetaBytes := []byte{0x01, 0x02, 0x00, 0x01, 0x02, 'a', 'a'}
	meta, err := variant.NewMetadata(dupMetaBytes)
	require.NoError(t, err)
	assert.False(t, meta.SortedAndUnique())
	assert.Equal(t, []uint32{0, 1}, meta.IdFor("a"))

	// Building from non-unique metadata must NOT set sorted_strings=1.
	b := variant.NewBuilderFromMeta(meta)
	require.NoError(t, b.AppendNull())
	v, err := b.Build()
	require.NoError(t, err)
	assert.False(t, v.Metadata().SortedAndUnique(), "duplicate dictionary keys must not set sorted_strings")
	parsedMeta, err := variant.NewMetadata(v.Metadata().Bytes())
	require.NoError(t, err)
	assert.Equal(t, []uint32{0, 1}, parsedMeta.IdFor("a"))

	// Resetting and reusing a builder seeded from existing metadata must not mutate source metadata.
	b.Reset()
	require.NoError(t, b.AppendInt(42))
	reused, err := b.Build()
	require.NoError(t, err)
	assert.Equal(t, int8(42), reused.Value())
	k0, err := meta.KeyAt(0)
	require.NoError(t, err)
	k1, err := meta.KeyAt(1)
	require.NoError(t, err)
	assert.Equal(t, "a", k0)
	assert.Equal(t, "a", k1)

	// FinishObject with allowDuplicates=true must deduplicate identical keys across distinct IDs
	// in both ID orders, preserving the greater offset's value and ID.
	for _, tc := range []struct {
		name      string
		firstID   uint32
		secondID  uint32
		firstVal  int64
		secondVal int64
	}{
		{name: "ascending_ids", firstID: 0, secondID: 1, firstVal: 1, secondVal: 2},
		{name: "descending_ids", firstID: 1, secondID: 0, firstVal: 1, secondVal: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b2 := variant.NewBuilderFromMeta(meta)
			b2.SetAllowDuplicates(true)
			start := b2.Offset()
			fields := []variant.FieldEntry{{Key: "a", ID: tc.firstID, Offset: b2.Offset() - start}}
			require.NoError(t, b2.AppendInt(tc.firstVal))
			fields = append(fields, variant.FieldEntry{Key: "a", ID: tc.secondID, Offset: b2.Offset() - start})
			require.NoError(t, b2.AppendInt(tc.secondVal))
			require.NoError(t, b2.FinishObject(start, fields))

			objVal, err := b2.Build()
			require.NoError(t, err)
			rt, err := variant.New(objVal.Metadata().Bytes(), objVal.Bytes())
			require.NoError(t, err)
			obj := rt.Value().(variant.ObjectValue)
			assert.EqualValues(t, 1, obj.NumElements())
			f, err := obj.ValueByKey("a")
			require.NoError(t, err)
			assert.Equal(t, int8(tc.secondVal), f.Value.Value())
		})
	}

	// FinishObject with allowDuplicates=false must reject duplicate keys even with distinct IDs.
	t.Run("disallow_duplicates_distinct_ids", func(t *testing.T) {
		b3 := variant.NewBuilderFromMeta(meta)
		start := b3.Offset()
		fields := []variant.FieldEntry{{Key: "a", ID: 0, Offset: b3.Offset() - start}}
		require.NoError(t, b3.AppendInt(1))
		fields = append(fields, variant.FieldEntry{Key: "a", ID: 1, Offset: b3.Offset() - start})
		require.NoError(t, b3.AppendInt(2))
		err := b3.FinishObject(start, fields)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "disallowed duplicate key")
	})
}

// referenceToJSONValue reproduces the pre-streaming encoding/json path without
// invoking Value/ObjectValue/ArrayValue.MarshalJSON.
func referenceToJSONValue(v variant.Value) any {
	switch res := v.Value().(type) {
	case variant.ObjectValue:
		m := make(map[string]any, res.NumElements())
		for k, fv := range res.Values() {
			m[k] = referenceToJSONValue(fv)
		}
		return m
	case variant.ArrayValue:
		out := make([]any, 0, res.Len())
		for ev := range res.Values() {
			out = append(out, referenceToJSONValue(ev))
		}
		return out
	case arrow.Date32:
		return res.FormattedString()
	case arrow.Timestamp:
		switch v.Type() {
		case variant.TimestampMicros:
			return res.ToTime(arrow.Microsecond).Format("2006-01-02 15:04:05.999999Z0700")
		case variant.TimestampMicrosNTZ:
			return res.ToTime(arrow.Microsecond).Format("2006-01-02 15:04:05.999999")
		case variant.TimestampNanos:
			return res.ToTime(arrow.Nanosecond).Format("2006-01-02 15:04:05.999999999Z0700")
		case variant.TimestampNanosNTZ:
			return res.ToTime(arrow.Nanosecond).Format("2006-01-02 15:04:05.999999999")
		}
	case arrow.Time64:
		return res.ToTime(arrow.Microsecond).Format("15:04:05.999999")
	default:
		return res
	}
	return nil
}

func referenceMarshalJSON(v variant.Value) ([]byte, error) {
	return json.Marshal(referenceToJSONValue(v))
}

func makeRawPrimitive(t *testing.T, p variant.PrimitiveType, payload []byte) variant.Value {
	t.Helper()
	raw := make([]byte, 1+len(payload))
	raw[0] = primitiveHeader(p)
	copy(raw[1:], payload)
	v, err := variant.New(variant.EmptyMetadataBytes[:], raw)
	require.NoError(t, err)
	return v
}

func TestMarshalJSONDifferentialOracle(t *testing.T) {
	assertParity := func(t *testing.T, v variant.Value) {
		t.Helper()
		want, wantErr := referenceMarshalJSON(v)
		got, gotErr := v.MarshalJSON()
		if wantErr != nil {
			require.Error(t, gotErr)
			return
		}
		require.NoError(t, gotErr)
		assert.Equal(t, string(want), string(got))

		// Also verify encoding/json.Marshal(v) agrees byte-for-byte.
		viaStdlib, err := json.Marshal(v)
		require.NoError(t, err)
		assert.Equal(t, string(want), string(viaStdlib))

		// Exercise ObjectValue.MarshalJSON and ArrayValue.MarshalJSON directly.
		switch typed := v.Value().(type) {
		case variant.ObjectValue:
			objOut, err := typed.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, string(want), string(objOut))
		case variant.ArrayValue:
			arrOut, err := typed.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, string(want), string(arrOut))
		}
	}

	t.Run("null_and_bool", func(t *testing.T) {
		assertParity(t, variant.NullValue)
		assertParity(t, buildVar(t, true))
		assertParity(t, buildVar(t, false))
	})

	t.Run("integers", func(t *testing.T) {
		ints := []int64{
			0, 1, -1,
			math.MinInt8, math.MaxInt8,
			math.MinInt16, math.MaxInt16,
			math.MinInt32, math.MaxInt32,
			math.MinInt64, math.MaxInt64,
		}
		for _, n := range ints {
			assertParity(t, buildVar(t, n))
		}
	})

	t.Run("float32_edges_and_errors", func(t *testing.T) {
		f32s := []float32{
			0, float32(math.Copysign(0, -1)),
			1, -1, 0.5, -0.5,
			1e-6, 9.999999e-7, -1e-6, -9.999999e-7,
			1e-7, 1e-9, 1e-10,
			1e20, 1e21, -1e20, -1e21,
			math.MaxFloat32, -math.MaxFloat32,
			math.SmallestNonzeroFloat32, -math.SmallestNonzeroFloat32,
			float32(math.Inf(1)), float32(math.Inf(-1)), float32(math.NaN()),
		}
		for _, f := range f32s {
			assertParity(t, buildVar(t, f))
		}
	})

	t.Run("float64_edges_and_errors", func(t *testing.T) {
		f64s := []float64{
			0, math.Copysign(0, -1),
			1, -1, 0.1, 0.2, 3.141592653589793,
			1e-6, 9.999999e-7, 9.999999999999999e-7, -1e-6, -9.999999e-7,
			1e-7, 1e-8, 1e-9, 1e-10,
			1e20, 1e21, -1e20, -1e21,
			math.MaxFloat64, -math.MaxFloat64,
			math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64,
			math.Inf(1), math.Inf(-1), math.NaN(),
		}
		for _, f := range f64s {
			assertParity(t, buildVar(t, f))
		}
	})

	t.Run("strings", func(t *testing.T) {
		var allCtrl strings.Builder
		for c := byte(0); c < 0x20; c++ {
			allCtrl.WriteByte(c)
		}
		cases := []string{
			"",
			"hello",
			`quote"backslash\slash/`,
			`<script>&alert("xss")</script>`,
			"\b\f\n\r\t",
			allCtrl.String(),
			"line\u2028sep\u2029para",
			"unicode 🐢💖日本語",
			"valid\ufffdreplacement",
			string([]byte{'a', 0xff, 0xfe, 'b', 0x80}),
			"\xc0\xaf",     // overlong UTF-8
			"\xe2\x82",     // truncated 3-byte UTF-8
			"\xed\xa0\x80", // UTF-16 surrogate half
			strings.Repeat("long-string-<>&\"\\\n\u2028", 10),
		}
		for _, s := range cases {
			assertParity(t, buildVar(t, s))
		}
		// Long-form empty string (PrimitiveString with len 0).
		assertParity(t, makeRawPrimitive(t, variant.PrimitiveString, []byte{0, 0, 0, 0}))

		// Invalid UTF-8 object keys.
		var b variant.Builder
		start := b.Offset()
		fields := []variant.FieldEntry{
			b.NextField(start, "bad\xffkey"),
		}
		require.NoError(t, b.AppendInt(1))
		fields = append(fields, b.NextField(start, "surrogate\xed\xa0\x80"))
		require.NoError(t, b.AppendInt(2))
		require.NoError(t, b.FinishObject(start, fields))
		objVal, err := b.Build()
		require.NoError(t, err)
		assertParity(t, objVal)
	})

	t.Run("binary", func(t *testing.T) {
		assertParity(t, buildVar(t, []byte{}))
		assertParity(t, buildVar(t, []byte{0x00}))
		assertParity(t, buildVar(t, []byte{0x03, 0x13, 0x37, 0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe}))
	})

	t.Run("uuid", func(t *testing.T) {
		assertParity(t, buildVar(t, uuid.Nil))
		assertParity(t, buildVar(t, uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff")))
	})

	t.Run("temporal", func(t *testing.T) {
		for _, d := range []arrow.Date32{0, -1, 20194, -25567, -719529, 2932897} {
			assertParity(t, buildVar(t, d))
		}
		for _, ts := range []arrow.Timestamp{0, -1, 1744821296780000, 1744821296000000} {
			assertParity(t, buildVar(t, ts, variant.OptTimestampUTC))
			assertParity(t, buildVar(t, ts))
		}
		for _, ts := range []arrow.Timestamp{0, -1, 1744877350123456789, 1744877350000000000} {
			assertParity(t, buildVar(t, ts, variant.OptTimestampNano, variant.OptTimestampUTC))
			assertParity(t, buildVar(t, ts, variant.OptTimestampNano))
		}
		for _, tm := range []arrow.Time64{-1, 0, 123456789, 86399999999} {
			assertParity(t, buildVar(t, tm))
		}
	})

	t.Run("decimals", func(t *testing.T) {
		dec4 := []struct {
			scale uint8
			val   int32
		}{
			{0, 0}, {2, 0}, {2, 5}, {2, -5}, {2, 150}, {2, -150},
			{0, 999999999}, {0, -999999999}, {8, 123456789}, {9, -999999999},
			{0, math.MinInt32}, {2, math.MinInt32},
		}
		for _, tc := range dec4 {
			buf := make([]byte, 5)
			buf[0] = tc.scale
			binary.LittleEndian.PutUint32(buf[1:], uint32(tc.val))
			assertParity(t, makeRawPrimitive(t, variant.PrimitiveDecimal4, buf))
		}

		dec8 := []struct {
			scale uint8
			val   int64
		}{
			{0, 0}, {2, 0}, {2, 5}, {2, -5}, {2, 150}, {2, -150},
			{2, 1234567890}, {0, 999999999999999999}, {18, -999999999999999999},
			{0, math.MinInt64}, {2, math.MinInt64},
		}
		for _, tc := range dec8 {
			buf := make([]byte, 9)
			buf[0] = tc.scale
			binary.LittleEndian.PutUint64(buf[1:], uint64(tc.val))
			assertParity(t, makeRawPrimitive(t, variant.PrimitiveDecimal8, buf))
		}

		dec16 := []struct {
			scale uint8
			val   decimal.Decimal128
		}{
			{0, decimal128.FromI64(0)},
			{2, decimal128.FromI64(0)},
			{2, decimal128.FromI64(5)},
			{2, decimal128.FromI64(-5)},
			{2, decimal128.FromI64(150)},
			{2, decimal128.FromU64(1234567891234567890)},
			{6, decimal128.FromI64(-1234567891234567890)},
			{0, decimal128.FromI64(math.MinInt64)},
			{2, decimal128.FromI64(math.MinInt64)},
			{0, decimal.NewDecimal128(0, math.MaxInt64)},
			{2, decimal.NewDecimal128(0, math.MaxInt64)},
			{0, decimal.NewDecimal128(0, 1<<63)},
			{0, decimal.NewDecimal128(-1, math.MaxInt64)},
			{0, decimal.NewDecimal128(1, 0)},
			{6, decimal.NewDecimal128(-2, 123456789)},
			{10, decimal.NewDecimal128(0x0000000000000005, 0xffffffffffffffff)},
			{38, decimal128.FromI64(1)},
			{38, decimal.NewDecimal128(-1, 0)},
		}
		for _, tc := range dec16 {
			buf := make([]byte, 17)
			buf[0] = tc.scale
			binary.LittleEndian.PutUint64(buf[1:9], tc.val.LowBits())
			binary.LittleEndian.PutUint64(buf[9:17], uint64(tc.val.HighBits()))
			assertParity(t, makeRawPrimitive(t, variant.PrimitiveDecimal16, buf))
		}

		// Scale > 38 must return an error rather than panicking.
		invalidDec16 := make([]byte, 17)
		invalidDec16[0] = 39
		v := makeRawPrimitive(t, variant.PrimitiveDecimal16, invalidDec16)
		_, err := v.MarshalJSON()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "scale")
	})

	t.Run("non_finite_float_error_types_and_string", func(t *testing.T) {
		for _, raw := range []any{float32(math.NaN()), math.Inf(1)} {
			v := buildVar(t, raw)
			_, wantErr := json.Marshal(raw)
			var wantUVE *json.UnsupportedValueError
			require.ErrorAs(t, wantErr, &wantUVE)

			_, err := v.MarshalJSON()
			var uve *json.UnsupportedValueError
			require.ErrorAs(t, err, &uve)
			assert.Equal(t, wantUVE.Value.IsValid(), uve.Value.IsValid())
			if wantUVE.Value.IsValid() {
				assert.Equal(t, wantUVE.Value.Type(), uve.Value.Type())
			}
			assert.Empty(t, v.String())
		}

		var zero variant.Value
		assert.Empty(t, zero.String())
	})

	t.Run("arrays_and_objects", func(t *testing.T) {
		inputs := []string{
			`[]`,
			`[[],[1,2],[null,true,false,"a<b>c"]]`,
			`{}`,
			`{"":1,"a<b":2,"z\u2028":3}`,
			`{"id":42,"meta":{"tags":["alpha","beta",[]],"empty":{},"scores":[0,1e-7,1e22,-3.5]},"ok":true,"nil":null}`,
		}
		for _, in := range inputs {
			v, err := variant.ParseJSON(in, false)
			require.NoError(t, err)
			assertParity(t, v)
		}
	})
}

func BenchmarkMarshalJSON(b *testing.B) {
	cases := []struct {
		name string
		raw  string
	}{
		{
			name: "NestedObject",
			raw: `{
		"id": 9876543210,
		"name": "arrow-go-variant-benchmark",
		"active": true,
		"ratio": 0.987654321,
		"tags": ["parquet", "variant", "arrow", "streaming", "json", "performance"],
		"metrics": {
			"cpu": 42.5,
			"mem_mb": 1024,
			"latency_ms": [1.2, 2.3, 3.4, 4.5, 5.6, 6.7, 7.8, 8.9],
			"ok": true,
			"error": null
		},
		"items": [
			{"sku": "item-001", "qty": 3, "price": 19.99, "meta": {"color": "blue", "size": "M"}},
			{"sku": "item-002", "qty": 1, "price": 149.5, "meta": {"color": "red", "size": "L"}},
			{"sku": "item-003", "qty": 10, "price": 4.25, "meta": {"color": "green", "size": "S"}},
			{"sku": "item-004", "qty": 2, "price": 89.0, "meta": {"color": "black", "size": "XL"}}
		],
		"notes": "This is a longer string value exceeding sixty-three bytes to exercise PrimitiveString encoding in the benchmark payload."
	}`,
		},
		{
			name: "MixedArray",
			raw:  `[1,2,3,4,5,6,7,8,9,10,"alpha","beta","gamma","delta",true,false,null,{"k1":100,"k2":"v2"},{"k3":200,"k4":"v4"}]`,
		},
	}

	for _, tc := range cases {
		val, err := variant.ParseJSON(tc.raw, false)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out, err := val.MarshalJSON()
				if err != nil {
					b.Fatal(err)
				}
				_ = out
			}
		})
	}
}

func TestMetadataIdFor(t *testing.T) {
	for _, offsetSize := range []int{1, 2, 3, 4} {
		pad := "mid"
		if offsetSize == 2 {
			pad = "m" + strings.Repeat("x", 300)
		} else if offsetSize >= 3 {
			pad = "m" + strings.Repeat("x", 65600)
		}

		sortedKeys := []string{"", "a", pad, "z"}
		sorted, err := variant.NewMetadata(encodeTestMetadata(offsetSize, true, sortedKeys))
		require.NoError(t, err)
		require.Equal(t, uint8(offsetSize), sorted.OffsetSize())
		require.True(t, sorted.SortedAndUnique())
		for i, want := range sortedKeys {
			got, err := sorted.KeyAt(uint32(i))
			require.NoError(t, err)
			assert.Equal(t, want, got)
			assert.Equal(t, []uint32{uint32(i)}, sorted.IdFor(want))
		}
		assert.Nil(t, sorted.IdFor("b"))
		assert.Nil(t, sorted.IdFor("zz"))

		unsortedKeys := []string{"bb", pad, "bb", ""}
		unsorted, err := variant.NewMetadata(encodeTestMetadata(offsetSize, false, unsortedKeys))
		require.NoError(t, err)
		require.Equal(t, uint8(offsetSize), unsorted.OffsetSize())
		require.False(t, unsorted.SortedAndUnique())
		for i, want := range unsortedKeys {
			got, err := unsorted.KeyAt(uint32(i))
			require.NoError(t, err)
			assert.Equal(t, want, got)
		}
		assert.Equal(t, []uint32{0, 2}, unsorted.IdFor("bb"))
		assert.Equal(t, []uint32{1}, unsorted.IdFor(pad))
		assert.Equal(t, []uint32{3}, unsorted.IdFor(""))
		assert.Nil(t, unsorted.IdFor("c"))
	}
}
