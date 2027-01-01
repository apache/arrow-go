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
	"encoding/json"
	"fmt"
	"math"
	"strconv"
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

func TestBuildNullValue(t *testing.T) {
	var b variant.Builder
	b.AppendNull()

	v, err := b.Build()
	require.NoError(t, err)

	assert.Equal(t, variant.Null, v.Type())
	assert.EqualValues(t, 1, v.Metadata().Version())
	assert.Zero(t, v.Metadata().DictionarySize())
}

func TestBuildPrimitive(t *testing.T) {
	tests := []struct {
		name string
		op   func(*variant.Builder) error
	}{
		{"primitive_boolean_true", func(b *variant.Builder) error {
			return b.AppendBool(true)
		}},
		{"primitive_boolean_false", func(b *variant.Builder) error {
			return b.AppendBool(false)
		}},
		// AppendInt will use the smallest possible int type
		{"primitive_int8", func(b *variant.Builder) error { return b.AppendInt(42) }},
		{"primitive_int16", func(b *variant.Builder) error { return b.AppendInt(1234) }},
		{"primitive_int32", func(b *variant.Builder) error { return b.AppendInt(123456) }},
		{"primitive_int64", func(b *variant.Builder) error { return b.AppendInt(1234567890123456789) }},
		{"primitive_float", func(b *variant.Builder) error { return b.AppendFloat32(1234568000) }},
		{"primitive_double", func(b *variant.Builder) error { return b.AppendFloat64(1234567890.1234) }},
		{"primitive_string", func(b *variant.Builder) error {
			return b.AppendString(`This string is longer than 64 bytes and therefore does not fit in a short_string and it also includes several non ascii characters such as 🐢, 💖, ♥️, 🎣 and 🤦!!`)
		}},
		{"short_string", func(b *variant.Builder) error { return b.AppendString(`Less than 64 bytes (❤️ with utf8)`) }},
		// 031337deadbeefcafe
		{"primitive_binary", func(b *variant.Builder) error {
			return b.AppendBinary([]byte{0x03, 0x13, 0x37, 0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe})
		}},
		{"primitive_decimal4", func(b *variant.Builder) error { return b.AppendDecimal4(2, 1234) }},
		{"primitive_decimal8", func(b *variant.Builder) error { return b.AppendDecimal8(2, 1234567890) }},
		{"primitive_decimal16", func(b *variant.Builder) error { return b.AppendDecimal16(2, decimal128.FromU64(1234567891234567890)) }},
		{"primitive_date", func(b *variant.Builder) error { return b.AppendDate(20194) }},
		{"primitive_timestamp", func(b *variant.Builder) error { return b.AppendTimestamp(1744821296780000, true, true) }},
		{"primitive_timestampntz", func(b *variant.Builder) error { return b.AppendTimestamp(1744806896780000, true, false) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expected := loadVariant(t, tt.name)

			var b variant.Builder
			require.NoError(t, tt.op(&b))

			v, err := b.Build()
			require.NoError(t, err)

			assert.Equal(t, expected.Type(), v.Type())
			assert.Equal(t, expected.Bytes(), v.Bytes())
			assert.Equal(t, expected.Metadata().Bytes(), v.Metadata().Bytes())
		})
	}
}

func TestBuildInt64(t *testing.T) {
	var b variant.Builder
	require.NoError(t, b.AppendInt(1234567890987654321))

	v, err := b.Build()
	require.NoError(t, err)
	assert.Equal(t, variant.Int64, v.Type())
	assert.Equal(t, []byte{primitiveHeader(variant.PrimitiveInt64),
		0xB1, 0x1C, 0x6C, 0xB1, 0xF4, 0x10, 0x22, 0x11}, v.Bytes())
}

func TestBuildObject(t *testing.T) {
	var b variant.Builder
	start := b.Offset()

	fields := make([]variant.FieldEntry, 0, 7)

	fields = append(fields, b.NextField(start, "int_field"))
	require.NoError(t, b.AppendInt(1))

	fields = append(fields, b.NextField(start, "double_field"))
	require.NoError(t, b.AppendDecimal4(8, 123456789))

	fields = append(fields, b.NextField(start, "boolean_true_field"))
	require.NoError(t, b.AppendBool(true))

	fields = append(fields, b.NextField(start, "boolean_false_field"))
	require.NoError(t, b.AppendBool(false))

	fields = append(fields, b.NextField(start, "string_field"))
	require.NoError(t, b.AppendString("Apache Parquet"))

	fields = append(fields, b.NextField(start, "null_field"))
	require.NoError(t, b.AppendNull())

	fields = append(fields, b.NextField(start, "timestamp_field"))
	require.NoError(t, b.AppendString("2025-04-16T12:34:56.78"))

	require.NoError(t, b.FinishObject(start, fields))
	v, err := b.Build()
	require.NoError(t, err)

	assert.Equal(t, variant.Object, v.Type())
	expected := loadVariant(t, "object_primitive")

	assert.Equal(t, expected.Metadata().DictionarySize(), v.Metadata().DictionarySize())
	assert.Equal(t, expected.Metadata().Bytes(), v.Metadata().Bytes())
	assert.Equal(t, expected.Bytes(), v.Bytes())
}

func TestBuildObjectDuplicateKeys(t *testing.T) {
	t.Run("disallow duplicates", func(t *testing.T) {
		var b variant.Builder
		start := b.Offset()

		fields := make([]variant.FieldEntry, 0, 3)

		fields = append(fields, b.NextField(start, "int_field"))
		require.NoError(t, b.AppendInt(1))

		fields = append(fields, b.NextField(start, "int_field"))
		require.NoError(t, b.AppendInt(2))

		fields = append(fields, b.NextField(start, "int_field"))
		require.NoError(t, b.AppendInt(3))

		require.Error(t, b.FinishObject(start, fields))
	})

	t.Run("allow duplicates", func(t *testing.T) {
		var b variant.Builder
		start := b.Offset()

		fields := make([]variant.FieldEntry, 0, 3)

		fields = append(fields, b.NextField(start, "int_field"))
		require.NoError(t, b.AppendInt(1))

		fields = append(fields, b.NextField(start, "string_field"))
		require.NoError(t, b.AppendString("Apache Parquet"))

		fields = append(fields, b.NextField(start, "int_field"))
		require.NoError(t, b.AppendInt(2))

		fields = append(fields, b.NextField(start, "int_field"))
		require.NoError(t, b.AppendInt(3))

		fields = append(fields, b.NextField(start, "string_field"))
		require.NoError(t, b.AppendString("Apache Arrow"))

		b.SetAllowDuplicates(true)
		require.NoError(t, b.FinishObject(start, fields))

		v, err := b.Build()
		require.NoError(t, err)

		assert.Equal(t, variant.Object, v.Type())
		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `{
			"int_field": 3,
			"string_field": "Apache Arrow"
		}`, string(out))
	})
}

func TestBuildObjectNested(t *testing.T) {
	var b variant.Builder

	start := b.Offset()
	topFields := make([]variant.FieldEntry, 0, 3)

	topFields = append(topFields, b.NextField(start, "id"))
	require.NoError(t, b.AppendInt(1))

	topFields = append(topFields, b.NextField(start, "observation"))

	observeFields := make([]variant.FieldEntry, 0, 3)
	observeStart := b.Offset()
	observeFields = append(observeFields, b.NextField(observeStart, "location"))
	require.NoError(t, b.AppendString("In the Volcano"))
	observeFields = append(observeFields, b.NextField(observeStart, "time"))
	require.NoError(t, b.AppendString("12:34:56"))
	observeFields = append(observeFields, b.NextField(observeStart, "value"))

	valueStart := b.Offset()
	valueFields := make([]variant.FieldEntry, 0, 2)
	valueFields = append(valueFields, b.NextField(valueStart, "humidity"))
	require.NoError(t, b.AppendInt(456))
	valueFields = append(valueFields, b.NextField(valueStart, "temperature"))
	require.NoError(t, b.AppendInt(123))

	require.NoError(t, b.FinishObject(valueStart, valueFields))
	require.NoError(t, b.FinishObject(observeStart, observeFields))

	topFields = append(topFields, b.NextField(start, "species"))
	speciesStart := b.Offset()
	speciesFields := make([]variant.FieldEntry, 0, 2)
	speciesFields = append(speciesFields, b.NextField(speciesStart, "name"))
	require.NoError(t, b.AppendString("lava monster"))

	speciesFields = append(speciesFields, b.NextField(speciesStart, "population"))
	require.NoError(t, b.AppendInt(6789))

	require.NoError(t, b.FinishObject(speciesStart, speciesFields))
	require.NoError(t, b.FinishObject(start, topFields))

	v, err := b.Build()
	require.NoError(t, err)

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
}

func TestBuildUUID(t *testing.T) {
	u := uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff")

	var b variant.Builder
	require.NoError(t, b.AppendUUID(u))
	v, err := b.Build()
	require.NoError(t, err)
	assert.Equal(t, variant.UUID, v.Type())
	assert.Equal(t, []byte{primitiveHeader(variant.PrimitiveUUID),
		0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
		0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}, v.Bytes())
}

func TestBuildTimestampNanos(t *testing.T) {
	t.Run("ts nanos tz negative", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.AppendTimestamp(-1, false, true))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.TimestampNanos, v.Type())
		assert.Equal(t, []byte{primitiveHeader(variant.PrimitiveTimestampNanos),
			0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, v.Bytes())
	})

	t.Run("ts nanos tz positive", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.AppendTimestamp(1744877350123456789, false, true))
		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.TimestampNanos, v.Type())
		assert.Equal(t, []byte{primitiveHeader(variant.PrimitiveTimestampNanos),
			0x15, 0xC9, 0xBB, 0x86, 0xB4, 0x0C, 0x37, 0x18}, v.Bytes())
	})

	t.Run("ts nanos ntz positive", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.AppendTimestamp(1744877350123456789, false, false))
		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.TimestampNanosNTZ, v.Type())
		assert.Equal(t, []byte{primitiveHeader(variant.PrimitiveTimestampNanosNTZ),
			0x15, 0xC9, 0xBB, 0x86, 0xB4, 0x0C, 0x37, 0x18}, v.Bytes())
	})
}

func TestBuildArrayValues(t *testing.T) {
	t.Run("array primitive", func(t *testing.T) {
		var b variant.Builder

		start := b.Offset()
		offsets := make([]int, 0, 4)

		offsets = append(offsets, b.NextElement(start))
		require.NoError(t, b.AppendInt(2))

		offsets = append(offsets, b.NextElement(start))
		require.NoError(t, b.AppendInt(1))

		offsets = append(offsets, b.NextElement(start))
		require.NoError(t, b.AppendInt(5))

		offsets = append(offsets, b.NextElement(start))
		require.NoError(t, b.AppendInt(9))

		require.NoError(t, b.FinishArray(start, offsets))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Array, v.Type())

		expected := loadVariant(t, "array_primitive")
		assert.Equal(t, expected.Metadata().Bytes(), v.Metadata().Bytes())
		assert.Equal(t, expected.Bytes(), v.Bytes())
	})

	t.Run("array empty", func(t *testing.T) {
		var b variant.Builder

		require.NoError(t, b.FinishArray(b.Offset(), nil))
		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Array, v.Type())

		expected := loadVariant(t, "array_empty")
		assert.Equal(t, expected.Metadata().Bytes(), v.Metadata().Bytes())
		assert.Equal(t, expected.Bytes(), v.Bytes())
	})

	t.Run("array nested", func(t *testing.T) {
		var b variant.Builder

		start := b.Offset()
		offsets := make([]int, 0, 3)

		{
			offsets = append(offsets, b.NextElement(start))
			objStart := b.Offset()
			objFields := make([]variant.FieldEntry, 0, 2)
			objFields = append(objFields, b.NextField(objStart, "id"))
			require.NoError(t, b.AppendInt(1))

			objFields = append(objFields, b.NextField(objStart, "thing"))
			thingObjStart := b.Offset()
			thingObjFields := make([]variant.FieldEntry, 0, 1)
			thingObjFields = append(thingObjFields, b.NextField(thingObjStart, "names"))

			namesStart := b.Offset()
			namesOffsets := make([]int, 0, 2)
			namesOffsets = append(namesOffsets, b.NextElement(namesStart))
			require.NoError(t, b.AppendString("Contrarian"))
			namesOffsets = append(namesOffsets, b.NextElement(namesStart))
			require.NoError(t, b.AppendString("Spider"))
			require.NoError(t, b.FinishArray(namesStart, namesOffsets))

			require.NoError(t, b.FinishObject(thingObjStart, thingObjFields))
			require.NoError(t, b.FinishObject(objStart, objFields))
		}
		{
			offsets = append(offsets, b.NextElement(start))
			b.AppendNull()
		}
		{
			offsets = append(offsets, b.NextElement(start))
			objStart := b.Offset()
			objFields := make([]variant.FieldEntry, 0, 3)
			objFields = append(objFields, b.NextField(objStart, "id"))
			require.NoError(t, b.AppendInt(2))

			objFields = append(objFields, b.NextField(objStart, "names"))
			namesStart := b.Offset()
			namesOffsets := make([]int, 0, 3)
			namesOffsets = append(namesOffsets, b.NextElement(namesStart))
			require.NoError(t, b.AppendString("Apple"))
			namesOffsets = append(namesOffsets, b.NextElement(namesStart))
			require.NoError(t, b.AppendString("Ray"))
			namesOffsets = append(namesOffsets, b.NextElement(namesStart))
			require.NoError(t, b.AppendNull())
			require.NoError(t, b.FinishArray(namesStart, namesOffsets))

			objFields = append(objFields, b.NextField(objStart, "type"))
			require.NoError(t, b.AppendString("if"))

			require.NoError(t, b.FinishObject(objStart, objFields))
		}

		require.NoError(t, b.FinishArray(start, offsets))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Array, v.Type())
		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `[
			{"id": 1, "thing": {"names": ["Contrarian", "Spider"]}},
			null,
			{"id": 2, "names": ["Apple", "Ray", null], "type": "if"}
		]`, string(out))
	})
}

func TestAppendPrimitives(t *testing.T) {
	tests := []struct {
		name     string
		value    any
		valueOut any
		expected variant.Type
	}{
		{"null", nil, nil, variant.Null},
		{"bool_true", true, true, variant.Bool},
		{"bool_false", false, false, variant.Bool},
		{"int8", int8(42), int8(42), variant.Int8},
		{"uint8", uint8(42), int8(42), variant.Int8},
		{"int16", int16(1234), int16(1234), variant.Int16},
		{"uint16", uint16(1234), int16(1234), variant.Int16},
		{"int32", int32(123456), int32(123456), variant.Int32},
		{"uint32", uint32(123456), int32(123456), variant.Int32},
		{"int64", int64(1234567890123), int64(1234567890123), variant.Int64},
		{"int", int(123456), int32(123456), variant.Int32},
		{"uint", uint(123456), int32(123456), variant.Int32},
		{"float32", float32(123.45), float32(123.45), variant.Float},
		{"float64", float64(123.45), float64(123.45), variant.Double},
		{"string", "test string", "test string", variant.String},
		{"bytes", []byte{1, 2, 3, 4}, []byte{1, 2, 3, 4}, variant.Binary},
		{"date", arrow.Date32(2023), arrow.Date32(2023), variant.Date},
		{"timestamp", arrow.Timestamp(1234567890), arrow.Timestamp(1234567890), variant.TimestampMicrosNTZ},
		{"time", arrow.Time64(123456), arrow.Time64(123456), variant.Time},
		{"uuid", uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff"),
			uuid.MustParse("00112233-4455-6677-8899-aabbccddeeff"), variant.UUID},
		{"decimal4", variant.DecimalValue[decimal.Decimal32]{
			Scale: 2, Value: decimal.Decimal32(1234),
		}, variant.DecimalValue[decimal.Decimal32]{
			Scale: 2, Value: decimal.Decimal32(1234),
		}, variant.Decimal4},
		{"decimal8", variant.DecimalValue[decimal.Decimal64]{
			Scale: 2, Value: decimal.Decimal64(1234),
		}, variant.DecimalValue[decimal.Decimal64]{
			Scale: 2, Value: decimal.Decimal64(1234),
		}, variant.Decimal8},
		{"decimal16", variant.DecimalValue[decimal.Decimal128]{
			Scale: 2, Value: decimal128.FromU64(1234),
		}, variant.DecimalValue[decimal.Decimal128]{
			Scale: 2, Value: decimal128.FromU64(1234),
		}, variant.Decimal16},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b variant.Builder
			require.NoError(t, b.Append(tt.value))

			v, err := b.Build()
			require.NoError(t, err)
			assert.Equal(t, tt.expected, v.Type())
			assert.Equal(t, tt.valueOut, v.Value())
		})
	}
}

func TestAppendTimestampOptions(t *testing.T) {
	testTime := time.Date(2023, 5, 15, 14, 30, 0, 123456789, time.UTC)

	tests := []struct {
		name     string
		opts     []variant.AppendOpt
		expected variant.Type
	}{
		{"default_micros", nil, variant.TimestampMicrosNTZ},
		{"nanos", []variant.AppendOpt{variant.OptTimestampNano}, variant.TimestampNanosNTZ},
		{"utc_micros", []variant.AppendOpt{variant.OptTimestampUTC}, variant.TimestampMicros},
		{"utc_nanos", []variant.AppendOpt{variant.OptTimestampUTC, variant.OptTimestampNano}, variant.TimestampNanos},
		{"as_date", []variant.AppendOpt{variant.OptTimeAsDate}, variant.Date},
		{"as_time", []variant.AppendOpt{variant.OptTimeAsTime}, variant.Time},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b variant.Builder
			require.NoError(t, b.Append(testTime, tt.opts...))

			v, err := b.Build()
			require.NoError(t, err)
			assert.Equal(t, tt.expected, v.Type())
		})
	}
}

func TestAppendArrays(t *testing.T) {
	t.Run("slice_of_any", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append([]any{1, "test", true, nil}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Array, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `[1, "test", true, null]`, string(out))
	})

	t.Run("slice_of_ints", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append([]int{10, 20, 30}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Array, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `[10, 20, 30]`, string(out))
	})

	t.Run("nested_slices", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append([]any{
			[]int{1, 2},
			[]string{"a", "b"},
		}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Array, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `[[1, 2], ["a", "b"]]`, string(out))
	})
}

func TestAppendMaps(t *testing.T) {
	t.Run("map_string_any", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append(map[string]any{
			"int":  123,
			"str":  "test",
			"bool": true,
			"null": nil,
		}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Object, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `{"bool": true, "int": 123, "null": null, "str": "test"}`, string(out))
	})

	t.Run("map_string_int", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append(map[string]int{
			"int":  123,
			"int2": 456,
		}))
		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Object, v.Type())
		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `{"int": 123, "int2": 456}`, string(out))
	})

	t.Run("map_with_nested_objects", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append(map[string]any{
			"metadata": map[string]any{
				"id":   1,
				"name": "test",
			},
			"values": []int{10, 20, 30},
		}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Object, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `{"metadata": {"id": 1, "name": "test"}, "values": [10, 20, 30]}`, string(out))
	})

	t.Run("unsupported_map_key", func(t *testing.T) {
		var b variant.Builder
		err := b.Append(map[int]string{1: "test"})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported map key type")
	})
}

type SimpleStruct struct {
	ID      int
	Name    string
	IsValid bool
}

type StructWithTags struct {
	ID        int       `variant:"id"`
	Name      string    `variant:"name"`
	Ignored   string    `variant:"-"`
	Timestamp time.Time `variant:"ts,nanos,utc"`
	Date      time.Time `variant:"date,date"`
	TimeOnly  time.Time `variant:",time"`
}

type NestedStruct struct {
	ID       int           `variant:"id"`
	Metadata *SimpleStruct `variant:"meta"`
	Tags     []string      `variant:"tags"`
}

func TestAppendStructs(t *testing.T) {
	t.Run("simple_struct", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append(SimpleStruct{
			ID:      123,
			Name:    "test",
			IsValid: true,
		}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Object, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `{"ID": 123, "Name": "test", "IsValid": true}`, string(out))
	})

	t.Run("struct_with_tags", func(t *testing.T) {
		testTime := time.Date(2023, 5, 15, 14, 30, 0, 123456789, time.UTC)
		var b variant.Builder
		require.NoError(t, b.Append(StructWithTags{
			ID:        123,
			Name:      "test",
			Ignored:   "should not appear",
			Timestamp: testTime,
			Date:      testTime,
			TimeOnly:  testTime,
		}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Object, v.Type())

		obj := v.Value().(variant.ObjectValue)
		id, err := obj.ValueByKey("id")
		require.NoError(t, err)
		assert.Equal(t, variant.Int8, id.Value.Type())
		assert.Equal(t, int8(123), id.Value.Value())

		name, err := obj.ValueByKey("name")
		require.NoError(t, err)
		assert.Equal(t, variant.String, name.Value.Type())
		assert.Equal(t, "test", name.Value.Value())

		ignored, err := obj.ValueByKey("Ignored")
		require.ErrorIs(t, err, arrow.ErrNotFound)
		assert.Zero(t, ignored)

		ts, err := obj.ValueByKey("ts")
		require.NoError(t, err)
		assert.Equal(t, variant.TimestampNanos, ts.Value.Type())
		assert.Equal(t, arrow.Timestamp(testTime.UnixNano()), ts.Value.Value())

		date, err := obj.ValueByKey("date")
		require.NoError(t, err)
		assert.Equal(t, variant.Date, date.Value.Type())
		assert.Equal(t, arrow.Date32FromTime(testTime), date.Value.Value())

		timeOnly, err := obj.ValueByKey("TimeOnly")
		require.NoError(t, err)
		assert.Equal(t, variant.Time, timeOnly.Value.Type())
		assert.Equal(t, arrow.Time64(52200123456), timeOnly.Value.Value())
	})

	t.Run("nested_struct", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append(NestedStruct{
			ID: 123,
			Metadata: &SimpleStruct{
				ID:      456,
				Name:    "nested",
				IsValid: true,
			},
			Tags: []string{"tag1", "tag2"},
		}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Object, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `{
			"id": 123, 
			"meta": {"ID": 456, "Name": "nested", "IsValid": true}, 
			"tags": ["tag1", "tag2"]
		}`, string(out))
	})

	t.Run("nil_struct_pointer", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append(NestedStruct{
			ID:       123,
			Metadata: nil,
			Tags:     []string{"tag1"},
		}))

		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, variant.Object, v.Type())

		out, err := json.Marshal(v)
		require.NoError(t, err)
		assert.JSONEq(t, `{"id": 123, "meta": null, "tags": ["tag1"]}`, string(out))
	})
}

func TestAppendReset(t *testing.T) {
	var b variant.Builder

	// First build
	require.NoError(t, b.Append(map[string]any{"key": "value"}))
	v1, err := b.Build()
	require.NoError(t, err)

	out1, err := json.Marshal(v1)
	require.NoError(t, err)
	assert.JSONEq(t, `{"key": "value"}`, string(out1))
	v1 = v1.Clone()

	// Reset and build again
	b.Reset()
	require.NoError(t, b.Append([]int{1, 2, 3}))
	v2, err := b.Build()
	require.NoError(t, err)

	// First value should still be valid because we cloned it
	// before calling Reset
	assert.Equal(t, variant.Object, v1.Type())
	out1, err = json.Marshal(v1)
	require.NoError(t, err)
	assert.JSONEq(t, `{"key": "value"}`, string(out1))

	// Second value should be different
	assert.Equal(t, variant.Array, v2.Type())
	out2, err := json.Marshal(v2)
	require.NoError(t, err)
	assert.JSONEq(t, `[1, 2, 3]`, string(out2))

	// Without cloning, the first value would be invalidated
	v1Clone := v1.Clone()
	b.Reset()

	out3, err := json.Marshal(v1Clone)
	require.NoError(t, err)
	assert.JSONEq(t, `{"key": "value"}`, string(out3))
}

func TestBuilderResetClearsTotalDictSize(t *testing.T) {
	var b variant.Builder

	longKey := strings.Repeat("k", 300)
	require.NoError(t, b.Append(map[string]any{longKey: 1}))
	v1, err := b.Build()
	require.NoError(t, err)
	require.Greater(t, v1.Metadata().OffsetSize(), uint8(1))
	v1Len := len(v1.Metadata().Bytes())

	// After Reset, building a primitive must produce compact empty metadata
	// with no trailing padding or inflated offset width from prior builds.
	b.Reset()
	require.NoError(t, b.AppendInt(42))
	v2, err := b.Build()
	require.NoError(t, err)

	m2 := v2.Metadata()
	assert.Equal(t, uint8(1), m2.OffsetSize())
	assert.Equal(t, variant.EmptyMetadataBytes[:], m2.Bytes())
	assert.Equal(t, len(m2.Bytes()), m2.SizeBytes())

	// Building an object with a short key after Reset must also use 1-byte offsets
	// and exact-length metadata bytes.
	b.Reset()
	require.NoError(t, b.Append(map[string]any{"a": 7}))
	v3, err := b.Build()
	require.NoError(t, err)

	m3 := v3.Metadata()
	assert.Equal(t, uint8(1), m3.OffsetSize())
	assert.Equal(t, len(m3.Bytes()), m3.SizeBytes())

	// Repeated resets with the same key must keep metadata length constant
	// instead of accumulating totalDictSize across builds.
	for range 5 {
		b.Reset()
		require.NoError(t, b.Append(map[string]any{longKey: 1}))
		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, v1Len, len(v.Metadata().Bytes()))
		assert.Equal(t, len(v.Metadata().Bytes()), v.Metadata().SizeBytes())
	}
}

func TestBuilderFromJSON(t *testing.T) {
	tests := []struct {
		name  string
		input string
		val   any
	}{
		{"null_value", `null`, nil},
		{"boolean_true", `true`, true},
		{"boolean_false", `false`, false},
		{"int8", `42`, int8(42)},
		{"int16", `1234`, int16(1234)},
		{"int32", `123456`, int32(123456)},
		{"int64", `1234567890123`, int64(1234567890123)},
		{"decimal", `123.456789`, variant.DecimalValue[decimal.Decimal128]{
			Scale: 6, Value: decimal128.FromU64(123456789),
		}},
		{"string", `"test string"`, "test string"},
		{"float64", `1e+20`, float64(1e+20)},
		{"array", `[1, 2, 3]`, []int{1, 2, 3}},
		{"object", `{"key": "value"}`, map[string]any{"key": "value"}},
		{"nested_object", `{"outer": {"inner": 42}}`, map[string]any{
			"outer": map[string]any{"inner": 42},
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v, err := variant.ParseJSON(tt.input, false)
			require.NoError(t, err)

			var b variant.Builder
			require.NoError(t, b.Append(tt.val))
			expected, err := b.Build()
			require.NoError(t, err)

			assert.Equal(t, expected.Type(), v.Type())
			assert.Equal(t, expected.Bytes(), v.Bytes())
			assert.Equal(t, expected.Metadata().Bytes(), v.Metadata().Bytes())
		})
	}
}

// TestBuilderJSONErrors checks that malformed JSON is rejected. The detailed
// message depends on which JSON backend and Go version tokenizes the input,
// so only the error wrapping added by ParseJSON is checked.
func TestBuilderJSONErrors(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"empty string", ``},
		{"invalid token", `a`},
		{"missing array end", `[1, 2, 3`},
		{"invalid array", `[1, "foo", bar`},
		{"missing elem", `[1,`},
		{"invalid elem", `[1, 5 }`},
		{"extra delimiter", `]`},
		{"invalid key", `{"key": "value", 42: "invalid"}`},
		{"eof key", `{"key": 1,`},
		{"invalid token key", `{ab`},
		{"invalid object", `{"key": foo}`},
		{"invalid object end", `{"key": 123 ]`},
		{"missing object end", `{"key": 123`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := variant.ParseJSON(tt.input, false)
			assert.ErrorContains(t, err, "failed to parse JSON")
		})
	}
}

func TestParseJSONDecimalPrecisionBounds(t *testing.T) {
	t.Run("max_decimal16_precision_preserved", func(t *testing.T) {
		for _, input := range []string{
			"99999999999999999999999999999999999999",
			"-99999999999999999999999999999999999999",
			"0.00000000000000000000000000000000000001",
			"0.99999999999999999999999999999999999999",
		} {
			t.Run(input, func(t *testing.T) {
				v, err := variant.ParseJSON(input, false)
				require.NoError(t, err)
				assert.Equal(t, variant.Decimal16, v.Type())
				_, err = variant.NewWithMetadata(v.Metadata(), v.Bytes())
				require.NoError(t, err)
			})
		}
	})

	t.Run("over_decimal16_precision_falls_back_to_double", func(t *testing.T) {
		tests := []struct {
			name  string
			input string
			want  float64
		}{
			{"10_to_38", "100000000000000000000000000000000000000", 1e38},
			{"max_int128", "170141183460469231731687303715884105727", 170141183460469231731687303715884105727.0},
			{"min_neg_int128_plus_1", "-170141183460469231731687303715884105727", -170141183460469231731687303715884105727.0},
			{"one_with_38_frac_zeros", "1.00000000000000000000000000000000000000", 1.0},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				v, err := variant.ParseJSON(tt.input, false)
				require.NoError(t, err)
				assert.Equal(t, variant.Double, v.Type())
				assert.Equal(t, tt.want, v.Value())

				_, err = variant.NewWithMetadata(v.Metadata(), v.Bytes())
				require.NoError(t, err)
			})
		}

		obj, err := variant.ParseJSONBytes([]byte(`{"n": 100000000000000000000000000000000000000}`), false)
		require.NoError(t, err)
		field, err := obj.Value().(variant.ObjectValue).ValueByKey("n")
		require.NoError(t, err)
		assert.Equal(t, variant.Double, field.Value.Type())
		assert.Equal(t, 1e38, field.Value.Value())
	})
}

func TestAppendMapsDeterministic(t *testing.T) {
	type customKey string

	nestedInput := map[string]any{
		"alpha":   int8(1),
		"bravo":   "two",
		"charlie": true,
		"delta":   nil,
		"echo":    int64(1234567890123),
		"foxtrot": false,
		"golf":    []any{int8(1), "a", true},
		"hotel":   "short",
		"india":   int8(0),
		"juliet":  int8(-42),
		"kilo":    "longer string value for testing variant encoding",
		"lima":    int8(100),
		"mike": map[string]any{
			"z_nested": int8(26),
			"a_nested": int8(1),
			"m_nested": int8(13),
			"b_nested": "nested",
			"k_nested": true,
			"c_nested": nil,
		},
		"november": []int8{1, 2, 3},
		"oscar":    "o",
		"papa":     int8(17),
	}
	nestedJSON := `{"alpha":1,"bravo":"two","charlie":true,"delta":null,"echo":1234567890123,"foxtrot":false,"golf":[1,"a",true],"hotel":"short","india":0,"juliet":-42,"kilo":"longer string value for testing variant encoding","lima":100,"mike":{"a_nested":1,"b_nested":"nested","c_nested":null,"k_nested":true,"m_nested":13,"z_nested":26},"november":[1,2,3],"oscar":"o","papa":17}`

	customInput := make(map[customKey]int8, 18)
	var customJSON strings.Builder
	customJSON.WriteByte('{')
	for i := range 18 {
		k := fmt.Sprintf("field_%02d", i)
		customInput[customKey(k)] = int8(i)
		if i > 0 {
			customJSON.WriteByte(',')
		}
		fmt.Fprintf(&customJSON, "%q:%d", k, i)
	}
	customJSON.WriteByte('}')

	for _, tc := range []struct {
		name       string
		input      any
		oracleJSON string
		wantSorted bool
	}{
		{name: "map_string_any_nested", input: nestedInput, oracleJSON: nestedJSON, wantSorted: false},
		{name: "custom_string_key_map", input: customInput, oracleJSON: customJSON.String(), wantSorted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := variant.ParseJSON(tc.oracleJSON, false)
			require.NoError(t, err)

			for i := range 50 {
				var b variant.Builder
				require.NoError(t, b.Append(tc.input))
				v, err := b.Build()
				require.NoError(t, err)

				_, err = variant.NewWithMetadata(v.Metadata(), v.Bytes())
				require.NoError(t, err)
				assert.Equal(t, tc.wantSorted, v.Metadata().SortedAndUnique(), "sorted flag mismatch on iteration %d", i)
				assert.Equal(t, want.Metadata().Bytes(), v.Metadata().Bytes(), "metadata mismatch on iteration %d", i)
				assert.Equal(t, want.Bytes(), v.Bytes(), "value mismatch on iteration %d", i)
			}
		})
	}

	t.Run("nil_and_empty_maps", func(t *testing.T) {
		var nilAny map[string]any
		var nilCustom map[customKey]int

		for _, tc := range []struct {
			name string
			val  any
		}{
			{"nil_map_string_any", nilAny},
			{"empty_map_string_any", map[string]any{}},
			{"nil_map_custom_key_int", nilCustom},
			{"empty_map_custom_key_int", map[customKey]int{}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var b variant.Builder
				require.NoError(t, b.Append(tc.val))
				v, err := b.Build()
				require.NoError(t, err)
				assert.Equal(t, variant.Object, v.Type())
				assert.Zero(t, v.Metadata().DictionarySize())

				out, err := json.Marshal(v)
				require.NoError(t, err)
				assert.JSONEq(t, `{}`, string(out))
			})
		}
	})

	t.Run("append_opt_propagates", func(t *testing.T) {
		ts := time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC)
		for _, tc := range []struct {
			name  string
			input any
		}{
			{"map_string_any", map[string]any{"b": ts, "a": int8(1)}},
			{"reflect_map", map[customKey]time.Time{"b": ts, "a": ts}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var b variant.Builder
				require.NoError(t, b.Append(tc.input, variant.OptTimeAsDate))
				v, err := b.Build()
				require.NoError(t, err)

				field, err := v.Value().(variant.ObjectValue).ValueByKey("b")
				require.NoError(t, err)
				assert.Equal(t, variant.Date, field.Value.Type())
			})
		}
	})
}

func TestBuilderResetReuse(t *testing.T) {
	var zeroBuilder variant.Builder
	zeroBuilder.Reset()
	require.NoError(t, zeroBuilder.Append(map[string]any{"k": 1}))
	zv, err := zeroBuilder.Build()
	require.NoError(t, err)
	assert.Equal(t, variant.Object, zv.Type())

	input := make(map[string]any, 16)
	for i := range 16 {
		input[fmt.Sprintf("key_%02d", i)] = i
	}
	input["nested"] = map[string]any{"a": 1, "b": "two", "c": true}

	var refBuilder variant.Builder
	require.NoError(t, refBuilder.Append(input))
	ref, err := refBuilder.Build()
	require.NoError(t, err)
	wantMeta := ref.Metadata().Bytes()
	wantVal := ref.Bytes()

	var b variant.Builder
	for i := range 50 {
		b.Reset()
		require.NoError(t, b.Append(input))
		v, err := b.Build()
		require.NoError(t, err)
		assert.Equal(t, wantMeta, v.Metadata().Bytes(), "metadata mismatch on iteration %d", i)
		assert.Equal(t, wantVal, v.Bytes(), "value mismatch on iteration %d", i)
	}

	b.Reset()
	require.NoError(t, b.Append(map[string]any{"fresh_key": "ok"}))
	fresh, err := b.Build()
	require.NoError(t, err)
	assert.Equal(t, uint32(1), fresh.Metadata().DictionarySize())
	assert.Empty(t, fresh.Metadata().IdFor("key_00"))

	keys := make([]string, 16)
	for i := range keys {
		keys[i] = fmt.Sprintf("key_%02d", i)
	}
	var dictBuilder variant.Builder
	allocs := testing.AllocsPerRun(50, func() {
		dictBuilder.Reset()
		for _, k := range keys {
			dictBuilder.AddKey(k)
		}
	})
	assert.Zero(t, allocs)
}

func benchmarkMapInput() map[string]any {
	m := make(map[string]any, 16)
	for i := range 14 {
		m[fmt.Sprintf("field_%02d", i)] = i
	}
	m["label"] = "benchmark-value"
	m["nested"] = map[string]any{
		"alpha": 1,
		"beta":  "two",
		"gamma": true,
		"delta": 3.5,
	}
	return m
}

func BenchmarkBuilderAppendMap(b *testing.B) {
	input := benchmarkMapInput()
	b.ReportAllocs()
	for b.Loop() {
		var vb variant.Builder
		if err := vb.Append(input); err != nil {
			b.Fatal(err)
		}
		if _, err := vb.Build(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBuilderResetReuse(b *testing.B) {
	input := benchmarkMapInput()
	var vb variant.Builder
	if err := vb.Append(input); err != nil {
		b.Fatal(err)
	}
	if _, err := vb.Build(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		vb.Reset()
		if err := vb.Append(input); err != nil {
			b.Fatal(err)
		}
		if _, err := vb.Build(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestAppendIntegerKinds(t *testing.T) {
	type namedInt int32
	type namedFloat float32

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{"uint64", uint64(5), "5"},
		{"uint64 max int64", uint64(math.MaxInt64), "9223372036854775807"},
		{"uint64 above max int64", uint64(math.MaxInt64) + 1, "9223372036854775808"},
		{"uint64 max", uint64(math.MaxUint64), "18446744073709551615"},
		{"uint max", uint(math.MaxUint), strconv.FormatUint(math.MaxUint, 10)},
		{"slice of uint64", []uint64{1, math.MaxUint64}, "[1,18446744073709551615]"},
		{"named int", namedInt(-7), "-7"},
		{"named float", namedFloat(1.5), "1.5"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b variant.Builder
			require.NoError(t, b.Append(tt.value))
			v, err := b.Build()
			require.NoError(t, err)
			assert.Equal(t, tt.want, v.String())
		})
	}
}
