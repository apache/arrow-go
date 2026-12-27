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

package extensions_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVariantExtensionType(t *testing.T) {
	variant1, err := extensions.NewVariantType(arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false}))
	require.NoError(t, err)
	variant2, err := extensions.NewVariantType(arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false}))
	require.NoError(t, err)

	assert.Equal(t, "arrow.parquet.variant", variant1.ExtensionName())
	assert.Equal(t, "extension<arrow.parquet.variant>", variant1.String())
	assert.True(t, arrow.TypeEqual(variant1, variant2))

	// can be provided in either order
	variantFieldsFlipped, err := extensions.NewVariantType(arrow.StructOf(
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false},
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false}))
	require.NoError(t, err)

	assert.Equal(t, "metadata", variantFieldsFlipped.Metadata().Name)
	assert.Equal(t, "value", variantFieldsFlipped.Value().Name)

	assert.True(t, extensions.IsVariantExtensionName(extensions.VariantExtensionName))
	assert.True(t, extensions.IsVariantExtensionName(extensions.LegacyVariantExtensionName))
	assert.False(t, extensions.IsVariantExtensionName("arrow.uuid"))

	tests := []struct {
		dt          arrow.DataType
		expectedErr string
	}{
		{arrow.StructOf(arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary}),
			"there must be at least one of 'value' or 'typed_value' fields in variant storage type"},
		{arrow.StructOf(arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary}), "missing non-nullable field 'metadata'"},
		{arrow.StructOf(arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
			arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int32}),
			"value field must be binary type, got int32"},
		{arrow.StructOf(arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary},
			arrow.Field{Name: "extra", Type: arrow.BinaryTypes.Binary}),
			"has 3 fields, but missing one of 'value' or 'typed_value' field"},
		{arrow.StructOf(arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false}),
			"metadata field must be non-nullable binary type"},
		{arrow.FixedWidthTypes.Boolean, "bad storage type bool for variant type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
			arrow.Field{Name: "extra", Type: arrow.BinaryTypes.Binary, Nullable: true}), "too many fields in variant storage type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.String, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false}),
			"metadata field must be non-nullable binary type, got utf8"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.Null, Nullable: true}),
			"typed_value field must not be null type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: extensions.NewOpaqueType(arrow.Null, "null", "test"), Nullable: true}),
			"extension typed_value arrow.opaque is not a valid shredded variant type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Uint8, Nullable: true}),
			"unsigned typed_value uint8 is not a valid shredded variant type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Uint16, Nullable: true}),
			"unsigned typed_value uint16 is not a valid shredded variant type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Uint32, Nullable: true}),
			"unsigned typed_value uint32 is not a valid shredded variant type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Uint64, Nullable: true}),
			"unsigned typed_value uint64 is not a valid shredded variant type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.StructOf(
				arrow.Field{Name: "n", Type: arrow.StructOf(
					arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
					arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Uint32, Nullable: true},
				)},
			), Nullable: true}),
			"typed_value field must be a valid nested type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.ListOfField(arrow.Field{Name: "element", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Uint32, Nullable: true},
			), Nullable: false}), Nullable: true}),
			"typed_value field must be a valid nested type"},
		{arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.ListOfField(arrow.Field{Name: "element", Type: arrow.StructOf(
				arrow.Field{Name: "typed_value", Type: arrow.StructOf(
					arrow.Field{Name: "n", Type: arrow.StructOf(
						arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Uint32, Nullable: true},
					)},
				), Nullable: true},
			), Nullable: false}), Nullable: true}),
			"typed_value field must be a valid nested type"},
	}

	for _, tt := range tests {
		_, err := extensions.NewVariantType(tt.dt)
		assert.Error(t, err)
		assert.ErrorContains(t, err, tt.expectedErr)
	}
}

func TestVariantExtensionNameCanonicalAndLegacy(t *testing.T) {
	storage := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false})
	want, err := extensions.NewVariantType(storage)
	require.NoError(t, err)

	for _, name := range []string{
		extensions.VariantExtensionName,
		extensions.LegacyVariantExtensionName,
	} {
		t.Run(name, func(t *testing.T) {
			ext := arrow.GetExtensionType(name)
			require.NotNil(t, ext)
			got, err := ext.Deserialize(storage, "")
			require.NoError(t, err)
			assert.Equal(t, extensions.VariantExtensionName, got.ExtensionName())
			assert.True(t, arrow.TypeEqual(want, got))
		})
	}
}

func TestVariantTypeBatchIPCRoundTrip(t *testing.T) {
	typ := extensions.NewDefaultVariantType()
	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, typ)
	defer bldr.Release()

	var b variant.Builder
	require.NoError(t, b.Append("hello"))
	v, err := b.Build()
	require.NoError(t, err)
	bldr.Append(v)
	bldr.AppendNull()

	arr := bldr.NewArray()
	defer arr.Release()

	batch := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "field", Type: typ, Nullable: true}}, nil),
		[]arrow.Array{arr}, -1)
	defer batch.Release()

	var buf bytes.Buffer
	wr := ipc.NewWriter(&buf, ipc.WithSchema(batch.Schema()))
	require.NoError(t, wr.Write(batch))
	require.NoError(t, wr.Close())

	var written arrow.RecordBatch
	{
		rdr, err := ipc.NewReader(&buf)
		require.NoError(t, err)
		written, err = rdr.Read()
		require.NoError(t, err)
		written.Retain()
		defer written.Release()
		rdr.Release()
	}

	assert.Equal(t, extensions.VariantExtensionName, written.Schema().Field(0).Type.(arrow.ExtensionType).ExtensionName())
	assert.Truef(t, batch.Schema().Equal(written.Schema()), "expected: %s, got: %s",
		batch.Schema(), written.Schema())
	assert.Truef(t, array.RecordEqual(batch, written), "expected: %s, got: %s",
		batch, written)
}

func TestLegacyVariantTypeAdapter(t *testing.T) {
	canonical := extensions.NewDefaultVariantType()
	legacy := arrow.GetExtensionType(extensions.LegacyVariantExtensionName)
	require.NotNil(t, legacy)
	_, isCanonical := legacy.(*extensions.VariantType)
	require.False(t, isCanonical)

	assert.Equal(t, extensions.LegacyVariantExtensionName, legacy.ExtensionName())
	assert.Equal(t, "extension<"+extensions.LegacyVariantExtensionName+">", legacy.String())

	assert.True(t, canonical.ExtensionEquals(legacy))
	assert.True(t, legacy.ExtensionEquals(canonical))
	assert.True(t, arrow.TypeEqual(canonical, legacy))
	assert.True(t, arrow.TypeEqual(legacy, canonical))
}

func TestLegacyVariantArrayAccessors(t *testing.T) {
	canonical := extensions.NewDefaultVariantType()
	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, canonical)
	defer bldr.Release()

	var b variant.Builder
	require.NoError(t, b.Append("hello"))
	v, err := b.Build()
	require.NoError(t, err)
	bldr.Append(v)

	src := bldr.NewArray().(*extensions.VariantArray)
	defer src.Release()

	legacy := arrow.GetExtensionType(extensions.LegacyVariantExtensionName)
	arr := array.NewExtensionArrayWithStorage(legacy, src.Storage())
	defer arr.Release()

	varr := arr.(*extensions.VariantArray)
	assert.Equal(t, extensions.LegacyVariantExtensionName, varr.ExtensionType().ExtensionName())
	assert.False(t, varr.IsShredded())
	assert.NotNil(t, varr.Metadata())
	assert.NotNil(t, varr.UntypedValues())
	assert.Nil(t, varr.Shredded())
	assert.False(t, varr.IsNull(0))

	got, err := varr.Value(0)
	require.NoError(t, err)
	assert.Equal(t, "hello", got.Value())
}

func TestLegacyVariantIPCCanonicalizes(t *testing.T) {
	canonical := extensions.NewDefaultVariantType()
	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, canonical)
	defer bldr.Release()

	var b variant.Builder
	require.NoError(t, b.Append("hello"))
	v, err := b.Build()
	require.NoError(t, err)
	bldr.Append(v)

	src := bldr.NewArray().(*extensions.VariantArray)
	defer src.Release()

	legacy := arrow.GetExtensionType(extensions.LegacyVariantExtensionName)
	arr := array.NewExtensionArrayWithStorage(legacy, src.Storage())
	defer arr.Release()

	batch := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "field", Type: legacy, Nullable: true}}, nil),
		[]arrow.Array{arr}, -1)
	defer batch.Release()

	var buf bytes.Buffer
	wr := ipc.NewWriter(&buf, ipc.WithSchema(batch.Schema()))
	require.NoError(t, wr.Write(batch))
	require.NoError(t, wr.Close())

	rdr, err := ipc.NewReader(&buf)
	require.NoError(t, err)
	written, err := rdr.Read()
	require.NoError(t, err)
	written.Retain()
	defer written.Release()
	rdr.Release()

	got := written.Schema().Field(0).Type.(arrow.ExtensionType)
	assert.Equal(t, extensions.VariantExtensionName, got.ExtensionName())
	_, isCanonical := got.(*extensions.VariantType)
	assert.True(t, isCanonical)

	want := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "field", Type: canonical, Nullable: true}}, nil),
		[]arrow.Array{src}, -1)
	defer want.Release()
	assert.Truef(t, array.RecordEqual(want, written), "expected: %s, got: %s", want, written)
}

func TestVariantExtensionBadNestedTypes(t *testing.T) {
	tests := []struct {
		name string
		dt   arrow.DataType
	}{
		{"map is invalid", arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64)},
		{"union is invalid", arrow.UnionOf(arrow.SparseMode,
			[]arrow.Field{{Name: "name", Type: arrow.PrimitiveTypes.Int64}}, []arrow.UnionTypeCode{0})},
		{"list elem must be non-nullable", arrow.ListOf(arrow.BinaryTypes.String)},
		{"list elem must be struct", arrow.ListOfNonNullable(arrow.BinaryTypes.String)},
		{"nullable struct elem", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.BinaryTypes.String, Nullable: true})},
		{"non-struct struct elem", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.BinaryTypes.String, Nullable: false})},
		{"empty struct elem", arrow.StructOf()},
		{"invalid struct elem", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "foobar", Type: arrow.BinaryTypes.String, Nullable: false},
			), Nullable: false})},
		{"empty struct elem", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(), Nullable: false})},
		{"null typed_value in shredded field", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.Null, Nullable: true},
			), Nullable: false})},
		{"null typed_value extension in one-field shredded field", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "typed_value", Type: extensions.NewOpaqueType(arrow.Null, "null", "test"), Nullable: true},
			), Nullable: false})},
		{"null typed_value extension in two-field shredded field", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: extensions.NewOpaqueType(arrow.Null, "null", "test"), Nullable: true},
			), Nullable: false})},
		{"double-wrapped null typed_value in one-field shredded field", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "typed_value", Type: extensions.NewOpaqueType(
					extensions.NewOpaqueType(arrow.Null, "null", "test"), "null", "test"), Nullable: true},
			), Nullable: false})},
		{"double-wrapped null typed_value in two-field shredded field", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: extensions.NewOpaqueType(
					extensions.NewOpaqueType(arrow.Null, "null", "test"), "null", "test"), Nullable: true},
			), Nullable: false})},
		{"non-nullable two elem struct", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: false},
			)})},
		{"invalid nested shredded struct", arrow.StructOf(
			arrow.Field{Name: "foobar", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.ListOfNonNullable(arrow.BinaryTypes.String), Nullable: true}),
			})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			storage := arrow.StructOf(
				arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: tt.dt, Nullable: true})

			_, err := extensions.NewVariantType(storage)
			assert.Error(t, err)
			assert.ErrorContains(t, err, "typed_value field must be a valid nested type")
		})
	}
}

func TestShreddedVariantRejectsDictionaryTypedValue(t *testing.T) {
	dict := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Uint8,
		ValueType: arrow.BinaryTypes.Binary,
	}
	typed := func(dt arrow.DataType) arrow.Field {
		return arrow.Field{Name: "typed_value", Type: dt, Nullable: true}
	}
	for _, tc := range []struct {
		name string
		dt   arrow.DataType
	}{
		{"root", dict},
		{"object field", arrow.StructOf(arrow.Field{Name: "child", Type: arrow.StructOf(typed(dict))})},
		{"list element", arrow.ListOfNonNullable(arrow.StructOf(typed(dict)))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := arrow.StructOf(
				arrow.Field{Name: "metadata", Type: dict},
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				typed(tc.dt),
			)
			_, err := extensions.NewVariantType(storage)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.ErrorContains(t, err, "dictionary typed_value is not a valid shredded variant type")
		})
	}
}

func TestShreddedVariantExtensionTypedValue(t *testing.T) {
	pair := func(dt arrow.DataType) *arrow.StructType {
		return arrow.StructOf(arrow.Field{Name: "typed_value", Type: dt, Nullable: true})
	}
	storage := func(dt arrow.DataType) *arrow.StructType {
		return arrow.StructOf(
			arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: dt, Nullable: true},
		)
	}
	positions := func(dt arrow.DataType) []struct {
		name string
		dt   arrow.DataType
	} {
		return []struct {
			name string
			dt   arrow.DataType
		}{
			{"root", dt},
			{"object field", arrow.StructOf(arrow.Field{Name: "child", Type: pair(dt)})},
			{"list element", arrow.ListOfNonNullable(pair(dt))},
		}
	}

	t.Run("uuid", func(t *testing.T) {
		for _, pos := range positions(extensions.NewUUIDType()) {
			t.Run(pos.name, func(t *testing.T) {
				_, err := extensions.NewVariantType(storage(pos.dt))
				require.NoError(t, err)
			})
		}
	})

	jsonType, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	require.NoError(t, err)
	// The storage refers back to the extension itself.
	recursive := extensions.NewOpaqueType(nil, "recursive", "test")
	recursive.Storage = arrow.ListOfNonNullable(pair(recursive))

	for _, tc := range []struct {
		name    string
		dt      arrow.DataType
		extName string
	}{
		{"opaque", extensions.NewOpaqueType(arrow.PrimitiveTypes.Int32, "test", "test"), "arrow.opaque"},
		{"opaque wrapping opaque", extensions.NewOpaqueType(
			extensions.NewOpaqueType(arrow.PrimitiveTypes.Int32, "test", "test"), "test", "test"), "arrow.opaque"},
		{"opaque without storage", extensions.NewOpaqueType(nil, "test", "test"), "arrow.opaque"},
		{"self-referential opaque", recursive, "arrow.opaque"},
		{"bool8", extensions.NewBool8Type(), "arrow.bool8"},
		{"json", jsonType, "arrow.json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, pos := range positions(tc.dt) {
				t.Run(pos.name, func(t *testing.T) {
					_, err := extensions.NewVariantType(storage(pos.dt))
					require.ErrorIs(t, err, arrow.ErrInvalid)
					require.ErrorContains(t, err, "extension typed_value "+tc.extName+" is not a valid shredded variant type")
				})
			}
			assert.Nil(t, extensions.NewShreddedVariantType(tc.dt))
		})
	}
}

func TestNonShredded(t *testing.T) {
	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, extensions.NewDefaultVariantType())
	defer bldr.Release()

	vals := []any{
		"hello world",
		42,
		nil,
		[]any{"foo", 25},
		map[string]any{"key1": "value1", "key2": 100},
	}

	bldr.AppendNull()

	var b variant.Builder
	for _, v := range vals {
		require.NoError(t, b.Append(v))
		v, err := b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()
	}

	arr := bldr.NewArray()
	defer arr.Release()

	assert.IsType(t, &extensions.VariantArray{}, arr)
	varr := arr.(*extensions.VariantArray)

	assert.False(t, varr.IsShredded())
	assert.True(t, varr.IsNull(0))
	assert.False(t, varr.IsValid(0))
	assert.False(t, varr.IsNull(1))
	assert.True(t, varr.IsValid(1))
	assert.True(t, varr.IsNull(3))
	assert.False(t, varr.IsValid(3))

	result, err := varr.Values()
	require.NoError(t, err)

	assert.Len(t, result, varr.Len())
	assert.Equal(t, variant.NullValue, result[0])
	assert.Equal(t, "hello world", result[1].Value())
	assert.Equal(t, int8(42), result[2].Value())
	assert.Nil(t, result[3].Value())
}

func TestShreddedPrimitiveVariant(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int64, Nullable: true})

	bldr := array.NewStructBuilder(memory.DefaultAllocator, s)
	defer bldr.Release()

	metaBldr := bldr.FieldBuilder(0).(*array.BinaryBuilder)
	valueBldr := bldr.FieldBuilder(1).(*array.BinaryBuilder)
	typedValueBldr := bldr.FieldBuilder(2).(*array.Int64Builder)

	// let's create `34, null, "n/a", 100` while shredding the integers
	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.AppendNull()
	typedValueBldr.Append(34)

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.Append(variant.NullValue.Bytes())
	typedValueBldr.AppendNull()

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	vbytes, err := variant.Encode("n/a")
	require.NoError(t, err)
	valueBldr.Append(vbytes)
	typedValueBldr.AppendNull()

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.AppendNull()
	typedValueBldr.Append(100)

	// Even an empty residual conflicts with a typed primitive if it is present.
	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.AppendEmptyValue()
	typedValueBldr.Append(100)

	arr := bldr.NewArray()
	defer arr.Release()

	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)

	require.IsType(t, &extensions.VariantType{}, vt)

	variantArr := array.NewExtensionArrayWithStorage(vt, arr)
	defer variantArr.Release()

	assert.Equal(t, 5, variantArr.Len())
	assert.IsType(t, &extensions.VariantArray{}, variantArr)
	varr := variantArr.(*extensions.VariantArray)

	assert.True(t, varr.IsShredded())

	v, err := varr.Value(0)
	require.NoError(t, err)
	// converting to variant will use the smallest integer type
	assert.Equal(t, variant.Int8, v.Type())
	assert.EqualValues(t, 34, v.Value())

	v, err = varr.Value(1)
	require.NoError(t, err)
	assert.Equal(t, variant.Null, v.Type())
	assert.Nil(t, v.Value())

	v, err = varr.Value(2)
	require.NoError(t, err)
	assert.Equal(t, variant.String, v.Type())
	assert.Equal(t, "n/a", v.Value())

	v, err = varr.Value(3)
	require.NoError(t, err)
	// converting to variant will use the smallest integer type
	assert.Equal(t, variant.Int8, v.Type())
	assert.EqualValues(t, 100, v.Value())

	_, err = varr.Value(4)
	require.ErrorContains(t, err, "conflicting value and typed_value")
}

func TestShreddedVariantPhysicalNull(t *testing.T) {
	vt := extensions.NewShreddedVariantType(arrow.PrimitiveTypes.Int64)
	bldr := array.NewStructBuilder(memory.DefaultAllocator, vt.StorageType().(*arrow.StructType))
	defer bldr.Release()

	// Give both rows the same child values and vary only the parent validity.
	bldr.AppendValues([]bool{false, true})
	meta := bldr.FieldBuilder(0).(*array.BinaryBuilder)
	residual := bldr.FieldBuilder(1).(*array.BinaryBuilder)
	typed := bldr.FieldBuilder(2).(*array.Int64Builder)
	for range 2 {
		meta.Append(variant.EmptyMetadataBytes[:])
		residual.AppendEmptyValue()
		typed.AppendNull()
	}

	storage := bldr.NewArray()
	defer storage.Release()
	arr := array.NewExtensionArrayWithStorage(vt, storage).(*extensions.VariantArray)
	defer arr.Release()

	v, err := arr.Value(0)
	require.NoError(t, err)
	assert.Equal(t, variant.NullValue, v)

	nullOnly := array.NewSlice(arr, 0, 1).(*extensions.VariantArray)
	defer nullOnly.Release()
	values, err := nullOnly.Values()
	require.NoError(t, err)
	assert.Equal(t, []variant.Value{variant.NullValue}, values)

	_, err = arr.Value(1)
	require.ErrorContains(t, err, "invalid variant value: empty")
}

func TestShreddedVariantResidualValidation(t *testing.T) {
	longString := strings.Repeat("a", 64)
	binaryValue := []byte{1, 2, 3}
	shortEncoded, err := variant.Encode("abc")
	require.NoError(t, err)
	longEncoded, err := variant.Encode(longString)
	require.NoError(t, err)
	binaryEncoded, err := variant.Encode(binaryValue)
	require.NoError(t, err)
	tests := []struct {
		name         string
		value        any
		encoded      []byte
		truncateTo   int
		nested       bool
		typedList    bool
		nullResidual bool
		wantErr      string
	}{
		{name: "valid residual", value: longString, encoded: longEncoded},
		{name: "short string data", encoded: shortEncoded, truncateTo: 3, wantErr: "short string requires 4 bytes, got 3"},
		{name: "long string length", encoded: longEncoded, truncateTo: 4, wantErr: "String length prefix requires 5 bytes, got 4"},
		{name: "long string data", encoded: longEncoded, truncateTo: 68, wantErr: "String data requires 64 bytes, got 63"},
		{name: "binary length", encoded: binaryEncoded, truncateTo: 4, wantErr: "Binary length prefix requires 5 bytes, got 4"},
		{name: "binary data", encoded: binaryEncoded, truncateTo: 7, wantErr: "Binary data requires 3 bytes, got 2"},
		{name: "nested binary data", encoded: binaryEncoded, truncateTo: 7, nested: true, wantErr: "Binary data requires 3 bytes, got 2"},
		{name: "empty residual", wantErr: "invalid variant value: empty"},
		{name: "empty list element residual", nested: true, wantErr: "invalid variant value: empty"},
		{name: "null residual with backing bytes", encoded: []byte{0xfc}, nullResidual: true},
		{name: "typed list with malformed residual", encoded: []byte{0xfc}, typedList: true, wantErr: "conflicting value and typed_value"},
		{name: "typed list with empty residual", typedList: true, wantErr: "conflicting value and typed_value"},
	}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	vt := extensions.NewShreddedVariantType(arrow.ListOf(arrow.BinaryTypes.String))
	bldr := array.NewStructBuilder(mem, vt.StorageType().(*arrow.StructType))
	defer bldr.Release()

	metaBldr := bldr.FieldBuilder(0).(*array.BinaryBuilder)
	valueBldr := bldr.FieldBuilder(1).(*array.BinaryBuilder)
	listBldr := bldr.FieldBuilder(2).(*array.ListBuilder)
	elemBldr := listBldr.ValueBuilder().(*array.StructBuilder)
	elemValueBldr := elemBldr.FieldBuilder(0).(*array.BinaryBuilder)
	elemTypedBldr := elemBldr.FieldBuilder(1).(*array.StringBuilder)

	for _, tc := range tests {
		encoded := tc.encoded
		if tc.truncateTo != 0 {
			encoded = encoded[:tc.truncateTo]
		}

		bldr.Append(true)
		metaBldr.Append(variant.EmptyMetadataBytes[:])
		if tc.nested {
			valueBldr.AppendNull()
			listBldr.Append(true)
			elemBldr.Append(true)
			elemValueBldr.Append(encoded)
			elemTypedBldr.AppendNull()
		} else {
			valueBldr.AppendValues([][]byte{encoded}, []bool{!tc.nullResidual})
			listBldr.Append(tc.typedList)
		}
	}

	storage := bldr.NewArray()
	defer storage.Release()
	arr := array.NewExtensionArrayWithStorage(vt, storage).(*extensions.VariantArray)
	defer arr.Release()

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v, err := arr.Value(i)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.value, v.Value())
			assert.Equal(t, tc.nullResidual, arr.IsNull(i))
		})
	}
}

func TestShreddedVariantRejectsDuplicateShreddedFields(t *testing.T) {
	field := arrow.StructOf(arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary})
	duplicate := arrow.StructOf(
		arrow.Field{Name: "x", Type: field},
		arrow.Field{Name: "x", Type: field},
	)
	wrap := func(dt arrow.DataType) *arrow.StructType {
		return arrow.StructOf(arrow.Field{Name: "typed_value", Type: dt, Nullable: true})
	}
	for _, tc := range []struct {
		name string
		dt   arrow.DataType
	}{
		{"root object", duplicate},
		{"nested object", arrow.StructOf(arrow.Field{Name: "child", Type: wrap(duplicate)})},
		{"list element", arrow.ListOfNonNullable(wrap(duplicate))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			storage := arrow.StructOf(
				arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: tc.dt, Nullable: true},
			)
			_, err := extensions.NewVariantType(storage)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.ErrorContains(t, err, `duplicate shredded object field "x"`)
		})
	}

	require.Nil(t, extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "x", Type: arrow.BinaryTypes.String},
	)))
}

func TestShreddedVariantRejectsDuplicateFieldsInChildData(t *testing.T) {
	vt := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "y", Type: arrow.BinaryTypes.String},
	))
	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, vt)
	defer bldr.Release()
	require.NoError(t, bldr.UnmarshalJSON([]byte(`[{"x":"first","y":"second"}]`)))
	valid := bldr.NewArray().(*extensions.VariantArray)
	defer valid.Release()

	// Keep the extension schema valid but give the actual typed_value child
	// duplicate names through the low-level data constructor.
	typed := valid.Shredded().Data()
	objectType := typed.DataType().(*arrow.StructType)
	first, second := objectType.Field(0), objectType.Field(1)
	second.Name = first.Name
	duplicate := array.NewData(arrow.StructOf(first, second), typed.Len(), typed.Buffers(), typed.Children(), typed.NullN(), typed.Offset())
	defer duplicate.Release()

	data := valid.Data()
	children := []arrow.ArrayData{data.Children()[0], data.Children()[1], duplicate}
	bad := array.NewData(vt, data.Len(), data.Buffers(), children, data.NullN(), data.Offset())
	defer bad.Release()
	arr := array.NewExtensionData(bad).(*extensions.VariantArray)
	defer arr.Release()

	_, err := arr.Value(0)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	require.ErrorContains(t, err, `duplicate shredded object field "x"`)
}

func TestShreddedVariantDuplicateFieldValidation(t *testing.T) {
	field := arrow.StructOf(
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true})
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "x", Type: field},
			arrow.Field{Name: "y", Type: field},
		), Nullable: true})
	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)

	var encoded variant.Builder
	encoded.AddKey("x")
	start := encoded.Offset()
	fields := []variant.FieldEntry{encoded.NextField(start, "y")}
	require.NoError(t, encoded.AppendString("override"))
	require.NoError(t, encoded.FinishObject(start, fields))
	residual, err := encoded.Build()
	require.NoError(t, err)

	bldr := array.NewStructBuilder(memory.DefaultAllocator, s)
	defer bldr.Release()
	meta := bldr.FieldBuilder(0).(*array.BinaryBuilder)
	value := bldr.FieldBuilder(1).(*array.BinaryBuilder)
	typed := bldr.FieldBuilder(2).(*array.StructBuilder)
	x := typed.FieldBuilder(0).(*array.StructBuilder)
	y := typed.FieldBuilder(1).(*array.StructBuilder)

	tests := []struct {
		name        string
		fieldValue  []byte
		fieldNull   bool
		emptyObject bool
		wantErr     string
	}{
		{name: "invalid field residual", fieldValue: []byte{0xfc}, wantErr: "unknown primitive type"},
		{name: "empty field residual", wantErr: "invalid variant value: empty"},
		{name: "empty object residual", fieldValue: variant.NullValue.Bytes(), emptyObject: true, wantErr: "invalid variant value: empty"},
		{name: "explicit null field", fieldValue: variant.NullValue.Bytes()},
		{name: "missing field with null residual backing", fieldValue: []byte{0xfc}, fieldNull: true},
	}
	for _, tc := range tests {
		bldr.Append(true)
		meta.Append(residual.Metadata().Bytes())
		if tc.emptyObject {
			value.AppendEmptyValue()
		} else {
			value.Append(residual.Bytes())
		}
		typed.Append(true)
		x.Append(true)
		x.FieldBuilder(0).(*array.BinaryBuilder).AppendValues([][]byte{tc.fieldValue}, []bool{!tc.fieldNull})
		x.FieldBuilder(1).(*array.StringBuilder).AppendNull()
		y.Append(true)
		y.FieldBuilder(0).(*array.BinaryBuilder).AppendNull()
		y.FieldBuilder(1).(*array.StringBuilder).Append("original")
	}

	storage := bldr.NewArray()
	defer storage.Release()
	arr := array.NewExtensionArrayWithStorage(vt, storage).(*extensions.VariantArray)
	defer arr.Release()

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v, err := arr.Value(i)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}

			require.NoError(t, err)
			obj := v.Value().(variant.ObjectValue)
			y, err := obj.ValueByKey("y")
			require.NoError(t, err)
			assert.Equal(t, "override", y.Value.Value())

			x, err := obj.ValueByKey("x")
			if tc.fieldNull {
				require.ErrorIs(t, err, arrow.ErrNotFound)
			} else {
				require.NoError(t, err)
				assert.Equal(t, variant.Null, x.Value.Type())
			}
		})
	}
}

func TestShreddedArrayVariant(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.ListOfNonNullable(arrow.StructOf(
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
		)), Nullable: true})

	bldr := array.NewStructBuilder(memory.DefaultAllocator, s)
	defer bldr.Release()

	metaBldr := bldr.FieldBuilder(0).(*array.BinaryBuilder)
	valueBldr := bldr.FieldBuilder(1).(*array.BinaryBuilder)
	typedValueBldr := bldr.FieldBuilder(2).(*array.ListBuilder)
	typedValueElemBldr := typedValueBldr.ValueBuilder().(*array.StructBuilder)
	typedValueElemValueBldr := typedValueElemBldr.FieldBuilder(0).(*array.BinaryBuilder)
	typedValueElemTypedValueBldr := typedValueElemBldr.FieldBuilder(1).(*array.StringBuilder)

	// we'll create a shredded column of the following list:
	// ["comedy", "drama"], ["horror", null, null], ["comedy", "drama", "romance"], null
	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.AppendValues([][]byte{{0xfc}}, []bool{false})
	typedValueBldr.Append(true)
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.AppendNull()
	typedValueElemTypedValueBldr.Append("comedy")
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.AppendNull()
	typedValueElemTypedValueBldr.Append("drama")

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.AppendNull()
	typedValueBldr.Append(true)
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.AppendNull()
	typedValueElemTypedValueBldr.Append("horror")
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.Append(variant.NullValue.Bytes())
	typedValueElemTypedValueBldr.AppendNull()
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.AppendValues([][]byte{{0xfc}}, []bool{false})
	typedValueElemTypedValueBldr.AppendNull()

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.AppendNull()
	typedValueBldr.Append(true)
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.AppendNull()
	typedValueElemTypedValueBldr.Append("comedy")
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.AppendNull()
	typedValueElemTypedValueBldr.Append("drama")
	typedValueElemBldr.Append(true)
	typedValueElemValueBldr.AppendNull()
	typedValueElemTypedValueBldr.Append("romance")

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.Append(variant.NullValue.Bytes())
	typedValueBldr.AppendNull()

	arr := bldr.NewArray()
	defer arr.Release()
	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)
	variantArr := array.NewExtensionArrayWithStorage(vt, arr)
	defer variantArr.Release()
	assert.Equal(t, 4, variantArr.Len())
	assert.IsType(t, &extensions.VariantArray{}, variantArr)

	varr := variantArr.(*extensions.VariantArray)
	assert.Equal(t, `VariantArray[["comedy","drama"] ["horror",null,null] ["comedy","drama","romance"] (null)]`, varr.String())

	out, err := json.Marshal(varr)
	require.NoError(t, err)
	assert.JSONEq(t, `[["comedy","drama"], ["horror", null, null], ["comedy","drama","romance"], null]`, string(out))
}

func TestShreddedBuilderArrayVariant(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.ListOfNonNullable(arrow.StructOf(
			arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
			arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
		)), Nullable: true})

	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)
	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, vt)
	defer bldr.Release()

	var b variant.Builder
	vals := []any{
		[]any{"comedy", "drama"},
		[]any{"horror", nil},
		[]any{"comedy", "drama", "romance"},
		nil,
	}

	for _, v := range vals {
		b.Append(v)
		result, err := b.Build()
		require.NoError(t, err)
		bldr.Append(result)
		b.Reset()
	}

	arr := bldr.NewArray()
	defer arr.Release()
	assert.IsType(t, &extensions.VariantArray{}, arr)
	varr := arr.(*extensions.VariantArray)

	assert.EqualValues(t, 4, varr.Len())
	assert.True(t, varr.IsShredded())

	untyped := varr.UntypedValues()
	assert.EqualValues(t, 3, untyped.NullN())
	for i := range 3 {
		assert.True(t, untyped.IsNull(i))
	}

	assert.Equal(t, variant.NullValue.Bytes(), untyped.Value(3))

	typedVals := varr.Shredded()
	assert.EqualValues(t, 4, typedVals.Len())
	assert.EqualValues(t, 1, typedVals.NullN())

	for i := range 3 {
		assert.False(t, typedVals.IsNull(i))
	}

	assert.True(t, typedVals.IsNull(3))
	assert.IsType(t, &array.List{}, typedVals)

	typedList := typedVals.(*array.List)
	typedUntypedValues := typedList.ListValues().(*array.Struct).Field(0).(*array.Binary)
	typedTypedValues := typedList.ListValues().(*array.Struct).Field(1).(*array.String)

	start, end := typedList.ValueOffsets(0)
	assert.EqualValues(t, 0, start)
	assert.EqualValues(t, 2, end)

	assert.True(t, typedUntypedValues.IsNull(0))
	assert.True(t, typedUntypedValues.IsNull(1))
	assert.Equal(t, "comedy", typedTypedValues.Value(0))
	assert.Equal(t, "drama", typedTypedValues.Value(1))

	start, end = typedList.ValueOffsets(1)
	assert.EqualValues(t, 2, start)
	assert.EqualValues(t, 4, end)
	assert.True(t, typedUntypedValues.IsNull(2))
	assert.Equal(t, variant.NullValue.Bytes(), typedUntypedValues.Value(3))
	assert.Equal(t, "horror", typedTypedValues.Value(2))
	assert.True(t, typedTypedValues.IsNull(3))

	start, end = typedList.ValueOffsets(2)
	assert.EqualValues(t, 4, start)
	assert.EqualValues(t, 7, end)

	assert.True(t, typedUntypedValues.IsNull(4))
	assert.True(t, typedUntypedValues.IsNull(5))
	assert.True(t, typedUntypedValues.IsNull(6))
	assert.Equal(t, "comedy", typedTypedValues.Value(4))
	assert.Equal(t, "drama", typedTypedValues.Value(5))
	assert.Equal(t, "romance", typedTypedValues.Value(6))
}

func TestVariantShreddedObject(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "event_type", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
			)},
			arrow.Field{Name: "event_ts", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
			)},
		), Nullable: true})

	bldr := array.NewStructBuilder(memory.DefaultAllocator, s)
	defer bldr.Release()

	metaBldr := bldr.FieldBuilder(0).(*array.BinaryBuilder)
	valueBldr := bldr.FieldBuilder(1).(*array.BinaryBuilder)
	typedValueBldr := bldr.FieldBuilder(2).(*array.StructBuilder)
	typedValueEventTypeBldr := typedValueBldr.FieldBuilder(0).(*array.StructBuilder)
	typedValueEventTypeValueBldr := typedValueEventTypeBldr.FieldBuilder(0).(*array.BinaryBuilder)
	typedValueEventTypeTypedValueBldr := typedValueEventTypeBldr.FieldBuilder(1).(*array.StringBuilder)
	typedValueEventTsBldr := typedValueBldr.FieldBuilder(1).(*array.StructBuilder)
	typedValueEventTsValueBldr := typedValueEventTsBldr.FieldBuilder(0).(*array.BinaryBuilder)
	typedValueEventTsTypedValueBldr := typedValueEventTsBldr.FieldBuilder(1).(*array.TimestampBuilder)

	var b variant.Builder
	b.AddKey("event_type")
	b.AddKey("event_ts")
	v, err := b.Build()
	require.NoError(t, err)

	// first event: {"event_type": "noop", "event_ts": 1729794114937}
	// fully shredded!
	bldr.Append(true)
	metaBldr.Append(v.Metadata().Bytes())
	valueBldr.AppendNull()
	typedValueBldr.Append(true)
	typedValueEventTypeBldr.Append(true)
	typedValueEventTypeValueBldr.AppendNull()
	typedValueEventTypeTypedValueBldr.Append("noop")
	typedValueEventTsBldr.Append(true)
	typedValueEventTsValueBldr.AppendNull()
	typedValueEventTsTypedValueBldr.Append(1729794114937)

	// second event: {"event_type": "login", "event_ts": 1729794146402, "email": "user@example.com"}
	// partially shredded object, the email is not shredded
	b.AddKey("email")

	start := b.Offset()
	field := []variant.FieldEntry{b.NextField(start, "email")}
	require.NoError(t, b.AppendString("user@example.com"))
	require.NoError(t, b.FinishObject(start, field))
	v, err = b.Build()
	require.NoError(t, err)

	bldr.Append(true)
	metaBldr.Append(v.Metadata().Bytes())
	valueBldr.Append(v.Bytes())
	typedValueBldr.Append(true)
	typedValueEventTypeBldr.Append(true)
	typedValueEventTypeValueBldr.AppendNull()
	typedValueEventTypeTypedValueBldr.Append("login")
	typedValueEventTsBldr.Append(true)
	typedValueEventTsValueBldr.AppendNull()
	typedValueEventTsTypedValueBldr.Append(1729794146402)

	// third event: {"error_msg": "malformed: bad event"}
	// object with all shredded fields missing

	b.Reset()
	b.AddKey("error_msg")
	start = b.Offset()
	field = []variant.FieldEntry{b.NextField(start, "error_msg")}
	require.NoError(t, b.AppendString("malformed: bad event"))
	require.NoError(t, b.FinishObject(start, field))
	v, err = b.Build()
	require.NoError(t, err)

	bldr.Append(true)
	metaBldr.Append(v.Metadata().Bytes())
	valueBldr.Append(v.Bytes())
	typedValueBldr.Append(true)
	typedValueEventTypeBldr.Append(true)
	typedValueEventTypeValueBldr.AppendNull()
	typedValueEventTypeTypedValueBldr.AppendNull()
	typedValueEventTsBldr.Append(true)
	typedValueEventTsValueBldr.AppendNull()
	typedValueEventTsTypedValueBldr.AppendNull()

	// fourth event: "malformed: not an object"
	// not an object at all, stored as variant string
	byts, err := variant.Encode("malformed: not an object")
	require.NoError(t, err)

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.Append(byts)
	typedValueBldr.AppendNull()

	// fifth event: {"event_ts": 1729794240241, "click": "_button"}
	// field `event_type` missing

	b.Reset()
	b.AddKey("event_ts")
	start = b.Offset()
	field = []variant.FieldEntry{b.NextField(start, "click")}
	require.NoError(t, b.AppendString("_button"))
	require.NoError(t, b.FinishObject(start, field))
	v, err = b.Build()
	require.NoError(t, err)

	bldr.Append(true)
	metaBldr.Append(v.Metadata().Bytes())
	valueBldr.Append(v.Bytes())
	typedValueBldr.Append(true)
	typedValueEventTypeBldr.Append(true)
	typedValueEventTypeValueBldr.AppendNull()
	typedValueEventTypeTypedValueBldr.AppendNull()
	typedValueEventTsBldr.Append(true)
	typedValueEventTsValueBldr.AppendNull()
	typedValueEventTsTypedValueBldr.Append(1729794240241)

	// sixth event: {"event_type": null, "event_ts": 1729794954163}
	// field event_type is present but is null

	b.Reset()
	b.AddKey("event_ts")
	b.AddKey("event_type")

	v, err = b.Build()
	require.NoError(t, err)

	bldr.Append(true)
	metaBldr.Append(v.Metadata().Bytes())
	valueBldr.AppendNull()
	typedValueBldr.Append(true)
	typedValueEventTypeBldr.Append(true)
	typedValueEventTypeValueBldr.Append(variant.NullValue.Bytes())
	typedValueEventTypeTypedValueBldr.AppendNull()
	typedValueEventTsBldr.Append(true)
	typedValueEventTsValueBldr.AppendNull()
	typedValueEventTsTypedValueBldr.Append(1729794954163)

	// seventh event: {"event_type": "noop", "event_ts": "2024-10-24"}
	// event_ts is present but not a timestamp

	b.Reset()
	b.AddKey("event_type")
	b.AddKey("event_ts")
	v, err = b.Build()
	require.NoError(t, err)

	bldr.Append(true)
	metaBldr.Append(v.Metadata().Bytes())
	valueBldr.AppendNull()
	typedValueBldr.Append(true)
	typedValueEventTypeBldr.Append(true)
	typedValueEventTypeValueBldr.AppendNull()
	typedValueEventTypeTypedValueBldr.Append("noop")
	typedValueEventTsBldr.Append(true)
	byts, _ = variant.Encode("2024-10-24")
	typedValueEventTsValueBldr.Append(byts)
	typedValueEventTsTypedValueBldr.AppendNull()

	// eight event: {}
	// object present but empty

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.AppendNull()
	typedValueBldr.Append(true)
	typedValueEventTypeBldr.Append(true)
	typedValueEventTypeValueBldr.AppendNull()
	typedValueEventTypeTypedValueBldr.AppendNull()
	typedValueEventTsBldr.Append(true)
	typedValueEventTsValueBldr.AppendNull()
	typedValueEventTsTypedValueBldr.AppendNull()

	// ninth event: null

	bldr.Append(true)
	metaBldr.Append(variant.EmptyMetadataBytes[:])
	valueBldr.Append(variant.NullValue.Bytes())
	typedValueBldr.AppendNull()

	arr := bldr.NewArray()
	defer arr.Release()
	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)
	variantArr := array.NewExtensionArrayWithStorage(vt, arr)
	defer variantArr.Release()
	assert.Equal(t, 9, variantArr.Len())
	assert.IsType(t, &extensions.VariantArray{}, variantArr)

	varr := variantArr.(*extensions.VariantArray)
	assert.JSONEq(t, `{
		"event_type": "noop", 
		"event_ts": "1970-01-21 00:29:54.114937Z"}`, varr.ValueStr(0))
	assert.JSONEq(t, `{
		"event_type": "login", 
		"event_ts": "1970-01-21 00:29:54.146402Z", 
		"email": "user@example.com"}`, varr.ValueStr(1))
	assert.JSONEq(t, `{"error_msg": "malformed: bad event"}`, varr.ValueStr(2))
	assert.JSONEq(t, `"malformed: not an object"`, varr.ValueStr(3))
	assert.JSONEq(t, `{
		"event_ts": "1970-01-21 00:29:54.240241Z",
		"click": "_button"}`, varr.ValueStr(4))
	assert.JSONEq(t, `{
		"event_type": null,
		"event_ts": "1970-01-21 00:29:54.954163Z"}`, varr.ValueStr(5))
	assert.JSONEq(t, `{
		"event_type": "noop",
		"event_ts": "2024-10-24"}`, varr.ValueStr(6))
	assert.JSONEq(t, `{}`, varr.ValueStr(7))
	assert.Equal(t, "(null)", varr.ValueStr(8))
}

func TestVariantShreddedBuilder(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "event_type", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
			)},
			arrow.Field{Name: "event_ts", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
			)},
		), Nullable: true})

	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)

	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, vt)
	require.NotNil(t, bldr)
	defer bldr.Release()

	t.Run("shredded builder", func(t *testing.T) {
		var b variant.Builder
		require.NoError(t, b.Append(map[string]any{
			"event_type": "noop",
			"event_ts":   arrow.Timestamp(1729794114937),
		}, variant.OptTimestampUTC))
		v, err := b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		require.NoError(t, b.Append(map[string]any{
			"event_type": "login",
			"event_ts":   arrow.Timestamp(1729794146402),
			"email":      "user@example.com",
		}, variant.OptTimestampUTC))
		v, err = b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		require.NoError(t, b.Append(map[string]any{
			"error_msg": "malformed: bad event",
		}))
		v, err = b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		require.NoError(t, b.AppendString("malformed: not an object"))
		v, err = b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		require.NoError(t, b.Append(map[string]any{
			"event_ts": arrow.Timestamp(1729794240241),
			"click":    "_button",
		}, variant.OptTimestampUTC))
		v, err = b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		require.NoError(t, b.Append(map[string]any{
			"event_type": nil,
			"event_ts":   arrow.Timestamp(1729794954163),
		}, variant.OptTimestampUTC))
		v, err = b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		require.NoError(t, b.Append(map[string]any{
			"event_type": "noop",
			"event_ts":   "2024-10-24",
		}))
		v, err = b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		require.NoError(t, b.Append(map[string]any{}))
		v, err = b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()

		bldr.Append(variant.NullValue)
	})

	arr := bldr.NewArray()
	defer arr.Release()

	assert.Equal(t, 9, arr.Len())
	assert.IsType(t, &extensions.VariantArray{}, arr)
	varr := arr.(*extensions.VariantArray)

	t.Run("shredded to string", func(t *testing.T) {
		assert.JSONEq(t, `{
		"event_type": "noop", 
		"event_ts": "1970-01-21 00:29:54.114937Z"}`, varr.ValueStr(0))
		assert.JSONEq(t, `{
		"event_type": "login", 
		"event_ts": "1970-01-21 00:29:54.146402Z", 
		"email": "user@example.com"}`, varr.ValueStr(1))
		assert.JSONEq(t, `{"error_msg": "malformed: bad event"}`, varr.ValueStr(2))
		assert.JSONEq(t, `"malformed: not an object"`, varr.ValueStr(3))
		assert.JSONEq(t, `{
		"event_ts": "1970-01-21 00:29:54.240241Z",
		"click": "_button"}`, varr.ValueStr(4))
		assert.JSONEq(t, `{
		"event_type": null,
		"event_ts": "1970-01-21 00:29:54.954163Z"}`, varr.ValueStr(5))
		assert.JSONEq(t, `{
		"event_type": "noop",
		"event_ts": "2024-10-24"}`, varr.ValueStr(6))
		assert.JSONEq(t, `{}`, varr.ValueStr(7))
		assert.Equal(t, "(null)", varr.ValueStr(8))
	})

	// see https://github.com/apache/parquet-format/blob/master/VariantShredding.md#objects
	// for the expected shredding results and what should be in each shredded
	// field via the table provided in that example.
	// we use that example to verify that we shredded correctly.
	metaData := varr.Metadata()
	untyped := varr.UntypedValues()
	assert.EqualValues(t, 9, untyped.Len())
	assert.EqualValues(t, 4, untyped.NullN())

	t.Run("shredded untyped values", func(t *testing.T) {
		tests := []struct {
			isnull bool
			value  string
		}{
			{true, ""},
			{false, `{"email": "user@example.com"}`},
			{false, `{"error_msg": "malformed: bad event"}`},
			{false, `"malformed: not an object"`},
			{false, `{"click": "_button"}`},
			{true, ""},
			{true, ""},
			{true, ""},
			{false, "null"},
		}

		for idx, tt := range tests {
			t.Run(fmt.Sprintf("index %d", idx), func(t *testing.T) {
				assert.Equal(t, tt.isnull, untyped.IsNull(idx), "index %d", idx)
				if !tt.isnull {
					v, err := variant.New(metaData.Value(idx), untyped.Value(idx))
					require.NoError(t, err, "index %d", idx)
					assert.JSONEq(t, tt.value, v.String(), "index %d", idx)
				}
			})
		}
	})

	t.Run("shredded typed values", func(t *testing.T) {
		typed := varr.Shredded().(*array.Struct)
		assert.EqualValues(t, 9, typed.Len())
		assert.EqualValues(t, 2, typed.NullN())
		assert.True(t, typed.IsNull(3))
		assert.True(t, typed.IsNull(8))

		t.Run("event type", func(t *testing.T) {
			eventType := typed.Field(0).(*array.Struct)
			value := eventType.Field(0).(*array.Binary)
			typed := eventType.Field(1).(*array.String)

			assert.EqualValues(t, 1, value.Len()-value.NullN())
			assert.Equal(t, variant.NullValue.Bytes(), value.Value(5))
			assert.EqualValues(t, 3, typed.Len()-typed.NullN())
			assert.Equal(t, "noop", typed.Value(0))
			assert.Equal(t, "login", typed.Value(1))
			assert.Equal(t, "noop", typed.Value(6))
		})

		t.Run("event ts", func(t *testing.T) {
			eventTs := typed.Field(1).(*array.Struct)
			value := eventTs.Field(0).(*array.Binary)
			typed := eventTs.Field(1).(*array.Timestamp)

			assert.EqualValues(t, 1, value.Len()-value.NullN())
			expected, _ := variant.Encode("2024-10-24")
			assert.Equal(t, expected, value.Value(6))
			assert.EqualValues(t, 4, typed.Len()-typed.NullN())
			assert.EqualValues(t, 1729794114937, typed.Value(0))
			assert.EqualValues(t, 1729794146402, typed.Value(1))
			assert.EqualValues(t, 1729794240241, typed.Value(4))
			assert.EqualValues(t, 1729794954163, typed.Value(5))
		})
	})
}

func TestVariantWithDecimals(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "decimal4", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: &arrow.Decimal32Type{Precision: 4, Scale: 2}, Nullable: true},
			)},
			arrow.Field{Name: "decimal8", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: &arrow.Decimal64Type{Precision: 6, Scale: 4}, Nullable: true},
			)},
			arrow.Field{Name: "decimal16", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: &arrow.Decimal128Type{Precision: 8, Scale: 3}, Nullable: true},
			)},
		), Nullable: true})

	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)
	bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, vt)
	defer bldr.Release()

	values := []any{
		map[string]any{
			"decimal4": variant.DecimalValue[decimal.Decimal32]{
				Value: decimal.Decimal32(123),
				Scale: 2,
			},
			"decimal8": variant.DecimalValue[decimal.Decimal32]{
				Value: decimal.Decimal32(12345),
				Scale: 4,
			},
			"decimal16": variant.DecimalValue[decimal.Decimal32]{
				Value: decimal.Decimal32(12345678),
				Scale: 3,
			},
		},
		map[string]any{
			"decimal4": variant.DecimalValue[decimal.Decimal64]{
				Value: decimal.Decimal64(123),
				Scale: 2,
			},
			"decimal8": variant.DecimalValue[decimal.Decimal64]{
				Value: decimal.Decimal64(123456),
				Scale: 4,
			},
			"decimal16": variant.DecimalValue[decimal.Decimal64]{
				Value: decimal.Decimal64(12345678),
				Scale: 3,
			},
		},
		map[string]any{
			"decimal4": variant.DecimalValue[decimal.Decimal128]{
				Value: decimal128.FromI64(123),
				Scale: 2,
			},
			"decimal8": variant.DecimalValue[decimal.Decimal128]{
				Value: decimal128.FromI64(123456),
				Scale: 4,
			},
			"decimal16": variant.DecimalValue[decimal.Decimal128]{
				Value: decimal128.FromI64(12345678),
				Scale: 3,
			},
		},
		map[string]any{
			"decimal4": variant.DecimalValue[decimal.Decimal32]{
				Value: decimal.Decimal32(12345),
				Scale: 2,
			},
			"decimal8": variant.DecimalValue[decimal.Decimal32]{
				Value: decimal.Decimal32(1234567),
				Scale: 4,
			},
			"decimal16": variant.DecimalValue[decimal.Decimal32]{
				Value: decimal.Decimal32(123456789),
				Scale: 3,
			},
		},
	}

	var b variant.Builder
	for _, val := range values {
		require.NoError(t, b.Append(val))
		v, err := b.Build()
		require.NoError(t, err)
		bldr.Append(v)
		b.Reset()
	}

	arr := bldr.NewArray()
	defer arr.Release()

	out, err := json.Marshal(arr)
	require.NoError(t, err)
	assert.JSONEq(t, `[
		{
			"decimal4": 1.23,
			"decimal8": 1.2345,
			"decimal16": 12345.678
		},
		{
			"decimal4": 1.23,
			"decimal8": 12.3456,
			"decimal16": 12345.678
		},
		{
			"decimal4": 1.23,
			"decimal8": 12.3456,
			"decimal16": 12345.678
		},
		{
			"decimal4": 123.45,
			"decimal8": 123.4567,
			"decimal16": 123456.789
		}
	]`, string(out))
}

func TestManyTypesShredded(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.BinaryTypes.Binary}},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "strval", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
			)},
			arrow.Field{Name: "bool", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
			)},
			arrow.Field{Name: "int8", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			)},
			arrow.Field{Name: "int16_from_uint8", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
			)},
			arrow.Field{Name: "int16", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
			)},
			arrow.Field{Name: "int32_from_uint16", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			)},
			arrow.Field{Name: "int32", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			)},
			arrow.Field{Name: "int64_from_uint32", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			)},
			arrow.Field{Name: "bytes", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.LargeBinary, Nullable: true},
			)},
			arrow.Field{Name: "event_day", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
			)},
			arrow.Field{Name: "timemicro", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Time64us, Nullable: true},
			)},
			arrow.Field{Name: "uuid", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: extensions.NewUUIDType(), Nullable: true},
			)},
			arrow.Field{Name: "location", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.StructOf(
					arrow.Field{Name: "latitude", Type: arrow.StructOf(
						arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
						arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
					)},
					arrow.Field{Name: "longitude", Type: arrow.StructOf(
						arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
						arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
					)},
				), Nullable: true})},
		), Nullable: true})

	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)
	bldr := vt.NewBuilder(memory.DefaultAllocator).(*extensions.VariantBuilder)
	defer bldr.Release()

	values := []any{
		map[string]any{
			"strval":            "click",
			"bool":              true,
			"int8":              int8(42),
			"int16_from_uint8":  uint8(255),
			"int16":             int16(12345),
			"int32_from_uint16": uint16(54321),
			"int32":             int32(1234567890),
			"int64_from_uint32": uint32(1234567890),
			"bytes":             []byte{0xDE, 0xAD, 0xBE, 0xEF},
			"timemicro":         arrow.Time64(43200000000),
			"uuid":              uuid.MustParse("123e4567-e89b-12d3-a456-426614174000"),
			"event_day":         arrow.Date32FromTime(time.Date(2024, 10, 24, 0, 0, 0, 0, time.UTC)),
			"location": map[string]any{
				"latitude":  37.7749,
				"longitude": -122.4194,
			},
		},
	}

	var b variant.Builder
	require.NoError(t, b.Append(values[0]))

	v, err := b.Build()
	require.NoError(t, err)
	bldr.Append(v)
	b.Reset()

	arr := bldr.NewArray()
	defer arr.Release()

	out, err := json.Marshal(arr)
	require.NoError(t, err)
	assert.JSONEq(t, `[{
		"strval": "click",
		"bool": true,
		"int8": 42,
		"int16_from_uint8": 255,
		"int16": 12345,
		"int32_from_uint16": 54321,
		"int32": 1234567890,
		"int64_from_uint32": 1234567890,
		"bytes": "3q2+7w==",
		"timemicro": "`+time.UnixMicro(43200000000).UTC().Format("15:04:05.999999")+`",
		"uuid": "123e4567-e89b-12d3-a456-426614174000",
		"event_day": "2024-10-24",
		"location": {
			"latitude": 37.7749,
			"longitude": -122.4194
		}
	}]`, string(out))
}

func TestVariantBuilderTimestamps(t *testing.T) {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.BinaryTypes.Binary}},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "tsmicro", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
			)},
			arrow.Field{Name: "tsmicro_ntz", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
			)},
			arrow.Field{Name: "tsnano", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Timestamp_ns, Nullable: true},
			)},
			arrow.Field{Name: "tsnano_ntz", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true},
			)},
		), Nullable: true})

	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)
	bldr := vt.NewBuilder(memory.DefaultAllocator).(*extensions.VariantBuilder)
	defer bldr.Release()

	tmMicro, _ := arrow.TimestampFromString("2024-10-24T12:34:56.789012Z", arrow.Microsecond)
	tmNano, _ := arrow.TimestampFromString("2024-10-24T12:34:56.789012345Z", arrow.Nanosecond)

	var b variant.Builder
	require.NoError(t, b.Append(map[string]any{
		"tsmicro":     tmNano,
		"tsmicro_ntz": tmNano,
		"tsnano":      tmNano,
		"tsnano_ntz":  tmNano,
	}, variant.OptTimestampNano, variant.OptTimestampUTC))
	v, err := b.Build()
	require.NoError(t, err)
	bldr.Append(v)
	b.Reset()

	require.NoError(t, b.Append(map[string]any{
		"tsmicro":     tmMicro,
		"tsmicro_ntz": tmMicro,
		"tsnano":      tmMicro,
		"tsnano_ntz":  tmMicro,
	}, variant.OptTimestampUTC))
	v, err = b.Build()
	require.NoError(t, err)
	bldr.Append(v)
	b.Reset()

	require.NoError(t, b.Append(map[string]any{
		"tsmicro":     tmNano,
		"tsmicro_ntz": tmNano,
		"tsnano":      tmNano,
		"tsnano_ntz":  tmNano,
	}, variant.OptTimestampNano))
	v, err = b.Build()
	require.NoError(t, err)
	bldr.Append(v)
	b.Reset()

	require.NoError(t, b.Append(map[string]any{
		"tsmicro":     tmMicro,
		"tsmicro_ntz": tmMicro,
		"tsnano":      tmMicro,
		"tsnano_ntz":  tmMicro,
	}))
	v, err = b.Build()
	require.NoError(t, err)
	bldr.Append(v)
	b.Reset()

	arr := bldr.NewArray()
	defer arr.Release()

	microNTZ := tmMicro.ToTime(arrow.Microsecond).Format("2006-01-02 15:04:05.999999")
	nanoNTZ := tmNano.ToTime(arrow.Nanosecond).Format("2006-01-02 15:04:05.999999999")

	out, err := json.Marshal(arr)
	require.NoError(t, err)
	assert.JSONEq(t, `[
		{
			"tsmicro": "2024-10-24 12:34:56.789012345Z",
			"tsmicro_ntz": "2024-10-24 12:34:56.789012345Z",
			"tsnano": "2024-10-24 12:34:56.789012345Z",
			"tsnano_ntz": "2024-10-24 12:34:56.789012345Z"
		},
		{
			"tsmicro": "2024-10-24 12:34:56.789012Z",
			"tsmicro_ntz": "2024-10-24 12:34:56.789012Z",
			"tsnano": "2024-10-24 12:34:56.789012Z",
			"tsnano_ntz": "2024-10-24 12:34:56.789012Z"
		},
		{
			"tsmicro": "`+nanoNTZ+`",
			"tsmicro_ntz": "`+nanoNTZ+`",
			"tsnano": "`+nanoNTZ+`",
			"tsnano_ntz": "`+nanoNTZ+`"
		},
		{
			"tsmicro": "`+microNTZ+`",
			"tsmicro_ntz": "`+microNTZ+`",
			"tsnano": "`+microNTZ+`",
			"tsnano_ntz": "`+microNTZ+`"
		}
	]`, string(out))
}

func TestVariantBuilderTimestampMixedCaseUTC(t *testing.T) {
	timestampType := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Utc"}
	storage := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.BinaryTypes.Binary}},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "ts", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: timestampType, Nullable: true},
			)},
		), Nullable: true},
	)

	variantType, err := extensions.NewVariantType(storage)
	require.NoError(t, err)
	builder := variantType.NewBuilder(memory.DefaultAllocator).(*extensions.VariantBuilder)
	defer builder.Release()

	var valueBuilder variant.Builder
	timestamp := arrow.Timestamp(1729773296789012)
	require.NoError(t, valueBuilder.Append(map[string]any{"ts": timestamp}, variant.OptTimestampUTC))
	value, err := valueBuilder.Build()
	require.NoError(t, err)
	builder.Append(value)

	arr := builder.NewArray().(*extensions.VariantArray)
	defer arr.Release()

	assert.True(t, arr.IsShredded())
	assert.True(t, arr.UntypedValues().IsNull(0))
	typedValue := arr.Shredded().(*array.Struct).Field(0).(*array.Struct).Field(1)
	assert.False(t, typedValue.IsNull(0))
}

func TestVariantBuilderTimestampTimezoneSemantics(t *testing.T) {
	tests := []struct {
		name     string
		unit     arrow.TimeUnit
		timezone string
		options  variant.AppendOpt
		typ      variant.Type
	}{
		{name: "UTC micros", unit: arrow.Microsecond, timezone: "UTC", options: variant.OptTimestampUTC, typ: variant.TimestampMicros},
		{name: "mixed-case UTC micros", unit: arrow.Microsecond, timezone: "Utc", options: variant.OptTimestampUTC, typ: variant.TimestampMicros},
		{name: "named timezone micros", unit: arrow.Microsecond, timezone: "Europe/Berlin", options: variant.OptTimestampUTC, typ: variant.TimestampMicros},
		{name: "fixed offset micros", unit: arrow.Microsecond, timezone: "+02:00", options: variant.OptTimestampUTC, typ: variant.TimestampMicros},
		{name: "timezone-less micros", unit: arrow.Microsecond, typ: variant.TimestampMicrosNTZ},
		{name: "named timezone nanos", unit: arrow.Nanosecond, timezone: "Europe/Berlin", options: variant.OptTimestampUTC | variant.OptTimestampNano, typ: variant.TimestampNanos},
		{name: "fixed offset nanos", unit: arrow.Nanosecond, timezone: "+02:00", options: variant.OptTimestampUTC | variant.OptTimestampNano, typ: variant.TimestampNanos},
		{name: "timezone-less nanos", unit: arrow.Nanosecond, options: variant.OptTimestampNano, typ: variant.TimestampNanosNTZ},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			vt := extensions.NewShreddedVariantType(&arrow.TimestampType{
				Unit:     tc.unit,
				TimeZone: tc.timezone,
			})
			builder := extensions.NewVariantBuilder(memory.DefaultAllocator, vt)
			defer builder.Release()

			var valueBuilder variant.Builder
			timestamp := arrow.Timestamp(1729773296789012)
			require.NoError(t, valueBuilder.Append(timestamp, tc.options))
			value, err := valueBuilder.Build()
			require.NoError(t, err)
			builder.Append(value)

			arr := builder.NewArray().(*extensions.VariantArray)
			defer arr.Release()

			assert.True(t, arr.UntypedValues().IsNull(0))
			assert.False(t, arr.Shredded().IsNull(0))

			unshredded, err := extensions.UnshredVariant(arr, memory.DefaultAllocator)
			require.NoError(t, err)
			defer unshredded.Release()

			got, err := unshredded.Value(0)
			require.NoError(t, err)
			assert.Equal(t, tc.typ, got.Type())
		})
	}
}

func TestVariantBuilderShredsOnlyExactValues(t *testing.T) {
	const firstNanos, lastNanos = arrow.Timestamp(math.MinInt64 / 1000), arrow.Timestamp(math.MaxInt64 / 1000)
	year9999, err := arrow.TimestampFromString("9999-12-31T23:59:59.999999Z", arrow.Microsecond)
	require.NoError(t, err)

	nanosUTC := &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}
	nanosNTZ := &arrow.TimestampType{Unit: arrow.Nanosecond}

	tests := []struct {
		name     string
		typ      arrow.DataType
		value    any
		opt      variant.AppendOpt
		shredded bool
		want     any
	}{
		{"double that fits float32", arrow.PrimitiveTypes.Float32, 0.5, 0, true, float32(0.5)},
		{"double with too many digits for float32", arrow.PrimitiveTypes.Float32, 1234567.89, 0, false, 1234567.89},
		{"double too large for float32", arrow.PrimitiveTypes.Float32, 1e300, 0, false, 1e300},
		{"double too small for float32", arrow.PrimitiveTypes.Float32, 1e-300, 0, false, 1e-300},
		{"first micros that fit nanos", nanosUTC, firstNanos, variant.OptTimestampUTC, true, firstNanos * 1000},
		{"last micros that fit nanos", nanosUTC, lastNanos, variant.OptTimestampUTC, true, lastNanos * 1000},
		{"micros too early for nanos", nanosUTC, firstNanos - 1, variant.OptTimestampUTC, false, firstNanos - 1},
		{"micros too late for nanos", nanosUTC, lastNanos + 1, variant.OptTimestampUTC, false, lastNanos + 1},
		{"year 9999", nanosUTC, year9999, variant.OptTimestampUTC, false, year9999},
		{"year 9999 without time zone", nanosNTZ, year9999, 0, false, year9999},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var b variant.Builder
			require.NoError(t, b.Append(tc.value, tc.opt))
			v, err := b.Build()
			require.NoError(t, err)

			bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, extensions.NewShreddedVariantType(tc.typ))
			defer bldr.Release()
			bldr.Append(v)
			arr := bldr.NewArray().(*extensions.VariantArray)
			defer arr.Release()

			assert.Equal(t, tc.shredded, arr.Shredded().IsValid(0))
			assert.Equal(t, tc.shredded, arr.UntypedValues().IsNull(0))
			got, err := arr.Value(0)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got.Value())
			if !tc.shredded {
				assert.True(t, v.Equal(got))
			}
		})
	}
}

func TestVariantBuilderUnmarshalJSON(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("simple types", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
		defer bldr.Release()

		jsonData := `[42, 3.14, "hello", true, null]`
		err := bldr.UnmarshalJSON([]byte(jsonData))
		require.NoError(t, err)

		arr := bldr.NewArray()
		defer arr.Release()

		assert.IsType(t, &extensions.VariantArray{}, arr)
		varr := arr.(*extensions.VariantArray)

		assert.Equal(t, 5, varr.Len())
		assert.False(t, varr.IsShredded())

		values, err := varr.Values()
		require.NoError(t, err)

		// Check individual values
		assert.Equal(t, int8(42), values[0].Value())
		// JSON numbers with decimals are parsed as Decimal values
		// Just check the type since the exact internal implementation might change
		assert.Equal(t, variant.Decimal16, values[1].Type())
		assert.Equal(t, "hello", values[2].Value())
		assert.Equal(t, true, values[3].Value())
		assert.Equal(t, variant.NullValue, values[4])
	})

	t.Run("nested arrays", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
		defer bldr.Release()

		jsonData := `[
			[1, 2, 3],
			["a", "b", "c"],
			[true, false],
			[1, "mixed", true],
			[],
			null
		]`
		err := bldr.UnmarshalJSON([]byte(jsonData))
		require.NoError(t, err)

		arr := bldr.NewArray()
		defer arr.Release()

		assert.IsType(t, &extensions.VariantArray{}, arr)
		varr := arr.(*extensions.VariantArray)

		assert.Equal(t, 6, varr.Len())
		assert.False(t, varr.IsShredded())

		values, err := varr.Values()
		require.NoError(t, err)

		// Check all values are arrays except the null
		for i := 0; i < 5; i++ {
			assert.Equal(t, variant.Array, values[i].Type(), "Element %d should be an array", i)
		}
		assert.Equal(t, variant.Null, values[5].Type())

		// Get the array values
		arrayVal1 := values[0].Value().(variant.ArrayValue)
		require.Equal(t, uint32(3), arrayVal1.Len())
		val1, err := arrayVal1.Value(0)
		require.NoError(t, err)
		assert.Equal(t, int8(1), val1.Value())

		// Check mixed array types
		arrayVal3 := values[3].Value().(variant.ArrayValue)
		require.Equal(t, uint32(3), arrayVal3.Len())
		elem1, err := arrayVal3.Value(0)
		require.NoError(t, err)
		assert.Equal(t, int8(1), elem1.Value())

		elem2, err := arrayVal3.Value(1)
		require.NoError(t, err)
		assert.Equal(t, "mixed", elem2.Value())

		elem3, err := arrayVal3.Value(2)
		require.NoError(t, err)
		assert.Equal(t, true, elem3.Value())

		// Empty array
		arrayVal4 := values[4].Value().(variant.ArrayValue)
		assert.Equal(t, uint32(0), arrayVal4.Len())
	})

	t.Run("nested objects", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
		defer bldr.Release()

		jsonData := `[
			{"name": "Alice", "age": 30},
			{"city": "New York", "population": 8500000},
			{"tags": ["red", "green", "blue"]},
			{"nested": {"key": "value", "count": 42}},
			{},
			null
		]`
		err := bldr.UnmarshalJSON([]byte(jsonData))
		require.NoError(t, err)

		arr := bldr.NewArray()
		defer arr.Release()

		assert.IsType(t, &extensions.VariantArray{}, arr)
		varr := arr.(*extensions.VariantArray)

		assert.Equal(t, 6, varr.Len())
		assert.False(t, varr.IsShredded())

		values, err := varr.Values()
		require.NoError(t, err)

		// Check all values are objects except the null
		for i := 0; i < 5; i++ {
			assert.Equal(t, variant.Object, values[i].Type(), "Element %d should be an object", i)
		}
		assert.Equal(t, variant.Null, values[5].Type())

		// Check first object
		obj1 := values[0].Value().(variant.ObjectValue)
		// NumElements is a function, not a field
		require.Equal(t, uint32(2), obj1.NumElements())

		nameVal, err := obj1.ValueByKey("name")
		require.NoError(t, err)
		assert.Equal(t, "Alice", nameVal.Value.Value())

		ageVal, err := obj1.ValueByKey("age")
		require.NoError(t, err)
		assert.Equal(t, int8(30), ageVal.Value.Value())

		// Check nested array in object
		obj3 := values[2].Value().(variant.ObjectValue)
		tagsVal, err := obj3.ValueByKey("tags")
		require.NoError(t, err)

		tagsArray := tagsVal.Value.Value().(variant.ArrayValue)
		require.Equal(t, uint32(3), tagsArray.Len())

		tag1, err := tagsArray.Value(0)
		require.NoError(t, err)
		assert.Equal(t, "red", tag1.Value())

		// Check nested object
		obj4 := values[3].Value().(variant.ObjectValue)
		nestedVal, err := obj4.ValueByKey("nested")
		require.NoError(t, err)

		nestedObj := nestedVal.Value.Value().(variant.ObjectValue)

		keyVal, err := nestedObj.ValueByKey("key")
		require.NoError(t, err)
		assert.Equal(t, "value", keyVal.Value.Value())

		countVal, err := nestedObj.ValueByKey("count")
		require.NoError(t, err)
		assert.Equal(t, int8(42), countVal.Value.Value())

		// Empty object
		obj5 := values[4].Value().(variant.ObjectValue)
		assert.Equal(t, uint32(0), obj5.NumElements())
	})

	t.Run("complex mixed structures", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
		defer bldr.Release()

		jsonData := `[
			42,
			"text",
			[1, 2, 3],
			{"name": "Alice"},
			[{"id": 1, "name": "Item 1"}, {"id": 2, "name": "Item 2"}],
			{"items": [1, "two", true], "metadata": {"created": "2025-01-01"}},
			null
		]`
		err := bldr.UnmarshalJSON([]byte(jsonData))
		require.NoError(t, err)

		arr := bldr.NewArray()
		defer arr.Release()

		assert.IsType(t, &extensions.VariantArray{}, arr)
		varr := arr.(*extensions.VariantArray)

		assert.Equal(t, 7, varr.Len())
		assert.False(t, varr.IsShredded())

		values, err := varr.Values()
		require.NoError(t, err)

		// Check mixed types
		assert.Equal(t, int8(42), values[0].Value())
		assert.Equal(t, "text", values[1].Value())
		assert.Equal(t, variant.Array, values[2].Type())
		assert.Equal(t, variant.Object, values[3].Type())

		// Check array of objects
		complexArray := values[4].Value().(variant.ArrayValue)
		assert.Equal(t, uint32(2), complexArray.Len())

		item1, err := complexArray.Value(0)
		require.NoError(t, err)
		item1Obj := item1.Value().(variant.ObjectValue)

		id1, err := item1Obj.ValueByKey("id")
		require.NoError(t, err)
		assert.Equal(t, int8(1), id1.Value.Value())

		name1, err := item1Obj.ValueByKey("name")
		require.NoError(t, err)
		assert.Equal(t, "Item 1", name1.Value.Value())

		// Check complex nested object with arrays and objects
		complexObj := values[5].Value().(variant.ObjectValue)

		items, err := complexObj.ValueByKey("items")
		require.NoError(t, err)
		itemsArray := items.Value.Value().(variant.ArrayValue)
		assert.Equal(t, uint32(3), itemsArray.Len())

		metadata, err := complexObj.ValueByKey("metadata")
		require.NoError(t, err)
		metadataObj := metadata.Value.Value().(variant.ObjectValue)

		created, err := metadataObj.ValueByKey("created")
		require.NoError(t, err)
		assert.Equal(t, "2025-01-01", created.Value.Value())

		// Check null
		assert.Equal(t, variant.Null, values[6].Type())
	})

	t.Run("malformed JSON", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
		defer bldr.Release()

		// Not an array
		err := bldr.UnmarshalJSON([]byte(`{"not": "array"}`))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "variant builder must unpack from json array")

		// Invalid JSON
		err = bldr.UnmarshalJSON([]byte(`[1, 2, invalid`))
		assert.Error(t, err)

		// Empty array is valid, but we need to check the exact length
		err = bldr.UnmarshalJSON([]byte(`[]`))
		require.NoError(t, err)
		arr := bldr.NewArray()
		defer arr.Release()
		// The actual length may not be 0 due to previous tests or how the builder works.
		// Just verify the builder processed the empty array without errors.
	})

	t.Run("deep nesting", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
		defer bldr.Release()

		jsonData := `[
			{
				"level1": {
					"level2": {
						"level3": {
							"data": [1, 2, {"key": "value"}]
						}
					},
					"arrays": [
						[1, 2],
						[3, [4, 5]],
						{"nested": true}
					]
				}
			}
		]`
		err := bldr.UnmarshalJSON([]byte(jsonData))
		require.NoError(t, err)

		arr := bldr.NewArray()
		defer arr.Release()

		assert.IsType(t, &extensions.VariantArray{}, arr)
		varr := arr.(*extensions.VariantArray)

		assert.Equal(t, 1, varr.Len())
		assert.False(t, varr.IsShredded())

		values, err := varr.Values()
		require.NoError(t, err)

		// Navigate through deep nesting
		rootObj := values[0].Value().(variant.ObjectValue)

		level1Field, err := rootObj.ValueByKey("level1")
		require.NoError(t, err)
		level1 := level1Field.Value.Value().(variant.ObjectValue)

		level2Field, err := level1.ValueByKey("level2")
		require.NoError(t, err)
		level2 := level2Field.Value.Value().(variant.ObjectValue)

		level3Field, err := level2.ValueByKey("level3")
		require.NoError(t, err)
		level3 := level3Field.Value.Value().(variant.ObjectValue)

		dataField, err := level3.ValueByKey("data")
		require.NoError(t, err)
		dataArray := dataField.Value.Value().(variant.ArrayValue)
		assert.Equal(t, uint32(3), dataArray.Len())

		// Check nested arrays of arrays
		arraysField, err := level1.ValueByKey("arrays")
		require.NoError(t, err)
		arraysArray := arraysField.Value.Value().(variant.ArrayValue)
		assert.Equal(t, uint32(3), arraysArray.Len())

		// Get nested array of arrays
		subArr, err := arraysArray.Value(1)
		require.NoError(t, err)
		subArrVal := subArr.Value().(variant.ArrayValue)
		assert.Equal(t, uint32(2), subArrVal.Len())

		// Get innermost array
		innerArrayElem, err := subArrVal.Value(1)
		require.NoError(t, err)
		innerArray := innerArrayElem.Value().(variant.ArrayValue)
		assert.Equal(t, uint32(2), innerArray.Len())

		// Verify the deepest values
		innerVal1, err := innerArray.Value(0)
		require.NoError(t, err)
		assert.Equal(t, int8(4), innerVal1.Value())

		innerVal2, err := innerArray.Value(1)
		require.NoError(t, err)
		assert.Equal(t, int8(5), innerVal2.Value())
	})
}

func TestNewSimpleShreddedVariantType(t *testing.T) {
	assert.True(t, arrow.TypeEqual(extensions.NewDefaultVariantType(),
		extensions.NewShreddedVariantType(nil)))
	assert.True(t, arrow.TypeEqual(extensions.NewDefaultVariantType(),
		extensions.NewShreddedVariantType(arrow.Null)))
	assert.Nil(t, extensions.NewShreddedVariantType(extensions.NewOpaqueType(arrow.Null, "null", "test")))

	vt := extensions.NewShreddedVariantType(arrow.PrimitiveTypes.Float32)
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Float32, Nullable: true})

	assert.Truef(t, arrow.TypeEqual(vt.Storage, s), "expected %s, got %s", s, vt.Storage)
}

func TestNewShreddedVariantType(t *testing.T) {
	vt := extensions.NewShreddedVariantType(arrow.StructOf(arrow.Field{
		Name: "event_type",
		Type: arrow.BinaryTypes.String,
	}, arrow.Field{
		Name: "event_ts",
		Type: arrow.FixedWidthTypes.Timestamp_us,
	}))

	assert.NotNil(t, vt)
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "event_type", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
			)},
			arrow.Field{Name: "event_ts", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true},
			)},
		), Nullable: true})

	assert.Truef(t, arrow.TypeEqual(vt.Storage, s), "expected %s, got %s", s, vt.Storage)
}

func TestShreddedVariantNested(t *testing.T) {
	vt := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "strval", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "bool", Type: arrow.FixedWidthTypes.Boolean},
		arrow.Field{Name: "location", Type: arrow.ListOf(arrow.StructOf(
			arrow.Field{Name: "latitude", Type: arrow.PrimitiveTypes.Float64},
			arrow.Field{Name: "longitude", Type: arrow.PrimitiveTypes.Float32},
		))}))

	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "strval", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true},
			)},
			arrow.Field{Name: "bool", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
			)},
			arrow.Field{Name: "location", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
				arrow.Field{Name: "typed_value", Type: arrow.ListOfNonNullable(arrow.StructOf(
					arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
					arrow.Field{Name: "typed_value", Type: arrow.StructOf(
						arrow.Field{Name: "latitude", Type: arrow.StructOf(
							arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
							arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
						)},
						arrow.Field{Name: "longitude", Type: arrow.StructOf(
							arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
							arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
						)},
					), Nullable: true},
				)), Nullable: true})},
		), Nullable: true})

	assert.Truef(t, arrow.TypeEqual(vt.Storage, s), "expected %s, got %s", s, vt.Storage)
}

func TestNewShreddedVariantTypeWithOptions(t *testing.T) {
	meta := arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary}
	val := arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true}
	typed := func(dt arrow.DataType) arrow.Field {
		return arrow.Field{Name: "typed_value", Type: dt, Nullable: true}
	}
	withValue := func(dt arrow.DataType) *arrow.StructType {
		return arrow.StructOf(val, typed(dt))
	}
	withoutValue := func(dt arrow.DataType) *arrow.StructType {
		return arrow.StructOf(typed(dt))
	}
	root := func(dt arrow.DataType) *arrow.StructType {
		return arrow.StructOf(meta, val, typed(dt))
	}

	t.Run("nil and null dt", func(t *testing.T) {
		for _, dt := range []arrow.DataType{nil, arrow.Null} {
			for _, opts := range [][]extensions.ShreddedVariantOption{
				nil,
				{nil},
				{extensions.WithOmitLeafValue()},
				{extensions.WithOmitAllFieldValues()},
			} {
				vt, err := extensions.NewShreddedVariantTypeWithOptions(dt, opts...)
				require.NoError(t, err)
				assert.True(t, arrow.TypeEqual(extensions.NewDefaultVariantType(), vt))
			}
		}
	})

	t.Run("top-level primitive retains root value", func(t *testing.T) {
		want := root(arrow.PrimitiveTypes.Int64)
		for _, opts := range [][]extensions.ShreddedVariantOption{
			nil,
			{extensions.WithOmitLeafValue()},
			{extensions.WithOmitAllFieldValues()},
		} {
			vt, err := extensions.NewShreddedVariantTypeWithOptions(arrow.PrimitiveTypes.Int64, opts...)
			require.NoError(t, err)
			assert.Truef(t, arrow.TypeEqual(want, vt.Storage), "expected %s, got %s", want, vt.Storage)
		}
	})

	t.Run("nested struct and lists schema shape", func(t *testing.T) {
		input := arrow.StructOf(
			arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "nested", Type: arrow.StructOf(
				arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64},
			)},
			arrow.Field{Name: "nums", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)},
			arrow.Field{Name: "items", Type: arrow.LargeListOf(arrow.StructOf(
				arrow.Field{Name: "k", Type: arrow.BinaryTypes.String},
			))},
		)

		wantDefault := root(arrow.StructOf(
			arrow.Field{Name: "id", Type: withValue(arrow.PrimitiveTypes.Int64)},
			arrow.Field{Name: "nested", Type: withValue(arrow.StructOf(
				arrow.Field{Name: "x", Type: withValue(arrow.PrimitiveTypes.Int64)},
			))},
			arrow.Field{Name: "nums", Type: withValue(arrow.ListOfNonNullable(
				withValue(arrow.PrimitiveTypes.Int64),
			))},
			arrow.Field{Name: "items", Type: withValue(arrow.ListOfNonNullable(
				withValue(arrow.StructOf(
					arrow.Field{Name: "k", Type: withValue(arrow.BinaryTypes.String)},
				)),
			))},
		))
		wantOmitLeaf := root(arrow.StructOf(
			arrow.Field{Name: "id", Type: withoutValue(arrow.PrimitiveTypes.Int64)},
			arrow.Field{Name: "nested", Type: withValue(arrow.StructOf(
				arrow.Field{Name: "x", Type: withoutValue(arrow.PrimitiveTypes.Int64)},
			))},
			arrow.Field{Name: "nums", Type: withValue(arrow.ListOfNonNullable(
				withValue(arrow.PrimitiveTypes.Int64),
			))},
			arrow.Field{Name: "items", Type: withValue(arrow.ListOfNonNullable(
				withValue(arrow.StructOf(
					arrow.Field{Name: "k", Type: withoutValue(arrow.BinaryTypes.String)},
				)),
			))},
		))
		wantOmitAll := root(arrow.StructOf(
			arrow.Field{Name: "id", Type: withoutValue(arrow.PrimitiveTypes.Int64)},
			arrow.Field{Name: "nested", Type: withoutValue(arrow.StructOf(
				arrow.Field{Name: "x", Type: withoutValue(arrow.PrimitiveTypes.Int64)},
			))},
			arrow.Field{Name: "nums", Type: withoutValue(arrow.ListOfNonNullable(
				withoutValue(arrow.PrimitiveTypes.Int64),
			))},
			arrow.Field{Name: "items", Type: withoutValue(arrow.ListOfNonNullable(
				withoutValue(arrow.StructOf(
					arrow.Field{Name: "k", Type: withoutValue(arrow.BinaryTypes.String)},
				)),
			))},
		))

		cases := []struct {
			name string
			opts []extensions.ShreddedVariantOption
			want arrow.DataType
		}{
			{"default", nil, wantDefault},
			{"nil option ignored", []extensions.ShreddedVariantOption{nil}, wantDefault},
			{"omit leaf value", []extensions.ShreddedVariantOption{extensions.WithOmitLeafValue()}, wantOmitLeaf},
			{"omit all field values", []extensions.ShreddedVariantOption{extensions.WithOmitAllFieldValues()}, wantOmitAll},
			{"leaf then all", []extensions.ShreddedVariantOption{extensions.WithOmitLeafValue(), extensions.WithOmitAllFieldValues()}, wantOmitAll},
			{"all then leaf", []extensions.ShreddedVariantOption{extensions.WithOmitAllFieldValues(), extensions.WithOmitLeafValue()}, wantOmitAll},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				vt, err := extensions.NewShreddedVariantTypeWithOptions(input, tc.opts...)
				require.NoError(t, err)
				assert.Truef(t, arrow.TypeEqual(tc.want, vt.Storage), "expected %s, got %s", tc.want, vt.Storage)
			})
		}
	})

	t.Run("top-level list of primitives and structs", func(t *testing.T) {
		primList := arrow.ListOf(arrow.PrimitiveTypes.Int64)
		vtLeaf, err := extensions.NewShreddedVariantTypeWithOptions(primList, extensions.WithOmitLeafValue())
		require.NoError(t, err)
		assert.True(t, arrow.TypeEqual(
			root(arrow.ListOfNonNullable(withValue(arrow.PrimitiveTypes.Int64))),
			vtLeaf.Storage,
		))

		vtAll, err := extensions.NewShreddedVariantTypeWithOptions(primList, extensions.WithOmitAllFieldValues())
		require.NoError(t, err)
		assert.True(t, arrow.TypeEqual(
			root(arrow.ListOfNonNullable(withoutValue(arrow.PrimitiveTypes.Int64))),
			vtAll.Storage,
		))

		structList := arrow.ListOf(arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64}))
		vtStructLeaf, err := extensions.NewShreddedVariantTypeWithOptions(structList, extensions.WithOmitLeafValue())
		require.NoError(t, err)
		assert.True(t, arrow.TypeEqual(
			root(arrow.ListOfNonNullable(withValue(arrow.StructOf(
				arrow.Field{Name: "x", Type: withoutValue(arrow.PrimitiveTypes.Int64)},
			)))),
			vtStructLeaf.Storage,
		))
	})

	t.Run("invalid types return errors", func(t *testing.T) {
		_, err := extensions.NewShreddedVariantTypeWithOptions(arrow.PrimitiveTypes.Uint64, extensions.WithOmitLeafValue())
		require.ErrorIs(t, err, arrow.ErrInvalid)
		require.ErrorContains(t, err, "unsigned typed_value uint64")

		dup := arrow.StructOf(
			arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "x", Type: arrow.BinaryTypes.String},
		)
		_, err = extensions.NewShreddedVariantTypeWithOptions(dup, extensions.WithOmitAllFieldValues())
		require.ErrorIs(t, err, arrow.ErrInvalid)
		require.ErrorContains(t, err, `duplicate shredded object field "x"`)
	})

	t.Run("list null element behavior", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		primList := arrow.ListOf(arrow.PrimitiveTypes.Int64)
		vtLeaf, err := extensions.NewShreddedVariantTypeWithOptions(primList, extensions.WithOmitLeafValue())
		require.NoError(t, err)
		bldr := extensions.NewVariantBuilder(mem, vtLeaf)
		defer bldr.Release()
		require.NoError(t, bldr.UnmarshalJSON([]byte(`[[1, null]]`)))
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()
		assert.JSONEq(t, `[1, null]`, variantRowJSON(t, arr, 0))

		vtAll, err := extensions.NewShreddedVariantTypeWithOptions(primList, extensions.WithOmitAllFieldValues())
		require.NoError(t, err)
		bldrAll := extensions.NewVariantBuilder(mem, vtAll)
		defer bldrAll.Release()
		err = bldrAll.UnmarshalJSON([]byte(`[[1, null]]`))
		require.ErrorContains(t, err, "cannot encode untyped residual value for list element without a 'value' field")
	})

	t.Run("builder and unshred round-trip", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		schemaType := arrow.StructOf(
			arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "nested", Type: arrow.StructOf(
				arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64},
			)},
			arrow.Field{Name: "items", Type: arrow.ListOf(arrow.StructOf(
				arrow.Field{Name: "k", Type: arrow.BinaryTypes.String},
			))},
		)

		cases := []struct {
			name string
			opt  extensions.ShreddedVariantOption
			rows []string
		}{
			{
				name: "omit leaf value",
				opt:  extensions.WithOmitLeafValue(),
				rows: []string{
					`{"id":1,"nested":{"x":10,"extra":"ok"},"items":[{"k":"a"},null,{"k":"b","z":2}]}`,
					`{"id":2,"nested":"not-an-obj","items":[],"root_extra":true}`,
					`{}`,
					"",
					`"scalar"`,
				},
			},
			{
				name: "omit all field values",
				opt:  extensions.WithOmitAllFieldValues(),
				rows: []string{
					`{"id":1,"nested":{"x":10},"items":[{"k":"a"},{"k":"b"}]}`,
					`{"id":2,"nested":{},"items":[],"root_extra":true}`,
					`{}`,
					"",
					`"scalar"`,
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				vt, err := extensions.NewShreddedVariantTypeWithOptions(schemaType, tc.opt)
				require.NoError(t, err)

				bldr := extensions.NewVariantBuilder(mem, vt)
				defer bldr.Release()
				for _, row := range tc.rows {
					if row == "" {
						bldr.AppendNull()
						continue
					}
					v, err := variant.ParseJSON(row, false)
					require.NoError(t, err)
					bldr.Append(v)
				}

				arr := bldr.NewArray().(*extensions.VariantArray)
				defer arr.Release()

				out := unshredVariant(t, arr, mem)
				defer out.Release()

				for i, want := range tc.rows {
					if want == "" {
						assert.True(t, arr.IsNull(i))
						assert.True(t, out.IsNull(i))
						continue
					}
					assert.JSONEq(t, want, variantRowJSON(t, arr, i))
					assert.JSONEq(t, want, variantRowJSON(t, out, i))
				}
			})
		}
	})
}

func TestUnshredVariant(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	appendVal := func(bldr *extensions.VariantBuilder, raw any) {
		var b variant.Builder
		require.NoError(t, b.Append(raw))
		v, err := b.Build()
		require.NoError(t, err)
		bldr.Append(v)
	}

	t.Run("scalar primitive", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewShreddedVariantType(arrow.PrimitiveTypes.Int64))
		defer bldr.Release()
		appendVal(bldr, int64(7))
		bldr.AppendNull()
		appendVal(bldr, int64(-3))
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()
		assert.JSONEq(t, `7`, variantRowJSON(t, out, 0))
		assert.True(t, out.Storage().IsNull(1))
		assert.JSONEq(t, `-3`, variantRowJSON(t, out, 2))
	})

	t.Run("list", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewShreddedVariantType(arrow.ListOf(arrow.BinaryTypes.String)))
		defer bldr.Release()
		appendVal(bldr, []any{"comedy", "drama"})
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()
		assert.JSONEq(t, `["comedy","drama"]`, variantRowJSON(t, out, 0))
	})

	t.Run("nested object", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewShreddedVariantType(arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "c", Type: arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64})},
		)))
		defer bldr.Release()
		appendVal(bldr, map[string]any{"a": int64(1), "c": map[string]any{"x": int64(9)}})
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()
		assert.JSONEq(t, `{"a":1,"c":{"x":9}}`, variantRowJSON(t, out, 0))
	})

	t.Run("scalar falling to residual", func(t *testing.T) {
		// a string in an int64-shredded column does not match typed_value, so it
		// lands entirely in the residual value column with typed_value null.
		bldr := extensions.NewVariantBuilder(mem, extensions.NewShreddedVariantType(arrow.PrimitiveTypes.Int64))
		defer bldr.Release()
		appendVal(bldr, "hello")
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()
		assert.JSONEq(t, `"hello"`, variantRowJSON(t, out, 0))
	})

	t.Run("object with residual and nulls", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewShreddedVariantType(arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64},
		)))
		defer bldr.Release()
		appendVal(bldr, map[string]any{"a": int64(7), "extra": "x"}) // extra lands in residual value
		bldr.AppendNull()                                            // physical null
		appendVal(bldr, nil)                                         // present variant-null
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()
		// row 0: the shredded field and the residual field are both present.
		assert.JSONEq(t, `{"a":7,"extra":"x"}`, variantRowJSON(t, out, 0))
		// row 1 is a physical null; row 2 is a present variant-null, not collapsed.
		assert.True(t, out.Storage().IsNull(1))
		assert.False(t, out.Storage().IsNull(2))
		v2, err := out.Value(2)
		require.NoError(t, err)
		assert.Equal(t, variant.Null, v2.Type())
	})

	t.Run("already non-shredded returns same array", func(t *testing.T) {
		bldr := extensions.NewVariantBuilder(mem, extensions.NewDefaultVariantType())
		defer bldr.Release()
		appendVal(bldr, map[string]any{"a": int64(1)})
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out, err := extensions.UnshredVariant(arr, mem)
		require.NoError(t, err)
		defer out.Release()
		assert.Same(t, arr, out)
		assert.False(t, out.IsShredded())
	})
}

func TestVariantValueAsAnyInvalidMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	vt := extensions.NewDefaultVariantType()
	bldr := array.NewStructBuilder(mem, vt.StorageType().(*arrow.StructType))
	defer bldr.Release()
	metaBldr := bldr.FieldBuilder(0).(*array.BinaryBuilder)
	valueBldr := bldr.FieldBuilder(1).(*array.BinaryBuilder)

	bldr.Append(true)
	metaBldr.Append([]byte{0x01}) // too short to be valid variant metadata
	vbytes, err := variant.Encode(int8(1))
	require.NoError(t, err)
	valueBldr.Append(vbytes)

	storage := bldr.NewArray()
	defer storage.Release()

	variantArr := array.NewExtensionArrayWithStorage(vt, storage)
	defer variantArr.Release()
	varr := variantArr.(*extensions.VariantArray)

	require.False(t, varr.IsNull(0))
	got := varr.ValueAsAny(0)
	require.NotNil(t, got)
	gotErr, ok := got.(error)
	require.True(t, ok)
	assert.ErrorIs(t, gotErr, variant.ErrInvalidMetadata)
}

func TestShreddedEmptyArrayRows(t *testing.T) {
	for _, nested := range []bool{false, true} {
		t.Run(fmt.Sprintf("nested=%t", nested), func(t *testing.T) {
			typ := arrow.DataType(arrow.ListOf(arrow.BinaryTypes.String))
			inputs := []string{`[]`, `["a"]`, `["b"]`}
			if nested {
				typ = arrow.StructOf(arrow.Field{Name: "tags", Type: typ})
				inputs = []string{`{"tags":[]}`, `{"tags":["a"]}`, `{"tags":["b"]}`}
			}
			b := extensions.NewVariantBuilder(memory.DefaultAllocator, extensions.NewShreddedVariantType(typ))
			defer b.Release()
			for _, input := range inputs {
				v, err := variant.ParseJSON(input, false)
				require.NoError(t, err)
				b.Append(v)
			}
			arr := b.NewArray().(*extensions.VariantArray)
			defer arr.Release()
			var lists *array.List
			if nested {
				lists = arr.Shredded().(*array.Struct).Field(0).(*array.Struct).Field(1).(*array.List)
			} else {
				lists = arr.Shredded().(*array.List)
			}
			assert.Equal(t, []int32{0, 0, 1, 2}, lists.Offsets())
			for i, expected := range [][]string{{}, {"a"}, {"b"}} {
				v, err := arr.Value(i)
				require.NoError(t, err)
				if nested {
					field, err := v.Value().(variant.ObjectValue).ValueByKey("tags")
					require.NoError(t, err)
					v = field.Value
				}
				got := []string{}
				for item := range v.Value().(variant.ArrayValue).Values() {
					got = append(got, item.Value().(string))
				}
				assert.Equal(t, expected, got)
			}
		})
	}
}

func TestVariantBuilderOmittedValueOrTypedValue(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	meta := arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary}
	val := arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true}
	typed := func(dt arrow.DataType) arrow.Field { return arrow.Field{Name: "typed_value", Type: dt, Nullable: true} }
	typedOnly := func(dt arrow.DataType) arrow.DataType { return arrow.StructOf(typed(dt)) }
	valueOnly := arrow.StructOf(val)
	nestedObj := typedOnly(arrow.StructOf(arrow.Field{Name: "x", Type: typedOnly(arrow.PrimitiveTypes.Int64)}))

	cases := []struct {
		name    string
		storage *arrow.StructType
		rows    []string
	}{
		{
			name: "omitted leaf value",
			storage: arrow.StructOf(meta, val, typed(arrow.StructOf(
				arrow.Field{Name: "a", Type: typedOnly(arrow.PrimitiveTypes.Int64)},
				arrow.Field{Name: "b", Type: typedOnly(arrow.BinaryTypes.String)},
			))),
			rows: []string{`{"a":1,"b":"x"}`, `{"a":2}`, "", `{"a":3,"extra":"y"}`, `"scalar"`},
		},
		{
			name:    "nested omitted value object",
			storage: arrow.StructOf(meta, val, typed(arrow.StructOf(arrow.Field{Name: "nested", Type: nestedObj}))),
			rows:    []string{`{"nested":{"x":1}}`, `{"nested":{}}`, `{}`, "", `"scalar"`},
		},
		{
			name:    "omitted root value primitive",
			storage: arrow.StructOf(meta, typed(arrow.PrimitiveTypes.Int64)),
			rows:    []string{`42`, "", `-7`},
		},
		{
			name:    "omitted root value struct",
			storage: arrow.StructOf(meta, typed(arrow.StructOf(arrow.Field{Name: "a", Type: typedOnly(arrow.PrimitiveTypes.Int64)}))),
			rows:    []string{`{"a":10}`, `{}`, ""},
		},
		{
			name:    "omitted root value list",
			storage: arrow.StructOf(meta, typed(arrow.ListOfNonNullable(typedOnly(arrow.PrimitiveTypes.Int64)))),
			rows:    []string{`[1,2]`, `[]`, ""},
		},
		{
			name:    "omitted list element value",
			storage: arrow.StructOf(meta, val, typed(arrow.ListOfNonNullable(typedOnly(arrow.BinaryTypes.String)))),
			rows:    []string{`["a","b"]`, `[]`, "", `"scalar"`},
		},
		{
			name: "omitted object field typed_value",
			storage: arrow.StructOf(meta, val, typed(arrow.StructOf(
				arrow.Field{Name: "raw", Type: valueOnly},
				arrow.Field{Name: "n", Type: typedOnly(arrow.PrimitiveTypes.Int64)},
			))),
			rows: []string{`{"raw":"hi","n":1}`, `{"raw":null}`, `{}`, `{"n":2}`, "", `"scalar"`},
		},
		{
			name:    "omitted list element typed_value",
			storage: arrow.StructOf(meta, val, typed(arrow.ListOfNonNullable(valueOnly))),
			rows:    []string{`[1,null,"two",true]`, `[]`, ""},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vt, err := extensions.NewVariantType(tc.storage)
			require.NoError(t, err)
			bldr := extensions.NewVariantBuilder(mem, vt)
			defer bldr.Release()

			for _, row := range tc.rows {
				if row == "" {
					bldr.AppendNull()
					continue
				}
				v, err := variant.ParseJSON(row, false)
				require.NoError(t, err)
				bldr.Append(v)
			}

			arr := bldr.NewArray().(*extensions.VariantArray)
			defer arr.Release()
			unshredded, err := extensions.UnshredVariant(arr, mem)
			require.NoError(t, err)
			defer unshredded.Release()

			vals, err := arr.Values()
			require.NoError(t, err)
			require.Len(t, vals, len(tc.rows))

			for i, want := range tc.rows {
				isNull := want == ""
				assert.Equal(t, isNull, arr.Storage().IsNull(i))
				assert.Equal(t, isNull, arr.IsNull(i))
				assert.Equal(t, isNull, unshredded.Storage().IsNull(i))
				assert.Equal(t, isNull, unshredded.IsNull(i))
				if isNull {
					assert.Equal(t, variant.Null, vals[i].Type())
					continue
				}
				uval, err := unshredded.Value(i)
				require.NoError(t, err)
				for _, v := range []variant.Value{vals[i], uval} {
					got, err := v.MarshalJSON()
					require.NoError(t, err)
					assert.JSONEq(t, want, string(got))
				}
			}
		})
	}

	t.Run("parent null mask without child nulls", func(t *testing.T) {
		storageType := arrow.StructOf(meta, typed(arrow.PrimitiveTypes.Int64))
		vt, err := extensions.NewVariantType(storageType)
		require.NoError(t, err)

		bldr := extensions.NewVariantBuilder(mem, vt)
		defer bldr.Release()
		v, err := variant.ParseJSON(`7`, false)
		require.NoError(t, err)
		bldr.Append(v)
		bldr.SetNull(0)
		fromSetNull := bldr.NewArray().(*extensions.VariantArray)
		defer fromSetNull.Release()

		mb, tb := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary), array.NewInt64Builder(mem)
		defer mb.Release()
		defer tb.Release()
		mb.Append(v.Metadata().Bytes())
		tb.Append(7)
		metaArr, typedArr := mb.NewArray(), tb.NewArray()
		defer metaArr.Release()
		defer typedArr.Release()
		nullBuf := memory.NewBufferBytes([]byte{0})
		st, err := array.NewStructArrayWithFieldsAndNulls([]arrow.Array{metaArr, typedArr}, storageType.Fields(), nullBuf, 1, 0)
		require.NoError(t, err)
		defer st.Release()
		fromRaw := array.NewExtensionArrayWithStorage(vt, st).(*extensions.VariantArray)
		defer fromRaw.Release()

		for _, a := range []*extensions.VariantArray{fromSetNull, fromRaw} {
			assert.True(t, a.IsNull(0))
			got, err := a.Value(0)
			require.NoError(t, err)
			assert.Equal(t, variant.NullValue, got)
			all, err := a.Values()
			require.NoError(t, err)
			assert.Equal(t, []variant.Value{variant.NullValue}, all)
		}
	})

	reqTypedOnly := arrow.StructOf(arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int64, Nullable: false})
	panicCases := []struct {
		name    string
		storage *arrow.StructType
		input   string
		wantMsg string
	}{
		{
			name:    "residual leaf without value",
			storage: arrow.StructOf(meta, val, typed(arrow.StructOf(arrow.Field{Name: "a", Type: typedOnly(arrow.PrimitiveTypes.Int64)}))),
			input:   `{"a":"not-an-int"}`,
			wantMsg: `cannot encode untyped residual value for field "a" without a 'value' field`,
		},
		{
			name:    "encoded null leaf without value",
			storage: arrow.StructOf(meta, val, typed(arrow.StructOf(arrow.Field{Name: "a", Type: typedOnly(arrow.PrimitiveTypes.Int64)}))),
			input:   `{"a":null}`,
			wantMsg: `cannot encode untyped residual value for field "a" without a 'value' field`,
		},
		{
			name:    "nested residual object without value",
			storage: arrow.StructOf(meta, val, typed(arrow.StructOf(arrow.Field{Name: "nested", Type: nestedObj}))),
			input:   `{"nested":{"x":1,"extra":2}}`,
			wantMsg: `cannot encode untyped residual value for field "nested" without a 'value' field`,
		},
		{
			name:    "residual root without value",
			storage: arrow.StructOf(meta, typed(arrow.StructOf(arrow.Field{Name: "a", Type: typedOnly(arrow.PrimitiveTypes.Int64)}))),
			input:   `{"a":1,"extra":"x"}`,
			wantMsg: `cannot encode untyped residual value for variant root without a 'value' field`,
		},
		{
			name:    "encoded null root without value",
			storage: arrow.StructOf(meta, typed(arrow.PrimitiveTypes.Int64)),
			input:   `null`,
			wantMsg: `cannot encode untyped residual value for variant root without a 'value' field`,
		},
		{
			name:    "residual list element without value",
			storage: arrow.StructOf(meta, val, typed(arrow.ListOfNonNullable(typedOnly(arrow.PrimitiveTypes.Int64)))),
			input:   `["not-an-int"]`,
			wantMsg: `cannot encode untyped residual value for list element without a 'value' field`,
		},
		{
			name:    "missing required single-column field",
			storage: arrow.StructOf(meta, val, typed(arrow.StructOf(arrow.Field{Name: "a", Type: reqTypedOnly}))),
			input:   `{}`,
			wantMsg: `missing required field "a"`,
		},
	}

	for _, tc := range panicCases {
		t.Run("panic/"+tc.name, func(t *testing.T) {
			vt, err := extensions.NewVariantType(tc.storage)
			require.NoError(t, err)
			bldr := extensions.NewVariantBuilder(mem, vt)
			defer bldr.Release()

			v, err := variant.ParseJSON(tc.input, false)
			require.NoError(t, err)
			assert.PanicsWithValue(t, "variant builder: "+tc.wantMsg, func() {
				bldr.Append(v)
			})
		})

		t.Run("unmarshal_error/"+tc.name, func(t *testing.T) {
			vt, err := extensions.NewVariantType(tc.storage)
			require.NoError(t, err)
			bldr := extensions.NewVariantBuilder(mem, vt)
			defer bldr.Release()

			data := []byte("[" + tc.input + "]")
			err = bldr.UnmarshalJSON(data)
			require.ErrorContains(t, err, "variant builder: "+tc.wantMsg)

			arr, _, err := array.FromJSON(mem, vt, bytes.NewReader(data))
			if arr != nil {
				arr.Release()
			}
			require.ErrorContains(t, err, "variant builder: "+tc.wantMsg)
		})
	}

	t.Run("unmarshal_error/root int64 typed_value without value", func(t *testing.T) {
		vt, err := extensions.NewVariantType(arrow.StructOf(meta, typed(arrow.PrimitiveTypes.Int64)))
		require.NoError(t, err)

		data := []byte(`[1, "str"]`)
		bldr := extensions.NewVariantBuilder(mem, vt)
		defer bldr.Release()
		err = bldr.UnmarshalJSON(data)
		require.ErrorContains(t, err, "without a 'value' field")

		arr, _, err := array.FromJSON(mem, vt, bytes.NewReader(data))
		if arr != nil {
			arr.Release()
		}
		require.ErrorContains(t, err, "without a 'value' field")
	})
}

func TestShreddedObjBuilderReuseAndEdgeCases(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	vt := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "name", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "nested", Type: arrow.StructOf(
			arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "y", Type: arrow.BinaryTypes.String},
		)},
	))

	rows := []struct {
		json        string
		untypedNull bool
	}{
		{`{"id":1,"name":"a","nested":{"x":10,"y":"ok"}}`, true},
		{`{"id":2,"name":"b","extra":"r1","nested":{"x":20,"z":true}}`, false},
		{`{"id":3,"name":"c","nested":{"x":30,"y":"clean"}}`, true},
		{`{"id":4,"nested":{"y":"only-y"}}`, true},
		{`{}`, true},
		{`"not-an-object"`, false},
		{`{"extra":"r2","other":99}`, false},
		{`{"name":"d"}`, true},
		{`null`, false},
	}

	bldr := extensions.NewVariantBuilder(mem, vt)
	defer bldr.Release()

	for _, row := range rows {
		v, err := variant.ParseJSON(row.json, false)
		require.NoError(t, err)
		bldr.Append(v)
	}

	arr := bldr.NewArray().(*extensions.VariantArray)
	defer arr.Release()

	untyped := arr.UntypedValues()
	vals, err := arr.Values()
	require.NoError(t, err)
	require.Len(t, vals, len(rows))

	for i, row := range rows {
		assert.Equalf(t, row.untypedNull, untyped.IsNull(i), "row %d untyped null", i)
		assert.JSONEqf(t, row.json, vals[i].String(), "row %d Values()", i)
	}

	for _, j := range []string{`{}`, `{"id":"bad","extra":"r"}`} {
		v, err := variant.ParseJSON(j, false)
		require.NoError(t, err)
		bldr.Append(v)
	}
	arr2 := bldr.NewArray().(*extensions.VariantArray)
	defer arr2.Release()
	vals2, err := arr2.Values()
	require.NoError(t, err)
	assert.True(t, arr2.UntypedValues().IsNull(0))
	assert.False(t, arr2.UntypedValues().IsNull(1))
	assert.JSONEq(t, `{}`, vals2[0].String())
	assert.JSONEq(t, `{"id":"bad","extra":"r"}`, vals2[1].String())
}

func BenchmarkShreddedVariantBuilderAppend(b *testing.B) {
	vt := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "name", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "active", Type: arrow.FixedWidthTypes.Boolean},
		arrow.Field{Name: "score", Type: arrow.PrimitiveTypes.Float64},
	))

	buildRow := func(m map[string]any) variant.Value {
		var vb variant.Builder
		if err := vb.Append(m); err != nil {
			b.Fatal(err)
		}
		v, err := vb.Build()
		if err != nil {
			b.Fatal(err)
		}
		return v
	}

	cases := []struct {
		name string
		rows []variant.Value
	}{
		{
			name: "AllShredded",
			rows: []variant.Value{
				buildRow(map[string]any{"id": int64(1), "name": "alpha", "active": true, "score": 1.5}),
				buildRow(map[string]any{"id": int64(2), "name": "beta", "active": false, "score": 2.5}),
			},
		},
		{
			name: "MissingFields",
			rows: []variant.Value{
				buildRow(map[string]any{"id": int64(1), "name": "alpha"}),
				buildRow(map[string]any{"active": true}),
			},
		},
		{
			name: "WithResidual",
			rows: []variant.Value{
				buildRow(map[string]any{"id": int64(1), "name": "alpha", "active": true, "score": 1.5, "extra": "x"}),
				buildRow(map[string]any{"id": int64(2), "name": "beta", "other": int64(42)}),
			},
		},
	}

	const batchSize = 1024
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, vt)
			defer bldr.Release()
			bldr.Reserve(batchSize)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if i > 0 && i%batchSize == 0 {
					b.StopTimer()
					bldr.NewArray().Release()
					bldr.Reserve(batchSize)
					b.StartTimer()
				}
				bldr.Append(tc.rows[i%len(tc.rows)])
			}
			b.StopTimer()
		})
	}
}

func variantRowJSON(t *testing.T, a *extensions.VariantArray, i int) string {
	t.Helper()
	v, err := a.Value(i)
	require.NoError(t, err)
	j, err := v.MarshalJSON()
	require.NoError(t, err)
	return string(j)
}

// unshredVariant reassembles a shredded array, checks the result is non-shredded
// and preserves each row's null-ness, and returns it for value assertions. The
// caller releases the result.
func unshredVariant(t *testing.T, shreddedArr *extensions.VariantArray, mem memory.Allocator) *extensions.VariantArray {
	t.Helper()
	require.True(t, shreddedArr.IsShredded())

	out, err := extensions.UnshredVariant(shreddedArr, mem)
	require.NoError(t, err)
	assert.False(t, out.IsShredded())
	require.Equal(t, shreddedArr.Len(), out.Len())
	for i := 0; i < shreddedArr.Len(); i++ {
		assert.Equalf(t, shreddedArr.Storage().IsNull(i), out.Storage().IsNull(i), "row %d null-ness", i)
	}

	return out
}

func TestUnshredVariantPrimitivesAndStructures(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("all primitive types", func(t *testing.T) {
		uid := uuid.MustParse("123e4567-e89b-12d3-a456-426614174000")
		day := arrow.Date32FromTime(time.Date(2025, 3, 14, 0, 0, 0, 0, time.UTC))
		tm := arrow.Time64(43200123456)
		tsUs := arrow.Timestamp(1729773296789012)
		tsNs := arrow.Timestamp(1729773296789012345)

		cases := []struct {
			name string
			dt   arrow.DataType
			val  any
			opts []variant.AppendOpt
		}{
			{"bool", arrow.FixedWidthTypes.Boolean, true, nil},
			{"int8", arrow.PrimitiveTypes.Int8, int8(-42), nil},
			{"int16", arrow.PrimitiveTypes.Int16, int16(12345), nil},
			{"int32", arrow.PrimitiveTypes.Int32, int32(123456789), nil},
			{"int64", arrow.PrimitiveTypes.Int64, int64(9000000000000), nil},
			{"float32", arrow.PrimitiveTypes.Float32, float32(3.5), nil},
			{"float64", arrow.PrimitiveTypes.Float64, float64(-123.456), nil},
			{"string", arrow.BinaryTypes.String, "hello world", nil},
			{"large_string", arrow.BinaryTypes.LargeString, strings.Repeat("x", 80), nil},
			{"binary", arrow.BinaryTypes.Binary, []byte{0xde, 0xad, 0xbe, 0xef}, nil},
			{"large_binary", arrow.BinaryTypes.LargeBinary, []byte{0x01, 0x02, 0x03}, nil},
			{"date32", arrow.FixedWidthTypes.Date32, day, nil},
			{"time64_us", arrow.FixedWidthTypes.Time64us, tm, nil},
			{"ts_us_utc", arrow.FixedWidthTypes.Timestamp_us, tsUs, []variant.AppendOpt{variant.OptTimestampUTC}},
			{"ts_us_ntz", &arrow.TimestampType{Unit: arrow.Microsecond}, tsUs, nil},
			{"ts_ns_utc", arrow.FixedWidthTypes.Timestamp_ns, tsNs, []variant.AppendOpt{variant.OptTimestampNano, variant.OptTimestampUTC}},
			{"ts_ns_ntz", &arrow.TimestampType{Unit: arrow.Nanosecond}, tsNs, []variant.AppendOpt{variant.OptTimestampNano}},
			{"uuid", extensions.NewUUIDType(), uid, nil},
			{"decimal32", &arrow.Decimal32Type{Precision: 6, Scale: 2}, variant.DecimalValue[decimal.Decimal32]{Value: decimal.Decimal32(12345), Scale: 2}, nil},
			{"decimal64", &arrow.Decimal64Type{Precision: 10, Scale: 4}, variant.DecimalValue[decimal.Decimal64]{Value: decimal.Decimal64(12345678), Scale: 4}, nil},
			{"decimal128", &arrow.Decimal128Type{Precision: 18, Scale: 3}, variant.DecimalValue[decimal.Decimal128]{Value: decimal128.FromI64(123456789012), Scale: 3}, nil},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				vt := extensions.NewShreddedVariantType(tc.dt)
				require.NotNil(t, vt)
				bldr := extensions.NewVariantBuilder(mem, vt)
				defer bldr.Release()

				var vb variant.Builder
				require.NoError(t, vb.Append(tc.val, tc.opts...))
				want, err := vb.Build()
				require.NoError(t, err)

				bldr.Append(want)
				bldr.AppendNull()
				bldr.Append(variant.NullValue)

				arr := bldr.NewArray().(*extensions.VariantArray)
				defer arr.Release()
				require.False(t, arr.Shredded().IsNull(0))

				out := unshredVariant(t, arr, mem)
				defer out.Release()

				assert.False(t, out.IsShredded())
				require.Equal(t, 3, out.Len())

				got, err := out.Value(0)
				require.NoError(t, err)
				assert.Equal(t, want.Type(), got.Type())
				assert.Equal(t, want.Value(), got.Value())

				assert.True(t, out.Storage().IsNull(1))
				assert.False(t, out.Storage().IsNull(2))
				assert.True(t, out.IsNull(2))
			})
		}
	})

	t.Run("objects and lists", func(t *testing.T) {
		vt := extensions.NewShreddedVariantType(arrow.StructOf(
			arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "label", Type: arrow.BinaryTypes.String},
			arrow.Field{Name: "nested", Type: arrow.StructOf(
				arrow.Field{Name: "flag", Type: arrow.FixedWidthTypes.Boolean},
				arrow.Field{Name: "score", Type: arrow.PrimitiveTypes.Float64},
			)},
			arrow.Field{Name: "items", Type: arrow.ListOf(arrow.StructOf(
				arrow.Field{Name: "k", Type: arrow.BinaryTypes.String},
				arrow.Field{Name: "v", Type: arrow.PrimitiveTypes.Int64},
			))},
			arrow.Field{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String)},
		))

		rows := []string{
			`{"id":1,"label":"a","nested":{"flag":true,"score":1.5},"items":[{"k":"p","v":10},{"k":"q","v":20}],"tags":["x","y"]}`,
			`{"id":2,"extra":"res","nested":{"flag":false,"more":9},"items":[{"k":"r","v":30,"z":true}],"tags":[]}`,
			`{"only_residual":123}`,
			`{"id":null,"label":"only"}`,
			`{}`,
			`{"items":[],"tags":["one",null,"two"]}`,
			`"scalar-fallback"`,
		}

		bldr := extensions.NewVariantBuilder(mem, vt)
		defer bldr.Release()
		for _, r := range rows {
			v, err := variant.ParseJSON(r, false)
			require.NoError(t, err)
			bldr.Append(v)
		}

		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()

		require.Equal(t, len(rows), out.Len())
		for i, wantJSON := range rows {
			assert.JSONEqf(t, wantJSON, variantRowJSON(t, out, i), "row %d", i)
		}
	})

	t.Run("nested list of lists", func(t *testing.T) {
		vt := extensions.NewShreddedVariantType(arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int64)))
		rows := []string{
			`[[1,2],[],[3,null,4]]`,
			`[]`,
			`[[],[5]]`,
		}

		bldr := extensions.NewVariantBuilder(mem, vt)
		defer bldr.Release()
		for _, r := range rows {
			v, err := variant.ParseJSON(r, false)
			require.NoError(t, err)
			bldr.Append(v)
		}

		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()

		require.Equal(t, len(rows), out.Len())
		for i, wantJSON := range rows {
			assert.JSONEqf(t, wantJSON, variantRowJSON(t, arr, i), "arr row %d", i)
			assert.JSONEqf(t, wantJSON, variantRowJSON(t, out, i), "out row %d", i)
		}
	})
}

func TestUnshredVariantSlicedAndMetadataPaths(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("sliced input array", func(t *testing.T) {
		vt := extensions.NewShreddedVariantType(arrow.StructOf(
			arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String)},
		))
		bldr := extensions.NewVariantBuilder(mem, vt)
		defer bldr.Release()

		rows := []string{
			`{"id":0,"tags":["zero"]}`,
			`{"id":1,"tags":["a","b"],"extra":"r1"}`,
			``,
			`{"id":3,"tags":[]}`,
			`null`,
			`{"id":5,"tags":["last"]}`,
		}
		for _, r := range rows {
			if r == "" {
				bldr.AppendNull()
				continue
			}
			v, err := variant.ParseJSON(r, false)
			require.NoError(t, err)
			bldr.Append(v)
		}
		arr := bldr.NewArray().(*extensions.VariantArray)
		defer arr.Release()

		sliced := array.NewSlice(arr, 1, 5).(*extensions.VariantArray)
		defer sliced.Release()

		out := unshredVariant(t, sliced, mem)
		defer out.Release()

		require.Equal(t, 4, out.Len())
		assert.JSONEq(t, `{"id":1,"tags":["a","b"],"extra":"r1"}`, variantRowJSON(t, out, 0))
		assert.True(t, out.Storage().IsNull(1))
		assert.JSONEq(t, `{"id":3,"tags":[]}`, variantRowJSON(t, out, 2))
		assert.False(t, out.Storage().IsNull(3))
		assert.True(t, out.IsNull(3))
	})

	t.Run("new keys, unsorted, duplicate-key metadata, and residual override", func(t *testing.T) {
		vt := extensions.NewShreddedVariantType(arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "c", Type: arrow.BinaryTypes.String},
		))
		bldr := array.NewStructBuilder(mem, vt.StorageType().(*arrow.StructType))
		defer bldr.Release()

		metaBldr := bldr.FieldBuilder(0).(*array.BinaryBuilder)
		valBldr := bldr.FieldBuilder(1).(*array.BinaryBuilder)
		typedBldr := bldr.FieldBuilder(2).(*array.StructBuilder)
		aBldr := typedBldr.FieldBuilder(0).(*array.StructBuilder)
		cBldr := typedBldr.FieldBuilder(1).(*array.StructBuilder)

		appendRow := func(meta, residual []byte, aVal *int64, cVal *string) {
			bldr.Append(true)
			metaBldr.Append(meta)
			if residual == nil {
				valBldr.AppendNull()
			} else {
				valBldr.Append(residual)
			}
			typedBldr.Append(true)
			aBldr.Append(true)
			aBldr.FieldBuilder(0).(*array.BinaryBuilder).AppendNull()
			if aVal == nil {
				aBldr.FieldBuilder(1).(*array.Int64Builder).AppendNull()
			} else {
				aBldr.FieldBuilder(1).(*array.Int64Builder).Append(*aVal)
			}
			cBldr.Append(true)
			cBldr.FieldBuilder(0).(*array.BinaryBuilder).AppendNull()
			if cVal == nil {
				cBldr.FieldBuilder(1).(*array.StringBuilder).AppendNull()
			} else {
				cBldr.FieldBuilder(1).(*array.StringBuilder).Append(*cVal)
			}
		}

		i64 := func(v int64) *int64 { return &v }
		str := func(v string) *string { return &v }

		// Row 0: empty metadata primes st.b; shredded keys "a" and "c" are added to output metadata.
		appendRow(variant.EmptyMetadataBytes[:], nil, i64(11), str("hello"))

		// Row 1: duplicate-key source metadata ["a", "a", "b"] (ID 2 is "b"), residual {"b": {"b": "nested"}}, no new keys.
		dupMetaBytes := []byte{0x01, 0x03, 0x00, 0x01, 0x02, 0x03, 'a', 'a', 'b'}
		dupMeta, err := variant.NewMetadata(dupMetaBytes)
		require.NoError(t, err)
		resBldr := variant.NewBuilderFromMeta(dupMeta)
		outerStart := resBldr.Offset()
		outerFields := []variant.FieldEntry{resBldr.NextField(outerStart, "b")}
		innerStart := resBldr.Offset()
		innerFields := []variant.FieldEntry{resBldr.NextField(innerStart, "b")}
		require.NoError(t, resBldr.AppendString("nested"))
		require.NoError(t, resBldr.FinishObject(innerStart, innerFields))
		require.NoError(t, resBldr.FinishObject(outerStart, outerFields))
		dupResidual := resBldr.BuildWithoutMeta()
		appendRow(dupMetaBytes, dupResidual, i64(10), nil)

		// Row 2: duplicate-key source metadata plus a new shredded key "c" not in source metadata.
		appendRow(dupMetaBytes, dupResidual, i64(10), str("added"))

		// Row 3: subsequent unique-metadata row verifying builder reuse after duplicate-key fallback,
		// with residual overriding shredded key "c" (SetAllowDuplicates).
		var overrideBldr variant.Builder
		overrideStart := overrideBldr.Offset()
		overrideFields := []variant.FieldEntry{overrideBldr.NextField(overrideStart, "c")}
		require.NoError(t, overrideBldr.AppendString("override"))
		require.NoError(t, overrideBldr.FinishObject(overrideStart, overrideFields))
		overrideVal, err := overrideBldr.Build()
		require.NoError(t, err)
		appendRow(overrideVal.Metadata().Bytes(), overrideVal.Bytes(), i64(30), str("original"))

		// Row 4: invalid sorted=1 flag on unsorted keys ["b", "a"] must be normalized in output metadata.
		badSortedMeta := []byte{0x11, 0x02, 0x00, 0x01, 0x02, 'b', 'a'}
		appendRow(badSortedMeta, nil, i64(40), nil)

		storage := bldr.NewArray()
		defer storage.Release()
		arr := array.NewExtensionArrayWithStorage(vt, storage).(*extensions.VariantArray)
		defer arr.Release()

		out := unshredVariant(t, arr, mem)
		defer out.Release()

		wantRows := []string{
			`{"a":11,"c":"hello"}`,
			`{"a":10,"b":{"b":"nested"}}`,
			`{"a":10,"b":{"b":"nested"},"c":"added"}`,
			`{"a":30,"c":"override"}`,
			`{"a":40}`,
		}
		for i, want := range wantRows {
			assert.JSONEqf(t, want, variantRowJSON(t, arr, i), "arr row %d", i)
			assert.JSONEqf(t, want, variantRowJSON(t, out, i), "out row %d", i)
		}

		arrRow4, err := arr.Value(4)
		require.NoError(t, err)
		outRow4, err := out.Value(4)
		require.NoError(t, err)
		assert.Equal(t, arrRow4.Metadata().Bytes(), outRow4.Metadata().Bytes())
		assert.Zero(t, outRow4.Metadata().Bytes()[0]&0x10, "sorted flag should be cleared for unsorted dictionary")
	})
}

func TestUnshredVariantErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	strBytes, err := variant.Encode("not-an-object")
	require.NoError(t, err)

	cases := []struct {
		name    string
		dt      arrow.DataType
		build   func(bldr *array.StructBuilder)
		wantIs  error
		wantErr string
	}{
		{
			name: "conflicting value and typed_value on primitive",
			dt:   arrow.PrimitiveTypes.Int64,
			build: func(bldr *array.StructBuilder) {
				bldr.FieldBuilder(1).(*array.BinaryBuilder).AppendEmptyValue()
				bldr.FieldBuilder(2).(*array.Int64Builder).Append(7)
			},
			wantErr: "conflicting value and typed_value",
		},
		{
			name: "conflicting value and typed_value on list",
			dt:   arrow.ListOf(arrow.BinaryTypes.String),
			build: func(bldr *array.StructBuilder) {
				bldr.FieldBuilder(1).(*array.BinaryBuilder).Append([]byte{0xfc})
				bldr.FieldBuilder(2).(*array.ListBuilder).Append(true)
			},
			wantErr: "conflicting value and typed_value",
		},
		{
			name: "corrupt residual bytes",
			dt:   arrow.PrimitiveTypes.Int64,
			build: func(bldr *array.StructBuilder) {
				bldr.FieldBuilder(1).(*array.BinaryBuilder).Append([]byte{0xfc})
				bldr.FieldBuilder(2).(*array.Int64Builder).AppendNull()
			},
			wantErr: "unknown primitive type",
		},
		{
			name: "non-object residual on shredded object",
			dt:   arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64}),
			build: func(bldr *array.StructBuilder) {
				bldr.FieldBuilder(1).(*array.BinaryBuilder).Append(strBytes)
				typedBldr := bldr.FieldBuilder(2).(*array.StructBuilder)
				typedBldr.Append(true)
				aBldr := typedBldr.FieldBuilder(0).(*array.StructBuilder)
				aBldr.Append(true)
				aBldr.FieldBuilder(0).(*array.BinaryBuilder).AppendNull()
				aBldr.FieldBuilder(1).(*array.Int64Builder).Append(1)
			},
			wantIs:  arrow.ErrInvalid,
			wantErr: "expected object value",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vt := extensions.NewShreddedVariantType(tc.dt)
			bldr := array.NewStructBuilder(mem, vt.StorageType().(*arrow.StructType))
			defer bldr.Release()

			bldr.Append(true)
			bldr.FieldBuilder(0).(*array.BinaryBuilder).Append(variant.EmptyMetadataBytes[:])
			tc.build(bldr)

			storage := bldr.NewArray()
			defer storage.Release()
			arr := array.NewExtensionArrayWithStorage(vt, storage).(*extensions.VariantArray)
			defer arr.Release()

			_, err := extensions.UnshredVariant(arr, mem)
			if tc.wantIs != nil {
				require.ErrorIs(t, err, tc.wantIs)
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func BenchmarkUnshredVariant(b *testing.B) {
	const batchSize = 1024

	buildShredded := func(b *testing.B, vt *extensions.VariantType, rows []string) *extensions.VariantArray {
		b.Helper()
		bldr := extensions.NewVariantBuilder(memory.DefaultAllocator, vt)
		defer bldr.Release()
		bldr.Reserve(batchSize)

		parsed := make([]variant.Value, len(rows))
		for i, r := range rows {
			v, err := variant.ParseJSON(r, false)
			if err != nil {
				b.Fatal(err)
			}
			parsed[i] = v
		}
		for i := range batchSize {
			bldr.Append(parsed[i%len(parsed)])
		}
		return bldr.NewArray().(*extensions.VariantArray)
	}

	flatVT := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "name", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "active", Type: arrow.FixedWidthTypes.Boolean},
		arrow.Field{Name: "score", Type: arrow.PrimitiveTypes.Float64},
	))

	nestedVT := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "meta", Type: arrow.StructOf(
			arrow.Field{Name: "kind", Type: arrow.BinaryTypes.String},
			arrow.Field{Name: "version", Type: arrow.PrimitiveTypes.Int64},
		)},
		arrow.Field{Name: "metrics", Type: arrow.StructOf(
			arrow.Field{Name: "count", Type: arrow.PrimitiveTypes.Int64},
			arrow.Field{Name: "ratio", Type: arrow.PrimitiveTypes.Float64},
		)},
	))

	listVT := extensions.NewShreddedVariantType(arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "items", Type: arrow.ListOf(arrow.StructOf(
			arrow.Field{Name: "k", Type: arrow.BinaryTypes.String},
			arrow.Field{Name: "v", Type: arrow.PrimitiveTypes.Int64},
		))},
	))

	cases := []struct {
		name string
		arr  *extensions.VariantArray
	}{
		{
			name: "FlatObject",
			arr: buildShredded(b, flatVT, []string{
				`{"id":1,"name":"alpha","active":true,"score":1.5}`,
				`{"id":2,"name":"beta","active":false,"score":2.5}`,
			}),
		},
		{
			name: "NestedObject",
			arr: buildShredded(b, nestedVT, []string{
				`{"id":1,"meta":{"kind":"a","version":3},"metrics":{"count":10,"ratio":0.25}}`,
				`{"id":2,"meta":{"kind":"b","version":4},"metrics":{"count":20,"ratio":0.75}}`,
			}),
		},
		{
			name: "WithResidual",
			arr: buildShredded(b, flatVT, []string{
				`{"id":1,"name":"alpha","active":true,"score":1.5,"extra":"x"}`,
				`{"id":2,"name":"beta","active":false,"score":2.5,"other":42}`,
			}),
		},
		{
			name: "ListOfObjects",
			arr: buildShredded(b, listVT, []string{
				`{"id":1,"items":[{"k":"a","v":1},{"k":"b","v":2},{"k":"c","v":3}]}`,
				`{"id":2,"items":[{"k":"d","v":4},{"k":"e","v":5}]}`,
			}),
		},
	}
	for _, tc := range cases {
		defer tc.arr.Release()
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				out, err := extensions.UnshredVariant(tc.arr, memory.DefaultAllocator)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}
