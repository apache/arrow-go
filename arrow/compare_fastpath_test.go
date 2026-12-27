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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package arrow_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
)

func TestTypeEqualFastPaths(t *testing.T) {
	md := func(k, v string) arrow.Metadata {
		return arrow.NewMetadata([]string{k}, []string{v})
	}
	field := func(name string, typ arrow.DataType, nullable bool, metadata arrow.Metadata) arrow.Field {
		return arrow.Field{Name: name, Type: typ, Nullable: nullable, Metadata: metadata}
	}
	dictType := func(index, value arrow.DataType, ordered bool) *arrow.DictionaryType {
		return &arrow.DictionaryType{IndexType: index, ValueType: value, Ordered: ordered}
	}
	union := func(mode arrow.UnionMode, fields []arrow.Field, codes []arrow.UnionTypeCode) arrow.UnionType {
		return arrow.UnionOf(mode, fields, codes)
	}

	// Each entry uses separately allocated types where the fast paths apply.
	tests := []struct {
		name           string
		left, right    arrow.DataType
		want, wantMeta bool
	}{
		{"fixed size binary equal", &arrow.FixedSizeBinaryType{ByteWidth: 16}, &arrow.FixedSizeBinaryType{ByteWidth: 16}, true, true},
		{"fixed size binary width", &arrow.FixedSizeBinaryType{ByteWidth: 16}, &arrow.FixedSizeBinaryType{ByteWidth: 8}, false, false},
		{"decimal32 equal", &arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal32Type{Precision: 9, Scale: 2}, true, true},
		{"decimal32 scale", &arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal32Type{Precision: 9, Scale: 3}, false, false},
		{"decimal64 equal", &arrow.Decimal64Type{Precision: 18, Scale: 4}, &arrow.Decimal64Type{Precision: 18, Scale: 4}, true, true},
		{"decimal64 precision", &arrow.Decimal64Type{Precision: 18, Scale: 4}, &arrow.Decimal64Type{Precision: 17, Scale: 4}, false, false},
		{"decimal128 equal", &arrow.Decimal128Type{Precision: 38, Scale: 10}, &arrow.Decimal128Type{Precision: 38, Scale: 10}, true, true},
		{"decimal128 scale", &arrow.Decimal128Type{Precision: 38, Scale: 10}, &arrow.Decimal128Type{Precision: 38, Scale: 11}, false, false},
		{"decimal256 equal", &arrow.Decimal256Type{Precision: 76, Scale: 20}, &arrow.Decimal256Type{Precision: 76, Scale: 20}, true, true},
		{"decimal256 precision", &arrow.Decimal256Type{Precision: 76, Scale: 20}, &arrow.Decimal256Type{Precision: 75, Scale: 20}, false, false},
		{"time32 equal", &arrow.Time32Type{Unit: arrow.Second}, &arrow.Time32Type{Unit: arrow.Second}, true, true},
		{"time32 unit", &arrow.Time32Type{Unit: arrow.Second}, &arrow.Time32Type{Unit: arrow.Millisecond}, false, false},
		{"time64 equal", &arrow.Time64Type{Unit: arrow.Nanosecond}, &arrow.Time64Type{Unit: arrow.Nanosecond}, true, true},
		{"time64 unit", &arrow.Time64Type{Unit: arrow.Nanosecond}, &arrow.Time64Type{Unit: arrow.Microsecond}, false, false},
		{"duration equal", &arrow.DurationType{Unit: arrow.Second}, &arrow.DurationType{Unit: arrow.Second}, true, true},
		{"duration unit", &arrow.DurationType{Unit: arrow.Second}, &arrow.DurationType{Unit: arrow.Millisecond}, false, false},
		{"parameterless equal", &arrow.Int64Type{}, new(arrow.Int64Type), true, true},
		{"parameterless different", &arrow.Int64Type{}, new(arrow.Uint64Type), false, false},
		{"binary view equal", &arrow.BinaryViewType{}, new(arrow.BinaryViewType), true, true},
		{"string view vs binary view", &arrow.StringViewType{}, new(arrow.BinaryViewType), false, false},
		{"dictionary shared pointers", dictType(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false), dictType(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false), true, true},
		{"dictionary ordered differs", dictType(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false), dictType(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, true), false, false},
		{"dictionary value type differs", dictType(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false), dictType(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.LargeString, false), false, false},
		{"dictionary separately allocated equal values", dictType(arrow.PrimitiveTypes.Int32, &arrow.FixedSizeBinaryType{ByteWidth: 4}, false), dictType(arrow.PrimitiveTypes.Int32, &arrow.FixedSizeBinaryType{ByteWidth: 4}, false), true, true},
		{"dictionary separately allocated unequal values", dictType(arrow.PrimitiveTypes.Int32, &arrow.FixedSizeBinaryType{ByteWidth: 4}, false), dictType(arrow.PrimitiveTypes.Int32, &arrow.FixedSizeBinaryType{ByteWidth: 8}, false), false, false},
		{"struct field metadata ignored by default", arrow.StructOf(field("a", arrow.PrimitiveTypes.Int32, true, md("k", "1"))), arrow.StructOf(field("a", arrow.PrimitiveTypes.Int32, true, md("k", "2"))), true, false},
		{"struct field metadata equal", arrow.StructOf(field("a", &arrow.Decimal128Type{Precision: 10, Scale: 2}, true, md("k", "1"))), arrow.StructOf(field("a", &arrow.Decimal128Type{Precision: 10, Scale: 2}, true, md("k", "1"))), true, true},
		{"struct field nullable", arrow.StructOf(field("a", arrow.PrimitiveTypes.Int32, true, arrow.Metadata{})), arrow.StructOf(field("a", arrow.PrimitiveTypes.Int32, false, arrow.Metadata{})), false, false},
		{"list elem metadata ignored by default", arrow.ListOfField(field("item", arrow.PrimitiveTypes.Int32, true, md("k", "1"))), arrow.ListOfField(field("item", arrow.PrimitiveTypes.Int32, true, md("k", "2"))), true, false},
		{"map key metadata ignored by default", arrow.MapOfFields(field("key", arrow.BinaryTypes.String, false, md("k", "1")), field("value", arrow.PrimitiveTypes.Int32, true, arrow.Metadata{})), arrow.MapOfFields(field("key", arrow.BinaryTypes.String, false, md("k", "2")), field("value", arrow.PrimitiveTypes.Int32, true, arrow.Metadata{})), true, false},
		{"union field metadata ignored by default", arrow.SparseUnionOf([]arrow.Field{field("a", arrow.PrimitiveTypes.Int32, true, md("k", "1"))}, []arrow.UnionTypeCode{0}), arrow.SparseUnionOf([]arrow.Field{field("a", arrow.PrimitiveTypes.Int32, true, md("k", "2"))}, []arrow.UnionTypeCode{0}), true, false},
		{"union type code differs", arrow.DenseUnionOf([]arrow.Field{field("a", arrow.PrimitiveTypes.Int32, true, arrow.Metadata{}), field("b", arrow.PrimitiveTypes.Int64, true, arrow.Metadata{})}, []arrow.UnionTypeCode{0, 1}), arrow.DenseUnionOf([]arrow.Field{field("a", arrow.PrimitiveTypes.Int32, true, arrow.Metadata{}), field("b", arrow.PrimitiveTypes.Int64, true, arrow.Metadata{})}, []arrow.UnionTypeCode{0, 2}), false, false},
		{"union dense vs sparse", union(arrow.DenseMode, []arrow.Field{field("a", arrow.PrimitiveTypes.Int32, true, arrow.Metadata{})}, []arrow.UnionTypeCode{0}), union(arrow.SparseMode, []arrow.Field{field("a", arrow.PrimitiveTypes.Int32, true, arrow.Metadata{})}, []arrow.UnionTypeCode{0}), false, false},
		{"union wide equal metadata", arrow.DenseUnionOf(wideUnionTestFields(96, "u_", true), wideUnionTestCodes(96)), arrow.DenseUnionOf(wideUnionTestFields(96, "u_", true), wideUnionTestCodes(96)), true, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, arrow.TypeEqual(tc.left, tc.right))
			assert.Equal(t, tc.want, arrow.TypeEqual(tc.right, tc.left))
			assert.Equal(t, tc.wantMeta, arrow.TypeEqual(tc.left, tc.right, arrow.CheckMetadata()))
			assert.Equal(t, tc.wantMeta, arrow.TypeEqual(tc.right, tc.left, arrow.CheckMetadata()))
		})
	}
}

func TestFieldAndSchemaEqualFastPaths(t *testing.T) {
	md := func(v string) arrow.Metadata { return arrow.NewMetadata([]string{"k"}, []string{v}) }
	typ := func() arrow.DataType { return &arrow.Decimal128Type{Precision: 20, Scale: 4} }

	leftField := arrow.Field{Name: "amount", Type: typ(), Nullable: true, Metadata: md("unit")}
	rightField := arrow.Field{Name: "amount", Type: typ(), Nullable: true, Metadata: md("unit")}
	assert.True(t, leftField.Equal(rightField))
	assert.True(t, rightField.Equal(leftField))

	differentMetadata := arrow.Field{Name: "amount", Type: typ(), Nullable: true, Metadata: md("other")}
	assert.False(t, leftField.Equal(differentMetadata))
	noMetadata := arrow.Field{Name: "amount", Type: typ(), Nullable: true}
	assert.False(t, leftField.Equal(noMetadata))
	assert.False(t, noMetadata.Equal(leftField))

	// Nested field metadata is checked by Field.Equal and Schema.Equal.
	nested := func(metadata arrow.Metadata) arrow.DataType {
		return arrow.StructOf(arrow.Field{Name: "inner", Type: &arrow.FixedSizeBinaryType{ByteWidth: 12}, Nullable: true, Metadata: metadata})
	}
	nestedLeft := arrow.Field{Name: "outer", Type: nested(md("nested")), Nullable: false, Metadata: md("outer")}
	nestedRight := arrow.Field{Name: "outer", Type: nested(md("nested")), Nullable: false, Metadata: md("outer")}
	assert.True(t, nestedLeft.Equal(nestedRight))
	nestedChanged := arrow.Field{Name: "outer", Type: nested(md("changed")), Nullable: false, Metadata: md("outer")}
	assert.False(t, nestedLeft.Equal(nestedChanged))

	schemaMD := md("schema")
	schemaLeft := arrow.NewSchema([]arrow.Field{leftField, nestedLeft}, &schemaMD)
	schemaRight := arrow.NewSchema([]arrow.Field{rightField, nestedRight}, &schemaMD)
	assert.True(t, schemaLeft.Equal(schemaRight))
	assert.True(t, schemaRight.Equal(schemaLeft))

	schemaChanged := arrow.NewSchema([]arrow.Field{leftField, nestedChanged}, &schemaMD)
	assert.False(t, schemaLeft.Equal(schemaChanged))
	schemaDifferentFieldMetadata := arrow.NewSchema([]arrow.Field{differentMetadata, nestedLeft}, &schemaMD)
	assert.False(t, schemaLeft.Equal(schemaDifferentFieldMetadata))
}

func TestMetadataEqualFastOrdering(t *testing.T) {
	// Same-order metadata (including more than smallMetadataLimit keys) takes
	// the slices.Equal fast path; verify matches and mismatches still agree
	// with the general comparison.
	for _, n := range []int{0, 1, 12, 13, 64} {
		keys := make([]string, n)
		values := make([]string, n)
		for i := range keys {
			keys[i] = "key_" + string(rune('a'+i%26)) + string(rune('0'+i%10))
			values[i] = "value_" + string(rune('a'+i%26)) + string(rune('0'+i%10))
		}
		left := arrow.NewMetadata(keys, values)
		same := arrow.NewMetadata(append([]string(nil), keys...), append([]string(nil), values...))
		assert.True(t, left.Equal(same))
		assert.True(t, same.Equal(left))
		if n > 0 {
			changed := arrow.NewMetadata(append([]string(nil), keys...), append([]string(nil), values...))
			changed.Values()[n/2] = "changed"
			assert.False(t, left.Equal(changed))
			assert.False(t, changed.Equal(left))
			if n > 1 {
				reorderedKeys := append([]string(nil), keys...)
				reorderedValues := append([]string(nil), values...)
				reorderedKeys[0], reorderedKeys[1] = reorderedKeys[1], reorderedKeys[0]
				reorderedValues[0], reorderedValues[1] = reorderedValues[1], reorderedValues[0]
				reordered := arrow.NewMetadata(reorderedKeys, reorderedValues)
				assert.True(t, left.Equal(reordered))
				assert.True(t, reordered.Equal(left))
			}
		}
	}
}

func TestTypeEqualDictionaryCustomValue(t *testing.T) {
	type custom struct {
		arrow.DataType
		labels []string
	}
	dict := func(s string) *arrow.DictionaryType {
		return &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: custom{arrow.BinaryTypes.String, []string{s}}}
	}
	assert.True(t, arrow.TypeEqual(dict("a"), dict("a")))
	assert.False(t, arrow.TypeEqual(dict("a"), dict("b")))
}

func TestTypeEqualNilConcrete(t *testing.T) {
	var d *arrow.Decimal128Type
	assert.False(t, arrow.TypeEqual(d, &arrow.Decimal128Type{}))
	assert.False(t, arrow.TypeEqual(&arrow.Decimal128Type{}, d))
}
