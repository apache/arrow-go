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

package arrow

import (
	"testing"
	"time"
)

func TestTypeEqual(t *testing.T) {
	mapType := func(keysSorted bool) DataType {
		typ := MapOf(BinaryTypes.String, PrimitiveTypes.Int32)
		typ.KeysSorted = keysSorted
		return typ
	}

	tests := []struct {
		left, right   DataType
		want          bool
		checkMetadata bool
	}{
		{
			nil, nil, true, false,
		},
		{
			nil, PrimitiveTypes.Uint8, false, false,
		},
		{
			PrimitiveTypes.Float32, nil, false, false,
		},
		{
			PrimitiveTypes.Float64, PrimitiveTypes.Int32, false, false,
		},
		{
			Null, Null, true, false,
		},
		{
			Null, new(NullType), true, false,
		},
		{
			&BinaryType{}, &StringType{}, false, false,
		},
		{
			&LargeBinaryType{}, &LargeStringType{}, false, false,
		},
		{
			BinaryTypes.LargeBinary, &LargeBinaryType{}, true, false,
		},
		{
			BinaryTypes.LargeString, &LargeStringType{}, true, false,
		},
		{
			&Time32Type{Unit: Second}, &Time32Type{Unit: Second}, true, false,
		},
		{
			&Time32Type{Unit: Millisecond}, &Time32Type{Unit: Second}, false, false,
		},
		{
			&Time64Type{Unit: Nanosecond}, &Time64Type{Unit: Nanosecond}, true, false,
		},
		{
			&Time64Type{Unit: Nanosecond}, &Time64Type{Unit: Microsecond}, false, false,
		},
		{
			&TimestampType{Unit: Second, TimeZone: "UTC"}, &TimestampType{Unit: Second, TimeZone: "UTC"}, true, false,
		},
		{
			&TimestampType{Unit: Microsecond, TimeZone: "UTC"}, &TimestampType{Unit: Millisecond, TimeZone: "UTC"}, false, false,
		},
		{
			&TimestampType{Unit: Second, TimeZone: "UTC"}, &TimestampType{Unit: Second, TimeZone: "CET"}, false, false,
		},
		{
			&TimestampType{Unit: Second, TimeZone: "UTC"}, &TimestampType{Unit: Nanosecond, TimeZone: "CET"}, false, false,
		},
		{
			&ListType{elem: Field{Type: PrimitiveTypes.Uint64}}, &ListType{elem: Field{Type: PrimitiveTypes.Uint64}}, true, false,
		},
		{
			&ListType{elem: Field{Type: PrimitiveTypes.Uint64}}, &ListType{elem: Field{Type: PrimitiveTypes.Uint32}}, false, false,
		},
		{
			&ListType{elem: Field{Type: &Time32Type{Unit: Millisecond}}}, &ListType{elem: Field{Type: &Time32Type{Unit: Millisecond}}}, true, false,
		},
		{
			&ListType{elem: Field{Type: &Time32Type{Unit: Millisecond}}}, &ListType{elem: Field{Type: &Time32Type{Unit: Second}}}, false, false,
		},
		{
			&ListType{elem: Field{Type: &ListType{elem: Field{Type: PrimitiveTypes.Uint16}}}}, &ListType{elem: Field{Type: &ListType{elem: Field{Type: PrimitiveTypes.Uint16}}}}, true, false,
		},
		{
			&ListType{elem: Field{Type: &ListType{elem: Field{Type: PrimitiveTypes.Uint16}}}}, &ListType{elem: Field{Type: &ListType{elem: Field{Type: PrimitiveTypes.Uint8}}}}, false, false,
		},
		{
			&ListType{elem: Field{Type: &ListType{elem: Field{Type: &ListType{elem: Field{Type: PrimitiveTypes.Uint16}}}}}}, &ListType{elem: Field{Type: &ListType{elem: Field{Type: PrimitiveTypes.Uint8}}}}, false, false,
		},
		{
			&ListType{elem: Field{Type: PrimitiveTypes.Uint64, Nullable: true}}, &ListType{elem: Field{Type: PrimitiveTypes.Uint64, Nullable: false}}, false, true,
		},
		{
			&FixedSizeListType{n: 2, elem: Field{Type: PrimitiveTypes.Uint64, Nullable: false}}, &FixedSizeListType{n: 3, elem: Field{Type: PrimitiveTypes.Uint64, Nullable: false}}, false, true,
		},
		{
			&FixedSizeListType{n: 2, elem: Field{Type: PrimitiveTypes.Uint64, Nullable: false}}, &FixedSizeListType{n: 2, elem: Field{Type: PrimitiveTypes.Uint64, Nullable: false}}, true, true,
		},
		{
			&FixedSizeListType{n: 2, elem: Field{Type: PrimitiveTypes.Uint64, Nullable: false}}, &FixedSizeListType{n: 2, elem: Field{Type: PrimitiveTypes.Uint64, Nullable: true}}, false, true,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
			},
			false, true,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
			},
			false, false,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f0", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f0": {0}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
			},
			false, false,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			false, true,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			false, false,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
			},
			&StructType{
				fields: []Field{
					{Name: "f2", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f2": {0}},
			},
			false, false,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			true, false,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			true, false,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
				meta:  MetadataFrom(map[string]string{"k1": "v1", "k2": "v2"}),
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
				meta:  MetadataFrom(map[string]string{"k2": "v2", "k1": "v1"}),
			},
			true, true,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
				meta:  MetadataFrom(map[string]string{"k1": "v1"}),
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0}},
				meta:  MetadataFrom(map[string]string{"k1": "v2"}),
			},
			true, false,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})},
					{Name: "f2", Type: PrimitiveTypes.Float32, Nullable: false},
				},
				index: map[string][]int{"f1": {0}, "f2": {1}},
			},
			false, true,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0, 1}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0, 1}},
			},
			true, true,
		},
		{
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
				},
				index: map[string][]int{"f1": {0, 1}},
			},
			&StructType{
				fields: []Field{
					{Name: "f1", Type: PrimitiveTypes.Uint16, Nullable: true},
					{Name: "f1", Type: PrimitiveTypes.Uint32, Nullable: true},
				},
				index: map[string][]int{"f1": {0, 1}},
			},
			false, true,
		},
		{
			ListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true}),
			ListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{})}),
			true, false,
		},
		{
			ListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			ListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})}),
			false, true,
		},
		{
			LargeListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true}),
			LargeListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{})}),
			true, false,
		},
		{
			LargeListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			LargeListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})}),
			true, false,
		},
		{
			LargeListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			LargeListOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})}),
			false, true,
		},
		{
			LargeListOf(BinaryTypes.String),
			LargeListOfNonNullable(BinaryTypes.String),
			false, false,
		},
		{
			LargeListOf(BinaryTypes.String),
			ListOf(BinaryTypes.String),
			false, false,
		},
		{
			ListViewOf(BinaryTypes.String),
			ListViewOf(BinaryTypes.String),
			true, true,
		},
		{
			ListViewOf(BinaryTypes.String),
			ListViewOf(PrimitiveTypes.Int32),
			false, false,
		},
		{
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true}),
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{})}),
			true, false,
		},
		{
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})}),
			true, false,
		},
		{
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			true, true,
		},
		{
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			ListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})}),
			false, true,
		},
		{
			ListViewOf(BinaryTypes.String),
			ListViewOfNonNullable(BinaryTypes.String),
			false, false,
		},
		{
			ListViewOf(BinaryTypes.String),
			LargeListViewOf(BinaryTypes.String),
			false, false,
		},
		{
			LargeListViewOf(BinaryTypes.String),
			LargeListViewOf(BinaryTypes.String),
			true, true,
		},
		{
			LargeListViewOf(BinaryTypes.String),
			LargeListViewOf(PrimitiveTypes.Int32),
			false, false,
		},
		{
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true}),
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{})}),
			true, false,
		},
		{
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})}),
			true, false,
		},
		{
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			true, true,
		},
		{
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v1"})}),
			LargeListViewOfField(Field{Name: "item", Type: BinaryTypes.String, Nullable: true, Metadata: MetadataFrom(map[string]string{"k1": "v2"})}),
			false, true,
		},
		{
			LargeListViewOf(BinaryTypes.String),
			LargeListViewOfNonNullable(BinaryTypes.String),
			false, false,
		},
		{
			LargeListViewOf(BinaryTypes.String),
			LargeListOf(BinaryTypes.String),
			false, false,
		},
		{
			MapOf(BinaryTypes.String, PrimitiveTypes.Int32),
			MapOf(BinaryTypes.String, PrimitiveTypes.Int32),
			true, false,
		},
		{
			mapType(false),
			mapType(true),
			false, false,
		},
		{
			mapType(true),
			mapType(true),
			true, false,
		},
		{
			MapOf(PrimitiveTypes.Int32, FixedWidthTypes.Timestamp_ns),
			MapOf(PrimitiveTypes.Int32, FixedWidthTypes.Timestamp_ns),
			true, false,
		},
		{
			MapOf(BinaryTypes.String, &TimestampType{
				Unit:     0,
				TimeZone: "UTC",
				loc:      time.UTC,
			}),
			MapOf(BinaryTypes.String, &TimestampType{
				Unit:     0,
				TimeZone: "UTC",
			}),
			true, false,
		},
		{
			MapOf(PrimitiveTypes.Int32, FixedWidthTypes.Timestamp_ns),
			MapOf(PrimitiveTypes.Int32, FixedWidthTypes.Timestamp_us),
			false, false,
		},
		{
			MapOf(BinaryTypes.String, FixedWidthTypes.Timestamp_ns),
			MapOf(PrimitiveTypes.Int32, FixedWidthTypes.Timestamp_ns),
			false, false,
		},
		{
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v1"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v1"})),
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v1"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v1"})),
			true, true,
		},
		{
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v1"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v1"})),
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v2"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v2"})),
			true, false,
		},
		{
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v1"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v1"})),
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v1"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v2"})),
			false, true,
		},
		{
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v1"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v1"})),
			MapOfWithMetadata(BinaryTypes.String, MetadataFrom(map[string]string{"key": "v2"}), FixedWidthTypes.Timestamp_ns, MetadataFrom(map[string]string{"item": "v1"})),
			false, true,
		},
	}

	for _, test := range tests {
		t.Run("", func(t *testing.T) {
			var got bool
			if test.checkMetadata {
				got = TypeEqual(test.left, test.right, CheckMetadata())
			} else {
				got = TypeEqual(test.left, test.right)
			}
			if got != test.want {
				t.Fatalf("TypeEqual(%v, %v, %v): got=%v, want=%v", test.left, test.right, test.checkMetadata, got, test.want)
			}
		})
	}
}

func TestTypeEqualListViewTimestampZone(t *testing.T) {
	newType := func() *TimestampType {
		return &TimestampType{Unit: Second, TimeZone: "America/New_York"}
	}

	for _, tt := range []struct {
		name string
		of   func(DataType) DataType
	}{
		{"list_view", func(dt DataType) DataType { return ListViewOf(dt) }},
		{"large_list_view", func(dt DataType) DataType { return LargeListViewOf(dt) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			used := newType()
			left, right := tt.of(used), tt.of(newType())
			if !TypeEqual(left, right) {
				t.Fatalf("expected %v and %v to be equal", left, right)
			}

			// GetZone caches the loaded location inside the type, which
			// must not affect equality
			if _, err := used.GetZone(); err != nil {
				t.Fatal(err)
			}
			if !TypeEqual(left, right) || !TypeEqual(right, left) {
				t.Fatalf("expected %v and %v to stay equal after GetZone", left, right)
			}
		})
	}
}

func TestTypeEqualRunEndEncodedValueNullability(t *testing.T) {
	nullable := RunEndEncodedOf(PrimitiveTypes.Int16, BinaryTypes.String)
	nonNullable := RunEndEncodedOf(PrimitiveTypes.Int16, BinaryTypes.String)
	nonNullable.ValueNullable = false

	if TypeEqual(nullable, nonNullable) {
		t.Fatal("run-end encoded types with different value nullability compared equal")
	}
	if TypeEqual(nonNullable, nullable) {
		t.Fatal("run-end encoded type equality was not symmetric")
	}
	if nullable.Fingerprint() == nonNullable.Fingerprint() {
		t.Fatal("run-end encoded types with different value nullability had identical fingerprints")
	}
}
