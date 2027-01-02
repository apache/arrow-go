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
	"reflect"
	"slices"
)

type typeEqualsConfig struct {
	metadata bool
}

// TypeEqualOption is a functional option type used for configuring type
// equality checks.
type TypeEqualOption func(*typeEqualsConfig)

// CheckMetadata is an option for TypeEqual that allows checking for metadata
// equality besides type equality. It only makes sense for types with metadata.
func CheckMetadata() TypeEqualOption {
	return func(cfg *typeEqualsConfig) {
		cfg.metadata = true
	}
}

func unionChildFields(u UnionType) []Field {
	switch t := u.(type) {
	case *SparseUnionType:
		return t.children
	case *DenseUnionType:
		return t.children
	default:
		return u.Fields()
	}
}

// TypeEqual checks if two DataType are the same, optionally checking metadata
// equality for STRUCT types.
func TypeEqual(left, right DataType, opts ...TypeEqualOption) bool {
	if len(opts) == 0 {
		return typeEqual(left, right, false)
	}
	var cfg typeEqualsConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	return typeEqual(left, right, cfg.metadata)
}

// typeEqual implements TypeEqual. Taking the metadata flag directly keeps the
// config off the heap and avoids re-applying options on every recursive call.
func typeEqual(left, right DataType, metadata bool) bool {
	switch {
	case left == right:
		return true
	case left == nil || right == nil:
		return false
	}

	// An interface holding a typed nil pointer is not itself nil.
	// Identical nil pointers already matched above.
	if (reflect.ValueOf(left).Kind() == reflect.Pointer && reflect.ValueOf(left).IsNil()) ||
		(reflect.ValueOf(right).Kind() == reflect.Pointer && reflect.ValueOf(right).IsNil()) {
		return false
	}

	// Handle concrete types with fields (or parameterless concrete types that
	// callers may allocate separately) before the ID calls, so equality does
	// not pay two interface dispatches and a reflect.DeepEqual fallback.
	switch l := left.(type) {
	case *FixedSizeBinaryType:
		r, ok := right.(*FixedSizeBinaryType)
		return ok && l.ByteWidth == r.ByteWidth
	case *Decimal32Type:
		r, ok := right.(*Decimal32Type)
		return ok && l.Precision == r.Precision && l.Scale == r.Scale
	case *Decimal64Type:
		r, ok := right.(*Decimal64Type)
		return ok && l.Precision == r.Precision && l.Scale == r.Scale
	case *Decimal128Type:
		r, ok := right.(*Decimal128Type)
		return ok && l.Precision == r.Precision && l.Scale == r.Scale
	case *Decimal256Type:
		r, ok := right.(*Decimal256Type)
		return ok && l.Precision == r.Precision && l.Scale == r.Scale
	case *Time32Type:
		r, ok := right.(*Time32Type)
		return ok && l.Unit == r.Unit
	case *Time64Type:
		r, ok := right.(*Time64Type)
		return ok && l.Unit == r.Unit
	case *DurationType:
		r, ok := right.(*DurationType)
		return ok && l.Unit == r.Unit
	case *DictionaryType:
		r, ok := right.(*DictionaryType)
		if !ok {
			return false
		}
		if l.Ordered != r.Ordered {
			return false
		}
		// Shared index/value types (the common enum case) need no recursion.
		// Otherwise keep the old reflect.DeepEqual semantics exactly.
		// Custom data types may contain slices and cannot be compared with ==.
		if reflect.ValueOf(l.IndexType).Kind() == reflect.Pointer &&
			reflect.ValueOf(l.ValueType).Kind() == reflect.Pointer &&
			l.IndexType == r.IndexType && l.ValueType == r.ValueType {
			return true
		}
		return reflect.DeepEqual(l, r)
	case *NullType, *BooleanType,
		*Int8Type, *Int16Type, *Int32Type, *Int64Type,
		*Uint8Type, *Uint16Type, *Uint32Type, *Uint64Type,
		*Float16Type, *Float32Type, *Float64Type,
		*Date32Type, *Date64Type,
		*BinaryType, *StringType, *LargeBinaryType, *LargeStringType,
		*BinaryViewType, *StringViewType,
		*MonthIntervalType, *DayTimeIntervalType, *MonthDayNanoIntervalType:
		return reflect.TypeOf(left) == reflect.TypeOf(right)
	}

	if left.ID() != right.ID() {
		return false
	}

	switch l := left.(type) {
	case ExtensionType:
		return l.ExtensionEquals(right.(ExtensionType))
	case *ListType:
		r := right.(*ListType)
		if !typeEqual(l.Elem(), r.Elem(), metadata) {
			return false
		}
		if metadata && !l.elem.Metadata.Equal(r.elem.Metadata) {
			return false
		}
		return l.elem.Nullable == r.elem.Nullable
	case *LargeListType:
		r := right.(*LargeListType)
		if !typeEqual(l.Elem(), r.Elem(), metadata) {
			return false
		}
		if metadata && !l.elem.Metadata.Equal(r.elem.Metadata) {
			return false
		}
		return l.elem.Nullable == r.elem.Nullable
	case *FixedSizeListType:
		r := right.(*FixedSizeListType)
		if !typeEqual(l.Elem(), r.Elem(), metadata) {
			return false
		}
		if metadata && !l.elem.Metadata.Equal(r.elem.Metadata) {
			return false
		}
		return l.n == r.n && l.elem.Nullable == r.elem.Nullable
	case *MapType:
		r := right.(*MapType)
		if !typeEqual(l.KeyType(), r.KeyType(), metadata) {
			return false
		}
		if !typeEqual(l.ItemType(), r.ItemType(), metadata) {
			return false
		}
		if l.KeysSorted != r.KeysSorted {
			return false
		}
		if l.KeyField().Nullable != r.KeyField().Nullable {
			return false
		}
		if l.ItemField().Nullable != r.ItemField().Nullable {
			return false
		}
		if metadata {
			if !l.KeyField().Metadata.Equal(r.KeyField().Metadata) {
				return false
			}
			if !l.ItemField().Metadata.Equal(r.ItemField().Metadata) {
				return false
			}
		}
		return true
	case *StructType:
		r := right.(*StructType)
		if len(l.fields) != len(r.fields) {
			return false
		}
		for i := range l.fields {
			if !fieldEqual(&l.fields[i], &r.fields[i], metadata) {
				return false
			}
		}
		return true
	case UnionType:
		r := right.(UnionType)
		if l.Mode() != r.Mode() {
			return false
		}

		if !slices.Equal(l.ChildIDs(), r.ChildIDs()) {
			return false
		}

		// Use the internal child slices for the built-in union types so a
		// comparison does not copy the full field list on every child.
		lFields, rFields := unionChildFields(l), unionChildFields(r)
		lCodes, rCodes := l.TypeCodes(), r.TypeCodes()
		for i := range lFields {
			if !fieldEqual(&lFields[i], &rFields[i], metadata) || lCodes[i] != rCodes[i] {
				return false
			}
		}
		return true
	case *TimestampType:
		r := right.(*TimestampType)
		return l.Unit == r.Unit && l.TimeZone == r.TimeZone
	case *RunEndEncodedType:
		r := right.(*RunEndEncodedType)
		return typeEqual(l.Encoded(), r.Encoded(), metadata) &&
			typeEqual(l.runEnds, r.runEnds, metadata) &&
			l.ValueNullable == r.ValueNullable
	case *ListViewType:
		r := right.(*ListViewType)
		if !typeEqual(l.Elem(), r.Elem(), metadata) {
			return false
		}
		if metadata && !l.elem.Metadata.Equal(r.elem.Metadata) {
			return false
		}
		return l.elem.Nullable == r.elem.Nullable
	case *LargeListViewType:
		r := right.(*LargeListViewType)
		if !typeEqual(l.Elem(), r.Elem(), metadata) {
			return false
		}
		if metadata && !l.elem.Metadata.Equal(r.elem.Metadata) {
			return false
		}
		return l.elem.Nullable == r.elem.Nullable
	default:
		return reflect.DeepEqual(left, right)
	}
}
