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

package extensions

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/json"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/google/uuid"
)

// VariantType is the arrow extension type for representing Variant values as
// defined by the Parquet Variant specification for encoding and shredding values.
// The underlying storage must be a struct type with a non-nullable "metadata"
// field and at least one of "value" or "typed_value".
//
// See the documentation for [NewVariantType] for the rules for creating a variant
// type.
type VariantType struct {
	arrow.ExtensionBase

	metadataFieldIdx   int
	valueFieldIdx      int
	typedValueFieldIdx int
}

// NewDefaultVariantType creates a basic, non-shredded variant type. The underlying
// storage type will be struct<metadata: binary non-null, value: binary non-null>.
func NewDefaultVariantType() *VariantType {
	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: false})

	vt, _ := NewVariantType(s)
	return vt
}

type shreddedVariantConfig struct {
	omitLeafValue      bool
	omitAllFieldValues bool
}

// ShreddedVariantOption configures [NewShreddedVariantTypeWithOptions].
type ShreddedVariantOption func(*shreddedVariantConfig)

// WithOmitLeafValue omits the optional untyped "value" field on primitive
// shredded object fields (struct fields whose typed_value is a scalar type).
//
// The root "value" field, nested struct/list container "value" fields, and list
// element "value" fields are retained so extra object keys, non-matching
// container values, and JSON null list elements remain encodable while keeping
// Parquet writes compliant with the Variant shredding specification.
func WithOmitLeafValue() ShreddedVariantOption {
	return func(cfg *shreddedVariantConfig) {
		cfg.omitLeafValue = true
	}
}

// WithOmitAllFieldValues omits the optional untyped "value" field on all
// shredded object fields and list elements (both primitive and nested
// containers), while retaining the root "value" field required when writing to
// Parquet.
//
// Because "value" is omitted on list elements and nested containers, JSON null
// list elements, extra unshredded keys in nested objects, and values whose type
// does not match the shredded field type cannot be encoded at those paths.
//
// WithOmitAllFieldValues is a superset of [WithOmitLeafValue]; if both options
// are passed in any order, all field and list element "value" fields are omitted.
func WithOmitAllFieldValues() ShreddedVariantOption {
	return func(cfg *shreddedVariantConfig) {
		cfg.omitAllFieldValues = true
	}
}

func isShreddedContainer(dt arrow.DataType) bool {
	switch dt.(type) {
	case *arrow.StructType, arrow.ListLikeType:
		return true
	default:
		return false
	}
}

func shreddedFieldStruct(typedType arrow.DataType, omitValue bool) *arrow.StructType {
	typed := arrow.Field{Name: "typed_value", Type: typedType, Nullable: true}
	if omitValue {
		return arrow.StructOf(typed)
	}
	return arrow.StructOf(
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		typed,
	)
}

func createShreddedField(dt arrow.DataType, cfg shreddedVariantConfig) arrow.DataType {
	switch t := dt.(type) {
	case arrow.ListLikeType:
		return arrow.ListOfNonNullable(shreddedFieldStruct(
			createShreddedField(t.Elem(), cfg),
			cfg.omitAllFieldValues,
		))
	case *arrow.StructType:
		fields := make([]arrow.Field, 0, t.NumFields())
		for i := range t.NumFields() {
			f := t.Field(i)
			omitValue := cfg.omitAllFieldValues || (cfg.omitLeafValue && !isShreddedContainer(f.Type))
			fields = append(fields, arrow.Field{
				Name:     f.Name,
				Type:     shreddedFieldStruct(createShreddedField(f.Type, cfg), omitValue),
				Nullable: false,
				Metadata: f.Metadata,
			})
		}
		return arrow.StructOf(fields...)
	default:
		return dt
	}
}

// NewShreddedVariantTypeWithOptions creates a new VariantType extension type
// using the provided type to define a shredded schema, configured with opts.
//
// If dt is nil or Null, it returns [NewDefaultVariantType] with a nil error.
// Otherwise, it builds the shredded storage struct and validates it via
// [NewVariantType], returning any validation error.
func NewShreddedVariantTypeWithOptions(dt arrow.DataType, opts ...ShreddedVariantOption) (*VariantType, error) {
	var cfg shreddedVariantConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	if dt == nil || dt.ID() == arrow.NULL {
		return NewDefaultVariantType(), nil
	}

	return NewVariantType(arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
		arrow.Field{
			Name:     "typed_value",
			Type:     createShreddedField(dt, cfg),
			Nullable: true,
		}))
}

// NewShreddedVariantType creates a new VariantType extension type using the provided
// type to define a shredded schema by setting the `typed_value` field accordingly and
// properly constructing the shredded fields for structs, lists and so on.
//
// For example:
//
//	NewShreddedVariantType(arrow.StructOf(
//	     arrow.Field{Name: "latitude", Type: arrow.PrimitiveTypes.Float64},
//	     arrow.Field{Name: "longitude", Type: arrow.PrimitiveTypes.Float32}))
//
// Will create a variant type with the following structure:
//
//	arrow.StructOf(
//	     arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
//	     arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
//	     arrow.Field{Name: "typed_value", Type: arrow.StructOf(
//	       arrow.Field{Name: "latitude", Type: arrow.StructOf(
//	         arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
//	         arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Float64, Nullable: true}),
//	         Nullable: false},
//	     arrow.Field{Name: "longitude", Type: arrow.StructOf(
//	         arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true},
//	         arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Float32, Nullable: true}),
//	         Nullable: false},
//	 ), Nullable: true})
//
// This is intended to be a convenient way to create a shredded variant type from a definition
// of the fields to shred. If the provided data type is nil or Null, it will create a
// default variant type. If the resulting shredded schema is invalid, it returns nil.
func NewShreddedVariantType(dt arrow.DataType) *VariantType {
	vt, _ := NewShreddedVariantTypeWithOptions(dt)
	return vt
}

// NewVariantType creates a new variant type based on the provided storage type.
//
// The rules for a variant storage type are:
//  1. MUST be a struct
//  2. MUST have non-nullable field named "metadata" that is binary/largebinary/binary_view
//  3. Must satisfy one of the following:
//     a. Non-shredded: MUST have a field named "value" that is binary/largebinary/binary_view
//     b. Shredded: MUST have a nullable field named "typed_value" (and optionally a
//     nullable "value" field that is binary/largebinary/binary_view) where "typed_value"
//     is either a primitive type (other than an unsigned integer) or a
//     list/large_list/list_view or struct whose elements/fields satisfy:
//     i. The elements/fields must be NON-NULLABLE structs
//     ii. Each struct must contain either a single "value" or "typed_value" field,
//     or both a nullable "value" field and a nullable "typed_value" field following
//     the same rules.
//     iii. Field names in a shredded object must be unique.
//
// The only extension type supported for typed_value is the UUID extension type.
//
// Dictionary encoding is supported for metadata, not for typed_value.
func NewVariantType(storage arrow.DataType) (*VariantType, error) {
	s, ok := storage.(*arrow.StructType)
	if !ok {
		if storage == nil {
			return nil, fmt.Errorf("%w: missing storage type for variant type", arrow.ErrInvalid)
		}
		return nil, fmt.Errorf("%w: bad storage type %s for variant type", arrow.ErrInvalid, storage.Name())
	}

	var (
		metadataFieldIdx   = -1
		valueFieldIdx      = -1
		typedValueFieldIdx = -1
	)

	if metadataFieldIdx, ok = s.FieldIdx("metadata"); !ok {
		return nil, fmt.Errorf("%w: missing non-nullable field 'metadata' in variant storage type", arrow.ErrInvalid)
	}

	var valueOk, typedValueOk bool
	valueFieldIdx, valueOk = s.FieldIdx("value")
	typedValueFieldIdx, typedValueOk = s.FieldIdx("typed_value")

	if !valueOk && !typedValueOk {
		return nil, fmt.Errorf("%w: there must be at least one of 'value' or 'typed_value' fields in variant storage type", arrow.ErrInvalid)
	}

	if s.NumFields() == 3 && (!valueOk || !typedValueOk) {
		return nil, fmt.Errorf("%w: has 3 fields, but missing one of 'value' or 'typed_value' fields", arrow.ErrInvalid)
	}

	if s.NumFields() > 3 {
		return nil, fmt.Errorf("%w: too many fields in variant storage type, expected 2 or 3", arrow.ErrInvalid)
	}

	mdField := s.Field(metadataFieldIdx)
	if mdField.Nullable {
		return nil, fmt.Errorf("%w: metadata field must be non-nullable binary type, got %s", arrow.ErrInvalid, mdField.Type.Name())
	}

	if !isBinary(mdField.Type) {
		if mdField.Type.ID() != arrow.DICTIONARY || !isBinary(mdField.Type.(*arrow.DictionaryType).ValueType) {
			return nil, fmt.Errorf("%w: metadata field must be non-nullable binary type, got %s", arrow.ErrInvalid, mdField.Type.Name())
		}
	}

	if valueOk {
		valField := s.Field(valueFieldIdx)
		if !isBinary(valField.Type) {
			return nil, fmt.Errorf("%w: value field must be binary type, got %s", arrow.ErrInvalid, valField.Type.Name())
		}
	}

	if !typedValueOk {
		return &VariantType{
			ExtensionBase:      arrow.ExtensionBase{Storage: storage},
			metadataFieldIdx:   metadataFieldIdx,
			valueFieldIdx:      valueFieldIdx,
			typedValueFieldIdx: -1,
		}, nil
	}

	typedValueField := s.Field(typedValueFieldIdx)
	if !typedValueField.Nullable {
		return nil, fmt.Errorf("%w: typed_value field must be nullable", arrow.ErrInvalid)
	}

	if err := validateRootTypedValue(typedValueField.Type); err != nil {
		return nil, err
	}

	return &VariantType{
		ExtensionBase:      arrow.ExtensionBase{Storage: storage},
		metadataFieldIdx:   metadataFieldIdx,
		valueFieldIdx:      valueFieldIdx,
		typedValueFieldIdx: typedValueFieldIdx,
	}, nil
}

func (*VariantType) ArrayType() reflect.Type {
	return reflect.TypeOf(VariantArray{})
}

func (v *VariantType) Metadata() arrow.Field {
	return v.StorageType().(*arrow.StructType).Field(v.metadataFieldIdx)
}

func (v *VariantType) Value() arrow.Field {
	if v.valueFieldIdx == -1 {
		return arrow.Field{}
	}
	return v.StorageType().(*arrow.StructType).Field(v.valueFieldIdx)
}

func (v *VariantType) TypedValue() arrow.Field {
	if v.typedValueFieldIdx == -1 {
		return arrow.Field{}
	}

	return v.StorageType().(*arrow.StructType).Field(v.typedValueFieldIdx)
}

const (
	// VariantExtensionName is the canonical Arrow extension type name.
	// See https://arrow.apache.org/docs/format/CanonicalExtensions.html#parquet-variant
	VariantExtensionName = "arrow.parquet.variant"

	// LegacyVariantExtensionName was used by arrow-go before the canonical
	// name landed. It is still accepted when reading IPC so older data
	// continues to deserialize as VariantType.
	LegacyVariantExtensionName = "parquet.variant"
)

// IsVariantExtensionName reports whether name is the canonical or historical
// Variant extension type name.
func IsVariantExtensionName(name string) bool {
	return name == VariantExtensionName || name == LegacyVariantExtensionName
}

func (*VariantType) ExtensionName() string { return VariantExtensionName }

func (v *VariantType) String() string {
	return fmt.Sprintf("extension<%s>", v.ExtensionName())
}

func variantExtensionEquals(storage arrow.DataType, other arrow.ExtensionType) bool {
	return IsVariantExtensionName(other.ExtensionName()) &&
		arrow.TypeEqual(storage, other.StorageType())
}

func (v *VariantType) ExtensionEquals(other arrow.ExtensionType) bool {
	return variantExtensionEquals(v.Storage, other)
}

func asVariantType(dt arrow.ExtensionType) *VariantType {
	if vt, ok := dt.(*VariantType); ok {
		return vt
	}
	vt, err := NewVariantType(dt.StorageType())
	if err != nil {
		panic(err)
	}
	return vt
}

func (*VariantType) Serialize() string { return "" }
func (*VariantType) Deserialize(storageType arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return NewVariantType(storageType)
}

func (*VariantType) ParquetLogicalType() schema.LogicalType {
	return schema.VariantLogicalType{}
}

func (v *VariantType) NewBuilder(mem memory.Allocator) array.Builder {
	return NewVariantBuilder(mem, v)
}

func isBinary(dt arrow.DataType) bool {
	return dt.ID() == arrow.BINARY || dt.ID() == arrow.LARGE_BINARY ||
		dt.ID() == arrow.BINARY_VIEW
}

func validateRootTypedValue(dt arrow.DataType) error {
	err := validateTypedValue(dt)
	if err != nil && dt.ID() != arrow.EXTENSION {
		if _, nested := dt.(arrow.NestedType); nested {
			// Do not format the full type: a rejected extension's storage may refer back to itself.
			return fmt.Errorf("%w: typed_value field must be a valid nested type", err)
		}
	}
	return err
}

func validateTypedValue(dt arrow.DataType) error {
	switch dt.ID() {
	case arrow.NULL:
		return fmt.Errorf("%w: typed_value field must not be null type", arrow.ErrInvalid)
	case arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64:
		return fmt.Errorf("%w: unsigned typed_value %s is not a valid shredded variant type", arrow.ErrInvalid, dt.Name())
	case arrow.DICTIONARY:
		return fmt.Errorf("%w: dictionary typed_value is not a valid shredded variant type", arrow.ErrInvalid)
	case arrow.EXTENSION:
		// UUID is the only extension type the variant builder and readers can encode.
		// Rejecting the rest here, without looking at their storage, also keeps
		// extension types that wrap other extensions or themselves out of validation.
		if _, ok := dt.(*UUIDType); !ok {
			return fmt.Errorf("%w: extension typed_value %s is not a valid shredded variant type",
				arrow.ErrInvalid, dt.(arrow.ExtensionType).ExtensionName())
		}
		return nil
	}
	if nt, ok := dt.(arrow.NestedType); ok {
		return validateNestedType(nt)
	}
	return nil
}

func validateShreddedField(s *arrow.StructType) error {
	switch s.NumFields() {
	case 1:
		f := s.Field(0)
		if f.Name == "value" && isBinary(f.Type) {
			return nil
		}
		if f.Name == "typed_value" {
			return validateTypedValue(f.Type)
		}
	case 2:
		valField, ok := s.FieldByName("value")
		if !ok || !valField.Nullable || !isBinary(valField.Type) {
			return arrow.ErrInvalid
		}

		typedField, ok := s.FieldByName("typed_value")
		if !ok || !typedField.Nullable {
			return arrow.ErrInvalid
		}

		return validateTypedValue(typedField.Type)
	}
	return arrow.ErrInvalid
}

func validateNestedType(dt arrow.NestedType) error {
	switch t := dt.(type) {
	case arrow.ListLikeType:
		if t.ElemField().Nullable {
			return arrow.ErrInvalid
		}

		s, ok := t.Elem().(*arrow.StructType)
		if !ok {
			return arrow.ErrInvalid
		}

		return validateShreddedField(s)
	case *arrow.StructType:
		if t.NumFields() == 0 {
			return arrow.ErrInvalid
		}

		for i := range t.NumFields() {
			f := t.Field(i)
			if first, _ := t.FieldIdx(f.Name); first != i {
				return fmt.Errorf("%w: duplicate shredded object field %q", arrow.ErrInvalid, f.Name)
			}
			if f.Nullable {
				return arrow.ErrInvalid
			}

			s, ok := f.Type.(*arrow.StructType)
			if !ok {
				return arrow.ErrInvalid
			}

			if err := validateShreddedField(s); err != nil {
				return err
			}
		}

		return nil
	default:
		return arrow.ErrInvalid
	}
}

// VariantArray is an extension Array type containing Variant values which may
// potentially be shredded into multiple fields.
type VariantArray struct {
	array.ExtensionArrayBase

	rdr     variantReader
	rdrErr  error
	initRdr sync.Once
}

func (v *VariantArray) initReader() {
	// initialize a reader that coalesces shredded fields back into a variant
	// or just returns the basic variants if the array is not shredded.
	v.initRdr.Do(func() {
		vt := asVariantType(v.ExtensionType())
		st := v.Storage().(*array.Struct)
		metaField := st.Field(vt.metadataFieldIdx)
		metadata, ok := metaField.(arrow.TypedArray[[]byte])
		if !ok {
			// we already validated that if the metadata field isn't a binary
			// type directly, it must be a dictionary with a binary value type.
			metadata, _ = array.NewDictWrapper[[]byte](metaField.(*array.Dictionary))
		}

		var value arrow.TypedArray[[]byte]
		if vt.valueFieldIdx != -1 {
			valueField := st.Field(vt.valueFieldIdx)
			value = valueField.(arrow.TypedArray[[]byte])
		}

		var ivreader typedValReader
		var err error
		if vt.typedValueFieldIdx != -1 {
			ivreader, err = getReader(st.Field(vt.typedValueFieldIdx))
			if err != nil {
				v.rdrErr = err
				return
			}
			v.rdr = &shreddedVariantReader{
				metadata: metadata,
				root:     fieldReaderPair{values: value, typedVal: ivreader},
			}
		} else {
			v.rdr = &basicVariantReader{
				metadata: metadata,
				value:    value,
			}
		}
	})
}

// Metadata returns the metadata column of the variant array, containing the
// metadata for each variant value.
func (v *VariantArray) Metadata() arrow.TypedArray[[]byte] {
	vt := asVariantType(v.ExtensionType())
	return v.Storage().(*array.Struct).Field(vt.metadataFieldIdx).(arrow.TypedArray[[]byte])
}

// UntypedValues returns the untyped variant values for each element of the array,
// if the array is not shredded this will contain the variant bytes for each value.
// If the array is shredded, this will contain any variant values that are either
// partially shredded objects or are not shredded at all (e.g. a value that doesn't
// match the types of the shredding).
//
// The shredded array and the untyped values array together are used to encode a
// single value. If this is not encoding shredded object fields, then a given index
// will never be null in both arrays. (A null value will be an encoded null variant value
// in this array with a null in the shredded array).
//
// If both arrays are null for a given index (only valid for shredded object fields),
// it means that the value is missing entirely (as opposed to existing and having a
// value of null).
func (v *VariantArray) UntypedValues() arrow.TypedArray[[]byte] {
	vt := asVariantType(v.ExtensionType())
	if vt.valueFieldIdx == -1 {
		return nil
	}
	return v.Storage().(*array.Struct).Field(vt.valueFieldIdx).(arrow.TypedArray[[]byte])
}

// Shredded returns the typed array for the shredded values of the variant array,
// following the rules of the Parquet Variant specification. As such, this array will
// always be either a struct, a list, or a primitive array.
//
// The reason for exposing this is to allow users to quickly access one of the shredded
// fields without having to decode the entire variant value.
func (v *VariantArray) Shredded() arrow.Array {
	vt := asVariantType(v.ExtensionType())
	if vt.typedValueFieldIdx == -1 {
		return nil
	}

	return v.Storage().(*array.Struct).Field(vt.typedValueFieldIdx)
}

// IsShredded returns true if the variant has shredded columns.
func (v *VariantArray) IsShredded() bool {
	return asVariantType(v.ExtensionType()).typedValueFieldIdx != -1
}

// VariantType returns the array's extension type without the ExtensionType cast.
func (v *VariantArray) VariantType() *VariantType {
	return v.ExtensionType().(*VariantType)
}

// UnshredVariant returns an equivalent VariantArray in the non-shredded layout
// (a struct of metadata and value), reassembling each row's value from the
// shredded typed_value and value columns. If the array is already non-shredded
// it is returned unchanged with an added reference so callers can Release it the
// same way.
//
// A physically null row becomes null. A present row that holds an encoded variant
// null (the 0x00 value) stays present.
func UnshredVariant(arr *VariantArray, mem memory.Allocator) (*VariantArray, error) {
	if !arr.IsShredded() {
		arr.Retain()

		return arr, nil
	}

	// Rebuild through the default-type builder rather than reusing the input's
	// metadata column: that column may be dictionary- or large-binary-encoded,
	// while the non-shredded layout requires plain binary metadata.
	bldr := NewVariantBuilder(mem, NewDefaultVariantType())
	defer bldr.Release()
	bldr.Reserve(arr.Len())

	var (
		rdr     *shreddedVariantReader
		st      variantEncodeState
		storage = arr.Storage()
	)
	for i := range arr.Len() {
		if storage.IsNull(i) {
			bldr.AppendNull()

			continue
		}
		if rdr == nil {
			arr.initReader()
			if arr.rdrErr != nil {
				return nil, fmt.Errorf("variant: reassembling shredded row %d: %w", i, arr.rdrErr)
			}
			rdr = arr.rdr.(*shreddedVariantReader)
		}
		val, err := rdr.encodeRow(&st, i)
		if err != nil {
			return nil, fmt.Errorf("variant: reassembling shredded row %d: %w", i, err)
		}
		bldr.Append(val)
	}

	return bldr.NewArray().(*VariantArray), nil
}

// IsNull will also take into account the special case where there is an
// encoded null variant in the untyped values array for this index and return
// appropriately.
func (v *VariantArray) IsNull(i int) bool {
	if v.Storage().IsNull(i) {
		return true
	}

	vt := asVariantType(v.ExtensionType())
	if vt.typedValueFieldIdx != -1 {
		typedArr := v.Storage().(*array.Struct).Field(vt.typedValueFieldIdx)
		if !typedArr.IsNull(i) {
			return false
		}
	}

	if vt.valueFieldIdx == -1 {
		// No residual value column: a null typed_value means the value is missing.
		return true
	}

	valArr := v.Storage().(*array.Struct).Field(vt.valueFieldIdx)
	if valArr.IsNull(i) {
		return true
	}
	b := valArr.(arrow.TypedArray[[]byte]).Value(i)
	return len(b) == 1 && b[0] == 0 // variant null
}

func (v *VariantArray) IsValid(i int) bool {
	return !v.IsNull(i)
}

func (v *VariantArray) String() string {
	o := new(strings.Builder)
	o.WriteString("VariantArray[")
	for i := 0; i < v.Len(); i++ {
		if i > 0 {
			o.WriteString(" ")
		}
		if v.IsNull(i) {
			o.WriteString(array.NullValueStr)
			continue
		}

		val, err := v.Value(i)
		if err != nil {
			fmt.Fprintf(o, "error: %v", err)
			continue
		}

		o.WriteString(val.String())
	}
	o.WriteString("]")
	return o.String()
}

func (v *VariantArray) Value(i int) (variant.Value, error) {
	if v.Storage().IsNull(i) {
		return variant.NullValue, nil
	}

	v.initReader()
	if v.rdrErr != nil {
		return variant.Value{}, v.rdrErr
	}

	return v.rdr.Value(i)
}

func (v *VariantArray) Values() ([]variant.Value, error) {
	values := make([]variant.Value, v.Len())
	for i := range v.Len() {
		val, err := v.Value(i)
		if err != nil {
			return nil, fmt.Errorf("error getting value at index %d: %w", i, err)
		}
		values[i] = val
	}
	return values, nil
}

func (v *VariantArray) ValueStr(i int) string {
	if v.IsNull(i) {
		return array.NullValueStr
	}

	val, err := v.Value(i)
	if err != nil {
		return fmt.Sprintf("error: %v", err)
	}

	return val.String()
}

func (v *VariantArray) MarshalJSON() ([]byte, error) {
	values := make([]any, v.Len())
	for i := range v.Len() {
		if v.IsNull(i) {
			values[i] = nil
			continue
		}

		val, err := v.Value(i)
		if err != nil {
			values[i] = fmt.Sprintf("error: %v", err)
			continue
		}

		values[i] = val.Value()
	}
	return json.Marshal(values)
}

func (v *VariantArray) GetOneForMarshal(i int) any {
	if v.IsNull(i) {
		return nil
	}

	val, err := v.Value(i)
	if err != nil {
		return fmt.Sprintf("error: %v", err)
	}

	return val.Value()
}

func (v *VariantArray) ValueAsAny(i int) any {
	if v.IsNull(i) {
		return nil
	}
	val, err := v.Value(i)
	if err != nil {
		return err
	}
	return val.Value()
}

type variantReader interface {
	IsNull(i int) bool
	Value(i int) (variant.Value, error)
}

type basicVariantReader struct {
	metadata arrow.TypedArray[[]byte]
	value    arrow.TypedArray[[]byte]
}

func (r *basicVariantReader) IsNull(i int) bool {
	if r.value.IsNull(i) {
		return true
	}

	// special case for null variant
	val := r.value.Value(i)
	return len(val) == 1 && val[0] == 0
}

func (r *basicVariantReader) Value(i int) (variant.Value, error) {
	if r.IsNull(i) {
		return variant.NullValue, nil
	}

	meta := r.metadata.Value(i)
	val := r.value.Value(i)

	return variant.New(meta, val)
}

type primitiveValReader struct {
	arr    arrow.Array
	append func(*variant.Builder, int) error
}

func (r primitiveValReader) isNull(i int) bool { return r.arr.IsNull(i) }

func (r primitiveValReader) appendTo(st *variantEncodeState, i int) error {
	return r.append(st.b, i)
}

func createPrimitiveVariantReader(arr arrow.Array) (typedValReader, error) {
	switch a := arr.(type) {
	case *array.Boolean:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendBool(a.Value(i)) }}, nil
	case *array.Int8:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendInt(int64(a.Value(i))) }}, nil
	case *array.Int16:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendInt(int64(a.Value(i))) }}, nil
	case *array.Int32:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendInt(int64(a.Value(i))) }}, nil
	case *array.Int64:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendInt(a.Value(i)) }}, nil
	case *array.Float32:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendFloat32(a.Value(i)) }}, nil
	case *array.Float64:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendFloat64(a.Value(i)) }}, nil
	case array.StringLike:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendString(a.Value(i)) }}, nil
	case arrow.TypedArray[[]byte]:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendBinary(a.Value(i)) }}, nil
	case *array.Date32:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendDate(a.Value(i)) }}, nil
	case *array.Time64:
		if a.DataType().(*arrow.Time64Type).Unit != arrow.Microsecond {
			return nil, fmt.Errorf("%w: unsupported time64 unit %s for variant",
				arrow.ErrInvalid, a.DataType().(*arrow.Time64Type).Unit)
		}
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendTimeMicro(a.Value(i)) }}, nil
	case *array.Timestamp:
		dt := a.DataType().(*arrow.TimestampType)
		var useMicros bool
		switch dt.Unit {
		case arrow.Microsecond:
			useMicros = true
		case arrow.Nanosecond:
			useMicros = false
		default:
			return nil, fmt.Errorf("%w: unsupported timestamp unit %s for variant",
				arrow.ErrInvalid, dt.Unit)
		}
		useUTC := dt.TimeZone != ""
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendTimestamp(a.Value(i), useMicros, useUTC) }}, nil
	case *UUIDArray:
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendUUID(a.Value(i)) }}, nil
	case *array.Decimal32:
		scale := uint8(a.DataType().(*arrow.Decimal32Type).Scale)
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendDecimal4(scale, a.Value(i)) }}, nil
	case *array.Decimal64:
		scale := uint8(a.DataType().(*arrow.Decimal64Type).Scale)
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendDecimal8(scale, a.Value(i)) }}, nil
	case *array.Decimal128:
		scale := uint8(a.DataType().(*arrow.Decimal128Type).Scale)
		return primitiveValReader{a, func(b *variant.Builder, i int) error { return b.AppendDecimal16(scale, a.Value(i)) }}, nil
	}

	return nil, fmt.Errorf("%w: unsupported primitive type %s for variant",
		arrow.ErrInvalid, arr.DataType().String())
}

func getReader(typedArr arrow.Array) (typedValReader, error) {
	switch arr := typedArr.(type) {
	case *array.Struct:
		objType := arr.DataType().(*arrow.StructType)
		fieldReaders := make([]typedFieldReader, 0, arr.NumField())
		for i := range arr.NumField() {
			name := objType.Field(i).Name
			// Low-level array data can carry a child type that differs from the schema.
			if first, _ := objType.FieldIdx(name); first != i {
				return nil, fmt.Errorf("%w: duplicate shredded object field %q", arrow.ErrInvalid, name)
			}
			child := arr.Field(i).(*array.Struct)
			childType := child.DataType().(*arrow.StructType)

			valueIdx, _ := childType.FieldIdx("value")
			var valueArr arrow.TypedArray[[]byte]
			if valueIdx != -1 {
				valueArr = child.Field(valueIdx).(arrow.TypedArray[[]byte])
			}

			typedValueIdx, exists := childType.FieldIdx("typed_value")
			if !exists {
				fieldReaders = append(fieldReaders, typedFieldReader{
					name: name,
					rdr:  fieldReaderPair{values: valueArr},
				})
				continue
			}

			typedRdr, err := getReader(child.Field(typedValueIdx))
			if err != nil {
				return nil, fmt.Errorf("error getting typed value reader for field %s: %w", name, err)
			}

			fieldReaders = append(fieldReaders, typedFieldReader{
				name: name,
				rdr: fieldReaderPair{
					values:   valueArr,
					typedVal: typedRdr,
				},
			})
		}

		return &typedObjReader{
			objArr: arr,
			fields: fieldReaders,
		}, nil
	case array.ListLike:
		listValues := arr.ListValues().(*array.Struct)
		elemType := listValues.DataType().(*arrow.StructType)

		var valueArr arrow.TypedArray[[]byte]
		var typedRdr typedValReader

		valueIdx, _ := elemType.FieldIdx("value")
		if valueIdx != -1 {
			valueArr = listValues.Field(valueIdx).(arrow.TypedArray[[]byte])
		}

		typedValueIdx, _ := elemType.FieldIdx("typed_value")
		if typedValueIdx != -1 {
			var err error
			typedRdr, err = getReader(listValues.Field(typedValueIdx))
			if err != nil {
				return nil, fmt.Errorf("error getting typed value reader: %w", err)
			}
		}

		return &typedListReader{
			listArr: arr,
			elemRdr: fieldReaderPair{values: valueArr, typedVal: typedRdr},
		}, nil
	default:
		return createPrimitiveVariantReader(arr)
	}
}

type variantEncodeState struct {
	b       *variant.Builder
	meta    variant.Metadata
	fields  []variant.FieldEntry
	offsets []int
}

func (st *variantEncodeState) resetForMeta(meta variant.Metadata) {
	st.meta = meta
	st.fields = st.fields[:0]
	st.offsets = st.offsets[:0]

	if st.b == nil {
		st.b = variant.NewBuilderFromMeta(meta)
		st.b.SetAllowDuplicates(true)
		return
	}

	st.b.Reset()
	for id := range meta.DictionarySize() {
		key, _ := meta.KeyAt(id)
		if st.b.AddKey(key) != id {
			// Metadata contains duplicate keys whose original IDs must be preserved.
			st.b = variant.NewBuilderFromMeta(meta)
			st.b.SetAllowDuplicates(true)
			return
		}
	}
}

type typedValReader interface {
	isNull(i int) bool
	appendTo(st *variantEncodeState, i int) error
}

type fieldReaderPair struct {
	values   arrow.TypedArray[[]byte]
	typedVal typedValReader
}

func (r fieldReaderPair) isPresent(i int) bool {
	if r.typedVal != nil && !r.typedVal.isNull(i) {
		return true
	}
	return r.values != nil && r.values.IsValid(i)
}

func (r fieldReaderPair) appendTo(st *variantEncodeState, i int) error {
	hasTyped := r.typedVal != nil && !r.typedVal.isNull(i)
	hasValue := r.values != nil && r.values.IsValid(i)

	if !hasTyped {
		if !hasValue {
			return st.b.AppendNull()
		}
		val := r.values.Value(i)
		if _, err := variant.NewWithMetadata(st.meta, val); err != nil {
			return err
		}
		return st.b.UnsafeAppendEncoded(val)
	}

	if objRdr, ok := r.typedVal.(*typedObjReader); ok {
		var residual []byte
		if hasValue {
			residual = r.values.Value(i)
		}
		return objRdr.appendWithResidual(st, i, residual, hasValue)
	}

	if hasValue {
		return errors.New("invalid variant, conflicting value and typed_value")
	}
	return r.typedVal.appendTo(st, i)
}

type typedFieldReader struct {
	name string
	rdr  fieldReaderPair
}

type typedObjReader struct {
	objArr *array.Struct
	fields []typedFieldReader
}

func (v *typedObjReader) isNull(i int) bool {
	return v.objArr.IsNull(i)
}

func (v *typedObjReader) appendTo(st *variantEncodeState, i int) error {
	return v.appendWithResidual(st, i, nil, false)
}

func (v *typedObjReader) appendWithResidual(st *variantEncodeState, i int, residual []byte, hasResidual bool) error {
	objStart := st.b.Offset()
	fieldBase := len(st.fields)

	for idx := range v.fields {
		f := &v.fields[idx]
		if !f.rdr.isPresent(i) {
			continue
		}
		st.fields = append(st.fields, st.b.NextField(objStart, f.name))
		if err := f.rdr.appendTo(st, i); err != nil {
			return fmt.Errorf("error reading typed value for field %s at index %d: %w", f.name, i, err)
		}
	}

	if hasResidual {
		obj, err := variant.NewWithMetadata(st.meta, residual)
		if err != nil {
			return err
		}

		objval, ok := obj.Value().(variant.ObjectValue)
		if !ok {
			return fmt.Errorf("%w: expected object value, got %T", arrow.ErrInvalid, obj.Value())
		}

		for key, field := range objval.Values() {
			st.fields = append(st.fields, st.b.NextField(objStart, key))
			if err := st.b.UnsafeAppendEncoded(field.Bytes()); err != nil {
				return fmt.Errorf("error appending field %s: %w", key, err)
			}
		}
	}

	err := st.b.FinishObject(objStart, st.fields[fieldBase:])
	clear(st.fields[fieldBase:])
	st.fields = st.fields[:fieldBase]
	return err
}

type typedListReader struct {
	listArr array.ListLike
	elemRdr fieldReaderPair
}

func (v *typedListReader) isNull(i int) bool {
	return v.listArr.IsNull(i)
}

func (v *typedListReader) appendTo(st *variantEncodeState, i int) error {
	start, end := v.listArr.ValueOffsets(i)
	arrStart := st.b.Offset()
	offsetBase := len(st.offsets)

	for j := start; j < end; j++ {
		st.offsets = append(st.offsets, st.b.NextElement(arrStart))
		if err := v.elemRdr.appendTo(st, int(j)); err != nil {
			return fmt.Errorf("error reading typed value at index %d: %w", j, err)
		}
	}

	err := st.b.FinishArray(arrStart, st.offsets[offsetBase:])
	st.offsets = st.offsets[:offsetBase]
	return err
}

type shreddedVariantReader struct {
	metadata arrow.TypedArray[[]byte]
	root     fieldReaderPair
}

func (v *shreddedVariantReader) IsNull(i int) bool {
	if v.metadata.IsNull(i) {
		return true
	}

	if !v.root.typedVal.isNull(i) {
		return false
	}

	if v.root.values == nil || v.root.values.IsNull(i) {
		return true
	}

	val := v.root.values.Value(i)
	return len(val) == 1 && val[0] == 0 // variant null
}

func (v *shreddedVariantReader) encodeRow(st *variantEncodeState, i int) (variant.Value, error) {
	if v.IsNull(i) {
		return variant.NullValue, nil
	}

	metaBytes := v.metadata.Value(i)
	meta, err := variant.NewMetadata(metaBytes)
	if err != nil {
		return variant.NullValue, fmt.Errorf("error reading metadata at index %d: %w", i, err)
	}

	st.resetForMeta(meta)
	if err := v.root.appendTo(st, i); err != nil {
		return variant.NullValue, fmt.Errorf("error constructing variant at index %d: %w", i, err)
	}
	return st.b.Build()
}

func (v *shreddedVariantReader) Value(i int) (variant.Value, error) {
	var st variantEncodeState
	return v.encodeRow(&st, i)
}

// VariantBuilder is an array builder for both shredded or non-shredded variant extension
// arrays. It allows you to append variant values, and will appropriately shred them
// if it is able to do so based on the underlying storage type.
type VariantBuilder struct {
	*array.ExtensionBuilder
	shreddedSchema shreddedSchema

	structBldr *array.StructBuilder
	metaBldr   array.BinaryLikeBuilder
	valueBldr  array.BinaryLikeBuilder
	typedBldr  shreddedBuilder
}

type binaryDictBuilderAdapter struct {
	*array.BinaryDictionaryBuilder
}

func (b *binaryDictBuilderAdapter) ReserveData(int) {}

func (b *binaryDictBuilderAdapter) AppendValues(v [][]byte, valids []bool) {
	if len(valids) == 0 {
		for _, val := range v {
			b.Append(val)
		}
		return
	}

	for i, valid := range valids {
		if !valid {
			b.AppendNull()
		} else {
			b.Append(v[i])
		}
	}
}

func (b *binaryDictBuilderAdapter) UnsafeAppend(v []byte) {
	b.Append(v)
}

func (b *binaryDictBuilderAdapter) Append(v []byte) {
	if err := b.BinaryDictionaryBuilder.Append(v); err != nil {
		panic(fmt.Sprintf("error appending value %s to binary dictionary builder: %v", string(v), err))
	}
}

// NewVariantBuilder creates a new VariantBuilder for the given variant type which may
// or may not be shredded.
func NewVariantBuilder(mem memory.Allocator, dt *VariantType) *VariantBuilder {
	shreddedSchema := getShreddedSchema(dt)
	bldr := array.NewExtensionBuilder(mem, dt)

	structBldr := bldr.StorageBuilder().(*array.StructBuilder)
	valueBldr, typedBldr := shreddedChildBuilders(structBldr, shreddedSchema.variantIdx, shreddedSchema.typedIdx, shreddedSchema.typedSchema)

	var metaBldr array.BinaryLikeBuilder
	switch b := structBldr.FieldBuilder(shreddedSchema.metadataIdx).(type) {
	case *array.BinaryDictionaryBuilder:
		metaBldr = &binaryDictBuilderAdapter{BinaryDictionaryBuilder: b}
	case array.BinaryLikeBuilder:
		metaBldr = b
	}

	return &VariantBuilder{
		ExtensionBuilder: bldr,
		shreddedSchema:   shreddedSchema,
		structBldr:       structBldr,
		metaBldr:         metaBldr,
		valueBldr:        valueBldr,
		typedBldr:        typedBldr,
	}
}

func appendShredded(typedBldr shreddedBuilder, valueBldr array.BinaryLikeBuilder, v variant.Value, target, field string) error {
	if typedBldr == nil {
		valueBldr.Append(v.Bytes())
		return nil
	}
	residual, err := typedBldr.tryTyped(v)
	if err != nil {
		return err
	}
	if len(residual) > 0 {
		if valueBldr == nil {
			if target == "field" {
				return fmt.Errorf("variant builder: cannot encode untyped residual value for field %q without a 'value' field", field)
			}
			return fmt.Errorf("variant builder: cannot encode untyped residual value for %s without a 'value' field", target)
		}
		valueBldr.Append(residual)
		return nil
	}
	if valueBldr != nil {
		valueBldr.AppendNull()
	}
	return nil
}

func (b *VariantBuilder) append(v variant.Value) error {
	b.structBldr.Append(true)
	b.metaBldr.Append(v.Metadata().Bytes())
	return appendShredded(b.typedBldr, b.valueBldr, v, "variant root", "")
}

// Append appends a variant value to the builder, shredding it according to the
// storage schema. If a shredded schema omits 'value' where an untyped residual
// value is required, or if an object omits a required non-nullable shredded
// field, Append panics and leaves the builder unusable (callers should discard it).
func (b *VariantBuilder) Append(v variant.Value) {
	if err := b.append(v); err != nil {
		panic(err.Error())
	}
}

func (b *VariantBuilder) Unmarshal(dec *json.Decoder) error {
	for dec.More() {
		if err := b.UnmarshalOne(dec); err != nil {
			return err
		}
	}
	return nil
}

func (b *VariantBuilder) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	t, err := dec.Token()
	if err != nil {
		return err
	}

	if delim, ok := t.(json.Delim); !ok || delim != '[' {
		return fmt.Errorf("variant builder must unpack from json array, found %s", delim)
	}

	return b.Unmarshal(dec)
}

// UnmarshalOne decodes a single JSON value into the builder. If the value is
// incompatible with the shredded schema, it returns an error and leaves the
// builder unusable (callers should discard it).
func (b *VariantBuilder) UnmarshalOne(dec *json.Decoder) error {
	v, err := variant.Unmarshal(dec, false)
	if err != nil {
		return fmt.Errorf("error unmarshalling variant value: %w", err)
	}

	return b.append(v)
}

func variantTypeFromArrow(dt arrow.DataType) variant.Type {
	switch dt.ID() {
	case arrow.BOOL:
		return variant.Bool
	case arrow.INT8:
		return variant.Int8
	case arrow.INT16:
		return variant.Int16
	case arrow.INT32:
		return variant.Int32
	case arrow.INT64:
		return variant.Int64
	case arrow.FLOAT32:
		return variant.Float
	case arrow.FLOAT64:
		return variant.Double
	case arrow.STRING, arrow.LARGE_STRING, arrow.STRING_VIEW:
		return variant.String
	case arrow.BINARY, arrow.LARGE_BINARY, arrow.BINARY_VIEW:
		return variant.Binary
	case arrow.DATE32:
		return variant.Date
	case arrow.TIME64:
		if dt.(*arrow.Time64Type).Unit == arrow.Microsecond {
			return variant.Time
		}
	case arrow.TIMESTAMP:
		dt := dt.(*arrow.TimestampType)
		isTimeZoneAware := dt.TimeZone != ""
		switch dt.Unit {
		case arrow.Microsecond:
			if isTimeZoneAware {
				return variant.TimestampMicros
			}
			return variant.TimestampMicrosNTZ
		case arrow.Nanosecond:
			if isTimeZoneAware {
				return variant.TimestampNanos
			}
			return variant.TimestampNanosNTZ
		}
	case arrow.DECIMAL32:
		return variant.Decimal4
	case arrow.DECIMAL64:
		return variant.Decimal8
	case arrow.DECIMAL128:
		return variant.Decimal16
	case arrow.EXTENSION:
		extType, ok := dt.(arrow.ExtensionType)
		if !ok {
			break
		}

		switch extType.ExtensionName() {
		case "arrow.uuid":
			return variant.UUID
		case "arrow.json":
			return variant.String
		}
	}

	panic(fmt.Sprintf("unsupported arrow type %s for variant", dt.String()))
}

type variantSchema interface {
	Type() variant.Type
}

type objFieldSchema struct {
	fieldName string
	schema    variantSchema

	variantIdx int
	typedIdx   int
	required   bool
}

type shreddedObjSchema struct {
	fields    []objFieldSchema
	schemaMap map[string]int
}

func (shreddedObjSchema) Type() variant.Type {
	return variant.Object
}

type shreddedArraySchema struct {
	elemSchema variantSchema

	elemVariantIdx int
	elemTypedIdx   int
}

func (shreddedArraySchema) Type() variant.Type {
	return variant.Array
}

type shreddedPrimitiveSchema struct {
	typ variant.Type
}

func (s shreddedPrimitiveSchema) Type() variant.Type {
	return s.typ
}

type shreddedSchema struct {
	metadataIdx int
	variantIdx  int
	typedIdx    int

	typedSchema variantSchema
}

func getVariantFieldSchema(st *arrow.StructType, typedIdx int) variantSchema {
	if typedIdx == -1 {
		return nil
	}
	return getVariantSchema(st.Field(typedIdx).Type)
}

func getVariantSchema(dt arrow.DataType) variantSchema {
	switch dt := dt.(type) {
	case *arrow.StructType:
		fields := make([]objFieldSchema, 0, dt.NumFields())
		schemaMap := make(map[string]int)

		for i, f := range dt.Fields() {
			childType := f.Type.(*arrow.StructType)

			valueIdx, _ := childType.FieldIdx("value")
			typedValueIdx, _ := childType.FieldIdx("typed_value")

			fields = append(fields, objFieldSchema{
				fieldName:  f.Name,
				schema:     getVariantFieldSchema(childType, typedValueIdx),
				variantIdx: valueIdx,
				typedIdx:   typedValueIdx,
				required:   childType.NumFields() == 1 && !childType.Field(0).Nullable,
			})

			schemaMap[f.Name] = i
		}

		return shreddedObjSchema{
			fields:    fields,
			schemaMap: schemaMap,
		}
	case arrow.ListLikeType:
		elemType := dt.Elem().(*arrow.StructType)

		valueIdx, _ := elemType.FieldIdx("value")
		typedValueIdx, _ := elemType.FieldIdx("typed_value")

		return shreddedArraySchema{
			elemSchema:     getVariantFieldSchema(elemType, typedValueIdx),
			elemVariantIdx: valueIdx,
			elemTypedIdx:   typedValueIdx,
		}
	default:
		return shreddedPrimitiveSchema{typ: variantTypeFromArrow(dt)}
	}
}

func getShreddedSchema(dt *VariantType) shreddedSchema {
	st := dt.StorageType().(*arrow.StructType)

	return shreddedSchema{
		metadataIdx: dt.metadataFieldIdx,
		variantIdx:  dt.valueFieldIdx,
		typedIdx:    dt.typedValueFieldIdx,
		typedSchema: getVariantFieldSchema(st, dt.typedValueFieldIdx),
	}
}

type shreddedBuilder interface {
	AppendMissing()
	tryTyped(v variant.Value) (residual []byte, err error)
}

type shreddedArrayBuilder struct {
	listBldr *array.ListBuilder
	elemBldr *array.StructBuilder

	valueBldr array.BinaryLikeBuilder
	typedBldr shreddedBuilder
}

func (s *shreddedArrayBuilder) AppendMissing() {
	// Missing lists must not add child elements beneath a null parent struct.
	s.listBldr.AppendNull()
}

func (b *shreddedArrayBuilder) tryTyped(v variant.Value) (residual []byte, err error) {
	if v.Type() != variant.Array {
		b.listBldr.AppendNull()
		return v.Bytes(), nil
	}

	b.listBldr.Append(true)
	arr := v.Value().(variant.ArrayValue)
	if arr.Len() == 0 {
		return nil, nil
	}

	for val := range arr.Values() {
		b.elemBldr.Append(true)
		if err := appendShredded(b.typedBldr, b.valueBldr, val, "list element", ""); err != nil {
			return nil, err
		}
	}

	return nil, nil
}

type shreddedPrimitiveBuilder struct {
	typedBldr array.Builder
}

func (s *shreddedPrimitiveBuilder) AppendMissing() {
	s.typedBldr.AppendNull()
}

type typedBuilder[T arrow.ValueType] interface {
	Type() arrow.DataType
	Append(T)
}

func appendToTarget[T int8 | int16 | int32 | int64](bldr typedBuilder[T], v int64) bool {
	if int64(T(v)) == v {
		bldr.Append(T(v))
		return true
	}

	return false
}

func appendNumericToTarget[T int8 | int16 | int32 | int64](bldr typedBuilder[T], v variant.Value) bool {
	switch val := v.Value().(type) {
	case int8:
		return appendToTarget(bldr, int64(val))
	case int16:
		return appendToTarget(bldr, int64(val))
	case int32:
		return appendToTarget(bldr, int64(val))
	case int64:
		return appendToTarget(bldr, val)
	}

	return false
}

// appendMicrosAsNanos appends the microsecond timestamp v in nanoseconds. It returns
// false if v does not fit, which is the case before 1677-09-21 and after 2262-04-11.
func appendMicrosAsNanos(bldr *array.TimestampBuilder, v arrow.Timestamp) bool {
	if v < math.MinInt64/1000 || v > math.MaxInt64/1000 {
		return false
	}
	bldr.Append(v * 1000)
	return true
}

func decimalCanFit[T decimal.Decimal32 | decimal.Decimal64 | decimal.Decimal128](dt arrow.DecimalType, val variant.DecimalValue[T]) bool {
	if dt.GetScale() != int32(val.Scale) {
		return false
	}

	return val.Value.FitsInPrecision(dt.GetPrecision())
}

func (b *shreddedPrimitiveBuilder) tryTyped(v variant.Value) (residual []byte, err error) {
	if v.Type() == variant.Null {
		b.typedBldr.AppendNull()
		return v.Bytes(), nil
	}

	switch bldr := b.typedBldr.(type) {
	case *array.Int8Builder:
		if appendNumericToTarget(bldr, v) {
			return nil, nil
		}
	case *array.Int16Builder:
		if appendNumericToTarget(bldr, v) {
			return nil, nil
		}
	case *array.Int32Builder:
		if appendNumericToTarget(bldr, v) {
			return nil, nil
		}
	case *array.Int64Builder:
		if appendNumericToTarget(bldr, v) {
			return nil, nil
		}
	case *array.Float32Builder:
		switch v.Type() {
		case variant.Float:
			bldr.Append(v.Value().(float32))
			return nil, nil
		case variant.Double:
			val := v.Value().(float64)
			if val >= -math.MaxFloat32 && val <= math.MaxFloat32 && float64(float32(val)) == val {
				bldr.Append(float32(val))
				return nil, nil
			}
		}
	case *array.Float64Builder:
		switch v.Type() {
		case variant.Float:
			bldr.Append(float64(v.Value().(float32)))
			return nil, nil
		case variant.Double:
			bldr.Append(v.Value().(float64))
			return nil, nil
		}
	case *array.BooleanBuilder:
		if v.Type() == variant.Bool {
			bldr.Append(v.Value().(bool))
			return nil, nil
		}
	case array.StringLikeBuilder:
		if v.Type() == variant.String {
			bldr.Append(v.Value().(string))
			return nil, nil
		}
	case array.BinaryLikeBuilder:
		if v.Type() == variant.Binary {
			bldr.Append(v.Value().([]byte))
			return nil, nil
		}
	case *array.Date32Builder:
		if v.Type() == variant.Date {
			bldr.Append(v.Value().(arrow.Date32))
			return nil, nil
		}
	case *array.Time64Builder:
		if v.Type() == variant.Time && bldr.Type().(*arrow.Time64Type).Unit == arrow.Microsecond {
			bldr.Append(v.Value().(arrow.Time64))
			return nil, nil
		}
	case *UUIDBuilder:
		if v.Type() == variant.UUID {
			bldr.Append(v.Value().(uuid.UUID))
			return nil, nil
		}
	case *array.TimestampBuilder:
		tsType := bldr.Type().(*arrow.TimestampType)
		switch v.Type() {
		case variant.TimestampMicros:
			if tsType.TimeZone == "" {
				break
			}

			switch tsType.Unit {
			case arrow.Microsecond:
				bldr.Append(v.Value().(arrow.Timestamp))
				return nil, nil
			case arrow.Nanosecond:
				if appendMicrosAsNanos(bldr, v.Value().(arrow.Timestamp)) {
					return nil, nil
				}
			}
		case variant.TimestampMicrosNTZ:
			if tsType.TimeZone != "" {
				break
			}

			switch tsType.Unit {
			case arrow.Microsecond:
				bldr.Append(v.Value().(arrow.Timestamp))
				return nil, nil
			case arrow.Nanosecond:
				if appendMicrosAsNanos(bldr, v.Value().(arrow.Timestamp)) {
					return nil, nil
				}
			}
		case variant.TimestampNanos:
			if tsType.TimeZone != "" && tsType.Unit == arrow.Nanosecond {
				bldr.Append(v.Value().(arrow.Timestamp))
				return nil, nil
			}
		case variant.TimestampNanosNTZ:
			if tsType.TimeZone == "" && tsType.Unit == arrow.Nanosecond {
				bldr.Append(v.Value().(arrow.Timestamp))
				return nil, nil
			}
		}
	case *array.Decimal32Builder:
		dt := bldr.Type().(*arrow.Decimal32Type)
		switch val := v.Value().(type) {
		case variant.DecimalValue[decimal.Decimal32]:
			if decimalCanFit(dt, val) {
				bldr.Append(val.Value.(decimal.Decimal32))
				return nil, nil
			}
		case variant.DecimalValue[decimal.Decimal64]:
			if decimalCanFit(dt, val) {
				bldr.Append(decimal.Decimal32(val.Value.(decimal.Decimal64)))
				return nil, nil
			}
		case variant.DecimalValue[decimal.Decimal128]:
			if decimalCanFit(dt, val) {
				bldr.Append(decimal.Decimal32(val.Value.(decimal.Decimal128).LowBits()))
				return nil, nil
			}
		}
	case *array.Decimal64Builder:
		dt := bldr.Type().(*arrow.Decimal64Type)
		switch val := v.Value().(type) {
		case variant.DecimalValue[decimal.Decimal32]:
			if decimalCanFit(dt, val) {
				bldr.Append(decimal.Decimal64(val.Value.(decimal.Decimal32)))
				return nil, nil
			}
		case variant.DecimalValue[decimal.Decimal64]:
			if decimalCanFit(dt, val) {
				bldr.Append(val.Value.(decimal.Decimal64))
				return nil, nil
			}
		case variant.DecimalValue[decimal.Decimal128]:
			if decimalCanFit(dt, val) {
				bldr.Append(decimal.Decimal64(val.Value.(decimal.Decimal128).LowBits()))
				return nil, nil
			}
		}
	case *array.Decimal128Builder:
		dt := bldr.Type().(*arrow.Decimal128Type)
		switch val := v.Value().(type) {
		case variant.DecimalValue[decimal.Decimal32]:
			if decimalCanFit(dt, val) {
				bldr.Append(decimal.Decimal128FromI64(int64(val.Value.(decimal.Decimal32))))
				return nil, nil
			}
		case variant.DecimalValue[decimal.Decimal64]:
			if decimalCanFit(dt, val) {
				bldr.Append(decimal.Decimal128FromI64(int64(val.Value.(decimal.Decimal64))))
				return nil, nil
			}
		case variant.DecimalValue[decimal.Decimal128]:
			if decimalCanFit(dt, val) {
				bldr.Append(val.Value.(decimal.Decimal128))
				return nil, nil
			}
		}
	}

	b.typedBldr.AppendNull()
	return v.Bytes(), nil
}

type shreddedFieldBuilder struct {
	name       string
	structBldr *array.StructBuilder
	valueBldr  array.BinaryLikeBuilder
	typedBldr  shreddedBuilder
	required   bool
}

func (f shreddedFieldBuilder) appendMissing() {
	f.structBldr.Append(true)
	if f.valueBldr != nil {
		f.valueBldr.AppendNull()
	}
	if f.typedBldr != nil {
		f.typedBldr.AppendMissing()
	}
}

type shreddedObjBuilder struct {
	structBldr *array.StructBuilder

	fields         []shreddedFieldBuilder
	fieldIndex     map[string]int
	seen           []bool
	residualFields []variant.FieldEntry
}

func (b *shreddedObjBuilder) AppendMissing() {
	b.structBldr.AppendValues([]bool{false})
	for i := range b.fields {
		b.fields[i].appendMissing()
	}
}

func (b *shreddedObjBuilder) tryTyped(v variant.Value) (residual []byte, err error) {
	if v.Type() != variant.Object {
		b.AppendMissing()
		return v.Bytes(), nil
	}

	b.structBldr.Append(true)
	clear(b.seen)

	obj := v.Value().(variant.ObjectValue)
	var (
		varbuilder *variant.Builder
		foundCount int
	)

	for key, val := range obj.Values() {
		idx, ok := b.fieldIndex[key]
		if !ok {
			if varbuilder == nil {
				varbuilder = variant.NewBuilderFromMeta(v.Metadata())
			}
			// field is not shredded, put it in the untyped value col
			b.residualFields = append(b.residualFields, varbuilder.NextField(0, key))
			if err := varbuilder.UnsafeAppendEncoded(val.Bytes()); err != nil {
				return nil, fmt.Errorf("error appending field %s: %w", key, err)
			}
			continue
		}

		if !b.seen[idx] {
			b.seen[idx] = true
			foundCount++
		}
		fieldBldr := &b.fields[idx]
		fieldBldr.structBldr.Append(true)
		if err := appendShredded(fieldBldr.typedBldr, fieldBldr.valueBldr, val, "field", key); err != nil {
			return nil, err
		}
	}

	if foundCount < len(b.fields) {
		// set missing fields appropriately
		for i := range b.fields {
			if !b.seen[i] {
				fieldBldr := &b.fields[i]
				if fieldBldr.required {
					return nil, fmt.Errorf("variant builder: missing required field %q", fieldBldr.name)
				}
				fieldBldr.appendMissing()
			}
		}
	}

	if varbuilder != nil {
		err := varbuilder.FinishObject(0, b.residualFields)
		// Clear string keys so residualFields does not pin the row's metadata buffer.
		clear(b.residualFields)
		b.residualFields = b.residualFields[:0]
		if err != nil {
			return nil, fmt.Errorf("error finishing object: %w", err)
		}

		return varbuilder.BuildWithoutMeta(), nil
	}

	return nil, nil
}

func shreddedChildBuilders(sb *array.StructBuilder, variantIdx, typedIdx int, schema variantSchema) (array.BinaryLikeBuilder, shreddedBuilder) {
	var valueBldr array.BinaryLikeBuilder
	if variantIdx != -1 {
		valueBldr = sb.FieldBuilder(variantIdx).(array.BinaryLikeBuilder)
	}
	var typedBldr shreddedBuilder
	if typedIdx != -1 {
		typedBldr = createShreddedBuilder(schema, sb.FieldBuilder(typedIdx))
	}
	return valueBldr, typedBldr
}

func createShreddedBuilder(s variantSchema, typed array.Builder) shreddedBuilder {
	switch s := s.(type) {
	case shreddedObjSchema:
		stBldr := typed.(*array.StructBuilder)
		fields := make([]shreddedFieldBuilder, len(s.fields))
		for i, field := range s.fields {
			fb := stBldr.FieldBuilder(i).(*array.StructBuilder)
			valueBldr, typedBldr := shreddedChildBuilders(fb, field.variantIdx, field.typedIdx, field.schema)
			fields[i] = shreddedFieldBuilder{
				name:       field.fieldName,
				structBldr: fb,
				valueBldr:  valueBldr,
				typedBldr:  typedBldr,
				required:   field.required,
			}
		}
		return &shreddedObjBuilder{
			structBldr: stBldr,
			fields:     fields,
			fieldIndex: s.schemaMap,
			seen:       make([]bool, len(s.fields)),
		}
	case shreddedArraySchema:
		listBldr := typed.(*array.ListBuilder)
		elemBldr := listBldr.ValueBuilder().(*array.StructBuilder)
		valueBldr, typedBldr := shreddedChildBuilders(elemBldr, s.elemVariantIdx, s.elemTypedIdx, s.elemSchema)

		return &shreddedArrayBuilder{
			listBldr:  listBldr,
			elemBldr:  elemBldr,
			valueBldr: valueBldr,
			typedBldr: typedBldr,
		}
	case shreddedPrimitiveSchema:
		return &shreddedPrimitiveBuilder{typedBldr: typed}
	}

	// non-shredded
	return nil
}
