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
	"fmt"
	"math"
	"reflect"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Validator is implemented by array types that provide type-specific
// consistency checks. Validate and ValidateFull also validate generic layout
// and nested child data for every array type.
type Validator interface {
	arrow.Array
	// Validate performs a basic O(1) consistency check.
	Validate() error
	// ValidateFull performs a thorough O(n) consistency check.
	ValidateFull() error
}

// Validate performs a basic O(1) consistency check on arr, returning an error
// if the array's internal buffers or nested child data are inconsistent.
// Run-end encoded arrays may omit the always-nil buffer placeholder used by
// some constructors.
//
// Use this to detect corrupted data from untrusted sources such as Arrow Flight
// or Flight SQL servers before accessing values, which may otherwise panic.
func Validate(arr arrow.Array) error {
	return validateArray(arr, false, "", false)
}

// ValidateFull performs a thorough O(n) consistency check on arr, returning an
// error if the array's internal buffers or nested child data are inconsistent.
//
// Unlike Validate, this checks every element and is therefore O(n). Use this
// when receiving data from untrusted sources where subtle corruption (e.g.
// non-monotonic offsets) may not be detected by Validate alone.
func ValidateFull(arr arrow.Array) error {
	return validateArray(arr, true, "", false)
}

// ValidateData performs a basic O(1) consistency check on raw ArrayData before
// constructing a typed Array, returning an error without panicking or leaking
// buffers when the underlying data is malformed.
func ValidateData(data arrow.ArrayData) error {
	return validateData(data, false)
}

// ValidateDataFull performs a thorough O(n) consistency check on raw ArrayData
// before constructing a typed Array, returning an error without panicking or
// leaking buffers when the underlying data is malformed.
func ValidateDataFull(data arrow.ArrayData) error {
	return validateData(data, true)
}

func validateData(data arrow.ArrayData, full bool) error {
	if err := validateDataPreConstruct(data, "", full); err != nil {
		return err
	}
	arr := MakeFromData(data)
	defer arr.Release()
	return validateArray(arr, full, "", true)
}

func isNilArray(arr arrow.Array) bool {
	if arr == nil {
		return true
	}
	v := reflect.ValueOf(arr)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

func validateArray(arr arrow.Array, full bool, path string, preValidated bool) error {
	if isNilArray(arr) {
		return nil
	}

	data, ok := arr.Data().(*Data)
	if !ok || data == nil {
		return validationError(path, fmt.Errorf("arrow/array: array does not expose internal data"))
	}

	if err := validateArrayData(data); err != nil {
		return validationError(path, err)
	}
	if err := validateArrayStructure(data); err != nil {
		return validationError(path, err)
	}
	if full {
		if err := validateNullCount(data); err != nil {
			return validationError(path, err)
		}
	}

	if v, ok := arr.(Validator); ok {
		var err error
		if full {
			err = v.ValidateFull()
		} else {
			err = v.Validate()
		}
		if err != nil {
			return validationError(path, err)
		}
	}

	// an extension array's indices are checked with its storage below
	if full && data.DataType().ID() == arrow.DICTIONARY {
		dictData := data.dictionary
		if dictData != nil {
			dt := data.DataType().(*arrow.DictionaryType)
			indexData := NewData(dt.IndexType, data.length, data.buffers, nil, data.NullN(), data.offset)
			err := checkIndexBounds(indexData, uint64(dictData.Len()))
			indexData.Release()
			if err != nil {
				return validationError(joinValidationPath(path, "dictionary indices"), err)
			}
		}
	}

	if ext, ok := arr.(ExtensionArray); ok {
		return validateArray(ext.Storage(), full, joinValidationPath(path, "storage"), preValidated)
	}

	st := storageType(data.DataType())
	stID := st.ID()
	for i, childData := range data.Children() {
		childPath := joinValidationPath(path, validationChildPath(st, i))
		// Struct and SparseUnion pre-construction validated only the sliced child window
		// when offset != 0 or child.Len() != data.length; validate the full child here.
		childPreValidated := preValidated &&
			!((stID == arrow.STRUCT || stID == arrow.SPARSE_UNION) && (data.offset != 0 || childData.Len() != data.length))
		var (
			child arrow.Array
			err   error
		)
		if childPreValidated {
			child = MakeFromData(childData)
		} else {
			child, err = makeArrayFromData(childData, childPath, full)
			if err != nil {
				return err
			}
		}

		err = validateArray(child, full, childPath, true)
		child.Release()
		if err != nil {
			return err
		}
	}

	if dictData := data.dictionary; dictData != nil {
		dictPath := joinValidationPath(path, "dictionary")
		var (
			dict arrow.Array
			err  error
		)
		if preValidated {
			dict = MakeFromData(dictData)
		} else {
			dict, err = makeArrayFromData(dictData, dictPath, full)
			if err != nil {
				return err
			}
		}

		err = validateArray(dict, full, dictPath, true)
		dict.Release()
		if err != nil {
			return err
		}
	}

	return nil
}

func validateNullCount(data *Data) error {
	nulls := data.NullN()
	if nulls == UnknownNullCount {
		return nil
	}

	var actualNulls int
	switch storageType(data.dtype).ID() {
	case arrow.NULL:
		actualNulls = data.length
	case arrow.SPARSE_UNION, arrow.DENSE_UNION, arrow.RUN_END_ENCODED:
		actualNulls = 0
	default:
		if len(data.buffers) > 0 && data.buffers[0] != nil {
			actualNulls = data.length - bitutil.CountSetBits(data.buffers[0].Bytes(), data.offset, data.length)
		}
	}

	if actualNulls != nulls {
		return fmt.Errorf("arrow/array: null count value (%d) does not match actual number of nulls in array (%d)", nulls, actualNulls)
	}
	return nil
}

const maxTypeNestingDepth = 64

func storageType(dt arrow.DataType) arrow.DataType {
	for range maxTypeNestingDepth {
		ext, ok := dt.(arrow.ExtensionType)
		if !ok {
			return dt
		}
		st := ext.StorageType()
		if isNilDataType(st) {
			return dt
		}
		dt = st
	}
	return dt
}

func isNilDataType(dt arrow.DataType) bool {
	if dt == nil {
		return true
	}
	v := reflect.ValueOf(dt)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

func validateBuiltinDataType(dt arrow.DataType) error {
	id := dt.ID()
	if !isSupportedArrayTypeID(id) {
		return fmt.Errorf("arrow/array: unsupported data type %s", dt)
	}
	var ok bool
	switch id {
	case arrow.NULL:
		_, ok = dt.(*arrow.NullType)
	case arrow.BOOL:
		_, ok = dt.(*arrow.BooleanType)
	case arrow.UINT8:
		_, ok = dt.(*arrow.Uint8Type)
	case arrow.INT8:
		_, ok = dt.(*arrow.Int8Type)
	case arrow.UINT16:
		_, ok = dt.(*arrow.Uint16Type)
	case arrow.INT16:
		_, ok = dt.(*arrow.Int16Type)
	case arrow.UINT32:
		_, ok = dt.(*arrow.Uint32Type)
	case arrow.INT32:
		_, ok = dt.(*arrow.Int32Type)
	case arrow.UINT64:
		_, ok = dt.(*arrow.Uint64Type)
	case arrow.INT64:
		_, ok = dt.(*arrow.Int64Type)
	case arrow.FLOAT16:
		_, ok = dt.(*arrow.Float16Type)
	case arrow.FLOAT32:
		_, ok = dt.(*arrow.Float32Type)
	case arrow.FLOAT64:
		_, ok = dt.(*arrow.Float64Type)
	case arrow.STRING:
		_, ok = dt.(*arrow.StringType)
	case arrow.BINARY:
		_, ok = dt.(*arrow.BinaryType)
	case arrow.FIXED_SIZE_BINARY:
		t, isFSB := dt.(*arrow.FixedSizeBinaryType)
		if !isFSB {
			return fmt.Errorf("arrow/array: invalid data type %T for %s", dt, id)
		}
		if t.ByteWidth < 0 || t.ByteWidth > math.MaxInt32 || t.BitWidth()/8 != t.ByteWidth {
			return fmt.Errorf("arrow/array: invalid fixed-size binary width %d", t.ByteWidth)
		}
		return nil
	case arrow.DATE32:
		_, ok = dt.(*arrow.Date32Type)
	case arrow.DATE64:
		_, ok = dt.(*arrow.Date64Type)
	case arrow.TIMESTAMP:
		_, ok = dt.(*arrow.TimestampType)
	case arrow.TIME32:
		_, ok = dt.(*arrow.Time32Type)
	case arrow.TIME64:
		_, ok = dt.(*arrow.Time64Type)
	case arrow.INTERVAL_MONTHS:
		_, ok = dt.(*arrow.MonthIntervalType)
	case arrow.INTERVAL_DAY_TIME:
		_, ok = dt.(*arrow.DayTimeIntervalType)
	case arrow.DECIMAL32:
		_, ok = dt.(*arrow.Decimal32Type)
	case arrow.DECIMAL64:
		_, ok = dt.(*arrow.Decimal64Type)
	case arrow.DECIMAL128:
		_, ok = dt.(*arrow.Decimal128Type)
	case arrow.DECIMAL256:
		_, ok = dt.(*arrow.Decimal256Type)
	case arrow.LIST:
		_, ok = dt.(*arrow.ListType)
	case arrow.STRUCT:
		_, ok = dt.(*arrow.StructType)
	case arrow.SPARSE_UNION:
		_, ok = dt.(*arrow.SparseUnionType)
	case arrow.DENSE_UNION:
		_, ok = dt.(*arrow.DenseUnionType)
	case arrow.DICTIONARY:
		_, ok = dt.(*arrow.DictionaryType)
	case arrow.MAP:
		_, ok = dt.(*arrow.MapType)
	case arrow.FIXED_SIZE_LIST:
		_, ok = dt.(*arrow.FixedSizeListType)
	case arrow.DURATION:
		_, ok = dt.(*arrow.DurationType)
	case arrow.LARGE_STRING:
		_, ok = dt.(*arrow.LargeStringType)
	case arrow.LARGE_BINARY:
		_, ok = dt.(*arrow.LargeBinaryType)
	case arrow.LARGE_LIST:
		_, ok = dt.(*arrow.LargeListType)
	case arrow.INTERVAL_MONTH_DAY_NANO:
		_, ok = dt.(*arrow.MonthDayNanoIntervalType)
	case arrow.RUN_END_ENCODED:
		_, ok = dt.(*arrow.RunEndEncodedType)
	case arrow.LIST_VIEW:
		_, ok = dt.(*arrow.ListViewType)
	case arrow.LARGE_LIST_VIEW:
		_, ok = dt.(*arrow.LargeListViewType)
	case arrow.BINARY_VIEW:
		_, ok = dt.(*arrow.BinaryViewType)
	case arrow.STRING_VIEW:
		_, ok = dt.(*arrow.StringViewType)
	}
	if !ok {
		return fmt.Errorf("arrow/array: invalid data type %T for %s", dt, id)
	}
	return nil
}

func validateDataType(dt arrow.DataType) error {
	return validateDataTypeDepth(dt, 0)
}

func validateDataTypeDepth(dt arrow.DataType, depth int) error {
	if isNilDataType(dt) {
		return fmt.Errorf("arrow/array: array data has no data type")
	}
	if depth > maxTypeNestingDepth {
		return fmt.Errorf("arrow/array: type nesting exceeds maximum depth")
	}
	if ext, ok := dt.(arrow.ExtensionType); ok {
		if dt.ID() != arrow.EXTENSION {
			return fmt.Errorf("arrow/array: extension type %q has invalid ID %s", ext.ExtensionName(), dt.ID())
		}
		if err := validateDataTypeDepth(ext.StorageType(), depth+1); err != nil {
			return fmt.Errorf("arrow/array: extension type %q has invalid storage type: %w", ext.ExtensionName(), err)
		}
		return nil
	} else if dt.ID() == arrow.EXTENSION {
		return fmt.Errorf("arrow/array: extension data type does not implement arrow.ExtensionType")
	}
	if err := validateBuiltinDataType(dt); err != nil {
		return err
	}
	switch t := dt.(type) {
	case *arrow.DictionaryType:
		if isNilDataType(t.IndexType) || !arrow.IsInteger(t.IndexType.ID()) {
			return fmt.Errorf("arrow/array: dictionary type has invalid index type %v", t.IndexType)
		}
		if err := validateDataTypeDepth(t.IndexType, depth+1); err != nil {
			return fmt.Errorf("arrow/array: dictionary type has invalid index type: %w", err)
		}
		if err := validateDataTypeDepth(t.ValueType, depth+1); err != nil {
			return fmt.Errorf("arrow/array: dictionary type has invalid value type: %w", err)
		}
	case *arrow.RunEndEncodedType:
		if isNilDataType(t.RunEnds()) || isNilDataType(t.Encoded()) {
			return fmt.Errorf("arrow/array: run-end encoded type has nil child type")
		}
	case *arrow.MapType:
		if reflect.ValueOf(t).Elem().FieldByName("value").IsNil() {
			return fmt.Errorf("arrow/array: map type has nil internal list type")
		}
	}
	if nested, ok := dt.(arrow.NestedType); ok {
		for i, f := range nested.Fields() {
			if err := validateDataTypeDepth(f.Type, depth+1); err != nil {
				return fmt.Errorf("arrow/array: field %d (%q) of %s has invalid type: %w", i, f.Name, dt.ID(), err)
			}
		}
	}
	return nil
}

func validateArrayData(data *Data) error {
	if data == nil {
		return fmt.Errorf("arrow/array: array data is nil")
	}
	if err := validateDataType(data.dtype); err != nil {
		return err
	}
	if data.offset < 0 {
		return fmt.Errorf("arrow/array: array offset is negative: %d", data.offset)
	}
	if data.length < 0 {
		return fmt.Errorf("arrow/array: array length is negative: %d", data.length)
	}
	nulls := data.NullN()
	if nulls < UnknownNullCount || nulls > data.length {
		return fmt.Errorf("arrow/array: invalid null count %d for length %d", nulls, data.length)
	}

	if uint64(data.offset)+uint64(data.length) > uint64(math.MaxInt) {
		return fmt.Errorf("arrow/array: array offset and length overflow")
	}
	end := int64(data.offset) + int64(data.length)

	// REE arrays have no physical buffers. Constructors and IPC may include a
	// nil placeholder, but builders and C Data imports omit it.
	id := storageType(data.dtype).ID()
	if id != arrow.NULL && nulls > 0 && (len(data.buffers) == 0 || data.buffers[0] == nil) {
		return fmt.Errorf("arrow/array: non-zero null count %d with nil validity bitmap", nulls)
	}
	if len(data.buffers) == 0 && id == arrow.RUN_END_ENCODED {
		return nil
	}

	layout := data.dtype.Layout()
	// Union arrays reserve the first buffer slot for a validity bitmap, even
	// though that slot must be nil and is not part of their type layout.
	bufferOffset := 0
	if id == arrow.SPARSE_UNION || id == arrow.DENSE_UNION {
		if len(data.buffers) == 0 || data.buffers[0] != nil {
			return fmt.Errorf("arrow/array: union array must have nil validity buffer slot")
		}
		bufferOffset = 1
	}
	bufferCount := len(data.buffers) - bufferOffset
	if bufferCount < 0 {
		bufferCount = 0
	}
	if bufferCount < len(layout.Buffers) {
		return fmt.Errorf("arrow/array: expected at least %d buffers for %s, got %d",
			len(layout.Buffers), data.dtype, bufferCount)
	}
	if layout.VariadicSpec == nil && bufferCount > len(layout.Buffers) {
		return fmt.Errorf("arrow/array: expected at most %d buffers for %s, got %d",
			len(layout.Buffers), data.dtype, bufferCount)
	}

	for i, spec := range layout.Buffers {
		if err := validateBuffer(data.buffers[i+bufferOffset], spec, end, data.length, i+bufferOffset); err != nil {
			return err
		}
	}
	if layout.VariadicSpec != nil {
		for i := len(layout.Buffers); i < bufferCount; i++ {
			if err := validateBuffer(data.buffers[i+bufferOffset], *layout.VariadicSpec, end, data.length, i+bufferOffset); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateBuffer(buf *memory.Buffer, spec arrow.BufferSpec, end int64, length, index int) error {
	if spec.Kind == arrow.KindFixedWidth {
		if spec.ByteWidth < 0 {
			return fmt.Errorf("arrow/array: buffer %d has invalid fixed width %d", index, spec.ByteWidth)
		}
		if spec.ByteWidth == 0 {
			return nil
		}
	}
	if buf == nil {
		if spec.Kind == arrow.KindFixedWidth || (spec.Kind == arrow.KindBitmap && index > 0) {
			if length > 0 {
				return fmt.Errorf("arrow/array: buffer %d is nil for non-empty layout kind %v", index, spec.Kind)
			}
		}
		return nil
	}

	bufferLen := int64(buf.Len())
	switch spec.Kind {
	case arrow.KindFixedWidth:
		if end > bufferLen/int64(spec.ByteWidth) {
			return fmt.Errorf("arrow/array: buffer %d is too small for offset %d and length %d", index, end-int64(length), length)
		}
	case arrow.KindBitmap:
		if (uint64(end)+7)>>3 > uint64(bufferLen) {
			return fmt.Errorf("arrow/array: bitmap buffer %d is too small for offset %d and length %d", index, end-int64(length), length)
		}
	case arrow.KindVarWidth:
		return nil
	case arrow.KindAlwaysNull:
		return fmt.Errorf("arrow/array: buffer %d must be nil for an always-null layout", index)
	}
	return nil
}

func isNilArrayData(d arrow.ArrayData) bool {
	if d == nil {
		return true
	}
	ad, ok := d.(*Data)
	return ok && ad == nil
}

func validateArrayStructure(data *Data) error {
	children := data.Children()
	st := storageType(data.DataType())
	if nested, ok := st.(arrow.NestedType); ok {
		fields := nested.Fields()
		if len(children) != len(fields) {
			return fmt.Errorf("arrow/array: %s expects %d child arrays, got %d", data.DataType(), len(fields), len(children))
		}
		for i, child := range children {
			if isNilArrayData(child) {
				return fmt.Errorf("arrow/array: child %d of %s is nil", i, data.DataType())
			}
			if err := validateDataType(fields[i].Type); err != nil {
				return fmt.Errorf("arrow/array: declared field %d of %s has invalid type: %w", i, data.DataType().ID(), err)
			}
			if err := validateDataType(child.DataType()); err != nil {
				return fmt.Errorf("arrow/array: child %d of %s has invalid type: %w", i, data.DataType(), err)
			}
			if !arrow.TypeEqual(fields[i].Type, child.DataType()) {
				return fmt.Errorf("arrow/array: child %d of %s has type %s, want %s",
					i, data.DataType(), child.DataType(), fields[i].Type)
			}
		}
	} else if len(children) != 0 {
		return fmt.Errorf("arrow/array: %s must not have child arrays", data.DataType())
	}

	if data.DataType().Layout().HasDict {
		dt, ok := st.(*arrow.DictionaryType)
		if !ok {
			return fmt.Errorf("arrow/array: datatype %s declares dictionary storage but is not a dictionary type", data.DataType())
		}
		if dict := data.dictionary; dict != nil {
			if err := validateDataType(dict.DataType()); err != nil {
				return fmt.Errorf("arrow/array: dictionary has invalid type: %w", err)
			}
			if !arrow.TypeEqual(dt.ValueType, dict.DataType()) {
				return fmt.Errorf("arrow/array: dictionary has type %s, want %s", dict.DataType(), dt.ValueType)
			}
		}
		if data.Len() > 0 && data.dictionary == nil {
			return fmt.Errorf("arrow/array: non-empty dictionary array has no dictionary")
		}
	} else if data.dictionary != nil {
		return fmt.Errorf("arrow/array: %s must not have dictionary data", data.DataType())
	}
	return nil
}

func validateListArray(a *List, full bool) error {
	if err := validateArrayData(a.data); err != nil {
		return err
	}
	if len(a.data.childData) != 1 || a.data.childData[0] == nil {
		return fmt.Errorf("arrow/array: list array must have one non-nil child array")
	}
	// MAP uses the list-like entry layout; large-list variants have dedicated validators.
	dt, ok := a.data.dtype.(arrow.ListLikeType)
	if !ok || dt.ID() == arrow.LARGE_LIST || dt.ID() == arrow.LARGE_LIST_VIEW {
		return fmt.Errorf("arrow/array: invalid datatype %s for list array", a.data.dtype)
	}
	if !arrow.TypeEqual(dt.Elem(), a.data.childData[0].DataType()) {
		return fmt.Errorf("arrow/array: list values have type %s, want %s", a.data.childData[0].DataType(), dt.Elem())
	}
	if len(a.offsets) == 0 && a.data.length > 0 {
		return fmt.Errorf("arrow/array: non-empty list array has no offsets")
	}
	return validateListOffsets(a.offsets, a.data, a.data.childData[0].Len(), full)
}

func validateLargeListArray(a *LargeList, full bool) error {
	if err := validateArrayData(a.data); err != nil {
		return err
	}
	if len(a.data.childData) != 1 || a.data.childData[0] == nil {
		return fmt.Errorf("arrow/array: large list array must have one non-nil child array")
	}
	dt, ok := a.data.dtype.(arrow.ListLikeType)
	if !ok || dt.ID() != arrow.LARGE_LIST {
		return fmt.Errorf("arrow/array: invalid datatype %s for large list array", a.data.dtype)
	}
	if !arrow.TypeEqual(dt.Elem(), a.data.childData[0].DataType()) {
		return fmt.Errorf("arrow/array: large list values have type %s, want %s", a.data.childData[0].DataType(), dt.Elem())
	}
	if len(a.offsets) == 0 && a.data.length > 0 {
		return fmt.Errorf("arrow/array: non-empty large list array has no offsets")
	}
	return validateListOffsets(a.offsets, a.data, a.data.childData[0].Len(), full)
}

func validateListOffsets(offsets interface{}, data *Data, valueLength int, full bool) error {
	if data.length == 0 {
		return nil
	}
	start := int64(data.offset)
	required := start + int64(data.length) + 1
	if required < start || required > int64(offsetLength(offsets)) {
		return fmt.Errorf("arrow/array: list offsets buffer is too small for offset %d and length %d", data.offset, data.length)
	}
	get := func(i int64) int64 {
		switch v := offsets.(type) {
		case []int32:
			return int64(v[int(i)])
		case []int64:
			return v[int(i)]
		default:
			return 0
		}
	}

	first := get(start)
	last := get(required - 1)
	if err := validateListOffset(first, start, valueLength); err != nil {
		return err
	}
	if err := validateListOffset(last, required-1, valueLength); err != nil {
		return err
	}
	if !full {
		return nil
	}

	previous := first
	for i := start + 1; i < required; i++ {
		current := get(i)
		if current < 0 || current > int64(valueLength) {
			return fmt.Errorf("arrow/array: list offset at index %d out of bounds: %d", i, current)
		}
		if current < previous {
			return fmt.Errorf("arrow/array: list offsets are not monotonically non-decreasing at index %d: %d < %d",
				i, current, previous)
		}
		previous = current
	}
	return nil
}

func offsetLength(offsets interface{}) int {
	switch v := offsets.(type) {
	case []int32:
		return len(v)
	case []int64:
		return len(v)
	default:
		return 0
	}
}

func validateListOffset(offset int64, index int64, valueLength int) error {
	if offset < 0 {
		return fmt.Errorf("arrow/array: list offset at index %d is negative: %d", index, offset)
	}
	if offset > int64(valueLength) {
		return fmt.Errorf("arrow/array: list offset at index %d out of bounds: %d > %d", index, offset, valueLength)
	}
	return nil
}

func validateFixedSizeListArray(a *FixedSizeList) error {
	if err := validateArrayData(a.data); err != nil {
		return err
	}
	if len(a.data.childData) != 1 || a.data.childData[0] == nil {
		return fmt.Errorf("arrow/array: fixed-size list array must have one non-nil child array")
	}
	dt, ok := a.data.dtype.(*arrow.FixedSizeListType)
	if !ok {
		return fmt.Errorf("arrow/array: invalid datatype %s for fixed-size list array", a.data.dtype)
	}
	if !arrow.TypeEqual(dt.Elem(), a.data.childData[0].DataType()) {
		return fmt.Errorf("arrow/array: fixed-size list values have type %s, want %s", a.data.childData[0].DataType(), dt.Elem())
	}
	childLength := int64(a.data.offset) + int64(a.data.length)
	itemCount := int64(dt.Len())
	if itemCount < 0 {
		return fmt.Errorf("arrow/array: fixed-size list has invalid item count %d", itemCount)
	}
	if itemCount > 0 && childLength > int64(a.data.childData[0].Len())/itemCount {
		return fmt.Errorf("arrow/array: fixed-size list child length %d is too small for offset %d and length %d",
			a.data.childData[0].Len(), a.data.offset, a.data.length)
	}
	return nil
}

var (
	extensionArrayBaseType      = reflect.TypeOf(ExtensionArrayBase{})
	extensionArrayInterfaceType = reflect.TypeOf((*ExtensionArray)(nil)).Elem()
)

func isSupportedArrayTypeID(id arrow.Type) bool {
	// Entry 63 in makeArrayFn is the invalidDataType sentinel.
	return id >= 0 && int(id) < len(makeArrayFn)-1 && makeArrayFn[id] != nil
}

func validateExtensionArrayType(dt arrow.ExtensionType) error {
	arrType := dt.ArrayType()
	if arrType == nil || arrType.Kind() != reflect.Struct {
		return fmt.Errorf("arrow/array: extension type %q has invalid array type", dt.ExtensionName())
	}
	f, ok := arrType.FieldByName("ExtensionArrayBase")
	if !ok || !f.Anonymous || f.Type != extensionArrayBaseType {
		return fmt.Errorf("arrow/array: extension array type %s does not embed ExtensionArrayBase", arrType)
	}
	cur := arrType
	for _, idx := range f.Index[:len(f.Index)-1] {
		sf := cur.Field(idx)
		if sf.Type.Kind() != reflect.Struct {
			return fmt.Errorf("arrow/array: extension array type %s embeds ExtensionArrayBase via non-struct field %s", arrType, sf.Name)
		}
		cur = sf.Type
	}
	if !reflect.PointerTo(arrType).Implements(extensionArrayInterfaceType) {
		return fmt.Errorf("arrow/array: extension array type *%s does not implement ExtensionArray", arrType)
	}
	return nil
}

func dataHasNulls(d *Data) bool {
	if d.dtype != nil && storageType(d.dtype).ID() == arrow.NULL {
		if d.NullN() == UnknownNullCount {
			d.nulls.Store(int64(d.length))
		}
		return d.length > 0
	}
	if nulls := d.NullN(); nulls > 0 {
		return true
	} else if nulls == 0 {
		return false
	}
	if len(d.buffers) == 0 || d.buffers[0] == nil || d.buffers[0].Len() == 0 || d.length == 0 {
		d.nulls.Store(0)
		return false
	}
	nulls := d.length - bitutil.CountSetBits(d.buffers[0].Bytes(), d.offset, d.length)
	d.nulls.Store(int64(nulls))
	return nulls > 0
}

func validateConstructorRequirements(st arrow.DataType, data *Data, end int) error {
	switch st.ID() {
	case arrow.NULL:
		return nil
	case arrow.BOOL:
		if len(data.buffers) < 2 {
			return fmt.Errorf("arrow/array: boolean array requires at least 2 buffers, got %d", len(data.buffers))
		}
		if data.length > 0 && data.buffers[1] == nil {
			return fmt.Errorf("arrow/array: non-empty boolean array has nil values buffer")
		}
		if data.buffers[1] != nil && (uint64(end)+7)>>3 > uint64(data.buffers[1].Len()) {
			return fmt.Errorf("arrow/array: boolean values buffer too small for offset %d and length %d", data.offset, data.length)
		}
		return nil
	case arrow.FIXED_SIZE_BINARY:
		fwt, ok := st.(*arrow.FixedSizeBinaryType)
		if !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for fixed-size binary", st)
		}
		if len(data.buffers) < 2 {
			return fmt.Errorf("arrow/array: fixed-size binary array requires at least 2 buffers, got %d", len(data.buffers))
		}
		byteWidth := fwt.ByteWidth
		if byteWidth < 0 || byteWidth > math.MaxInt32 || fwt.BitWidth()/8 != byteWidth {
			return fmt.Errorf("arrow/array: invalid fixed-size binary width %d", byteWidth)
		}
		if byteWidth > 0 {
			if data.length > 0 && data.buffers[1] == nil {
				return fmt.Errorf("arrow/array: non-empty fixed-size binary array has nil values buffer")
			}
			if data.buffers[1] != nil && int64(end) > int64(data.buffers[1].Len())/int64(byteWidth) {
				return fmt.Errorf("arrow/array: fixed-size binary buffer too small for offset %d and length %d", data.offset, data.length)
			}
		}
		return nil
	case arrow.UINT8, arrow.INT8, arrow.UINT16, arrow.INT16, arrow.UINT32, arrow.INT32,
		arrow.UINT64, arrow.INT64, arrow.FLOAT16, arrow.FLOAT32, arrow.FLOAT64,
		arrow.DATE32, arrow.DATE64, arrow.TIME32, arrow.TIME64, arrow.TIMESTAMP,
		arrow.DURATION, arrow.INTERVAL_MONTHS, arrow.INTERVAL_DAY_TIME,
		arrow.INTERVAL_MONTH_DAY_NANO, arrow.DECIMAL32, arrow.DECIMAL64,
		arrow.DECIMAL128, arrow.DECIMAL256:
		fwt, ok := st.(arrow.FixedWidthDataType)
		if !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for fixed-width array", st)
		}
		if len(data.buffers) < 2 {
			return fmt.Errorf("arrow/array: %s array requires at least 2 buffers, got %d", st, len(data.buffers))
		}
		byteWidth := fwt.Bytes()
		if byteWidth <= 0 {
			return fmt.Errorf("arrow/array: invalid fixed-width byte size %d for %s", byteWidth, st)
		}
		if data.length > 0 && data.buffers[1] == nil {
			return fmt.Errorf("arrow/array: non-empty %s array has nil values buffer", st)
		}
		if data.buffers[1] != nil && int64(end) > int64(data.buffers[1].Len())/int64(byteWidth) {
			return fmt.Errorf("arrow/array: %s values buffer too small for offset %d and length %d", st, data.offset, data.length)
		}
		return nil
	case arrow.STRING, arrow.BINARY:
		if len(data.buffers) != 3 {
			return fmt.Errorf("arrow/array: %s array requires 3 buffers, got %d", st, len(data.buffers))
		}
		if data.length > 0 {
			if data.buffers[1] == nil {
				return fmt.Errorf("arrow/array: non-empty %s array has nil offsets buffer", st)
			}
			if end == math.MaxInt {
				return fmt.Errorf("arrow/array: offset and length overflow")
			}
			offs := arrow.Int32Traits.CastFromBytes(data.buffers[1].Bytes())
			if len(offs) < end+1 {
				return fmt.Errorf("arrow/array: offset buffer must have at least %d values", end+1)
			}
			valLen := 0
			if data.buffers[2] != nil {
				valLen = data.buffers[2].Len()
			}
			if offs[end] < 0 || int(offs[end]) > valLen {
				return fmt.Errorf("arrow/array: offsets out of bounds of data buffer")
			}
		}
		return nil
	case arrow.LARGE_STRING, arrow.LARGE_BINARY:
		if len(data.buffers) != 3 {
			return fmt.Errorf("arrow/array: %s array requires 3 buffers, got %d", st, len(data.buffers))
		}
		if data.length > 0 {
			if data.buffers[1] == nil {
				return fmt.Errorf("arrow/array: non-empty %s array has nil offsets buffer", st)
			}
			if end == math.MaxInt {
				return fmt.Errorf("arrow/array: offset and length overflow")
			}
			offs := arrow.Int64Traits.CastFromBytes(data.buffers[1].Bytes())
			if len(offs) < end+1 {
				return fmt.Errorf("arrow/array: offset buffer must have at least %d values", end+1)
			}
			valLen := 0
			if data.buffers[2] != nil {
				valLen = data.buffers[2].Len()
			}
			if offs[end] < 0 || offs[end] > int64(valLen) {
				return fmt.Errorf("arrow/array: offsets out of bounds of data buffer")
			}
		}
		return nil
	case arrow.BINARY_VIEW, arrow.STRING_VIEW:
		if len(data.buffers) < 2 {
			return fmt.Errorf("arrow/array: %s array requires at least 2 buffers, got %d", st, len(data.buffers))
		}
		if data.length > 0 && data.buffers[1] == nil {
			return fmt.Errorf("arrow/array: non-empty %s array has nil view headers buffer", st)
		}
		if data.buffers[1] != nil && int64(end) > int64(data.buffers[1].Len())/int64(arrow.ViewHeaderSizeBytes) {
			return fmt.Errorf("arrow/array: %s view headers buffer too small for offset %d and length %d", st, data.offset, data.length)
		}
		return nil
	case arrow.LIST, arrow.LARGE_LIST:
		if _, ok := st.(arrow.ListLikeType); !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for list", st)
		}
		if len(data.buffers) < 2 || len(data.childData) != 1 {
			return fmt.Errorf("arrow/array: %s array requires at least 2 buffers and 1 child", st)
		}
		return nil
	case arrow.LIST_VIEW, arrow.LARGE_LIST_VIEW:
		if _, ok := st.(arrow.ListLikeType); !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for list view", st)
		}
		if len(data.buffers) < 3 || len(data.childData) != 1 {
			return fmt.Errorf("arrow/array: %s array requires at least 3 buffers and 1 child", st)
		}
		return nil
	case arrow.FIXED_SIZE_LIST:
		if _, ok := st.(*arrow.FixedSizeListType); !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for fixed-size list", st)
		}
		if len(data.buffers) < 1 || len(data.childData) != 1 {
			return fmt.Errorf("arrow/array: fixed-size list array requires at least 1 buffer and 1 child")
		}
		return nil
	case arrow.MAP:
		if _, ok := st.(*arrow.MapType); !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for map", st)
		}
		if len(data.buffers) < 2 || len(data.childData) != 1 {
			return fmt.Errorf("arrow/array: map array requires at least 2 buffers and 1 child")
		}
		return nil
	case arrow.STRUCT:
		stType, ok := st.(*arrow.StructType)
		if !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for struct", st)
		}
		if len(data.childData) != len(stType.Fields()) {
			return fmt.Errorf("arrow/array: struct array expects %d children, got %d", len(stType.Fields()), len(data.childData))
		}
		return nil
	case arrow.SPARSE_UNION:
		ut, ok := st.(arrow.UnionType)
		if !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for sparse union", st)
		}
		if len(data.buffers) < 2 || data.buffers[0] != nil || len(data.childData) != len(ut.Fields()) {
			return fmt.Errorf("arrow/array: invalid sparse union layout")
		}
		if data.length > 0 && (data.buffers[1] == nil || data.buffers[1].Len() < end) {
			return fmt.Errorf("arrow/array: sparse union type codes buffer too small")
		}
		for i, child := range data.childData {
			if child.Len() < end {
				return fmt.Errorf("arrow/array: sparse union child %d length %d < %d", i, child.Len(), end)
			}
		}
		return nil
	case arrow.DENSE_UNION:
		ut, ok := st.(arrow.UnionType)
		if !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for dense union", st)
		}
		if len(data.buffers) != 3 || data.buffers[0] != nil || len(data.childData) != len(ut.Fields()) {
			return fmt.Errorf("arrow/array: invalid dense union layout")
		}
		if data.length > 0 && (data.buffers[1] == nil || data.buffers[1].Len() < end || data.buffers[2] == nil || int64(end) > int64(data.buffers[2].Len())/4) {
			return fmt.Errorf("arrow/array: dense union buffers too small")
		}
		return nil
	case arrow.DICTIONARY:
		dictType, ok := st.(*arrow.DictionaryType)
		if !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for dictionary", st)
		}
		if data.length > 0 && data.dictionary == nil {
			return fmt.Errorf("arrow/array: non-empty dictionary array has no dictionary")
		}
		return validateConstructorRequirements(dictType.IndexType, data, end)
	case arrow.RUN_END_ENCODED:
		if _, ok := st.(*arrow.RunEndEncodedType); !ok {
			return fmt.Errorf("arrow/array: invalid data type %s for run-end encoded", st)
		}
		if len(data.childData) != 2 {
			return fmt.Errorf("arrow/array: run-end encoded array requires 2 children, got %d", len(data.childData))
		}
		return nil
	default:
		return fmt.Errorf("arrow/array: unsupported storage type %s", st)
	}
}

func validateDataPreConstruct(raw arrow.ArrayData, path string, full bool) error {
	if isNilArrayData(raw) {
		return validationError(path, fmt.Errorf("arrow/array: array data is nil"))
	}
	data, ok := raw.(*Data)
	if !ok {
		return validationError(path, fmt.Errorf("arrow/array: array data has unsupported implementation"))
	}
	if err := validateArrayData(data); err != nil {
		return validationError(path, err)
	}
	if err := validateArrayStructure(data); err != nil {
		return validationError(path, err)
	}

	dt := data.dtype
	if !isSupportedArrayTypeID(dt.ID()) {
		return validationError(path, fmt.Errorf("arrow/array: unsupported data type %s", dt))
	}
	for cur := dt; cur.ID() == arrow.EXTENSION; {
		ext, ok := cur.(arrow.ExtensionType)
		if !ok {
			return validationError(path, fmt.Errorf("arrow/array: extension data type %s does not implement arrow.ExtensionType", cur))
		}
		if err := validateExtensionArrayType(ext); err != nil {
			return validationError(path, err)
		}
		cur = ext.StorageType()
		if !isSupportedArrayTypeID(cur.ID()) {
			return validationError(path, fmt.Errorf("arrow/array: unsupported storage type %s", cur))
		}
	}

	st := storageType(dt)
	id := st.ID()
	if !isSupportedArrayTypeID(id) {
		return validationError(path, fmt.Errorf("arrow/array: unsupported storage type %s", st))
	}
	if id == arrow.NULL && data.NullN() != UnknownNullCount && data.NullN() != data.length {
		return validationError(path, fmt.Errorf("arrow/array: null count value (%d) does not match actual number of nulls in array (%d)", data.NullN(), data.length))
	}

	end := data.offset + data.length
	if err := validateConstructorRequirements(st, data, end); err != nil {
		return validationError(path, err)
	}

	// Validate children before inspecting child-specific invariants so buffers are verified first.
	for i, child := range data.childData {
		childPath := joinValidationPath(path, validationChildPath(st, i))
		if (id == arrow.STRUCT || id == arrow.SPARSE_UNION) && (data.offset != 0 || child.Len() != data.length) {
			childData, ok := child.(*Data)
			if !ok || childData == nil {
				return validationError(childPath, fmt.Errorf("arrow/array: array data is nil or unsupported"))
			}
			if err := validateArrayData(childData); err != nil {
				return validationError(childPath, err)
			}
			if storageType(childData.dtype).ID() == arrow.NULL && childData.NullN() != UnknownNullCount && childData.NullN() != childData.length {
				return validationError(childPath, fmt.Errorf("arrow/array: null count value (%d) does not match actual number of nulls in array (%d)", childData.NullN(), childData.length))
			}
			// Mirror Struct.setData / union.setData child slicing so an out-of-bounds
			// interior offset in the sliced window is rejected before MakeFromData.
			start := int64(data.offset)
			sliceEnd := int64(end)
			childLen := int64(childData.length)
			if start > childLen {
				start = childLen
			}
			if sliceEnd > childLen {
				sliceEnd = childLen
			}
			if sliceEnd < start {
				sliceEnd = start
			}
			var sliced Data
			sliced.dtype = childData.dtype
			sliced.length = int(sliceEnd - start)
			sliced.offset = childData.offset + int(start)
			sliced.buffers = childData.buffers
			sliced.childData = childData.childData
			sliced.dictionary = childData.dictionary
			sliced.nulls.Store(UnknownNullCount)
			if err := validateDataPreConstruct(&sliced, childPath, false); err != nil {
				return err
			}
			continue
		}
		if err := validateDataPreConstruct(child, childPath, full); err != nil {
			return err
		}
	}

	switch id {
	case arrow.MAP:
		entries := data.childData[0].(*Data)
		if entries.DataType().ID() != arrow.STRUCT {
			return validationError(path, fmt.Errorf("arrow/array: map child must be struct"))
		}
		if dataHasNulls(entries) {
			return validationError(path, fmt.Errorf("arrow/array: map entries cannot contain nulls"))
		}
		if len(entries.childData) != 2 {
			return validationError(path, fmt.Errorf("arrow/array: map entries must have 2 fields"))
		}
		// Map.setData constructs keys and items from the full child Data in addition
		// to Struct.setData slicing them when entries is sliced.
		if entries.offset != 0 || entries.childData[0].Len() != entries.length {
			if err := validateDataPreConstruct(entries.childData[0], joinValidationPath(path, "map entries -> keys"), false); err != nil {
				return err
			}
		}
		if entries.offset != 0 || entries.childData[1].Len() != entries.length {
			if err := validateDataPreConstruct(entries.childData[1], joinValidationPath(path, "map entries -> items"), false); err != nil {
				return err
			}
		}
		if dataHasNulls(entries.childData[0].(*Data)) {
			return validationError(path, fmt.Errorf("arrow/array: map keys cannot contain nulls"))
		}
	case arrow.RUN_END_ENCODED:
		reeType, ok := st.(*arrow.RunEndEncodedType)
		runEnds := data.childData[0].(*Data)
		if !ok || !reeType.ValidRunEndsType(runEnds.DataType()) {
			return validationError(path, fmt.Errorf("arrow/array: invalid run ends type %s", runEnds.DataType()))
		}
		if dataHasNulls(runEnds) {
			return validationError(path, fmt.Errorf("arrow/array: run ends array cannot contain nulls"))
		}
	case arrow.DICTIONARY:
		if data.dictionary != nil {
			if err := validateDataPreConstruct(data.dictionary, joinValidationPath(path, "dictionary"), full); err != nil {
				return err
			}
		}
	}

	return nil
}

func makeArrayFromData(data arrow.ArrayData, path string, full bool) (arr arrow.Array, err error) {
	if err := validateDataPreConstruct(data, path, full); err != nil {
		return nil, err
	}
	return MakeFromData(data), nil
}

func validationChildPath(dt arrow.DataType, index int) string {
	if nested, ok := dt.(arrow.NestedType); ok {
		fields := nested.Fields()
		if index >= 0 && index < len(fields) {
			field := fields[index]
			if dt.ID() == arrow.STRUCT || dt.ID() == arrow.SPARSE_UNION || dt.ID() == arrow.DENSE_UNION || dt.ID() == arrow.RUN_END_ENCODED {
				return fmt.Sprintf("field %q", field.Name)
			}
		}
	}

	switch dt.ID() {
	case arrow.LIST, arrow.LARGE_LIST, arrow.FIXED_SIZE_LIST:
		return "list values"
	case arrow.LIST_VIEW, arrow.LARGE_LIST_VIEW:
		return "list view values"
	case arrow.MAP:
		return "map entries"
	default:
		return fmt.Sprintf("child %d", index)
	}
}

func joinValidationPath(path, child string) string {
	if path == "" {
		return child
	}
	return path + " -> " + child
}

func validationError(path string, err error) error {
	if err == nil || path == "" {
		return err
	}
	return fmt.Errorf("%s: %w", path, err)
}

// ValidateRecord validates each column in rec using Validate, returning the
// first error encountered. The error includes the column index and field name.
func ValidateRecord(rec arrow.RecordBatch) error {
	for i := int64(0); i < rec.NumCols(); i++ {
		if err := Validate(rec.Column(int(i))); err != nil {
			return fmt.Errorf("column %d (%s): %w", i, rec.Schema().Field(int(i)).Name, err)
		}
	}
	return nil
}

// ValidateRecordFull validates each column in rec using ValidateFull, returning
// the first error encountered. The error includes the column index and field name.
func ValidateRecordFull(rec arrow.RecordBatch) error {
	for i := int64(0); i < rec.NumCols(); i++ {
		if err := ValidateFull(rec.Column(int(i))); err != nil {
			return fmt.Errorf("column %d (%s): %w", i, rec.Schema().Field(int(i)).Name, err)
		}
	}
	return nil
}
