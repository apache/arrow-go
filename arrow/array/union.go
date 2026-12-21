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
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"reflect"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/internal/debug"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	"github.com/apache/arrow-go/v18/internal/json"
)

// Union is a convenience interface to encompass both Sparse and Dense
// union array types.
type Union interface {
	arrow.Array
	// NumFields returns the number of child fields in this union.
	// Equivalent to len(UnionType().Fields())
	NumFields() int
	// Validate returns an error if there are any issues with the lengths
	// or types of the children arrays mismatching with the Type of the
	// Union Array. nil is returned if there are no problems.
	Validate() error
	// ValidateFull runs the same checks that Validate() does, but additionally
	// checks that all childIDs are valid (>= 0 || ==InvalidID) and for
	// dense unions validates that all offsets are within the bounds of their
	// respective child.
	ValidateFull() error
	// TypeCodes returns the type id buffer for the union Array, equivalent to
	// Data().Buffers()[1]. Note: This will not account for any slice offset.
	TypeCodes() *memory.Buffer
	// RawTypeCodes returns a slice of UnionTypeCodes properly accounting for
	// any slice offset.
	RawTypeCodes() []arrow.UnionTypeCode
	// TypeCode returns the logical type code of the value at the requested index
	TypeCode(i int) arrow.UnionTypeCode
	// ChildID returns the index of the physical child containing the value
	// at the requested index. Equivalent to:
	//
	// 	arr.UnionType().ChildIDs()[arr.RawTypeCodes()[i+arr.Data().Offset()]]
	ChildID(i int) int
	// UnionType is a convenience function to retrieve the properly typed UnionType
	// instead of having to call DataType() and manually assert the type.
	UnionType() arrow.UnionType
	// Mode returns the union mode of the underlying Array, either arrow.SparseMode
	// or arrow.DenseMode.
	Mode() arrow.UnionMode
	// Field returns the requested child array for this union. Returns nil if a
	// nonexistent position is passed in.
	//
	// The appropriate child for an index can be retrieved with Field(ChildID(index))
	Field(pos int) arrow.Array
}

const kMaxElems = math.MaxInt32

type union struct {
	array

	unionType arrow.UnionType
	typecodes []arrow.UnionTypeCode

	children []arrow.Array
}

func (a *union) Retain() {
	a.array.Retain()
	for _, c := range a.children {
		c.Retain()
	}
}

func (a *union) Release() {
	a.array.Release()
	for _, c := range a.children {
		c.Release()
	}
}

func (a *union) NumFields() int { return len(a.unionType.Fields()) }

func (a *union) Mode() arrow.UnionMode { return a.unionType.Mode() }

func (a *union) UnionType() arrow.UnionType { return a.unionType }

func (a *union) TypeCodes() *memory.Buffer {
	return a.data.buffers[1]
}

func (a *union) RawTypeCodes() []arrow.UnionTypeCode {
	if a.data.length > 0 {
		return a.typecodes[a.data.offset:]
	}
	return []arrow.UnionTypeCode{}
}

func (a *union) TypeCode(i int) arrow.UnionTypeCode {
	return a.typecodes[i+a.data.offset]
}

func (a *union) ChildID(i int) int {
	return a.unionType.ChildIDs()[a.typecodes[i+a.data.offset]]
}

func (a *union) setData(data *Data) {
	a.unionType = data.dtype.(arrow.UnionType)
	debug.Assert(len(data.buffers) >= 2, "arrow/array: invalid number of union array buffers")

	if data.length > 0 {
		a.typecodes = arrow.Int8Traits.CastFromBytes(data.buffers[1].Bytes())
	} else {
		a.typecodes = []int8{}
	}
	a.children = make([]arrow.Array, len(data.childData))
	for i, child := range data.childData {
		if a.unionType.Mode() == arrow.SparseMode && (data.offset != 0 || child.Len() != data.length) {
			child = NewSliceData(child, int64(data.offset), int64(data.offset+data.length))
			defer child.Release()
		}
		a.children[i] = MakeFromData(child)
	}
	a.array.setData(data)
}

func (a *union) Field(pos int) (result arrow.Array) {
	if pos < 0 || pos >= len(a.children) {
		return nil
	}

	return a.children[pos]
}

func (a *union) Validate() error {
	fields := a.unionType.Fields()
	for i, f := range fields {
		fieldData := a.data.childData[i]
		if a.unionType.Mode() == arrow.SparseMode && fieldData.Len() < a.data.length+a.data.offset {
			return fmt.Errorf("arrow/array: sparse union child array #%d has length smaller than expected for union array (%d < %d)",
				i, fieldData.Len(), a.data.length+a.data.offset)
		}

		if !arrow.TypeEqual(f.Type, fieldData.DataType()) {
			return fmt.Errorf("arrow/array: union child array #%d does not match type field %s vs %s",
				i, fieldData.DataType(), f.Type)
		}
	}
	return nil
}

func (a *union) ValidateFull() error {
	if err := a.Validate(); err != nil {
		return err
	}

	childIDs := a.unionType.ChildIDs()
	codesMap := a.unionType.TypeCodes()
	codes := a.RawTypeCodes()

	for i := 0; i < a.data.length; i++ {
		code := codes[i]
		if code < 0 || childIDs[code] == arrow.InvalidUnionChildID {
			return fmt.Errorf("arrow/array: union value at position %d has invalid type id %d", i, code)
		}
	}

	if a.unionType.Mode() == arrow.DenseMode && a.data.length > 0 {
		// validate offsets

		// map logical typeid to child length
		var childLengths [256]int64
		for i := range a.unionType.Fields() {
			childLengths[codesMap[i]] = int64(a.data.childData[i].Len())
		}

		// check offsets are in bounds
		var lastOffsets [256]int64
		offsets := arrow.Int32Traits.CastFromBytes(a.data.buffers[2].Bytes())[a.data.offset:]
		for i := int64(0); i < int64(a.data.length); i++ {
			code := codes[i]
			offset := offsets[i]
			switch {
			case offset < 0:
				return fmt.Errorf("arrow/array: union value at position %d has negative offset %d", i, offset)
			case offset >= int32(childLengths[code]):
				return fmt.Errorf("arrow/array: union value at position %d has offset larger than child length (%d >= %d)",
					i, offset, childLengths[code])
			case offset < int32(lastOffsets[code]):
				return fmt.Errorf("arrow/array: union value at position %d has non-monotonic offset %d", i, offset)
			}
			lastOffsets[code] = int64(offset)
		}
	}

	return nil
}

// SparseUnion represents an array where each logical value is taken from
// a single child. A buffer of 8-bit type ids indicates which child a given
// logical value is to be taken from. This is represented as the ChildID,
// which is the index into the list of children.
//
// In a sparse union, each child array will have the same length as the
// union array itself, regardless of how many values in the union actually
// refer to it.
//
// Unlike most other arrays, unions do not have a top-level validity bitmap.
type SparseUnion struct {
	union
}

// NewSparseUnion constructs a union array using the given type, length, list of
// children and buffer of typeIDs with the given offset.
func NewSparseUnion(dt *arrow.SparseUnionType, length int, children []arrow.Array, typeIDs *memory.Buffer, offset int) *SparseUnion {
	childData := make([]arrow.ArrayData, len(children))
	for i, c := range children {
		childData[i] = c.Data()
	}
	data := NewData(dt, length, []*memory.Buffer{nil, typeIDs}, childData, 0, offset)
	defer data.Release()
	return NewSparseUnionData(data)
}

// NewSparseUnionData constructs a SparseUnion array from the given ArrayData object.
func NewSparseUnionData(data arrow.ArrayData) *SparseUnion {
	a := &SparseUnion{}
	a.refCount.Add(1)
	a.setData(data.(*Data))
	return a
}

// NewSparseUnionFromArrays constructs a new SparseUnion array with the provided
// values.
//
// typeIDs *must* be an INT8 array with no nulls
// len(codes) *must* be either 0 or equal to len(children). If len(codes) is 0,
// the type codes used will be sequentially numeric starting at 0.
func NewSparseUnionFromArrays(typeIDs arrow.Array, children []arrow.Array, codes ...arrow.UnionTypeCode) (*SparseUnion, error) {
	return NewSparseUnionFromArraysWithFieldCodes(typeIDs, children, []string{}, codes)
}

// NewSparseUnionFromArrayWithFields constructs a new SparseUnion array like
// NewSparseUnionFromArrays, but allows specifying the field names. Type codes
// will be auto-generated sequentially starting at 0.
//
// typeIDs *must* be an INT8 array with no nulls.
// len(fields) *must* either be 0 or equal to len(children). If len(fields) is 0,
// then the fields will be named sequentially starting at "0".
func NewSparseUnionFromArraysWithFields(typeIDs arrow.Array, children []arrow.Array, fields []string) (*SparseUnion, error) {
	return NewSparseUnionFromArraysWithFieldCodes(typeIDs, children, fields, []arrow.UnionTypeCode{})
}

// NewSparseUnionFromArraysWithFieldCodes combines the other constructors
// for constructing a new SparseUnion array with the provided field names
// and type codes, along with children and type ids.
//
// All the requirements mentioned in NewSparseUnionFromArrays and
// NewSparseUnionFromArraysWithFields apply.
func NewSparseUnionFromArraysWithFieldCodes(typeIDs arrow.Array, children []arrow.Array, fields []string, codes []arrow.UnionTypeCode) (*SparseUnion, error) {
	switch {
	case typeIDs.DataType().ID() != arrow.INT8:
		return nil, errors.New("arrow/array: union array type ids must be signed int8")
	case typeIDs.NullN() != 0:
		return nil, errors.New("arrow/array: union type ids may not have nulls")
	case len(fields) > 0 && len(fields) != len(children):
		return nil, errors.New("arrow/array: field names must have the same length as children")
	case len(codes) > 0 && len(codes) != len(children):
		return nil, errors.New("arrow/array: type codes must have same length as children")
	}

	typeIDBuffer := typeIDs.Data().Buffers()[1]
	if typeIDBuffer != nil {
		typeIDBuffer = memory.SliceBuffer(typeIDBuffer,
			arrow.Int8Traits.BytesRequired(typeIDs.Data().Offset()),
			arrow.Int8Traits.BytesRequired(typeIDs.Len()))
		defer typeIDBuffer.Release()
	}

	buffers := []*memory.Buffer{nil, typeIDBuffer}
	ty := arrow.SparseUnionFromArrays(children, fields, codes)

	childData := make([]arrow.ArrayData, len(children))
	for i, c := range children {
		childData[i] = c.Data()
		if c.Len() != typeIDs.Len() {
			return nil, errors.New("arrow/array: sparse union array must have len(child) == len(typeids) for all children")
		}
	}

	data := NewData(ty, typeIDs.Len(), buffers, childData, 0, 0)
	defer data.Release()
	return NewSparseUnionData(data), nil
}

func (a *SparseUnion) setData(data *Data) {
	a.union.setData(data)
	debug.Assert(a.data.dtype.ID() == arrow.SPARSE_UNION, "arrow/array: invalid data type for SparseUnion")
	debug.Assert(len(a.data.buffers) == 2, "arrow/array: sparse unions should have exactly 2 buffers")
	debug.Assert(a.data.buffers[0] == nil, "arrow/array: validity bitmap for sparse unions should be nil")
}

func (a *SparseUnion) GetOneForMarshal(i int) interface{} {
	typeID := a.RawTypeCodes()[i]

	childID := a.ChildID(i)
	data := a.Field(childID)

	if data.IsNull(i) {
		return nil
	}

	return []interface{}{typeID, data.GetOneForMarshal(i)}
}

func (a *SparseUnion) ValueAsAny(i int) any {
	typeID := a.RawTypeCodes()[i]
	childID := a.ChildID(i)
	data := a.Field(childID)
	return []any{typeID, ValueAsAny(data, i)}
}

func (a *SparseUnion) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)

	buf.WriteByte('[')
	for i := 0; i < a.Len(); i++ {
		if i != 0 {
			buf.WriteByte(',')
		}
		if err := enc.Encode(a.GetOneForMarshal(i)); err != nil {
			return nil, err
		}
	}
	buf.WriteByte(']')
	return buf.Bytes(), nil
}

func (a *SparseUnion) ValueStr(i int) string {
	if a.IsNull(i) {
		return NullValueStr
	}

	val := a.GetOneForMarshal(i)
	if val == nil {
		// child is nil
		return NullValueStr
	}

	data, err := json.Marshal(val)
	if err != nil {
		panic(err)
	}
	return string(data)
}

func (a *SparseUnion) String() string {
	var b strings.Builder
	b.WriteByte('[')

	fieldList := a.unionType.Fields()
	for i := 0; i < a.Len(); i++ {
		if i > 0 {
			b.WriteString(" ")
		}

		field := fieldList[a.ChildID(i)]
		f := a.Field(a.ChildID(i))
		fmt.Fprintf(&b, "{%s=%v}", field.Name, f.GetOneForMarshal(i))
	}
	b.WriteByte(']')
	return b.String()
}

// GetFlattenedField returns a child array, adjusting its validity bitmap
// where the union array type codes don't match.
//
// ie: the returned array will have a null in every index that it is
// not referenced by union.
func (a *SparseUnion) GetFlattenedField(mem memory.Allocator, index int) (arrow.Array, error) {
	if index < 0 || index >= a.NumFields() {
		return nil, fmt.Errorf("arrow/array: index out of range: %d", index)
	}

	childData := a.data.childData[index]
	if a.data.offset != 0 || a.data.length != childData.Len() {
		childData = NewSliceData(childData, int64(a.data.offset), int64(a.data.offset+a.data.length))
		// NewSliceData doesn't break the slice reference for buffers
		// since we're going to replace the null bitmap buffer we need to break the
		// slice reference so that we don't affect a.children's references
		newBufs := make([]*memory.Buffer, len(childData.Buffers()))
		copy(newBufs, childData.(*Data).buffers)
		childData.(*Data).buffers = newBufs
	} else {
		childData = childData.(*Data).Copy()
	}
	defer childData.Release()

	// synthesize a null bitmap based on the union discriminant
	// make sure the bitmap has extra bits corresponding to the child's offset
	flattenedNullBitmap := memory.NewResizableBuffer(mem)
	flattenedNullBitmap.Resize(childData.Len() + childData.Offset())

	var (
		childNullBitmap       = childData.Buffers()[0]
		childOffset           = childData.Offset()
		typeCode              = a.unionType.TypeCodes()[index]
		codes                 = a.RawTypeCodes()
		offset          int64 = 0
	)
	bitutils.GenerateBitsUnrolled(flattenedNullBitmap.Bytes(), int64(childOffset), int64(a.data.length),
		func() bool {
			b := codes[offset] == typeCode
			offset++
			return b
		})

	if childNullBitmap != nil {
		defer childNullBitmap.Release()
		bitutil.BitmapAnd(flattenedNullBitmap.Bytes(), childNullBitmap.Bytes(),
			int64(childOffset), int64(childOffset), flattenedNullBitmap.Bytes(),
			int64(childOffset), int64(childData.Len()))
	}
	childData.(*Data).buffers[0] = flattenedNullBitmap
	childData.(*Data).SetNullN(childData.Len() - bitutil.CountSetBits(flattenedNullBitmap.Bytes(), childOffset, childData.Len()))
	return MakeFromData(childData), nil
}

type unionPendingRange struct {
	leftStart, leftEnd   int64
	rightStart, rightEnd int64
	active               bool
}

// unionSliceValidityState compares the validity bitmaps of equal-length child
// ranges. leftAllValid reports whether the left range contains no nulls.
func unionSliceValidityState(left, right arrow.Array, lbeg, lend, rbeg, rend int64) (equal, leftAllValid, consistent bool) {
	if left.NullN() == 0 && right.NullN() == 0 {
		return true, true, true
	}
	n := lend - lbeg
	leftBitmap := left.NullBitmapBytes()
	rightBitmap := right.NullBitmapBytes()
	leftOff := left.Data().Offset() + int(lbeg)
	rightOff := right.Data().Offset() + int(rbeg)
	leftAllValid = len(leftBitmap) == 0 || bitutil.BitmapAllSet(leftBitmap, leftOff, int(n))
	rightAllValid := len(rightBitmap) == 0 || bitutil.BitmapAllSet(rightBitmap, rightOff, int(n))
	// A zero null count with a partial bitmap, or a non-zero null count with no
	// bitmap, is inconsistent. Fall back to SliceEqual to preserve its behavior
	// on malformed arrays.
	if left.NullN() == 0 && !leftAllValid || right.NullN() == 0 && !rightAllValid ||
		left.NullN() != 0 && len(leftBitmap) == 0 || right.NullN() != 0 && len(rightBitmap) == 0 {
		return false, false, false
	}
	if leftAllValid || rightAllValid {
		return leftAllValid == rightAllValid, leftAllValid, true
	}
	return bitutil.BitmapEquals(leftBitmap, rightBitmap, int64(leftOff), int64(rightOff), n), false, true
}

func unionBooleanEqualRange(left, right *Boolean, lbeg, lend, rbeg, rend int64) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	if !equal {
		return false
	}
	n := lend - lbeg
	if n == 0 {
		return true
	}
	leftOff := int64(left.Data().Offset()) + lbeg
	rightOff := int64(right.Data().Offset()) + rbeg
	if allValid {
		return booleanBitsEqual(left.values, right.values, leftOff, rightOff, n)
	}
	runs := bitutils.NewSetBitRunReader(left.NullBitmapBytes(), leftOff, n)
	for {
		run := runs.NextRun()
		if run.Length == 0 {
			return true
		}
		if !booleanBitsEqual(left.values, right.values,
			leftOff+run.Pos, rightOff+run.Pos, run.Length) {
			return false
		}
	}
}

func unionVariableWidthRunEqual[T binaryOffset, V ~[]byte | ~string](
	leftOffsets, rightOffsets []T, leftValues, rightValues V,
	leftOff, rightOff, length int, equalValues func(V, V) bool,
) bool {
	if length == 0 {
		return true
	}
	leftStart, leftEnd := leftOffsets[leftOff], leftOffsets[leftOff+length]
	rightStart, rightEnd := rightOffsets[rightOff], rightOffsets[rightOff+length]
	if leftEnd-leftStart != rightEnd-rightStart {
		return false
	}
	if !equalValues(leftValues[leftStart:leftEnd], rightValues[rightStart:rightEnd]) {
		return false
	}
	if length == 1 || leftStart == rightStart &&
		bytes.Equal(arrow.GetBytes(leftOffsets[leftOff:leftOff+length+1]),
			arrow.GetBytes(rightOffsets[rightOff:rightOff+length+1])) {
		return true
	}
	for i := 0; i < length; i++ {
		if leftOffsets[leftOff+i+1]-leftOffsets[leftOff+i] !=
			rightOffsets[rightOff+i+1]-rightOffsets[rightOff+i] {
			return false
		}
	}
	return true
}

func unionVariableWidthRangeEqual[T binaryOffset, V ~[]byte | ~string](
	left, right arrow.Array, lbeg, lend, rbeg, rend int64,
	leftOffsets, rightOffsets []T, leftValues, rightValues V,
	equalValues func(V, V) bool,
) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	if n == 0 {
		return true
	}
	leftOff := left.Data().Offset() + int(lbeg)
	rightOff := right.Data().Offset() + int(rbeg)
	if allValid {
		return unionVariableWidthRunEqual(leftOffsets, rightOffsets, leftValues, rightValues,
			leftOff, rightOff, n, equalValues)
	}
	runs := bitutils.NewSetBitRunReader(left.NullBitmapBytes(), int64(leftOff), int64(n))
	for {
		run := runs.NextRun()
		if run.Length == 0 {
			return true
		}
		if !unionVariableWidthRunEqual(leftOffsets, rightOffsets, leftValues, rightValues,
			leftOff+int(run.Pos), rightOff+int(run.Pos), int(run.Length), equalValues) {
			return false
		}
	}
}

// unionFixedWidthEqualRange compares raw fixed-width value buffers without
// constructing slices. handled is false for non-fixed-width layouts.
func unionFixedWidthEqualRange(left, right arrow.Array, lbeg, lend, rbeg, rend int64) (handled, equal bool) {
	switch left.DataType().ID() {
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64,
		arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64,
		arrow.DATE32, arrow.DATE64, arrow.TIME32, arrow.TIME64,
		arrow.TIMESTAMP, arrow.DURATION,
		arrow.INTERVAL_MONTHS, arrow.INTERVAL_DAY_TIME, arrow.INTERVAL_MONTH_DAY_NANO,
		arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256,
		arrow.FIXED_SIZE_BINARY:
	default:
		return false, false
	}
	if right.DataType().ID() != left.DataType().ID() {
		return true, false
	}
	width := left.DataType().(arrow.FixedWidthDataType).Bytes()
	full, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return true, SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	if !full {
		return true, false
	}
	n := int(lend - lbeg)
	if n == 0 || width == 0 {
		return true, true
	}
	leftStart64 := (int64(left.Data().Offset()) + lbeg) * int64(width)
	rightStart64 := (int64(right.Data().Offset()) + rbeg) * int64(width)
	leftEnd64 := leftStart64 + int64(n)*int64(width)
	rightEnd64 := rightStart64 + int64(n)*int64(width)
	leftBuffer, rightBuffer := left.Data().Buffers()[1], right.Data().Buffers()[1]
	// Missing or truncated value buffers are malformed input. Keep the old
	// behavior, including all-null ranges that never touch the values.
	if leftBuffer == nil || rightBuffer == nil ||
		leftStart64 < 0 || rightStart64 < 0 || leftEnd64 < leftStart64 || rightEnd64 < rightStart64 ||
		leftEnd64 > int64(leftBuffer.Len()) || rightEnd64 > int64(rightBuffer.Len()) {
		return true, SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	leftBuf := leftBuffer.Bytes()
	rightBuf := rightBuffer.Bytes()
	leftValues := leftBuf[int(leftStart64):int(leftEnd64)]
	rightValues := rightBuf[int(rightStart64):int(rightEnd64)]
	if allValid {
		return true, bytes.Equal(leftValues, rightValues)
	}
	runs := bitutils.NewSetBitRunReader(left.NullBitmapBytes(),
		int64(left.Data().Offset())+lbeg, int64(n))
	for {
		run := runs.NextRun()
		if run.Length == 0 {
			return true, true
		}
		start := int(run.Pos) * width
		end := start + int(run.Length)*width
		if !bytes.Equal(leftValues[start:end], rightValues[start:end]) {
			return true, false
		}
	}
}

func unionFloatRangeEqual[T ~float32 | ~float64](left, right arrow.TypedArray[T], lbeg, lend, rbeg, rend int64) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	leftOff := int(lbeg)
	rightOff := int(rbeg)
	for i := 0; i < n; i++ {
		if !allValid && left.IsNull(leftOff+i) {
			continue
		}
		if left.Value(leftOff+i) != right.Value(rightOff+i) {
			return false
		}
	}
	return true
}

func unionFloatRangeApproxEqual[T ~float32 | ~float64](left, right arrow.TypedArray[T], lbeg, lend, rbeg, rend int64, opt equalOption) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return sliceApproxEqual(left, lbeg, lend, right, rbeg, rend, opt)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	leftOff := int(lbeg)
	rightOff := int(rbeg)
	for i := 0; i < n; i++ {
		if !allValid && left.IsNull(leftOff+i) {
			continue
		}
		if !opt.f64(float64(left.Value(leftOff+i)), float64(right.Value(rightOff+i))) {
			return false
		}
	}
	return true
}

func unionFloat16RangeEqual(left, right *Float16, lbeg, lend, rbeg, rend int64) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	leftOff := int(lbeg)
	rightOff := int(rbeg)
	for i := 0; i < n; i++ {
		if !allValid && left.IsNull(leftOff+i) {
			continue
		}
		if left.Value(leftOff+i) != right.Value(rightOff+i) {
			return false
		}
	}
	return true
}

func unionFloat16RangeApproxEqual(left, right *Float16, lbeg, lend, rbeg, rend int64, opt equalOption) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return sliceApproxEqual(left, lbeg, lend, right, rbeg, rend, opt)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	leftOff := int(lbeg)
	rightOff := int(rbeg)
	for i := 0; i < n; i++ {
		if !allValid && left.IsNull(leftOff+i) {
			continue
		}
		if !opt.f16(left.Value(leftOff+i), right.Value(rightOff+i)) {
			return false
		}
	}
	return true
}

func unionViewRangeEqual(left, right ViewLike, lbeg, lend, rbeg, rend int64) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	leftOff := int(lbeg)
	rightOff := int(rbeg)
	leftBufs := left.Data().Buffers()[2:]
	rightBufs := right.Data().Buffers()[2:]
	for i := 0; i < n; i++ {
		if !allValid && left.IsNull(leftOff+i) {
			continue
		}
		if !left.ValueHeader(leftOff+i).Equals(leftBufs, right.ValueHeader(rightOff+i), rightBufs) {
			return false
		}
	}
	return true
}

func unionStringRunApproxEqual[T binaryOffset](
	leftOffsets, rightOffsets []T, leftValues, rightValues string,
	leftOff, rightOff, length int,
) bool {
	if length == 0 {
		return true
	}
	leftStart, leftEnd := leftOffsets[leftOff], leftOffsets[leftOff+length]
	rightStart, rightEnd := rightOffsets[rightOff], rightOffsets[rightOff+length]
	if leftValues[leftStart:leftEnd] == rightValues[rightStart:rightEnd] &&
		(length == 1 || leftStart == rightStart &&
			bytes.Equal(arrow.GetBytes(leftOffsets[leftOff:leftOff+length+1]),
				arrow.GetBytes(rightOffsets[rightOff:rightOff+length+1]))) {
		return true
	}
	for i := 0; i < length; i++ {
		li, ri := leftOff+i, rightOff+i
		lv := leftValues[leftOffsets[li]:leftOffsets[li+1]]
		rv := rightValues[rightOffsets[ri]:rightOffsets[ri+1]]
		if lv != rv && stripNulls(lv) != stripNulls(rv) {
			return false
		}
	}
	return true
}

func unionOffsetsStringRangeApproxEqual[T binaryOffset](
	left, right arrow.Array, lbeg, lend, rbeg, rend int64,
	leftOffsets, rightOffsets []T, leftValues, rightValues string, opt equalOption,
) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return sliceApproxEqual(left, lbeg, lend, right, rbeg, rend, opt)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	if n == 0 {
		return true
	}
	leftOff := left.Data().Offset() + int(lbeg)
	rightOff := right.Data().Offset() + int(rbeg)
	if allValid {
		return unionStringRunApproxEqual(leftOffsets, rightOffsets, leftValues, rightValues,
			leftOff, rightOff, n)
	}
	runs := bitutils.NewSetBitRunReader(left.NullBitmapBytes(), int64(leftOff), int64(n))
	for {
		run := runs.NextRun()
		if run.Length == 0 {
			return true
		}
		if !unionStringRunApproxEqual(leftOffsets, rightOffsets, leftValues, rightValues,
			leftOff+int(run.Pos), rightOff+int(run.Pos), int(run.Length)) {
			return false
		}
	}
}

func unionViewStringRangeApproxEqual(left, right arrow.Array, lbeg, lend, rbeg, rend int64, opt equalOption) bool {
	equal, allValid, ok := unionSliceValidityState(left, right, lbeg, lend, rbeg, rend)
	if !ok {
		return sliceApproxEqual(left, lbeg, lend, right, rbeg, rend, opt)
	}
	if !equal {
		return false
	}
	n := int(lend - lbeg)
	leftOff := int(lbeg)
	rightOff := int(rbeg)
	for i := 0; i < n; i++ {
		if !allValid && left.IsNull(leftOff+i) {
			continue
		}
		if stripNulls(left.ValueStr(leftOff+i)) != stripNulls(right.ValueStr(rightOff+i)) {
			return false
		}
	}
	return true
}

// unionChildEqualRange compares two child subranges. Flat types are compared
// directly without allocating slices; other types fall back to SliceEqual.
func unionChildEqualRange(left, right arrow.Array, lbeg, lend, rbeg, rend int64) bool {
	if lbeg == 0 && lend == int64(left.Len()) && rbeg == 0 && rend == int64(right.Len()) &&
		canEqualDirectly(left, right) {
		return Equal(left, right)
	}
	if lbeg < 0 || rbeg < 0 || lend < lbeg || rend < rbeg ||
		lend > int64(left.Len()) || rend > int64(right.Len()) ||
		lend-lbeg != rend-rbeg {
		return SliceEqual(left, lbeg, lend, right, rbeg, rend)
	}
	switch l := left.(type) {
	case *Null:
		if _, ok := right.(*Null); ok {
			return true
		}
	case *Boolean:
		if r, ok := right.(*Boolean); ok {
			return unionBooleanEqualRange(l, r, lbeg, lend, rbeg, rend)
		}
	case *Float16:
		if r, ok := right.(*Float16); ok {
			return unionFloat16RangeEqual(l, r, lbeg, lend, rbeg, rend)
		}
	case *Float32:
		if r, ok := right.(*Float32); ok {
			return unionFloatRangeEqual[float32](l, r, lbeg, lend, rbeg, rend)
		}
	case *Float64:
		if r, ok := right.(*Float64); ok {
			return unionFloatRangeEqual[float64](l, r, lbeg, lend, rbeg, rend)
		}
	case *String:
		if r, ok := right.(*String); ok {
			return unionVariableWidthRangeEqual(l, r, lbeg, lend, rbeg, rend,
				l.offsets, r.offsets, l.values, r.values, equalStrings)
		}
	case *LargeString:
		if r, ok := right.(*LargeString); ok {
			return unionVariableWidthRangeEqual(l, r, lbeg, lend, rbeg, rend,
				l.offsets, r.offsets, l.values, r.values, equalStrings)
		}
	case *Binary:
		if r, ok := right.(*Binary); ok {
			return unionVariableWidthRangeEqual(l, r, lbeg, lend, rbeg, rend,
				l.valueOffsets, r.valueOffsets, l.valueBytes, r.valueBytes, bytes.Equal)
		}
	case *LargeBinary:
		if r, ok := right.(*LargeBinary); ok {
			return unionVariableWidthRangeEqual(l, r, lbeg, lend, rbeg, rend,
				l.valueOffsets, r.valueOffsets, l.valueBytes, r.valueBytes, bytes.Equal)
		}
	case *StringView:
		if r, ok := right.(*StringView); ok {
			return unionViewRangeEqual(l, r, lbeg, lend, rbeg, rend)
		}
	case *BinaryView:
		if r, ok := right.(*BinaryView); ok {
			return unionViewRangeEqual(l, r, lbeg, lend, rbeg, rend)
		}
	}
	if handled, equal := unionFixedWidthEqualRange(left, right, lbeg, lend, rbeg, rend); handled {
		return equal
	}
	return SliceEqual(left, lbeg, lend, right, rbeg, rend)
}

// unionApproxEqualsExact reports whether approximate equality for left's type
// is identical to exact equality.
func unionApproxEqualsExact(left arrow.Array) bool {
	switch left.DataType().ID() {
	case arrow.NULL, arrow.BOOL, arrow.BINARY, arrow.LARGE_BINARY, arrow.BINARY_VIEW,
		arrow.FIXED_SIZE_BINARY, arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64,
		arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64,
		arrow.DATE32, arrow.DATE64, arrow.TIME32, arrow.TIME64,
		arrow.TIMESTAMP, arrow.DURATION,
		arrow.INTERVAL_MONTHS, arrow.INTERVAL_DAY_TIME, arrow.INTERVAL_MONTH_DAY_NANO,
		arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256:
		return true
	}
	return false
}

// unionChildApproxEqualRange is the approximate-equality counterpart of
// unionChildEqualRange.
func unionChildApproxEqualRange(left, right arrow.Array, lbeg, lend, rbeg, rend int64, opt equalOption) bool {
	if lbeg == 0 && lend == int64(left.Len()) && rbeg == 0 && rend == int64(right.Len()) &&
		canEqualDirectly(left, right) {
		return arrayApproxEqual(left, right, opt)
	}
	if lbeg < 0 || rbeg < 0 || lend < lbeg || rend < rbeg ||
		lend > int64(left.Len()) || rend > int64(right.Len()) ||
		lend-lbeg != rend-rbeg {
		return sliceApproxEqual(left, lbeg, lend, right, rbeg, rend, opt)
	}
	switch l := left.(type) {
	case *Float16:
		if r, ok := right.(*Float16); ok {
			return unionFloat16RangeApproxEqual(l, r, lbeg, lend, rbeg, rend, opt)
		}
	case *Float32:
		if r, ok := right.(*Float32); ok {
			return unionFloatRangeApproxEqual[float32](l, r, lbeg, lend, rbeg, rend, opt)
		}
	case *Float64:
		if r, ok := right.(*Float64); ok {
			return unionFloatRangeApproxEqual[float64](l, r, lbeg, lend, rbeg, rend, opt)
		}
	case *String:
		if r, ok := right.(*String); ok {
			return unionOffsetsStringRangeApproxEqual(l, r, lbeg, lend, rbeg, rend,
				l.offsets, r.offsets, l.values, r.values, opt)
		}
	case *LargeString:
		if r, ok := right.(*LargeString); ok {
			return unionOffsetsStringRangeApproxEqual(l, r, lbeg, lend, rbeg, rend,
				l.offsets, r.offsets, l.values, r.values, opt)
		}
	case *StringView:
		if r, ok := right.(*StringView); ok {
			return unionViewStringRangeApproxEqual(l, r, lbeg, lend, rbeg, rend, opt)
		}
	}
	if unionApproxEqualsExact(left) {
		return unionChildEqualRange(left, right, lbeg, lend, rbeg, rend)
	}
	return sliceApproxEqual(left, lbeg, lend, right, rbeg, rend, opt)
}

func unionChildConsistent(a arrow.Array) bool {
	if a.DataType().ID() == arrow.NULL {
		return a.NullN() == a.Len()
	}
	bitmap := a.NullBitmapBytes()
	if len(bitmap) == 0 {
		return a.NullN() == 0
	}
	if a.Len() > 0 && int64(len(bitmap)) < bitutil.BytesForBits(int64(a.Data().Offset())+int64(a.Len())) {
		return false
	}
	if a.NullN() == 0 {
		return bitutil.BitmapAllSet(bitmap, a.Data().Offset(), a.Len())
	}
	return true
}

func unionChildrenMatch(l, r *union) bool {
	if len(l.children) != len(r.children) {
		return false
	}
	for i := range l.children {
		lc, rc := l.children[i], r.children[i]
		if !arrow.TypeEqual(lc.DataType(), rc.DataType()) ||
			!unionChildConsistent(lc) || !unionChildConsistent(rc) {
			return false
		}
	}
	return true
}

// sparseUnionLegacyCompare preserves the original slice-per-run comparison
// for malformed child arrays whose validity state is inconsistent.
func sparseUnionLegacyCompare(l, r *SparseUnion, approx bool, opt equalOption) bool {
	childIDs := l.unionType.ChildIDs()
	leftCodes, rightCodes := l.RawTypeCodes(), r.RawTypeCodes()
	for i := 0; i < l.data.length; {
		typeID := leftCodes[i]
		if typeID != rightCodes[i] {
			return false
		}
		end := i + 1
		for end < l.data.length && leftCodes[end] == typeID && rightCodes[end] == typeID {
			end++
		}
		childNum := childIDs[typeID]
		var eq bool
		if approx {
			eq = sliceApproxEqual(l.children[childNum], int64(i), int64(end),
				r.children[childNum], int64(i), int64(end), opt)
		} else {
			eq = SliceEqual(l.children[childNum], int64(i), int64(end),
				r.children[childNum], int64(i), int64(end))
		}
		if !eq {
			return false
		}
		i = end
	}
	return true
}

func denseUnionLegacyCompare(l, r *DenseUnion, approx bool, opt equalOption) bool {
	childIDs := l.unionType.ChildIDs()
	leftCodes, rightCodes := l.RawTypeCodes(), r.RawTypeCodes()
	leftOffsets, rightOffsets := l.RawValueOffsets(), r.RawValueOffsets()
	for i := 0; i < l.data.length; {
		typeID := leftCodes[i]
		if typeID != rightCodes[i] {
			return false
		}
		end := i + 1
		for end < l.data.length &&
			leftCodes[end] == typeID && rightCodes[end] == typeID &&
			int64(leftOffsets[end]) == int64(leftOffsets[end-1])+1 &&
			int64(rightOffsets[end]) == int64(rightOffsets[end-1])+1 {
			end++
		}
		childNum := childIDs[typeID]
		leftStart, leftEnd := int64(leftOffsets[i]), int64(leftOffsets[end-1])+1
		rightStart, rightEnd := int64(rightOffsets[i]), int64(rightOffsets[end-1])+1
		var eq bool
		if approx {
			eq = sliceApproxEqual(l.children[childNum], leftStart, leftEnd,
				r.children[childNum], rightStart, rightEnd, opt)
		} else {
			eq = SliceEqual(l.children[childNum], leftStart, leftEnd,
				r.children[childNum], rightStart, rightEnd)
		}
		if !eq {
			return false
		}
		i = end
	}
	return true
}

func sparseUnionCompare(l, r *SparseUnion, approx bool, opt equalOption) bool {
	length := l.data.length
	if length == 0 {
		return true
	}
	if !unionChildrenMatch(&l.union, &r.union) {
		return sparseUnionLegacyCompare(l, r, approx, opt)
	}
	childIDs := l.unionType.ChildIDs()
	rawLeftCodes, rawRightCodes := l.RawTypeCodes(), r.RawTypeCodes()
	if len(rawLeftCodes) < length || len(rawRightCodes) < length {
		return sparseUnionLegacyCompare(l, r, approx, opt)
	}
	leftCodes := rawLeftCodes[:length]
	rightCodes := rawRightCodes[:length]
	if !bytes.Equal(arrow.GetBytes(leftCodes), arrow.GetBytes(rightCodes)) {
		return false
	}

	const fragmentedCheckRuns = 64
	for i, runs := 0, 0; i < length; {
		typeID := leftCodes[i]
		end := runEndForTypeCode(leftCodes, typeID, i, length)
		childNum := childIDs[typeID]
		var eq bool
		if approx {
			eq = unionChildApproxEqualRange(l.children[childNum], r.children[childNum],
				int64(i), int64(end), int64(i), int64(end), opt)
		} else {
			eq = unionChildEqualRange(l.children[childNum], r.children[childNum],
				int64(i), int64(end), int64(i), int64(end))
		}
		if !eq {
			return false
		}
		i = end
		runs++
		if runs == fragmentedCheckRuns && i < runs*4 {
			if equal, handled := sparseUnionChildrenEqual(l, r, approx, opt); handled {
				return equal
			}
		}
	}
	return true
}

func arraySparseUnionEqual(l, r *SparseUnion) bool {
	return sparseUnionCompare(l, r, false, equalOption{})
}

func arraySparseUnionApproxEqual(l, r *SparseUnion, opt equalOption) bool {
	return sparseUnionCompare(l, r, true, opt)
}

func runEndForTypeCode(codes []arrow.UnionTypeCode, typeID arrow.UnionTypeCode, start, length int) int {
	end := start + 1
	if end >= length || codes[end] != typeID {
		return end
	}
	return runEndForTypeCodeWord(codes, typeID, end, length)
}

func runEndForTypeCodeWord(codes []arrow.UnionTypeCode, typeID arrow.UnionTypeCode, start, length int) int {
	end := start + 1
	raw := arrow.GetBytes(codes)
	word := uint64(byte(typeID)) * 0x0101010101010101
	for end+8 <= length {
		diff := binary.LittleEndian.Uint64(raw[end:]) ^ word
		if diff != 0 {
			return end + bits.TrailingZeros64(diff)/8
		}
		end += 8
	}
	for end < length && codes[end] == typeID {
		end++
	}
	return end
}

// sparseUnionChildrenEqual compares each child of a sparse union directly over
// its active positions. Fragmented type codes would otherwise compare each
// single-element run separately. handled is false if a child type is not
// supported, leaving the caller to continue comparing runs.
func sparseUnionChildrenEqual(l, r *SparseUnion, approx bool, opt equalOption) (equal, handled bool) {
	leftCodes := l.RawTypeCodes()[:l.data.length]
	typeCodes := l.unionType.TypeCodes()
	for childIdx, leftChild := range l.children {
		rightChild := r.children[childIdx]
		if !arrow.TypeEqual(leftChild.DataType(), rightChild.DataType()) {
			return false, false
		}
		code := typeCodes[childIdx]
		leftBits, rightBits := leftChild.NullBitmapBytes(), rightChild.NullBitmapBytes()
		leftOff, rightOff := leftChild.Data().Offset(), rightChild.Data().Offset()
		id := leftChild.DataType().ID()
		switch {
		case id == arrow.NULL:
			continue
		case approx && id == arrow.FLOAT16:
			equal, handled = sparseUnionFloat16ApproxEqual(leftCodes, code, leftChild, rightChild,
				leftBits, rightBits, leftOff, rightOff, opt)
		case approx && id == arrow.FLOAT32:
			equal, handled = sparseUnionFloatApproxEqual[float32](leftCodes, code, leftChild, rightChild,
				leftBits, rightBits, leftOff, rightOff, opt)
		case approx && id == arrow.FLOAT64:
			equal, handled = sparseUnionFloatApproxEqual[float64](leftCodes, code, leftChild, rightChild,
				leftBits, rightBits, leftOff, rightOff, opt)
		case approx && (id == arrow.STRING || id == arrow.LARGE_STRING || id == arrow.STRING_VIEW):
			equal, handled = sparseUnionStringApproxEqual(leftCodes, code, leftChild, rightChild,
				leftBits, rightBits, leftOff, rightOff)
		default:
			equal, handled = sparseUnionScalarEqual(leftCodes, code, leftChild, rightChild,
				leftBits, rightBits, leftOff, rightOff)
		}
		if !handled {
			return false, false
		}
		if !equal {
			return false, true
		}
	}
	return true, true
}

// sparseUnionActiveEqual compares positions with the given type code, skipping
// positions where both children are null and rejecting mismatched nulls.
func sparseUnionActiveEqual(codes []arrow.UnionTypeCode, code arrow.UnionTypeCode,
	leftBits, rightBits []byte, leftOff, rightOff int, equal func(int) bool) bool {
	for i, c := range codes {
		if c != code {
			continue
		}
		if len(leftBits) != 0 || len(rightBits) != 0 {
			lNull := len(leftBits) != 0 && bitutil.BitIsNotSet(leftBits, leftOff+i)
			rNull := len(rightBits) != 0 && bitutil.BitIsNotSet(rightBits, rightOff+i)
			if lNull || rNull {
				if lNull != rNull {
					return false
				}
				continue
			}
		}
		if !equal(i) {
			return false
		}
	}
	return true
}

func sparseUnionScalarEqual(codes []arrow.UnionTypeCode, code arrow.UnionTypeCode,
	left, right arrow.Array, leftBits, rightBits []byte, leftOff, rightOff int) (bool, bool) {
	valueEqual := newDiffValueEqual(left, right)
	if valueEqual == nil {
		return false, false
	}
	return sparseUnionActiveEqual(codes, code, leftBits, rightBits, leftOff, rightOff,
		func(i int) bool { return valueEqual(i, i) }), true
}

func sparseUnionFloatApproxEqual[T interface {
	~float32 | ~float64
	arrow.ValueType
}](codes []arrow.UnionTypeCode, code arrow.UnionTypeCode,
	left, right arrow.Array, leftBits, rightBits []byte, leftOff, rightOff int, opt equalOption) (bool, bool) {
	lt, ok := left.(arrow.TypedArray[T])
	if !ok {
		return false, false
	}
	rt, ok := right.(arrow.TypedArray[T])
	if !ok {
		return false, false
	}
	return sparseUnionActiveEqual(codes, code, leftBits, rightBits, leftOff, rightOff,
		func(i int) bool { return opt.f64(float64(lt.Value(i)), float64(rt.Value(i))) }), true
}

func sparseUnionFloat16ApproxEqual(codes []arrow.UnionTypeCode, code arrow.UnionTypeCode,
	left, right arrow.Array, leftBits, rightBits []byte, leftOff, rightOff int, opt equalOption) (bool, bool) {
	lt, ok := left.(*Float16)
	if !ok {
		return false, false
	}
	rt, ok := right.(*Float16)
	if !ok {
		return false, false
	}
	return sparseUnionActiveEqual(codes, code, leftBits, rightBits, leftOff, rightOff,
		func(i int) bool { return opt.f16(lt.Value(i), rt.Value(i)) }), true
}

func sparseUnionStringApproxEqual(codes []arrow.UnionTypeCode, code arrow.UnionTypeCode,
	left, right arrow.Array, leftBits, rightBits []byte, leftOff, rightOff int) (bool, bool) {
	lt, ok := left.(arrow.TypedArray[string])
	if !ok {
		return false, false
	}
	rt, ok := right.(arrow.TypedArray[string])
	if !ok {
		return false, false
	}
	return sparseUnionActiveEqual(codes, code, leftBits, rightBits, leftOff, rightOff,
		func(i int) bool {
			lv, rv := lt.Value(i), rt.Value(i)
			return lv == rv || stripNulls(lv) == stripNulls(rv)
		}), true
}

// DenseUnion represents an array where each logical value is taken from
// a single child, at a specific offset. A buffer of 8-bit type ids
// indicates which child a given logical value is to be taken from and
// a buffer of 32-bit offsets indicating which physical position in the
// given child array has the logical value for that index.
//
// Unlike a sparse union, a dense union allows encoding only the child values
// which are actually referred to by the union array. This is counterbalanced
// by the additional footprint of the offsets buffer, and the additional
// indirection cost when looking up values.
//
// Unlike most other arrays, unions do not have a top-level validity bitmap.
type DenseUnion struct {
	union
	offsets []int32
}

// NewDenseUnion constructs a union array using the given type, length, list of
// children and buffers of typeIDs and offsets, with the given array offset.
func NewDenseUnion(dt *arrow.DenseUnionType, length int, children []arrow.Array, typeIDs, valueOffsets *memory.Buffer, offset int) *DenseUnion {
	childData := make([]arrow.ArrayData, len(children))
	for i, c := range children {
		childData[i] = c.Data()
	}

	data := NewData(dt, length, []*memory.Buffer{nil, typeIDs, valueOffsets}, childData, 0, offset)
	defer data.Release()
	return NewDenseUnionData(data)
}

// NewDenseUnionData constructs a DenseUnion array from the given ArrayData object.
func NewDenseUnionData(data arrow.ArrayData) *DenseUnion {
	a := &DenseUnion{}
	a.refCount.Add(1)
	a.setData(data.(*Data))
	return a
}

// NewDenseUnionFromArrays constructs a new DenseUnion array with the provided
// values.
//
// typeIDs *must* be an INT8 array with no nulls
// offsets *must* be an INT32 array with no nulls
// len(codes) *must* be either 0 or equal to len(children). If len(codes) is 0,
// the type codes used will be sequentially numeric starting at 0.
func NewDenseUnionFromArrays(typeIDs, offsets arrow.Array, children []arrow.Array, codes ...arrow.UnionTypeCode) (*DenseUnion, error) {
	return NewDenseUnionFromArraysWithFieldCodes(typeIDs, offsets, children, []string{}, codes)
}

// NewDenseUnionFromArrayWithFields constructs a new DenseUnion array like
// NewDenseUnionFromArrays, but allows specifying the field names. Type codes
// will be auto-generated sequentially starting at 0.
//
// typeIDs *must* be an INT8 array with no nulls.
// offsets *must* be an INT32 array with no nulls.
// len(fields) *must* either be 0 or equal to len(children). If len(fields) is 0,
// then the fields will be named sequentially starting at "0".
func NewDenseUnionFromArraysWithFields(typeIDs, offsets arrow.Array, children []arrow.Array, fields []string) (*DenseUnion, error) {
	return NewDenseUnionFromArraysWithFieldCodes(typeIDs, offsets, children, fields, []arrow.UnionTypeCode{})
}

// NewDenseUnionFromArraysWithFieldCodes combines the other constructors
// for constructing a new DenseUnion array with the provided field names
// and type codes, along with children and type ids.
//
// All the requirements mentioned in NewDenseUnionFromArrays and
// NewDenseUnionFromArraysWithFields apply.
func NewDenseUnionFromArraysWithFieldCodes(typeIDs, offsets arrow.Array, children []arrow.Array, fields []string, codes []arrow.UnionTypeCode) (*DenseUnion, error) {
	switch {
	case offsets.DataType().ID() != arrow.INT32:
		return nil, errors.New("arrow/array: union offsets must be signed int32")
	case typeIDs.DataType().ID() != arrow.INT8:
		return nil, errors.New("arrow/array: union type_ids must be signed int8")
	case typeIDs.NullN() != 0:
		return nil, errors.New("arrow/array: union typeIDs may not have nulls")
	case offsets.NullN() != 0:
		return nil, errors.New("arrow/array: nulls are not allowed in offsets for NewDenseUnionFromArrays*")
	case typeIDs.Len() != offsets.Len():
		return nil, errors.New("arrow/array: union typeIDs and offsets must have the same length")
	case len(fields) > 0 && len(fields) != len(children):
		return nil, errors.New("arrow/array: fields must be the same length as children")
	case len(codes) > 0 && len(codes) != len(children):
		return nil, errors.New("arrow/array: typecodes must have the same length as children")
	}

	ty := arrow.DenseUnionFromArrays(children, fields, codes)
	typeIDBuffer := typeIDs.Data().Buffers()[1]
	if typeIDBuffer != nil {
		typeIDBuffer = memory.SliceBuffer(typeIDBuffer,
			arrow.Int8Traits.BytesRequired(typeIDs.Data().Offset()),
			arrow.Int8Traits.BytesRequired(typeIDs.Len()))
		defer typeIDBuffer.Release()
	}

	offsetBuffer := offsets.Data().Buffers()[1]
	if offsetBuffer != nil {
		offsetBuffer = memory.SliceBuffer(offsetBuffer,
			arrow.Int32Traits.BytesRequired(offsets.Data().Offset()),
			arrow.Int32Traits.BytesRequired(offsets.Len()))
		defer offsetBuffer.Release()
	}

	buffers := []*memory.Buffer{nil, typeIDBuffer, offsetBuffer}

	childData := make([]arrow.ArrayData, len(children))
	for i, c := range children {
		childData[i] = c.Data()
	}

	data := NewData(ty, typeIDs.Len(), buffers, childData, 0, 0)
	defer data.Release()
	return NewDenseUnionData(data), nil
}

func (a *DenseUnion) ValueOffsets() *memory.Buffer { return a.data.buffers[2] }

func (a *DenseUnion) ValueOffset(i int) int32 { return a.offsets[i+a.data.offset] }

func (a *DenseUnion) RawValueOffsets() []int32 {
	if a.data.length > 0 {
		return a.offsets[a.data.offset:]
	}
	return []int32{}
}

func (a *DenseUnion) setData(data *Data) {
	a.union.setData(data)
	debug.Assert(a.data.dtype.ID() == arrow.DENSE_UNION, "arrow/array: invalid data type for DenseUnion")
	debug.Assert(len(a.data.buffers) == 3, "arrow/array: dense unions should have exactly 3 buffers")
	debug.Assert(a.data.buffers[0] == nil, "arrow/array: validity bitmap for dense unions should be nil")

	if data.length > 0 {
		a.offsets = arrow.Int32Traits.CastFromBytes(a.data.buffers[2].Bytes())
	} else {
		a.offsets = []int32{}
	}
}

func (a *DenseUnion) GetOneForMarshal(i int) interface{} {
	typeID := a.RawTypeCodes()[i]

	childID := a.ChildID(i)
	data := a.Field(childID)

	offset := int(a.RawValueOffsets()[i])
	if data.IsNull(offset) {
		return nil
	}

	return []interface{}{typeID, data.GetOneForMarshal(offset)}
}

func (a *DenseUnion) ValueAsAny(i int) any {
	typeID := a.RawTypeCodes()[i]
	childID := a.ChildID(i)
	data := a.Field(childID)
	offset := int(a.RawValueOffsets()[i])
	return []any{typeID, ValueAsAny(data, offset)}
}

func (a *DenseUnion) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)

	buf.WriteByte('[')
	for i := 0; i < a.Len(); i++ {
		if i != 0 {
			buf.WriteByte(',')
		}
		if err := enc.Encode(a.GetOneForMarshal(i)); err != nil {
			return nil, err
		}
	}
	buf.WriteByte(']')
	return buf.Bytes(), nil
}

func (a *DenseUnion) ValueStr(i int) string {
	if a.IsNull(i) {
		return NullValueStr
	}

	val := a.GetOneForMarshal(i)
	if val == nil {
		// child in nil
		return NullValueStr
	}

	data, err := json.Marshal(val)
	if err != nil {
		panic(err)
	}
	return string(data)
}

func (a *DenseUnion) String() string {
	var b strings.Builder
	b.WriteByte('[')

	offsets := a.RawValueOffsets()

	fieldList := a.unionType.Fields()
	for i := 0; i < a.Len(); i++ {
		if i > 0 {
			b.WriteString(" ")
		}

		field := fieldList[a.ChildID(i)]
		f := a.Field(a.ChildID(i))
		fmt.Fprintf(&b, "{%s=%v}", field.Name, f.GetOneForMarshal(int(offsets[i])))
	}
	b.WriteByte(']')
	return b.String()
}

func denseUnionCompare(l, r *DenseUnion, approx bool, opt equalOption) bool {
	length := l.data.length
	if length == 0 {
		return true
	}
	if !unionChildrenMatch(&l.union, &r.union) {
		return denseUnionLegacyCompare(l, r, approx, opt)
	}
	childIDs := l.unionType.ChildIDs()
	rawLeftCodes, rawRightCodes := l.RawTypeCodes(), r.RawTypeCodes()
	rawLeftOffsets, rawRightOffsets := l.RawValueOffsets(), r.RawValueOffsets()
	if len(rawLeftCodes) < length || len(rawRightCodes) < length ||
		len(rawLeftOffsets) < length || len(rawRightOffsets) < length {
		return denseUnionLegacyCompare(l, r, approx, opt)
	}
	leftCodes := rawLeftCodes[:length]
	rightCodes := rawRightCodes[:length]
	if !bytes.Equal(arrow.GetBytes(leftCodes), arrow.GetBytes(rightCodes)) {
		return false
	}
	leftOffsets := rawLeftOffsets[:length]
	rightOffsets := rawRightOffsets[:length]

	numChildren := len(l.children)
	var pendingBuf [8]unionPendingRange
	var pending []unionPendingRange
	if numChildren <= len(pendingBuf) {
		pending = pendingBuf[:numChildren]
	} else {
		pending = make([]unionPendingRange, numChildren)
	}

	for i := 0; i < length; {
		typeID := leftCodes[i]
		end := denseUnionRunEnd(leftCodes, leftOffsets, rightOffsets, typeID, i, length)
		childNum := childIDs[typeID]
		leftStart, leftEnd := int64(leftOffsets[i]), int64(leftOffsets[end-1])+1
		rightStart, rightEnd := int64(rightOffsets[i]), int64(rightOffsets[end-1])+1
		if leftStart < 0 || rightStart < 0 ||
			leftEnd < leftStart || rightEnd < rightStart ||
			leftEnd > int64(l.children[childNum].Len()) ||
			rightEnd > int64(r.children[childNum].Len()) {
			return denseUnionLegacyCompare(l, r, approx, opt)
		}
		p := &pending[childNum]
		if p.active && p.leftEnd == leftStart && p.rightEnd == rightStart {
			p.leftEnd, p.rightEnd = leftEnd, rightEnd
		} else {
			if p.active && !unionCompareRange(l.children[childNum], r.children[childNum],
				p.leftStart, p.leftEnd, p.rightStart, p.rightEnd, approx, opt) {
				return false
			}
			*p = unionPendingRange{
				leftStart: leftStart, leftEnd: leftEnd,
				rightStart: rightStart, rightEnd: rightEnd,
				active: true,
			}
		}
		i = end
	}
	for childNum, p := range pending[:numChildren] {
		if p.active && !unionCompareRange(l.children[childNum], r.children[childNum],
			p.leftStart, p.leftEnd, p.rightStart, p.rightEnd, approx, opt) {
			return false
		}
	}
	return true
}

func unionCompareRange(left, right arrow.Array, lbeg, lend, rbeg, rend int64, approx bool, opt equalOption) bool {
	if approx {
		return unionChildApproxEqualRange(left, right, lbeg, lend, rbeg, rend, opt)
	}
	return unionChildEqualRange(left, right, lbeg, lend, rbeg, rend)
}

func arrayDenseUnionEqual(l, r *DenseUnion) bool {
	return denseUnionCompare(l, r, false, equalOption{})
}

func arrayDenseUnionApproxEqual(l, r *DenseUnion, opt equalOption) bool {
	return denseUnionCompare(l, r, true, opt)
}

func denseUnionRunEnd(leftCodes []arrow.UnionTypeCode, leftOffsets, rightOffsets []int32, typeID arrow.UnionTypeCode, start, length int) int {
	end := runEndForTypeCode(leftCodes, typeID, start, length)
	expectedLeft := int64(leftOffsets[start]) + 1
	expectedRight := int64(rightOffsets[start]) + 1
	for i := start + 1; i < end; i++ {
		if int64(leftOffsets[i]) != expectedLeft || int64(rightOffsets[i]) != expectedRight {
			return i
		}
		expectedLeft++
		expectedRight++
	}
	return end
}

// UnionBuilder is a convenience interface for building Union arrays of
// either Dense or Sparse mode.
type UnionBuilder interface {
	Builder
	// AppendChild allows constructing the union type on the fly by making new
	// new array builder available to the union builder. The type code (index)
	// of the new child is returned, which should be passed to the Append method
	// when adding a new element to the union array.
	AppendChild(newChild Builder, fieldName string) (newCode arrow.UnionTypeCode)
	// Append adds an element to the UnionArray indicating which typecode the
	// new element should use. This *must* be followed up by an append to the
	// appropriate child builder.
	Append(arrow.UnionTypeCode)
	// Mode returns what kind of Union is being built, either arrow.SparseMode
	// or arrow.DenseMode
	Mode() arrow.UnionMode
	// Child returns the builder for the requested child index.
	// If an invalid index is requested (e.g. <0 or >len(children))
	// then this will panic.
	Child(idx int) Builder
}

type unionBuilder struct {
	builder

	childFields []arrow.Field
	codes       []arrow.UnionTypeCode
	mode        arrow.UnionMode

	children        []Builder
	typeIDtoBuilder []Builder
	typeIDtoChildID []int
	// for all typeID < denseTypeID, typeIDtoBuilder[typeID] != nil
	denseTypeID  int
	typesBuilder *int8BufferBuilder
}

func unionTypeCodeFromJSON(dec *json.Decoder, typeID json.RawMessage, typ arrow.DataType) (arrow.UnionTypeCode, error) {
	id, err := json.Number(string(typeID)).Int64()
	if err != nil {
		return 0, &json.UnmarshalTypeError{
			Offset: dec.InputOffset(),
			Type:   reflect.TypeOf(int8(0)),
			Struct: fmt.Sprint(typ),
			Value:  "integer",
		}
	}

	if id < 0 || id > int64(arrow.MaxUnionTypeCode) {
		return 0, &json.UnmarshalTypeError{
			Offset: dec.InputOffset(),
			Type:   reflect.TypeOf(int8(0)),
			Struct: fmt.Sprint(typ),
			Value:  "integer",
		}
	}
	return arrow.UnionTypeCode(id), nil
}

func newUnionBuilder(mem memory.Allocator, children []Builder, typ arrow.UnionType) *unionBuilder {
	if children == nil {
		children = make([]Builder, 0)
	}
	b := unionBuilder{
		builder:         builder{mem: mem},
		mode:            typ.Mode(),
		codes:           typ.TypeCodes(),
		children:        children,
		typeIDtoChildID: make([]int, int(typ.MaxTypeCode())+1),     // convert to int as int8(127) +1 panics
		typeIDtoBuilder: make([]Builder, int(typ.MaxTypeCode())+1), // convert to int as int8(127) +1 panics
		childFields:     make([]arrow.Field, len(children)),
		typesBuilder:    newInt8BufferBuilder(mem),
	}
	b.refCount.Add(1)

	b.typeIDtoChildID[0] = arrow.InvalidUnionChildID
	for i := 1; i < len(b.typeIDtoChildID); i *= 2 {
		copy(b.typeIDtoChildID[i:], b.typeIDtoChildID[:i])
	}

	debug.Assert(len(children) == len(typ.TypeCodes()), "mismatched typecodes and children")
	debug.Assert(len(b.typeIDtoBuilder)-1 <= int(arrow.MaxUnionTypeCode), "too many typeids")

	copy(b.childFields, typ.Fields())
	for i, c := range children {
		c.Retain()
		typeID := typ.TypeCodes()[i]
		b.typeIDtoChildID[typeID] = i
		b.typeIDtoBuilder[typeID] = c
	}

	return &b
}

func (b *unionBuilder) NumChildren() int {
	return len(b.children)
}

func (b *unionBuilder) Child(idx int) Builder {
	if idx < 0 || idx >= len(b.children) {
		panic("arrow/array: invalid child index for union builder")
	}
	return b.children[idx]
}

// Len returns the current number of elements in the builder.
func (b *unionBuilder) Len() int { return b.typesBuilder.Len() }

func (b *unionBuilder) Mode() arrow.UnionMode { return b.mode }

func (b *unionBuilder) reserve(elements int, resize func(int)) {
	// union has no null bitmap, ever so we can skip that handling
	if b.length+elements > b.capacity {
		b.capacity = bitutil.NextPowerOf2(b.length + elements)
		resize(b.capacity)
	}
}

func (b *unionBuilder) Release() {
	debug.Assert(b.refCount.Load() > 0, "too many releases")

	if b.refCount.Add(-1) == 0 {
		for _, c := range b.children {
			c.Release()
		}
		b.typesBuilder.Release()
	}
}

func (b *unionBuilder) Type() arrow.DataType {
	fields := make([]arrow.Field, len(b.childFields))
	for i, f := range b.childFields {
		fields[i] = f
		fields[i].Type = b.children[i].Type()
	}

	switch b.mode {
	case arrow.SparseMode:
		return arrow.SparseUnionOf(fields, b.codes)
	case arrow.DenseMode:
		return arrow.DenseUnionOf(fields, b.codes)
	default:
		panic("invalid union builder mode")
	}
}

func (b *unionBuilder) AppendChild(newChild Builder, fieldName string) arrow.UnionTypeCode {
	newType := b.nextTypeID()
	newChild.Retain()
	b.children = append(b.children, newChild)

	b.typeIDtoChildID[newType] = len(b.children) - 1
	b.typeIDtoBuilder[newType] = newChild
	b.childFields = append(b.childFields, arrow.Field{Name: fieldName, Nullable: true})
	b.codes = append(b.codes, newType)

	return newType
}

func (b *unionBuilder) nextTypeID() arrow.UnionTypeCode {
	// find typeID such that typeIDtoBuilder[typeID] == nil
	// use that for the new child. Start searching at denseTypeID
	// since typeIDtoBuilder is densely packed up at least to denseTypeID
	for ; b.denseTypeID < len(b.typeIDtoBuilder); b.denseTypeID++ {
		if b.typeIDtoBuilder[b.denseTypeID] == nil {
			id := b.denseTypeID
			b.denseTypeID++
			return arrow.UnionTypeCode(id)
		}
	}

	if b.denseTypeID > int(arrow.MaxUnionTypeCode) {
		panic("arrow/array: too many children typeids")
	}
	// typeIDtoBuilder is already densely packed, so just append the new child
	b.typeIDtoBuilder = append(b.typeIDtoBuilder, nil)
	b.typeIDtoChildID = append(b.typeIDtoChildID, arrow.InvalidUnionChildID)
	id := b.denseTypeID
	b.denseTypeID++
	return arrow.UnionTypeCode(id)
}

func (b *unionBuilder) newData() *Data {
	length := b.typesBuilder.Len()
	typesBuffer := b.typesBuilder.Finish()
	defer typesBuffer.Release()
	childData := make([]arrow.ArrayData, len(b.children))
	for i, b := range b.children {
		childData[i] = b.newData()
		defer childData[i].Release()
	}

	return NewData(b.Type(), length, []*memory.Buffer{nil, typesBuffer}, childData, 0, 0)
}

func unsafeAppendRepeatedInt8(b *int8BufferBuilder, value int8, n int) {
	if n <= 0 {
		return
	}

	end := b.length + n
	if b.capacity < end {
		b.resize(bitutil.NextPowerOf2(end))
	}
	memory.Set(b.bytes[b.length:end], byte(value))
	b.length = end
}

func unsafeAppendRepeatedInt32(b *int32BufferBuilder, value int32, n int) {
	if n <= 0 {
		return
	}

	end := b.length + n*arrow.Int32SizeBytes
	if b.capacity < end {
		b.resize(bitutil.NextPowerOf2(end))
	}
	for i := b.length; i < end; i += arrow.Int32SizeBytes {
		arrow.Int32Traits.PutValue(b.bytes[i:], value)
	}
	b.length = end
}

// SparseUnionBuilder is used to build a Sparse Union array using the Append
// methods. You can also add new types to the union on the fly by using
// AppendChild.
//
// Keep in mind: All children of a SparseUnion should be the same length
// as the union itself. If you add new children with AppendChild, ensure
// that they have the correct number of preceding elements that have been
// added to the builder beforehand.
type SparseUnionBuilder struct {
	*unionBuilder
}

// NewEmptySparseUnionBuilder is a helper to construct a SparseUnionBuilder
// without having to predefine the union types. It creates a builder with no
// children and AppendChild will have to be called before appending any
// elements to this builder.
func NewEmptySparseUnionBuilder(mem memory.Allocator) *SparseUnionBuilder {
	return &SparseUnionBuilder{
		unionBuilder: newUnionBuilder(mem, nil, arrow.SparseUnionOf([]arrow.Field{}, []arrow.UnionTypeCode{})),
	}
}

// NewSparseUnionBuilder constructs a new SparseUnionBuilder with the provided
// children and type codes. Builders will be constructed for each child
// using the fields in typ
func NewSparseUnionBuilder(mem memory.Allocator, typ *arrow.SparseUnionType) *SparseUnionBuilder {
	children := make([]Builder, typ.NumFields())
	for i, f := range typ.Fields() {
		children[i] = NewBuilder(mem, f.Type)
		defer children[i].Release()
	}
	return NewSparseUnionBuilderWithBuilders(mem, typ, children)
}

// NewSparseUnionWithBuilders returns a new SparseUnionBuilder using the
// provided type and builders.
func NewSparseUnionBuilderWithBuilders(mem memory.Allocator, typ *arrow.SparseUnionType, children []Builder) *SparseUnionBuilder {
	return &SparseUnionBuilder{
		unionBuilder: newUnionBuilder(mem, children, typ),
	}
}

func (b *SparseUnionBuilder) Reserve(n int) {
	b.reserve(n, b.Resize)
}

func (b *SparseUnionBuilder) Resize(n int) {
	b.typesBuilder.resize(n)
}

func (b *SparseUnionBuilder) truncate(n int) {
	b.typesBuilder.SetLength(n)
}

// AppendNull will append a null to the first child and an empty value
// (implementation-defined) to the rest of the children.
func (b *SparseUnionBuilder) AppendNull() {
	firstChildCode := b.codes[0]
	b.typesBuilder.AppendValue(firstChildCode)
	b.typeIDtoBuilder[firstChildCode].AppendNull()
	for _, c := range b.codes[1:] {
		b.typeIDtoBuilder[c].AppendEmptyValue()
	}
}

// AppendNulls is identical to calling AppendNull() n times, except
// it will pre-allocate with reserve for all the nulls beforehand.
func (b *SparseUnionBuilder) AppendNulls(n int) {
	if n <= 0 {
		return
	}

	firstChildCode := b.codes[0]
	b.Reserve(n)
	for _, c := range b.codes {
		b.typeIDtoBuilder[c].Reserve(n)
	}

	unsafeAppendRepeatedInt8(b.typesBuilder, firstChildCode, n)
	b.typeIDtoBuilder[firstChildCode].AppendNulls(n)
	for _, c := range b.codes[1:] {
		b.typeIDtoBuilder[c].AppendEmptyValues(n)
	}
}

// AppendEmptyValue appends an empty value (implementation defined)
// to each child, and appends the type of the first typecode to the typeid
// buffer.
func (b *SparseUnionBuilder) AppendEmptyValue() {
	b.typesBuilder.AppendValue(b.codes[0])
	for _, c := range b.codes {
		b.typeIDtoBuilder[c].AppendEmptyValue()
	}
}

// AppendEmptyValues is identical to calling AppendEmptyValue() n times,
// except it pre-allocates first so it is more efficient.
func (b *SparseUnionBuilder) AppendEmptyValues(n int) {
	if n <= 0 {
		return
	}

	b.Reserve(n)
	firstChildCode := b.codes[0]
	for _, c := range b.codes {
		b.typeIDtoBuilder[c].Reserve(n)
	}

	unsafeAppendRepeatedInt8(b.typesBuilder, firstChildCode, n)
	for _, c := range b.codes {
		b.typeIDtoBuilder[c].AppendEmptyValues(n)
	}
}

// Append appends an element to the UnionArray and must be followed up
// by an append to the appropriate child builder. The parameter should
// be the type id of the child to which the next value will be appended.
//
// After appending to the corresponding child builder, all other child
// builders should have a null or empty value appended to them (although
// this is not enforced and any value is theoretically allowed and will be
// ignored).
func (b *SparseUnionBuilder) Append(nextType arrow.UnionTypeCode) {
	b.typesBuilder.AppendValue(nextType)
}

func (b *SparseUnionBuilder) NewArray() arrow.Array {
	return b.NewSparseUnionArray()
}

func (b *SparseUnionBuilder) NewSparseUnionArray() (a *SparseUnion) {
	data := b.newData()
	a = NewSparseUnionData(data)
	data.Release()
	return
}

func (b *SparseUnionBuilder) UnmarshalJSON(data []byte) (err error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	t, err := dec.Token()
	if err != nil {
		return err
	}

	if delim, ok := t.(json.Delim); !ok || delim != '[' {
		return fmt.Errorf("sparse union builder must unpack from json array, found %s", t)
	}
	return b.Unmarshal(dec)
}

func (b *SparseUnionBuilder) Unmarshal(dec *json.Decoder) error {
	for dec.More() {
		if err := b.UnmarshalOne(dec); err != nil {
			return err
		}
	}
	return nil
}

func (b *SparseUnionBuilder) AppendValueFromString(s string) error {
	if s == NullValueStr {
		b.AppendNull()
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	return b.UnmarshalOne(dec)
}

func (b *SparseUnionBuilder) UnmarshalOne(dec *json.Decoder) error {
	t, err := dec.Token()
	if err != nil {
		return err
	}

	switch t {
	case json.Delim('['):
		// should be [type_id, Value]
		var typeID json.RawMessage
		if err := dec.Decode(&typeID); err != nil {
			return err
		}

		typeCode, err := unionTypeCodeFromJSON(dec, typeID, b.Type())
		if err != nil {
			return err
		}

		if int(typeCode) >= len(b.typeIDtoChildID) {
			return &json.UnmarshalTypeError{
				Offset: dec.InputOffset(),
				Value:  "invalid type code",
			}
		}

		childNum := b.typeIDtoChildID[typeCode]
		if childNum == arrow.InvalidUnionChildID {
			return &json.UnmarshalTypeError{
				Offset: dec.InputOffset(),
				Value:  "invalid type code",
			}
		}

		for i, c := range b.children {
			if i != childNum {
				c.AppendNull()
			}
		}

		b.Append(typeCode)
		if err := b.children[childNum].UnmarshalOne(dec); err != nil {
			return err
		}

		endArr, err := dec.Token()
		if err != nil {
			return err
		}

		if endArr != json.Delim(']') {
			return &json.UnmarshalTypeError{
				Offset: dec.InputOffset(),
				Value:  "union value array should have exactly 2 elements",
			}
		}
	case nil:
		b.AppendNull()
	default:
		return &json.UnmarshalTypeError{
			Offset: dec.InputOffset(),
			Value:  fmt.Sprint(t),
			Struct: fmt.Sprint(b.Type()),
		}
	}
	return nil
}

// DenseUnionBuilder is used to build a Dense Union array using the Append
// methods. You can also add new types to the union on the fly by using
// AppendChild.
type DenseUnionBuilder struct {
	*unionBuilder

	offsetsBuilder *int32BufferBuilder
}

// NewEmptyDenseUnionBuilder is a helper to construct a DenseUnionBuilder
// without having to predefine the union types. It creates a builder with no
// children and AppendChild will have to be called before appending any
// elements to this builder.
func NewEmptyDenseUnionBuilder(mem memory.Allocator) *DenseUnionBuilder {
	return &DenseUnionBuilder{
		unionBuilder:   newUnionBuilder(mem, nil, arrow.DenseUnionOf([]arrow.Field{}, []arrow.UnionTypeCode{})),
		offsetsBuilder: newInt32BufferBuilder(mem),
	}
}

// NewDenseUnionBuilder constructs a new DenseUnionBuilder with the provided
// children and type codes. Builders will be constructed for each child
// using the fields in typ
func NewDenseUnionBuilder(mem memory.Allocator, typ *arrow.DenseUnionType) *DenseUnionBuilder {
	children := make([]Builder, 0, typ.NumFields())
	defer func() {
		for _, child := range children {
			child.Release()
		}
	}()

	for _, f := range typ.Fields() {
		children = append(children, NewBuilder(mem, f.Type))
	}
	return NewDenseUnionBuilderWithBuilders(mem, typ, children)
}

// NewDenseUnionWithBuilders returns a new DenseUnionBuilder using the
// provided type and builders.
func NewDenseUnionBuilderWithBuilders(mem memory.Allocator, typ *arrow.DenseUnionType, children []Builder) *DenseUnionBuilder {
	return &DenseUnionBuilder{
		unionBuilder:   newUnionBuilder(mem, children, typ),
		offsetsBuilder: newInt32BufferBuilder(mem),
	}
}

func (b *DenseUnionBuilder) Reserve(n int) {
	b.reserve(n, b.Resize)
}

func (b *DenseUnionBuilder) Resize(n int) {
	b.typesBuilder.resize(n)
	b.offsetsBuilder.resize(n * arrow.Int32SizeBytes)
}

func (b *DenseUnionBuilder) truncate(n int) {
	b.typesBuilder.SetLength(n)
	b.offsetsBuilder.SetLength(n * arrow.Int32SizeBytes)
}

// AppendNull will only append a null value arbitrarily to the first child
// and use that offset for this element of the array.
func (b *DenseUnionBuilder) AppendNull() {
	firstChildCode := b.codes[0]
	childBuilder := b.typeIDtoBuilder[firstChildCode]
	b.typesBuilder.AppendValue(firstChildCode)
	b.offsetsBuilder.AppendValue(int32(childBuilder.Len()))
	childBuilder.AppendNull()
}

// AppendNulls will only append a single null arbitrarily to the first child
// and use the same offset multiple times to point to it. The result is that
// for a DenseUnion this is more efficient than calling AppendNull multiple
// times in a loop
func (b *DenseUnionBuilder) AppendNulls(n int) {
	if n <= 0 {
		return
	}

	// only append 1 null to the child builder, use the same offset twice
	firstChildCode := b.codes[0]
	childBuilder := b.typeIDtoBuilder[firstChildCode]
	b.Reserve(n)
	unsafeAppendRepeatedInt8(b.typesBuilder, firstChildCode, n)
	unsafeAppendRepeatedInt32(b.offsetsBuilder, int32(childBuilder.Len()), n)
	// only append a single null to the child builder, the offsets all refer to the same value
	childBuilder.AppendNull()
}

// AppendEmptyValue only appends an empty value arbitrarily to the first child,
// and then uses that offset to identify the value.
func (b *DenseUnionBuilder) AppendEmptyValue() {
	firstChildCode := b.codes[0]
	childBuilder := b.typeIDtoBuilder[firstChildCode]
	b.typesBuilder.AppendValue(firstChildCode)
	b.offsetsBuilder.AppendValue(int32(childBuilder.Len()))
	childBuilder.AppendEmptyValue()
}

// AppendEmptyValues, like AppendNulls, will only append a single empty value
// (implementation defined) to the first child arbitrarily, and then point
// at that value using the offsets n times. That makes this more efficient
// than calling AppendEmptyValue multiple times.
func (b *DenseUnionBuilder) AppendEmptyValues(n int) {
	if n <= 0 {
		return
	}

	// only append 1 null to the child builder, use the same offset twice
	firstChildCode := b.codes[0]
	childBuilder := b.typeIDtoBuilder[firstChildCode]
	b.Reserve(n)
	unsafeAppendRepeatedInt8(b.typesBuilder, firstChildCode, n)
	unsafeAppendRepeatedInt32(b.offsetsBuilder, int32(childBuilder.Len()), n)
	// only append a single empty value to the child builder, the offsets all
	// refer to the same value
	childBuilder.AppendEmptyValue()
}

// Append appends the necessary offset and type code to the builder
// and must be followed up with an append to the appropriate child builder
func (b *DenseUnionBuilder) Append(nextType arrow.UnionTypeCode) {
	b.typesBuilder.AppendValue(nextType)
	bldr := b.typeIDtoBuilder[nextType]
	if bldr.Len() == kMaxElems {
		panic("a dense UnionArray cannot contain more than 2^31 - 1 elements from a single child")
	}

	b.offsetsBuilder.AppendValue(int32(bldr.Len()))
}

func (b *DenseUnionBuilder) Release() {
	debug.Assert(b.refCount.Load() > 0, "too many releases")

	if b.refCount.Add(-1) == 0 {
		for _, c := range b.children {
			c.Release()
		}
		b.typesBuilder.Release()
		b.offsetsBuilder.Release()
	}
}

func (b *DenseUnionBuilder) newData() *Data {
	data := b.unionBuilder.newData()
	data.buffers = append(data.buffers, b.offsetsBuilder.Finish())
	return data
}

func (b *DenseUnionBuilder) NewArray() arrow.Array {
	return b.NewDenseUnionArray()
}

func (b *DenseUnionBuilder) NewDenseUnionArray() (a *DenseUnion) {
	data := b.newData()
	a = NewDenseUnionData(data)
	data.Release()
	return
}

func (b *DenseUnionBuilder) UnmarshalJSON(data []byte) (err error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	t, err := dec.Token()
	if err != nil {
		return err
	}

	if delim, ok := t.(json.Delim); !ok || delim != '[' {
		return fmt.Errorf("dense union builder must unpack from json array, found %s", t)
	}
	return b.Unmarshal(dec)
}

func (b *DenseUnionBuilder) Unmarshal(dec *json.Decoder) error {
	for dec.More() {
		if err := b.UnmarshalOne(dec); err != nil {
			return err
		}
	}
	return nil
}

func (d *DenseUnionBuilder) AppendValueFromString(s string) error {
	if s == NullValueStr {
		d.AppendNull()
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	return d.UnmarshalOne(dec)
}

func (b *DenseUnionBuilder) UnmarshalOne(dec *json.Decoder) error {
	t, err := dec.Token()
	if err != nil {
		return err
	}

	switch t {
	case json.Delim('['):
		// should be [type_id, Value]
		var typeID json.RawMessage
		if err := dec.Decode(&typeID); err != nil {
			return err
		}

		typeCode, err := unionTypeCodeFromJSON(dec, typeID, b.Type())
		if err != nil {
			return err
		}

		if int(typeCode) >= len(b.typeIDtoChildID) {
			return &json.UnmarshalTypeError{
				Offset: dec.InputOffset(),
				Value:  "invalid type code",
			}
		}

		childNum := b.typeIDtoChildID[typeCode]
		if childNum == arrow.InvalidUnionChildID {
			return &json.UnmarshalTypeError{
				Offset: dec.InputOffset(),
				Value:  "invalid type code",
			}
		}

		b.Append(typeCode)
		if err := b.children[childNum].UnmarshalOne(dec); err != nil {
			return err
		}

		endArr, err := dec.Token()
		if err != nil {
			return err
		}

		if endArr != json.Delim(']') {
			return &json.UnmarshalTypeError{
				Offset: dec.InputOffset(),
				Value:  "union value array should have exactly 2 elements",
			}
		}
	case nil:
		b.AppendNull()
	default:
		return &json.UnmarshalTypeError{
			Offset: dec.InputOffset(),
			Value:  fmt.Sprint(t),
			Struct: fmt.Sprint(b.Type()),
		}
	}
	return nil
}

var (
	_ arrow.Array  = (*SparseUnion)(nil)
	_ arrow.Array  = (*DenseUnion)(nil)
	_ Union        = (*SparseUnion)(nil)
	_ Union        = (*DenseUnion)(nil)
	_ Builder      = (*SparseUnionBuilder)(nil)
	_ Builder      = (*DenseUnionBuilder)(nil)
	_ UnionBuilder = (*SparseUnionBuilder)(nil)
	_ UnionBuilder = (*DenseUnionBuilder)(nil)
)
