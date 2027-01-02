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

//go:build cgo && test
// +build cgo,test

// use test tag so that we only run these tests when the "test" tag is present
// so that the .c and other framework infrastructure is only compiled in during
// testing, and the .c files and symbols are not present in release builds.

package cdata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"runtime"
	"runtime/cgo"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/arrio"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/internal/arrdata"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/memory/mallocator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSchemaExport(t *testing.T) {
	sc := exportInt32TypeSchema()
	f, err := importSchema(&sc)
	assert.NoError(t, err)
	defer ReleaseCArrowSchema(&sc)

	keys, _ := getMetadataKeys()
	vals, _ := getMetadataValues()

	assert.Equal(t, arrow.PrimitiveTypes.Int32, f.Type)
	assert.Equal(t, keys, f.Metadata.Keys())
	assert.Equal(t, vals, f.Metadata.Values())

	// schema was released when importing
	assert.True(t, schemaIsReleased(&sc))
}

func TestImportSchemaReleasesOnlyBase(t *testing.T) {
	for _, tt := range []struct {
		name, dictFormat string
		wantErr          bool
	}{
		{"valid", "u", false},
		{"invalid dictionary", "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			sc, directReleases := watchedSchema(tt.dictFormat)
			_, err := ImportCArrowSchema(sc)
			assert.Equal(t, tt.wantErr, err != nil)
			assert.True(t, schemaIsReleased(sc))
			assert.Zero(t, directReleases())
		})
	}
}

func TestSimpleArrayExport(t *testing.T) {
	assert.False(t, test1IsReleased())

	testarr := exportInt32Array()
	defer freeCArray(testarr)
	arr, err := ImportCArrayWithType(testarr, arrow.PrimitiveTypes.Int32)
	assert.NoError(t, err)

	assert.False(t, test1IsReleased())
	assert.True(t, isReleased(testarr))

	arr.Release()
	runtime.GC()
	assert.Eventually(t, test1IsReleased, 1*time.Second, 10*time.Millisecond)
}

func TestSimpleArrayAndSchema(t *testing.T) {
	sc := exportInt32TypeSchema()
	defer ReleaseCArrowSchema(&sc)
	testarr := exportInt32Array()
	defer freeCArray(testarr)

	// grab address of the buffer we stuck into the ArrowArray object
	buflist := (*[2]unsafe.Pointer)(unsafe.Pointer(testarr.buffers))
	origvals := (*[10]int32)(unsafe.Pointer(buflist[1]))

	fld, arr, err := ImportCArray(testarr, &sc)
	assert.NoError(t, err)
	assert.Equal(t, arrow.PrimitiveTypes.Int32, fld.Type)
	assert.EqualValues(t, 10, arr.Len())
	defer arr.Release()

	// verify that the address is the same of the first integer for the
	// slice that is being used by the arrow.Array and the original buffer
	vals := arr.(*array.Int32).Int32Values()
	assert.Same(t, &vals[0], &origvals[0])

	// and that the values are correct
	for i, v := range vals {
		assert.Equal(t, int32(i+1), v)
	}
}

func TestImportSchemaRejectsMalformedFormats(t *testing.T) {
	for _, format := range []string{"", "+", "+v", "+l", "+w", "+m", "+u"} {
		t.Run(format, func(t *testing.T) {
			schema := testPrimitive(format)
			_, err := ImportCArrowField(&schema)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.True(t, schemaIsReleased(&schema))
		})
	}
}

func TestImportSchemaRejectsInvalidNestedFormats(t *testing.T) {
	for _, format := range []string{"+vx", "+vlx", "+vLx", "+lx", "+Lx", "+w:-1", "+w:2147483648"} {
		t.Run(format, func(t *testing.T) {
			schemas := testNested([]string{format, "i"}, []string{"", "item"}, []bool{true})
			defer freeMallocedSchemas(schemas)

			top := (*[1]*CArrowSchema)(unsafe.Pointer(schemas))[0]
			_, err := ImportCArrowField(top)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.True(t, schemaIsReleased(top))
		})
	}

	schema := testPrimitive("+sx")
	_, err := ImportCArrowField(&schema)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	require.True(t, schemaIsReleased(&schema))
}

func TestImportSchemaRejectsInvalidFixedSizeBinaryWidths(t *testing.T) {
	for _, format := range []string{"w:0", "w:-1"} {
		t.Run(format, func(t *testing.T) {
			schema := testPrimitive(format)
			_, err := ImportCArrowField(&schema)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.True(t, schemaIsReleased(&schema))
		})
	}
}

func TestImportCArrowSchemaRejectsPrimitiveTopLevel(t *testing.T) {
	schema := testPrimitive("i")
	_, err := ImportCArrowSchema(&schema)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	require.True(t, schemaIsReleased(&schema))
}

func TestImportSchemaRejectsOversizedChildCount(t *testing.T) {
	schema := testPrimitive("+s")
	setCSchemaChildCount(&schema, math.MaxInt64)
	_, err := ImportCArrowField(&schema)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	require.True(t, schemaIsReleased(&schema))
}

func TestPrimitiveSchemas(t *testing.T) {
	tests := []struct {
		typ arrow.DataType
		fmt string
	}{
		{arrow.PrimitiveTypes.Int8, "c"},
		{arrow.PrimitiveTypes.Int16, "s"},
		{arrow.PrimitiveTypes.Int32, "i"},
		{arrow.PrimitiveTypes.Int64, "l"},
		{arrow.PrimitiveTypes.Uint8, "C"},
		{arrow.PrimitiveTypes.Uint16, "S"},
		{arrow.PrimitiveTypes.Uint32, "I"},
		{arrow.PrimitiveTypes.Uint64, "L"},
		{arrow.FixedWidthTypes.Boolean, "b"},
		{arrow.Null, "n"},
		{arrow.FixedWidthTypes.Float16, "e"},
		{arrow.PrimitiveTypes.Float32, "f"},
		{arrow.PrimitiveTypes.Float64, "g"},
		{&arrow.FixedSizeBinaryType{ByteWidth: 3}, "w:3"},
		{arrow.BinaryTypes.Binary, "z"},
		{arrow.BinaryTypes.LargeBinary, "Z"},
		{arrow.BinaryTypes.String, "u"},
		{arrow.BinaryTypes.LargeString, "U"},
		{&arrow.Decimal128Type{Precision: 16, Scale: 4}, "d:16,4"},
		{&arrow.Decimal128Type{Precision: 15, Scale: 0}, "d:15,0"},
		{&arrow.Decimal128Type{Precision: 15, Scale: -4}, "d:15,-4"},
		{&arrow.Decimal256Type{Precision: 15, Scale: -4}, "d:15,-4,256"},
	}

	for _, tt := range tests {
		t.Run(tt.typ.Name(), func(t *testing.T) {
			sc := testPrimitive(tt.fmt)

			f, err := ImportCArrowField(&sc)
			assert.NoError(t, err)

			assert.True(t, arrow.TypeEqual(tt.typ, f.Type))

			assert.True(t, schemaIsReleased(&sc))
		})
	}
}

func TestDecimalSchemaErrors(t *testing.T) {
	tests := []struct {
		fmt          string
		errorMessage string
	}{
		{"d:", "invalid decimal spec 'd:': wrong number of properties"},
		{"d:1", "invalid decimal spec 'd:1': wrong number of properties"},
		{"d:1,2,3,4", "invalid decimal spec 'd:1,2,3,4': wrong number of properties"},
		{"d:a,2,3", "could not parse decimal precision in 'd:a,2,3':"},
		{"d:1,a,3", "could not parse decimal scale in 'd:1,a,3':"},
		{"d:1,2,a", "could not parse decimal bitwidth in 'd:1,2,a':"},
		{"d:1,2,384", "unsupported decimal bitwidth, got 'd:1,2,384'"},
	}

	for _, tt := range tests {
		t.Run(tt.fmt, func(t *testing.T) {
			sc := testPrimitive(tt.fmt)

			_, err := ImportCArrowField(&sc)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), tt.errorMessage)
		})
	}
}

func TestUnionSchemaErrors(t *testing.T) {
	tests := []struct {
		fmt string
	}{
		{"+us"}, // missing ":<type_codes>"
		{"+ud"}, // missing ":<type_codes>"
	}

	for _, tt := range tests {
		t.Run(tt.fmt, func(t *testing.T) {
			sc := testPrimitive(tt.fmt)

			_, err := ImportCArrowField(&sc)
			assert.Error(t, err)
		})
	}
}

func TestImportTemporalSchema(t *testing.T) {
	tests := []struct {
		typ arrow.DataType
		fmt string
	}{
		{arrow.FixedWidthTypes.Date32, "tdD"},
		{arrow.FixedWidthTypes.Date64, "tdm"},
		{arrow.FixedWidthTypes.Time32s, "tts"},
		{arrow.FixedWidthTypes.Time32ms, "ttm"},
		{arrow.FixedWidthTypes.Time64us, "ttu"},
		{arrow.FixedWidthTypes.Time64ns, "ttn"},
		{arrow.FixedWidthTypes.Duration_s, "tDs"},
		{arrow.FixedWidthTypes.Duration_ms, "tDm"},
		{arrow.FixedWidthTypes.Duration_us, "tDu"},
		{arrow.FixedWidthTypes.Duration_ns, "tDn"},
		{arrow.FixedWidthTypes.MonthInterval, "tiM"},
		{arrow.FixedWidthTypes.DayTimeInterval, "tiD"},
		{arrow.FixedWidthTypes.MonthDayNanoInterval, "tin"},
		{arrow.FixedWidthTypes.Timestamp_s, "tss:UTC"},
		{&arrow.TimestampType{Unit: arrow.Second}, "tss:"},
		{&arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Paris"}, "tss:Europe/Paris"},
		{&arrow.TimestampType{Unit: arrow.Second, TimeZone: "Etc/GMT+1"}, "tss:Etc/GMT+1"},
		{&arrow.TimestampType{Unit: arrow.Second, TimeZone: "+01:00"}, "tss:+01:00"},
		{arrow.FixedWidthTypes.Timestamp_ms, "tsm:UTC"},
		{&arrow.TimestampType{Unit: arrow.Millisecond}, "tsm:"},
		{&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "Europe/Paris"}, "tsm:Europe/Paris"},
		{&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "-07:30"}, "tsm:-07:30"},
		{arrow.FixedWidthTypes.Timestamp_us, "tsu:UTC"},
		{&arrow.TimestampType{Unit: arrow.Microsecond}, "tsu:"},
		{&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "Europe/Paris"}, "tsu:Europe/Paris"},
		{arrow.FixedWidthTypes.Timestamp_ns, "tsn:UTC"},
		{&arrow.TimestampType{Unit: arrow.Nanosecond}, "tsn:"},
		{&arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "Europe/Paris"}, "tsn:Europe/Paris"},
	}

	for _, tt := range tests {
		t.Run(tt.fmt, func(t *testing.T) {
			sc := testPrimitive(tt.fmt)

			f, err := ImportCArrowField(&sc)
			assert.NoError(t, err)

			assert.True(t, arrow.TypeEqual(tt.typ, f.Type))

			assert.True(t, schemaIsReleased(&sc))
		})
	}
}

func TestListSchemas(t *testing.T) {
	tests := []struct {
		typ    arrow.DataType
		fmts   []string
		names  []string
		isnull []bool
	}{
		{arrow.ListOf(arrow.PrimitiveTypes.Int8), []string{"+l", "c"}, []string{"", "item"}, []bool{true}},
		{arrow.FixedSizeListOfNonNullable(2, arrow.PrimitiveTypes.Int64), []string{"+w:2", "l"}, []string{"", "item"}, []bool{false}},
		{arrow.ListOfNonNullable(arrow.ListOf(arrow.PrimitiveTypes.Int32)), []string{"+l", "+l", "i"}, []string{"", "item", "item"}, []bool{false, true}},
	}

	for _, tt := range tests {
		t.Run(tt.typ.Name(), func(t *testing.T) {
			sc := testNested(tt.fmts, tt.names, tt.isnull)
			defer freeMallocedSchemas(sc)

			top := (*[1]*CArrowSchema)(unsafe.Pointer(sc))[0]
			f, err := ImportCArrowField(top)
			assert.NoError(t, err)

			assert.True(t, arrow.TypeEqual(tt.typ, f.Type))

			assert.True(t, schemaIsReleased(top))
		})
	}
}

func TestStructSchemas(t *testing.T) {
	tests := []struct {
		typ   arrow.DataType
		fmts  []string
		names []string
		flags []int64
	}{
		{arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
			arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: metadata2},
		), []string{"+s", "c", "u"}, []string{"", "a", "b"}, []int64{flagIsNullable, flagIsNullable, flagIsNullable}},
	}

	for _, tt := range tests {
		t.Run(tt.typ.Name(), func(t *testing.T) {
			sc := testStruct(tt.fmts, tt.names, tt.flags)
			defer freeMallocedSchemas(sc)

			top := (*[1]*CArrowSchema)(unsafe.Pointer(sc))[0]
			f, err := ImportCArrowField(top)
			assert.NoError(t, err)

			assert.True(t, arrow.TypeEqual(tt.typ, f.Type))

			assert.True(t, schemaIsReleased(top))
		})
	}
}

func TestMapSchemas(t *testing.T) {
	tests := []struct {
		typ        *arrow.MapType
		keysSorted bool
		fmts       []string
		names      []string
		flags      []int64
	}{
		{arrow.MapOf(arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String), false, []string{"+m", "+s", "c", "u"}, []string{"", "entries", "key", "value"}, []int64{flagIsNullable, 0, 0, flagIsNullable}},
		{arrow.MapOf(arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String), true, []string{"+m", "+s", "c", "u"}, []string{"", "entries", "key", "value"}, []int64{flagIsNullable | flagMapKeysSorted, 0, 0, flagIsNullable}},
	}

	for _, tt := range tests {
		t.Run(tt.typ.Name(), func(t *testing.T) {
			sc := testMap(tt.fmts, tt.names, tt.flags)
			defer freeMallocedSchemas(sc)

			top := (*[1]*CArrowSchema)(unsafe.Pointer(sc))[0]
			f, err := ImportCArrowField(top)
			assert.NoError(t, err)

			tt.typ.KeysSorted = tt.keysSorted
			assert.True(t, arrow.TypeEqual(tt.typ, f.Type))

			assert.True(t, schemaIsReleased(top))
		})
	}
}

func TestSchema(t *testing.T) {
	// schema is exported as an equivalent struct type (+ top-level metadata)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "nulls", Type: arrow.Null, Nullable: false},
		{Name: "values", Type: arrow.PrimitiveTypes.Int64, Nullable: true, Metadata: metadata1},
	}, &metadata2)

	cst := testSchema([]string{"+s", "n", "l"}, []string{"", "nulls", "values"}, []int64{0, 0, flagIsNullable})
	defer freeMallocedSchemas(cst)

	top := (*[1]*CArrowSchema)(unsafe.Pointer(cst))[0]
	out, err := ImportCArrowSchema(top)
	assert.NoError(t, err)

	assert.True(t, sc.Equal(out))
	assert.True(t, sc.Metadata().Equal(out.Metadata()))

	assert.True(t, schemaIsReleased(top))
}

func createTestInt8Arr() arrow.Array {
	bld := array.NewInt8Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]int8{1, 2, 0, -3}, []bool{true, true, false, true})
	return bld.NewInt8Array()
}

func createTestInt16Arr() arrow.Array {
	bld := array.NewInt16Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]int16{1, 2, -3}, []bool{true, true, true})
	return bld.NewInt16Array()
}

func createTestInt32Arr() arrow.Array {
	bld := array.NewInt32Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]int32{1, 2, 0, -3}, []bool{true, true, false, true})
	return bld.NewInt32Array()
}

func createTestInt64Arr() arrow.Array {
	bld := array.NewInt64Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]int64{1, 2, -3}, []bool{true, true, true})
	return bld.NewInt64Array()
}

func createTestUint8Arr() arrow.Array {
	bld := array.NewUint8Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]uint8{1, 2, 0, 3}, []bool{true, true, false, true})
	return bld.NewUint8Array()
}

func createTestUint16Arr() arrow.Array {
	bld := array.NewUint16Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]uint16{1, 2, 3}, []bool{true, true, true})
	return bld.NewUint16Array()
}

func createTestUint32Arr() arrow.Array {
	bld := array.NewUint32Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]uint32{1, 2, 0, 3}, []bool{true, true, false, true})
	return bld.NewUint32Array()
}

func createTestUint64Arr() arrow.Array {
	bld := array.NewUint64Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]uint64{1, 2, 3}, []bool{true, true, true})
	return bld.NewUint64Array()
}

func createTestBoolArr() arrow.Array {
	bld := array.NewBooleanBuilder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]bool{true, false, false}, []bool{true, true, false})
	return bld.NewBooleanArray()
}

func createTestNullArr() arrow.Array {
	return array.NewNull(2)
}

func createTestFloat32Arr() arrow.Array {
	bld := array.NewFloat32Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]float32{1.5, 0}, []bool{true, false})
	return bld.NewFloat32Array()
}

func createTestFloat64Arr() arrow.Array {
	bld := array.NewFloat64Builder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]float64{1.5, 0}, []bool{true, false})
	return bld.NewFloat64Array()
}

func createTestFSBArr() arrow.Array {
	bld := array.NewFixedSizeBinaryBuilder(memory.DefaultAllocator, &arrow.FixedSizeBinaryType{ByteWidth: 3})
	defer bld.Release()

	bld.AppendValues([][]byte{[]byte("foo"), []byte("bar"), nil}, []bool{true, true, false})
	return bld.NewFixedSizeBinaryArray()
}

func createTestBinaryArr() arrow.Array {
	bld := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer bld.Release()

	bld.AppendValues([][]byte{[]byte("foo"), []byte("bar"), nil}, []bool{true, true, false})
	return bld.NewBinaryArray()
}

func createTestStrArr() arrow.Array {
	bld := array.NewStringBuilder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]string{"foo", "bar", ""}, []bool{true, true, false})
	return bld.NewStringArray()
}

func createTestLargeBinaryArr() arrow.Array {
	bld := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.LargeBinary)
	defer bld.Release()

	bld.AppendValues([][]byte{[]byte("foo"), []byte("bar"), nil}, []bool{true, true, false})
	return bld.NewLargeBinaryArray()
}

func createTestLargeStrArr() arrow.Array {
	bld := array.NewLargeStringBuilder(memory.DefaultAllocator)
	defer bld.Release()

	bld.AppendValues([]string{"foo", "bar", ""}, []bool{true, true, false})
	return bld.NewLargeStringArray()
}

func createTestDecimalArr() arrow.Array {
	bld := array.NewDecimal128Builder(memory.DefaultAllocator, &arrow.Decimal128Type{Precision: 16, Scale: 4})
	defer bld.Release()

	bld.AppendValues([]decimal128.Num{decimal128.FromU64(12345670), decimal128.FromU64(0)}, []bool{true, false})
	return bld.NewDecimal128Array()
}

func TestPrimitiveArrs(t *testing.T) {
	tests := []struct {
		name string
		fn   func() arrow.Array
	}{
		{"int8", createTestInt8Arr},
		{"uint8", createTestUint8Arr},
		{"int16", createTestInt16Arr},
		{"uint16", createTestUint16Arr},
		{"int32", createTestInt32Arr},
		{"uint32", createTestUint32Arr},
		{"int64", createTestInt64Arr},
		{"uint64", createTestUint64Arr},
		{"bool", createTestBoolArr},
		{"null", createTestNullArr},
		{"float32", createTestFloat32Arr},
		{"float64", createTestFloat64Arr},
		{"fixed size binary", createTestFSBArr},
		{"binary", createTestBinaryArr},
		{"utf8", createTestStrArr},
		{"largebinary", createTestLargeBinaryArr},
		{"largeutf8", createTestLargeStrArr},
		{"decimal128", createTestDecimalArr},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arr := tt.fn()
			defer arr.Release()

			mem := mallocator.NewMallocator()
			defer mem.AssertSize(t, 0)

			carr := createCArr(arr, mem)
			defer freeTestMallocatorArr(carr, mem)

			imported, err := ImportCArrayWithType(carr, arr.DataType())
			require.NoError(t, err)
			assert.NoError(t, array.ValidateFull(imported))
			assert.True(t, array.Equal(arr, imported))
			assert.True(t, isReleased(carr))

			imported.Release()
		})
	}
}

func TestPrimitiveSliced(t *testing.T) {
	arr := createTestInt16Arr()
	defer arr.Release()

	sl := array.NewSlice(arr, 1, 2)
	defer sl.Release()

	mem := mallocator.NewMallocator()
	defer mem.AssertSize(t, 0)

	carr := createCArr(sl, mem)
	defer freeTestMallocatorArr(carr, mem)

	imported, err := ImportCArrayWithType(carr, arr.DataType())
	assert.NoError(t, err)
	assert.True(t, array.Equal(sl, imported))
	assert.True(t, array.SliceEqual(arr, 1, 2, imported, 0, int64(imported.Len())))
	assert.True(t, isReleased(carr))

	imported.Release()
}

func createTestListArr() arrow.Array {
	bld := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8)
	defer bld.Release()

	vb := bld.ValueBuilder().(*array.Int8Builder)

	bld.Append(true)
	vb.AppendValues([]int8{1, 2}, []bool{true, true})

	bld.Append(true)
	vb.AppendValues([]int8{3, 0}, []bool{true, false})

	bld.AppendNull()

	return bld.NewArray()
}

func createTestLargeListArr() arrow.Array {
	bld := array.NewLargeListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8)
	defer bld.Release()

	vb := bld.ValueBuilder().(*array.Int8Builder)

	bld.Append(true)
	vb.AppendValues([]int8{1, 2}, []bool{true, true})

	bld.Append(true)
	vb.AppendValues([]int8{3, 0}, []bool{true, false})

	bld.AppendNull()

	return bld.NewArray()
}

func createTestFixedSizeList() arrow.Array {
	bld := array.NewFixedSizeListBuilder(memory.DefaultAllocator, 2, arrow.PrimitiveTypes.Int64)
	defer bld.Release()

	vb := bld.ValueBuilder().(*array.Int64Builder)

	bld.Append(true)
	vb.AppendValues([]int64{1, 2}, []bool{true, true})

	bld.Append(true)
	vb.AppendValues([]int64{3, 0}, []bool{true, false})

	bld.AppendNull()
	return bld.NewArray()
}

func createTestStructArr() arrow.Array {
	bld := array.NewStructBuilder(memory.DefaultAllocator, arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	))
	defer bld.Release()

	f1bld := bld.FieldBuilder(0).(*array.Int8Builder)
	f2bld := bld.FieldBuilder(1).(*array.StringBuilder)

	bld.Append(true)
	f1bld.Append(1)
	f2bld.Append("foo")

	bld.Append(true)
	f1bld.Append(2)
	f2bld.AppendNull()

	return bld.NewArray()
}

func createTestEmptyStructArr() arrow.Array {
	bld := array.NewStructBuilder(memory.DefaultAllocator, arrow.StructOf())
	defer bld.Release()

	bld.AppendNull()
	return bld.NewArray()
}

func createTestEmptyDenseUnionArr() arrow.Array {
	bld := array.NewEmptyDenseUnionBuilder(memory.DefaultAllocator)
	defer bld.Release()

	return bld.NewArray()
}

func createTestEmptySparseUnionArr() arrow.Array {
	bld := array.NewEmptySparseUnionBuilder(memory.DefaultAllocator)
	defer bld.Release()

	return bld.NewArray()
}

func createTestRunEndsArr() arrow.Array {
	bld := array.NewRunEndEncodedBuilder(memory.DefaultAllocator,
		arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int8)
	defer bld.Release()

	if err := json.Unmarshal([]byte(`[1, 2, 2, 3, null, null, null, 4]`), bld); err != nil {
		panic(err)
	}

	return bld.NewArray()
}

func createTestMapArr() arrow.Array {
	bld := array.NewMapBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String, false)
	defer bld.Release()

	kb := bld.KeyBuilder().(*array.Int8Builder)
	vb := bld.ItemBuilder().(*array.StringBuilder)

	bld.Append(true)
	kb.Append(1)
	vb.Append("foo")
	kb.Append(2)
	vb.AppendNull()

	bld.Append(true)
	kb.Append(3)
	vb.Append("bar")

	return bld.NewArray()
}

func createTestSparseUnion() arrow.Array {
	return createTestUnionArr(arrow.SparseMode)
}

func createTestDenseUnion() arrow.Array {
	return createTestUnionArr(arrow.DenseMode)
}

func createTestUnionArr(mode arrow.UnionMode) arrow.Array {
	fields := []arrow.Field{
		{Name: "u0", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "u1", Type: arrow.PrimitiveTypes.Uint8, Nullable: true},
	}
	typeCodes := []arrow.UnionTypeCode{5, 10}
	bld := array.NewBuilder(memory.DefaultAllocator, arrow.UnionOf(mode, fields, typeCodes)).(array.UnionBuilder)
	defer bld.Release()

	u0Bld := bld.Child(0).(*array.Int32Builder)
	u1Bld := bld.Child(1).(*array.Uint8Builder)

	bld.Append(5)
	if mode == arrow.SparseMode {
		u1Bld.AppendNull()
	}
	u0Bld.Append(128)
	bld.Append(5)
	if mode == arrow.SparseMode {
		u1Bld.AppendNull()
	}
	u0Bld.Append(256)
	bld.Append(10)
	if mode == arrow.SparseMode {
		u0Bld.AppendNull()
	}
	u1Bld.Append(127)
	bld.Append(10)
	if mode == arrow.SparseMode {
		u0Bld.AppendNull()
	}
	u1Bld.Append(25)

	return bld.NewArray()
}

func TestNestedArrays(t *testing.T) {
	tests := []struct {
		name string
		fn   func() arrow.Array
	}{
		{"list", createTestListArr},
		{"large list", createTestLargeListArr},
		{"fixed size list", createTestFixedSizeList},
		{"struct", createTestStructArr},
		{"map", createTestMapArr},
		{"sparse union", createTestSparseUnion},
		{"dense union", createTestDenseUnion},
		{"run-end encoded", createTestRunEndsArr},
		{"empty struct", createTestEmptyStructArr},
		{"empty dense union", createTestEmptyDenseUnionArr},
		{"empty sparse union", createTestEmptySparseUnionArr},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arr := tt.fn()
			defer arr.Release()

			mem := mallocator.NewMallocator()
			defer mem.AssertSize(t, 0)

			carr := createCArr(arr, mem)
			defer freeTestMallocatorArr(carr, mem)

			imported, err := ImportCArrayWithType(carr, arr.DataType())
			assert.NoError(t, err)
			assert.True(t, array.Equal(arr, imported))
			assert.True(t, isReleased(carr))

			imported.Release()
		})
	}
}

func TestStrArrayAllNulls(t *testing.T) {
	arr := exportStrArrayWithNulls(1000)
	carr, err := ImportCArrayWithType(&arr, arrow.BinaryTypes.String)
	require.NoError(t, err)
	defer carr.Release()

	buffer := carr.Data().Buffers()[2]
	assert.NotNil(t, buffer)
	bs := buffer.Bytes()
	assert.Equal(t, 1000, carr.Len())
	assert.Equal(t, 1000, carr.NullN())
	assert.Empty(t, bs)
}

func TestRecordBatch(t *testing.T) {
	mem := mallocator.NewMallocator()
	defer mem.AssertSize(t, 0)

	arr := createTestStructArr()
	defer arr.Release()

	carr := createCArr(arr, mem)
	defer freeTestMallocatorArr(carr, mem)

	sc := testStruct([]string{"+s", "c", "u"}, []string{"", "a", "b"}, []int64{0, flagIsNullable, flagIsNullable})
	defer freeMallocedSchemas(sc)

	top := (*[1]*CArrowSchema)(unsafe.Pointer(sc))[0]
	rb, err := ImportCRecordBatch(carr, top)
	assert.NoError(t, err)
	defer rb.Release()

	assert.EqualValues(t, 2, rb.NumCols())
	rbschema := rb.Schema()
	assert.Equal(t, "a", rbschema.Field(0).Name)
	assert.Equal(t, "b", rbschema.Field(1).Name)

	rec := array.NewRecordBatch(rbschema, []arrow.Array{arr.(*array.Struct).Field(0), arr.(*array.Struct).Field(1)}, -1)
	defer rec.Release()

	assert.True(t, array.RecordEqual(rb, rec))
}

func TestImportStructWithInvalidSchema(t *testing.T) {
	mem := mallocator.NewMallocator()
	defer mem.AssertSize(t, 0)

	arr := createTestStructArr()
	defer arr.Release()

	carr := createCArr(arr, mem)
	defer freeTestMallocatorArr(carr, mem)

	sc := testStruct([]string{"+s", "c", "l"}, []string{"", "a", "b"}, []int64{0, flagIsNullable, flagIsNullable})
	defer freeMallocedSchemas(sc)

	top := (*[1]*CArrowSchema)(unsafe.Pointer(sc))[0]
	_, err := ImportCRecordBatch(carr, top)
	assert.Error(t, err)
}

func TestImportDenseUnionWithInvalidSchema(t *testing.T) {
	mem := mallocator.NewMallocator()
	defer mem.AssertSize(t, 0)

	unionArr := createTestDenseUnion()
	defer unionArr.Release()

	structBld := array.NewStructBuilder(memory.DefaultAllocator, arrow.StructOf(
		arrow.Field{Name: "union_field", Type: unionArr.DataType(), Nullable: false},
	))
	defer structBld.Release()

	unionBld := structBld.FieldBuilder(0).(*array.DenseUnionBuilder)
	structBld.Append(true)
	du := unionArr.(*array.DenseUnion)
	for i := 0; i < du.Len(); i++ {
		unionBld.Append(du.TypeCode(i))
		if du.TypeCode(i) == 5 {
			unionBld.Child(0).(*array.Int32Builder).Append(du.Field(0).(*array.Int32).Value(int(du.ValueOffset(i))))
		} else {
			unionBld.Child(1).(*array.Uint8Builder).Append(du.Field(1).(*array.Uint8).Value(int(du.ValueOffset(i))))
		}
	}

	structArr := structBld.NewArray()
	defer structArr.Release()

	carr := createCArr(structArr, mem)
	defer freeTestMallocatorArr(carr, mem)

	// Create an invalid schema: wrong type for union field (using "i" instead of proper union schema)
	sc := testStruct([]string{"+s", "i"}, []string{"", "union_field"}, []int64{0, flagIsNullable})
	defer freeMallocedSchemas(sc)

	top := (*[1]*CArrowSchema)(unsafe.Pointer(sc))[0]
	_, err := ImportCRecordBatch(carr, top)
	assert.Error(t, err)
}

func TestImportSPARSEUnionWithInvalidSchema(t *testing.T) {
	mem := mallocator.NewMallocator()
	defer mem.AssertSize(t, 0)

	unionArr := createTestSparseUnion()
	defer unionArr.Release()

	structBld := array.NewStructBuilder(memory.DefaultAllocator, arrow.StructOf(
		arrow.Field{Name: "union_field", Type: unionArr.DataType(), Nullable: false},
	))
	defer structBld.Release()

	unionBld := structBld.FieldBuilder(0).(*array.SparseUnionBuilder)
	structBld.Append(true)
	su := unionArr.(*array.SparseUnion)
	for i := 0; i < su.Len(); i++ {
		unionBld.Append(su.TypeCode(i))
		if su.TypeCode(i) == 5 {
			unionBld.Child(0).(*array.Int32Builder).Append(su.Field(0).(*array.Int32).Value(i))
			unionBld.Child(1).(*array.Uint8Builder).AppendNull()
		} else {
			unionBld.Child(0).(*array.Int32Builder).AppendNull()
			unionBld.Child(1).(*array.Uint8Builder).Append(su.Field(1).(*array.Uint8).Value(i))
		}
	}

	structArr := structBld.NewArray()
	defer structArr.Release()

	carr := createCArr(structArr, mem)
	defer freeTestMallocatorArr(carr, mem)

	// Create an invalid schema: wrong type for union field (using "u" instead of proper union schema)
	sc := testStruct([]string{"+s", "u"}, []string{"", "union_field"}, []int64{0, flagIsNullable})
	defer freeMallocedSchemas(sc)

	top := (*[1]*CArrowSchema)(unsafe.Pointer(sc))[0]
	_, err := ImportCRecordBatch(carr, top)
	assert.Error(t, err)
}

func TestRecordReaderStream(t *testing.T) {
	stream := arrayStreamTest()
	defer releaseStreamTest(stream)
	defer ReleaseCArrowArrayStream(stream)

	rdr := ImportCArrayStream(stream, nil)
	i := 0
	for {
		rec, err := rdr.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			assert.NoError(t, err)
		}

		assert.EqualValues(t, 2, rec.NumCols())
		assert.Equal(t, "a", rec.ColumnName(0))
		assert.Equal(t, "b", rec.ColumnName(1))
		i++
		for j := 0; j < int(rec.NumRows()); j++ {
			assert.Equal(t, int32((j+1)*i), rec.Column(0).(*array.Int32).Value(j))
		}
		assert.Equal(t, "foo", rec.Column(1).(*array.String).Value(0))
		assert.Equal(t, "bar", rec.Column(1).(*array.String).Value(1))
		assert.Equal(t, "baz", rec.Column(1).(*array.String).Value(2))
	}
	runtime.GC()
}

func TestExportRecordReaderStream(t *testing.T) {
	reclist := arrdata.Records["primitives"]
	rdr, _ := array.NewRecordReader(reclist[0].Schema(), reclist)

	out := createTestStreamObj()
	defer releaseStreamTest(out)
	ExportRecordReader(rdr, out)

	assert.NotNil(t, out.get_schema)
	assert.NotNil(t, out.get_next)
	assert.NotNil(t, out.get_last_error)
	assert.NotNil(t, out.release)
	assert.NotNil(t, out.private_data)

	h := *(*cgo.Handle)(out.private_data)
	assert.Same(t, rdr, h.Value().(*cRecordReader).rdr)

	importedRdr := ImportCArrayStream(out, nil)
	i := 0
	for {
		rec, err := importedRdr.Read()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			assert.NoError(t, err)
		}

		assert.Truef(t, array.RecordEqual(reclist[i], rec), "expected: %s\ngot: %s", reclist[i], rec)
		i++
	}
	assert.EqualValues(t, len(reclist), i)
}

func TestExportRecordReaderStreamLifetime(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "strings", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)

	bldr := array.NewBuilder(mem, &arrow.StringType{})
	defer bldr.Release()

	arr := bldr.NewArray()
	defer arr.Release()

	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 0)
	defer rec.Release()

	rdr, _ := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	defer rdr.Release()

	out := createTestStreamObj()
	defer releaseStreamTest(out)
	ExportRecordReader(rdr, out)

	// C Stream is holding on to memory
	assert.NotEqual(t, 0, mem.CurrentAlloc())
	ReleaseCArrowArrayStream(out)
}

func TestEmptyListExport(t *testing.T) {
	bldr := array.NewBuilder(memory.DefaultAllocator, arrow.LargeListOf(arrow.PrimitiveTypes.Int32))
	defer bldr.Release()

	arr := bldr.NewArray()
	defer arr.Release()

	var out CArrowArray
	ExportArrowArray(arr, &out, nil)
	defer ReleaseCArrowArray(&out)

	assert.Zero(t, out.length)
	assert.Zero(t, out.null_count)
	assert.Zero(t, out.offset)
	assert.EqualValues(t, 2, out.n_buffers)
	assert.NotNil(t, out.buffers)
	assert.EqualValues(t, 1, out.n_children)
	assert.NotNil(t, out.children)
}

func TestSlicedStructRoundTrip(t *testing.T) {
	for _, childType := range []arrow.DataType{
		arrow.PrimitiveTypes.Int64,
		arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64, Nullable: true}),
	} {
		for _, childOffset := range []int64{0, 1} {
			for _, parentOffset := range []int64{0, 1, 4} {
				t.Run(fmt.Sprintf("%s/child=%d/parent=%d", childType, childOffset, parentOffset), func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)
					json := `[101,202,null,404,505,606]`
					if childType.ID() == arrow.STRUCT {
						json = `[{"x":101},{"x":202},null,{"x":404},{"x":505},{"x":606}]`
					}
					values, _, err := array.FromJSON(mem, childType, strings.NewReader(json))
					require.NoError(t, err)
					defer values.Release()
					child := array.NewSlice(values, childOffset, int64(values.Len()))
					defer child.Release()
					validity := memory.NewBufferBytes([]byte{0b00101101})
					defer validity.Release()
					parent, err := array.NewStructArrayWithNulls([]arrow.Array{child}, []string{"value"}, validity, array.UnknownNullCount, 0)
					require.NoError(t, err)
					defer parent.Release()
					sliced := array.NewSlice(parent, parentOffset, 4)
					defer sliced.Release()
					var data CArrowArray
					var schema CArrowSchema
					ExportArrowArray(sliced, &data, &schema)
					defer ReleaseCArrowArray(&data)
					defer ReleaseCArrowSchema(&schema)
					_, imported, err := ImportCArray(&data, &schema)
					require.NoError(t, err)
					defer imported.Release()
					require.NoError(t, imported.(*array.Struct).ValidateFull())
					assert.True(t, array.Equal(sliced, imported), "expected %s; got %s", sliced, imported)
				})
			}
		}
	}
}

func TestSlicedUnionRoundTrip(t *testing.T) {
	for _, mode := range []arrow.UnionMode{arrow.SparseMode, arrow.DenseMode} {
		for _, childOffset := range []int64{0, 1} {
			for _, parentOffset := range []int64{0, 1, 4} {
				t.Run(fmt.Sprintf("%s/child=%d/parent=%d", mode, childOffset, parentOffset), func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					// fromJSON builds an array from json values, sliced by
					// childOffset after prepending that many padding values.
					fromJSON := func(dt arrow.DataType, values string, offset int64) arrow.Array {
						values = strings.Repeat("0,", int(offset)) + values
						arr, _, err := array.FromJSON(mem, dt, strings.NewReader("["+values+"]"))
						require.NoError(t, err)
						defer arr.Release()
						return array.NewSlice(arr, offset, int64(arr.Len()))
					}

					typeIDs := fromJSON(arrow.PrimitiveTypes.Int8, `5,10,5,5,10,10`, 0)
					defer typeIDs.Release()

					var (
						u0, u1 arrow.Array
						parent arrow.Array
						err    error
					)
					names := []string{"u0", "u1"}
					codes := []arrow.UnionTypeCode{5, 10}
					if mode == arrow.SparseMode {
						u0 = fromJSON(arrow.PrimitiveTypes.Int32, `101,0,303,null,0,0`, childOffset)
						u1 = fromJSON(arrow.PrimitiveTypes.Uint8, `0,22,0,0,55,66`, childOffset)
						parent, err = array.NewSparseUnionFromArraysWithFieldCodes(typeIDs, []arrow.Array{u0, u1}, names, codes)
					} else {
						offsets := fromJSON(arrow.PrimitiveTypes.Int32, `0,0,1,2,1,2`, 0)
						defer offsets.Release()
						u0 = fromJSON(arrow.PrimitiveTypes.Int32, `101,303,null`, childOffset)
						u1 = fromJSON(arrow.PrimitiveTypes.Uint8, `22,55,66`, childOffset)
						parent, err = array.NewDenseUnionFromArraysWithFieldCodes(typeIDs, offsets, []arrow.Array{u0, u1}, names, codes)
					}
					defer u0.Release()
					defer u1.Release()
					require.NoError(t, err)
					defer parent.Release()

					sliced := array.NewSlice(parent, parentOffset, int64(parent.Len()))
					defer sliced.Release()
					var data CArrowArray
					var schema CArrowSchema
					ExportArrowArray(sliced, &data, &schema)
					defer ReleaseCArrowArray(&data)
					defer ReleaseCArrowSchema(&schema)
					_, imported, err := ImportCArray(&data, &schema)
					require.NoError(t, err)
					defer imported.Release()
					require.NoError(t, imported.(array.Union).ValidateFull())
					assert.True(t, array.Equal(sliced, imported), "expected %s; got %s", sliced, imported)
				})
			}
		}
	}
}

func TestZeroSizeFixedSizeListRoundTrip(t *testing.T) {
	for _, element := range []arrow.DataType{arrow.Null, arrow.PrimitiveTypes.Int64, arrow.ListOf(arrow.BinaryTypes.String)} {
		t.Run(element.String(), func(t *testing.T) {
			allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer allocator.AssertSize(t, 0)
			builder := array.NewFixedSizeListBuilder(allocator, 0, element)
			defer builder.Release()
			builder.AppendEmptyValue()
			builder.AppendNull()
			builder.AppendEmptyValues(2)
			original := builder.NewListArray()
			defer original.Release()
			require.NoError(t, original.ValidateFull())
			sliced := array.NewSlice(original, 1, 4)
			defer sliced.Release()
			var data CArrowArray
			var schema CArrowSchema
			ExportArrowArray(sliced, &data, &schema)
			defer ReleaseCArrowArray(&data)
			defer ReleaseCArrowSchema(&schema)
			_, imported, err := ImportCArray(&data, &schema)
			require.NoError(t, err)
			defer imported.Release()
			require.NoError(t, imported.(*array.FixedSizeList).ValidateFull())
			assert.True(t, array.Equal(sliced, imported))
			assert.Equal(t, 3, imported.Len())
			assert.Equal(t, 1, imported.NullN())
			assert.EqualValues(t, 0, imported.DataType().(*arrow.FixedSizeListType).Len())
		})
	}
}

func TestEmptyDictExport(t *testing.T) {
	bldr := array.NewBuilder(memory.DefaultAllocator, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String, Ordered: true})
	defer bldr.Release()

	arr := bldr.NewArray()
	defer arr.Release()

	var out CArrowArray
	var sc CArrowSchema
	ExportArrowArray(arr, &out, &sc)
	defer ReleaseCArrowArray(&out)
	defer ReleaseCArrowSchema(&sc)

	assert.EqualValues(t, 'c', *sc.format)
	assert.NotZero(t, sc.flags&1)
	assert.Zero(t, sc.n_children)
	assert.NotNil(t, sc.dictionary)
	assert.EqualValues(t, 'u', *sc.dictionary.format)

	assert.Zero(t, out.length)
	assert.Zero(t, out.null_count)
	assert.Zero(t, out.offset)
	assert.EqualValues(t, 2, out.n_buffers)
	assert.Zero(t, out.n_children)
	assert.Nil(t, out.children)
	assert.NotNil(t, out.dictionary)

	assert.Zero(t, out.dictionary.length)
	assert.Zero(t, out.dictionary.null_count)
	assert.Zero(t, out.dictionary.offset)
	assert.EqualValues(t, 3, out.dictionary.n_buffers)
	assert.Zero(t, out.dictionary.n_children)
	assert.Nil(t, out.dictionary.children)
	assert.Nil(t, out.dictionary.dictionary)
}

func TestEmptyStringExport(t *testing.T) {
	// apache/arrow#33936: regression test
	bldr := array.NewBuilder(memory.DefaultAllocator, &arrow.StringType{})
	defer bldr.Release()

	arr := bldr.NewArray()
	defer arr.Release()

	var out CArrowArray
	var sc CArrowSchema
	ExportArrowArray(arr, &out, &sc)
	defer ReleaseCArrowArray(&out)
	defer ReleaseCArrowSchema(&sc)

	assert.EqualValues(t, 'u', *sc.format)
	assert.Zero(t, sc.n_children)
	assert.Nil(t, sc.dictionary)

	assert.EqualValues(t, 3, out.n_buffers)
	buffers := (*[3]unsafe.Pointer)(unsafe.Pointer(out.buffers))
	assert.EqualValues(t, unsafe.Pointer(nil), buffers[0])
	assert.NotEqualValues(t, unsafe.Pointer(nil), buffers[1])
	assert.NotEqualValues(t, unsafe.Pointer(nil), buffers[2])
}

func TestEmptyUnionExport(t *testing.T) {
	// apache/arrow#33936: regression test
	bldr := array.NewBuilder(memory.DefaultAllocator, arrow.SparseUnionOf([]arrow.Field{
		{Name: "child", Type: &arrow.Int64Type{}},
	}, []arrow.UnionTypeCode{0}))
	defer bldr.Release()

	arr := bldr.NewArray()
	defer arr.Release()

	var out CArrowArray
	var sc CArrowSchema
	ExportArrowArray(arr, &out, &sc)
	defer ReleaseCArrowArray(&out)
	defer ReleaseCArrowSchema(&sc)

	assert.EqualValues(t, 1, sc.n_children)
	assert.Nil(t, sc.dictionary)

	assert.EqualValues(t, 1, out.n_buffers)
	buffers := (*[1]unsafe.Pointer)(unsafe.Pointer(out.buffers))
	assert.NotEqualValues(t, unsafe.Pointer(nil), buffers[0])
}

func TestImportUnionDuplicateTypeCodes(t *testing.T) {
	for _, format := range []string{"+us:0,0", "+ud:0,0"} {
		t.Run(format, func(t *testing.T) {
			schemas := testUnion([]string{format, "i", "C"}, []string{"", "i", "u"}, []int64{0, 0, 0})
			defer freeMallocedSchemas(schemas)
			schema := unsafe.Slice(schemas, 3)[0]
			defer ReleaseCArrowSchema(schema)
			arr := createTestSparseUnion()
			defer arr.Release()
			var out CArrowArray
			ExportArrowArray(arr, &out, nil)
			count := wrapCountingRelease(&out)
			defer freeCountingRelease(count)
			defer ReleaseCArrowArray(&out)

			_, imported, err := ImportCArray(&out, schema)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.Nil(t, imported)
			assert.True(t, schemaIsReleased(schema))
			assert.Zero(t, getCountingReleaseCount(count), "schema errors leave the array with the caller")
			ReleaseCArrowArray(&out)
			assert.Equal(t, 1, getCountingReleaseCount(count))
		})
	}
}

func TestImportSparseUnionChildCoverage(t *testing.T) {
	for _, sliced := range []bool{false, true} {
		for _, short := range []bool{false, true} {
			t.Run(fmt.Sprintf("sliced=%t/short=%t", sliced, short), func(t *testing.T) {
				arr := createTestSparseUnion()
				defer arr.Release()
				var out CArrowArray
				var schema CArrowSchema
				ExportArrowArray(arr, &out, &schema)
				defer ReleaseCArrowSchema(&schema)
				count := wrapCountingRelease(&out)
				defer freeCountingRelease(count)
				defer ReleaseCArrowArray(&out)
				start := int64(0)
				if sliced {
					out.offset, out.length = 1, 3
					start = 1
				}
				if short {
					child := unsafe.Slice(out.children, out.n_children)[0]
					child.length = out.length - 1
					if sliced {
						child.length = out.length // enough rows without the parent's offset
					}
				}

				_, imported, err := ImportCArray(&out, &schema)
				assert.True(t, schemaIsReleased(&schema))
				if short {
					require.ErrorIs(t, err, arrow.ErrInvalid)
					require.Nil(t, imported)
				} else {
					require.NoError(t, err)
					expected := array.NewSlice(arr, start, int64(arr.Len()))
					assert.True(t, array.Equal(expected, imported))
					expected.Release()
					imported.Release()
				}
				ReleaseCArrowArray(&out)
				assert.Equal(t, 1, getCountingReleaseCount(count))
			})
		}
	}
}

func TestExtensionArrayRoundTrip(t *testing.T) {
	tests := []struct {
		name     string
		storage  arrow.DataType
		json     string
		nbuffers int
	}{
		{"string_view", arrow.BinaryTypes.StringView, `["a", null, "longer than twelve bytes"]`, 4},
		{"string_view_inline", arrow.BinaryTypes.StringView, `["a", null, "bc"]`, 3},
		{"list", arrow.ListOf(arrow.PrimitiveTypes.Int32), `[[1, 2], null, []]`, 2},
		{"sparse_union", arrow.SparseUnionOf([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, []arrow.UnionTypeCode{0}), `[[0, 1], [0, null]]`, 1},
		{"dictionary", &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}, `["a", null, "b", "a"]`, 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			arr, _, err := array.FromJSON(mem, extensions.NewOpaqueType(tt.storage, "t", "v"), strings.NewReader(tt.json))
			require.NoError(t, err)
			defer arr.Release()

			var out CArrowArray
			var sc CArrowSchema
			ExportArrowArray(arr, &out, &sc)
			defer ReleaseCArrowArray(&out)
			defer ReleaseCArrowSchema(&sc)
			assert.EqualValues(t, tt.nbuffers, out.n_buffers)
			assert.NotNil(t, unsafe.Slice(out.buffers, out.n_buffers)[out.n_buffers-1])

			field, imported, err := ImportCArray(&out, &sc)
			require.NoError(t, err)
			defer imported.Release()

			require.NoError(t, array.ValidateFull(imported))
			assert.Truef(t, array.Equal(arr, imported), "expected %s, got %s", arr, imported)
			assert.Truef(t, arrow.TypeEqual(arr.DataType(), field.Type), "expected %s, got %s", arr.DataType(), field.Type)
			assert.Zero(t, field.Metadata.Len())
		})
	}
}

func TestImportNestedExtensionTypes(t *testing.T) {
	const (
		id1 = `"00000000-0000-0000-0000-000000000001"`
		id2 = `"00000000-0000-0000-0000-000000000002"`
	)
	uuidType := extensions.NewUUIDType()
	field := arrow.Field{Name: "id", Type: uuidType, Nullable: true}

	tests := []struct {
		name string
		dt   arrow.DataType
		json string
	}{
		{"uuid", uuidType, `[` + id1 + `, null, ` + id2 + `]`},
		{"list", arrow.ListOf(uuidType), `[[` + id1 + `, null], null, [` + id2 + `]]`},
		{"large_list", arrow.LargeListOf(uuidType), `[[` + id1 + `, null], null, [` + id2 + `]]`},
		{"list_view", arrow.ListViewOf(uuidType), `[[` + id1 + `, null], null, [` + id2 + `]]`},
		{"fixed_size_list", arrow.FixedSizeListOf(2, uuidType), `[[` + id1 + `, null], null, [` + id2 + `, ` + id1 + `]]`},
		{"struct", arrow.StructOf(field), `[{"id": ` + id1 + `}, null, {"id": null}]`},
		{"map", arrow.MapOf(uuidType, uuidType), `[[{"key": ` + id1 + `, "value": null}], null, [{"key": ` + id2 + `, "value": ` + id1 + `}]]`},
		{"list_in_extension", extensions.NewOpaqueType(arrow.ListOf(uuidType), "t", "v"), `[[` + id1 + `, null], null]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			arr, _, err := array.FromJSON(mem, tt.dt, strings.NewReader(tt.json))
			require.NoError(t, err)
			defer arr.Release()
			checkImportedEqual(t, arr)

			sliced := array.NewSlice(arr, 1, int64(arr.Len()))
			defer sliced.Release()
			checkImportedEqual(t, sliced)
		})
	}
}

func TestImportExtensionChildrenFromArrays(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	values, _, err := array.FromJSON(mem, extensions.NewUUIDType(),
		strings.NewReader(`["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"]`))
	require.NoError(t, err)
	defer values.Release()

	indices, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[1, null, 0, 1]`))
	require.NoError(t, err)
	defer indices.Release()

	dict := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: indices.DataType(), ValueType: values.DataType()}, indices, values)
	defer dict.Release()
	checkImportedEqual(t, dict)

	runEnds, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[2, 5]`))
	require.NoError(t, err)
	defer runEnds.Release()

	ree := array.NewRunEndEncodedArray(runEnds, values, 5, 0)
	defer ree.Release()
	checkImportedEqual(t, ree)

	typeIDs, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, 0]`))
	require.NoError(t, err)
	defer typeIDs.Release()
	offsets, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, 1]`))
	require.NoError(t, err)
	defer offsets.Release()

	sparse, err := array.NewSparseUnionFromArrays(typeIDs, []arrow.Array{values})
	require.NoError(t, err)
	defer sparse.Release()
	checkImportedEqual(t, sparse)

	dense, err := array.NewDenseUnionFromArrays(typeIDs, offsets, []arrow.Array{values})
	require.NoError(t, err)
	defer dense.Release()
	checkImportedEqual(t, dense)
}

func checkImportedEqual(t *testing.T, arr arrow.Array) {
	t.Helper()

	var out CArrowArray
	var sc CArrowSchema
	ExportArrowArray(arr, &out, &sc)
	defer ReleaseCArrowArray(&out)

	field, imported, err := ImportCArray(&out, &sc)
	require.NoError(t, err)
	defer imported.Release()

	require.NoError(t, array.ValidateFull(imported))
	assert.Truef(t, arrow.TypeEqual(arr.DataType(), field.Type), "expected %s, got %s", arr.DataType(), field.Type)
	assert.Truef(t, array.Equal(arr, imported), "expected %s, got %s", arr, imported)
}

func TestImportExtensionRecordBatches(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	md := arrow.NewMetadata([]string{"b", "a"}, []string{"1", "2"})
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: extensions.NewUUIDType(), Nullable: true, Metadata: md},
		{Name: "s", Type: extensions.NewOpaqueType(arrow.BinaryTypes.String, "t", "v"), Nullable: true},
		{Name: "n", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, &md)
	rec, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(`[{"id": "00000000-0000-0000-0000-000000000001", "s": "a", "n": 1}, {"id": null, "s": null, "n": 2}]`))
	require.NoError(t, err)
	defer rec.Release()

	check := func(t *testing.T, imported arrow.RecordBatch) {
		t.Helper()
		assert.Truef(t, schema.Equal(imported.Schema()), "expected %s, got %s", schema, imported.Schema())
		assert.Equal(t, md, imported.Schema().Field(0).Metadata)
		assert.Equal(t, md, imported.Schema().Metadata())
		assert.Truef(t, array.RecordEqual(rec, imported), "expected %s, got %s", rec, imported)
	}

	t.Run("batch", func(t *testing.T) {
		var out CArrowArray
		var sc CArrowSchema
		ExportArrowRecordBatch(rec, &out, &sc)
		defer ReleaseCArrowArray(&out)

		imported, err := ImportCRecordBatch(&out, &sc)
		require.NoError(t, err)
		defer imported.Release()
		check(t, imported)
	})

	t.Run("batch with schema", func(t *testing.T) {
		var out CArrowArray
		ExportArrowRecordBatch(rec, &out, nil)
		defer ReleaseCArrowArray(&out)

		imported, err := ImportCRecordBatchWithSchema(&out, schema)
		require.NoError(t, err)
		defer imported.Release()
		check(t, imported)
	})

	t.Run("stream", func(t *testing.T) {
		rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
		require.NoError(t, err)
		defer rdr.Release()

		out := createTestStreamObj()
		defer releaseStreamTest(out)
		ExportRecordReader(rdr, out)
		imported, err := ImportCRecordReader(out, nil)
		require.NoError(t, err)
		defer imported.(array.RecordReader).Release()

		batch, err := imported.Read()
		require.NoError(t, err)
		check(t, batch)
		_, err = imported.Read()
		assert.ErrorIs(t, err, io.EOF)
	})
}

func TestImportExtensionTypeMetadata(t *testing.T) {
	extensionMetadata := func(name string) arrow.Metadata {
		return arrow.NewMetadata(
			[]string{"k", "ARROW:extension:name", "ARROW:extension:metadata"},
			[]string{"v", name, ""})
	}
	importField := func(field arrow.Field) (arrow.Field, error) {
		var sc CArrowSchema
		ExportArrowSchema(arrow.NewSchema([]arrow.Field{field}, nil), &sc)
		schema, err := ImportCArrowSchema(&sc)
		if err != nil {
			return arrow.Field{}, err
		}
		return schema.Field(0), nil
	}

	t.Run("unregistered", func(t *testing.T) {
		field := arrow.Field{Name: "f", Type: arrow.BinaryTypes.String, Metadata: extensionMetadata("test.unregistered")}
		imported, err := importField(field)
		require.NoError(t, err)
		assert.Truef(t, field.Equal(imported), "expected %s, got %s", field, imported)
	})

	t.Run("name only", func(t *testing.T) {
		imported, err := importField(arrow.Field{
			Name:     "f",
			Type:     &arrow.FixedSizeBinaryType{ByteWidth: 16},
			Metadata: arrow.NewMetadata([]string{"ARROW:extension:name"}, []string{"arrow.uuid"}),
		})
		require.NoError(t, err)
		assert.Truef(t, arrow.TypeEqual(extensions.NewUUIDType(), imported.Type), "got %s", imported.Type)
		assert.Zero(t, imported.Metadata.Len())
	})

	t.Run("invalid storage", func(t *testing.T) {
		_, err := importField(arrow.Field{Name: "f", Type: arrow.BinaryTypes.String, Metadata: extensionMetadata("arrow.uuid")})
		assert.ErrorContains(t, err, "arrow.uuid")
	})

	t.Run("mismatched storage", func(t *testing.T) {
		require.NoError(t, arrow.RegisterExtensionType(newFixedStorageType()))
		defer func() {
			require.NoError(t, arrow.UnregisterExtensionType("test.fixed_storage"))
		}()
		_, err := importField(arrow.Field{
			Name:     "f",
			Type:     &arrow.FixedSizeBinaryType{ByteWidth: 1},
			Metadata: extensionMetadata("test.fixed_storage"),
		})
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	})

	t.Run("schema metadata", func(t *testing.T) {
		md := extensionMetadata("arrow.uuid")
		var sc CArrowSchema
		ExportArrowSchema(arrow.NewSchema([]arrow.Field{{Name: "f", Type: arrow.PrimitiveTypes.Int32}}, &md), &sc)
		schema, err := ImportCArrowSchema(&sc)
		require.NoError(t, err)
		assert.Equal(t, md, schema.Metadata())
	})
}

type fixedStorageType struct {
	arrow.ExtensionBase
}

func newFixedStorageType() *fixedStorageType {
	return &fixedStorageType{arrow.ExtensionBase{Storage: &arrow.FixedSizeBinaryType{ByteWidth: 16}}}
}

func (*fixedStorageType) ArrayType() reflect.Type {
	return reflect.TypeFor[array.ExtensionArrayBase]()
}
func (*fixedStorageType) ExtensionName() string { return "test.fixed_storage" }
func (*fixedStorageType) Serialize() string     { return "" }
func (*fixedStorageType) ExtensionEquals(other arrow.ExtensionType) bool {
	return other.ExtensionName() == "test.fixed_storage"
}
func (*fixedStorageType) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) {
	return newFixedStorageType(), nil
}

func TestValidateCArrayHeader(t *testing.T) {
	const maxInt64 = int64(1<<63 - 1)

	tests := []struct {
		name  string
		setup func(*CArrowArray)
	}{
		{
			name: "nil array",
			setup: func(arr *CArrowArray) {
				_ = arr
			},
		},
		{
			name:  "negative length",
			setup: func(arr *CArrowArray) { arr.length = -1 },
		},
		{
			name:  "negative offset",
			setup: func(arr *CArrowArray) { arr.offset = -1 },
		},
		{
			name:  "null count below unknown",
			setup: func(arr *CArrowArray) { arr.null_count = -2 },
		},
		{
			name:  "null count exceeds length",
			setup: func(arr *CArrowArray) { arr.null_count = 2 },
		},
		{
			name:  "negative buffer count",
			setup: func(arr *CArrowArray) { arr.n_buffers = -1 },
		},
		{
			name:  "negative child count",
			setup: func(arr *CArrowArray) { arr.n_children = -1 },
		},
		{
			name:  "huge buffer count",
			setup: func(arr *CArrowArray) { setCArrayCounts(arr, maxInt64, 0) },
		},
		{
			name:  "huge child count",
			setup: func(arr *CArrowArray) { setCArrayCounts(arr, 0, maxInt64) },
		},
		{
			name:  "missing buffers",
			setup: func(arr *CArrowArray) { arr.n_buffers = 1 },
		},
		{
			name:  "missing children",
			setup: func(arr *CArrowArray) { arr.n_children = 1 },
		},
		{
			name: "length and offset overflow",
			setup: func(arr *CArrowArray) {
				setCArrayLength(arr, maxInt64)
				arr.offset = 1
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.name == "nil array" {
				require.Error(t, validateCArrayHeader(nil))
				return
			}

			arr := CArrowArray{}
			arr.length = 1
			tt.setup(&arr)
			require.Error(t, validateCArrayHeader(&arr))
		})
	}
}

func TestCArrayImportValidatesHeaderBeforeNativeSlices(t *testing.T) {
	const maxInt64 = int64(1<<63 - 1)

	tests := []struct {
		name   string
		arr    CArrowArray
		length int64
		dt     arrow.DataType
	}{
		{
			name: "missing child pointer",
			arr: CArrowArray{
				length:     1,
				n_children: 1,
			},
			dt: arrow.ListOf(arrow.PrimitiveTypes.Int32),
		},
		{
			name: "fixed width multiplication overflow",
			arr: CArrowArray{
				n_buffers: 2,
			},
			length: maxInt64/4 + 1,
			dt:     arrow.PrimitiveTypes.Int32,
		},
		{
			name: "offset multiplication overflow",
			arr: CArrowArray{
				n_buffers: 3,
			},
			length: maxInt64/4 + 1,
			dt:     arrow.BinaryTypes.String,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arr := tt.arr
			if tt.length != 0 {
				setCArrayLength(&arr, tt.length)
			}
			if arr.n_buffers > 0 {
				setCArrayBuffers(&arr, int(arr.n_buffers))
				defer freeCArrayBuffers(&arr)
			}

			imp := &cimporter{arr: &arr, dt: tt.dt}
			require.NotPanics(t, func() {
				require.Error(t, imp.doImport())
			})
		})
	}
}

func TestImportCArrayRejectsInvalidRootHeaderBeforeMove(t *testing.T) {
	arr := CArrowArray{}
	arr.length = -1

	require.NotPanics(t, func() {
		_, err := importCArrayAsType(&arr, arrow.PrimitiveTypes.Int32)
		require.Error(t, err)
	})
}

func TestImportDictionaryArrayRequiresDictionary(t *testing.T) {
	arr := CArrowArray{n_buffers: 2}
	setCArrayBuffers(&arr, 2)
	defer freeCArrayBuffers(&arr)

	dt := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.PrimitiveTypes.Int32,
	}
	imp := &cimporter{arr: &arr, dt: dt}

	require.ErrorIs(t, imp.doImport(), arrow.ErrInvalid)
}

func TestImportBinaryViewRequiresSizeMetadata(t *testing.T) {
	arr := CArrowArray{n_buffers: 4}
	setCArrayBuffers(&arr, 4)
	defer freeCArrayBuffers(&arr)

	imp := &cimporter{arr: &arr, dt: &arrow.BinaryViewType{}}

	require.ErrorIs(t, imp.doImport(), arrow.ErrInvalid)
}

func TestImportNestedArraysRejectsUnexpectedCounts(t *testing.T) {
	tests := []struct {
		name      string
		dt        arrow.DataType
		nBuffers  int64
		nChildren int64
	}{
		{
			name:      "struct child count",
			dt:        arrow.StructOf(arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int32}),
			nBuffers:  1,
			nChildren: 0,
		},
		{
			name:      "sparse union child count",
			dt:        arrow.SparseUnionOf([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, []arrow.UnionTypeCode{0}),
			nBuffers:  1,
			nChildren: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			arr := CArrowArray{}
			setCArrayCounts(&arr, tt.nBuffers, tt.nChildren)
			if tt.nBuffers > 0 {
				setCArrayBuffers(&arr, int(tt.nBuffers))
				defer freeCArrayBuffers(&arr)
			}

			imp := &cimporter{arr: &arr, dt: tt.dt}
			require.Error(t, imp.doImport())
		})
	}
}

func TestRecordReaderExport(t *testing.T) {
	// Regression test for apache/arrow#33767
	reclist := arrdata.Records["primitives"]
	rdr, _ := array.NewRecordReader(reclist[0].Schema(), reclist)

	if err := exportedStreamTest(rdr); err != nil {
		t.Fatalf("Failed to test exported stream: %#v", err)
	}
}

type failingReader struct {
	opCount int
}

func (r *failingReader) Retain()  {}
func (r *failingReader) Release() {}
func (r *failingReader) Schema() *arrow.Schema {
	r.opCount -= 1
	if r.opCount == 0 {
		return nil
	}
	return arrdata.Records["primitives"][0].Schema()
}

func (r *failingReader) Next() bool {
	r.opCount -= 1
	return r.opCount > 0
}

func (r *failingReader) RecordBatch() arrow.RecordBatch {
	arrdata.Records["primitives"][0].Retain()
	return arrdata.Records["primitives"][0]
}

func (r *failingReader) Record() arrow.Record {
	return r.RecordBatch()
}

func (r *failingReader) Err() error {
	if r.opCount == 0 {
		return fmt.Errorf("Expected error message")
	}
	return nil
}

func TestRecordReaderError(t *testing.T) {
	// Regression test for apache/arrow#33789
	err := roundTripStreamTest(&failingReader{opCount: 1})
	if err == nil {
		t.Fatalf("Expected error but got none")
	}
	assert.Contains(t, err.Error(), "Expected error message")
	runtime.GC()

	err = roundTripStreamTest(&failingReader{opCount: 2})
	if err == nil {
		t.Fatalf("Expected error but got none")
	}
	assert.Contains(t, err.Error(), "Expected error message")
	runtime.GC()

	err = roundTripStreamTest(&failingReader{opCount: 3})
	if err == nil {
		t.Fatalf("Expected error but got none")
	}
	assert.Contains(t, err.Error(), "Expected error message")
	runtime.GC()
}

func TestRecordReaderImportError(t *testing.T) {
	// Regression test for apache/arrow#35974

	err := fallibleSchemaTestDeprecated()
	if err == nil {
		t.Fatalf("Expected error but got nil")
	}
	assert.Contains(t, err.Error(), "Expected error message")

	err = fallibleSchemaTest()
	if err == nil {
		t.Fatalf("Expected error but got nil")
	}
	assert.Contains(t, err.Error(), "Expected error message")
}

func TestConfuseGoGc(t *testing.T) {
	// Regression test for https://github.com/apache/arrow-adbc/issues/729
	reclist := arrdata.Records["primitives"]

	var wg sync.WaitGroup
	concurrency := 32
	wg.Add(concurrency)

	// XXX: this test is a bit expensive
	for i := 0; i < concurrency; i++ {
		go func() {
			for i := 0; i < 256; i++ {
				rdr, err := array.NewRecordReader(reclist[0].Schema(), reclist)
				assert.NoError(t, err)
				runtime.GC()
				assert.NoError(t, confuseGoGc(rdr))
				rdr.Release()
				runtime.GC()
			}
			wg.Done()
		}()
	}

	wg.Wait()
}

func TestAsyncInterfacesSimple(t *testing.T) {
	reclist := arrdata.Records["primitives"]

	handler := testAsyncHandler()
	defer freeAsyncHandler(handler)

	ctx := context.Background()
	ch := CreateAsyncDeviceStreamHandler(ctx, 1, handler)

	stream := make(chan RecordMessage, len(reclist))
	go func() {
		defer close(stream)
		for _, r := range reclist {
			r.Retain()
			stream <- RecordMessage{Record: r}
		}
	}()

	wait := make(chan struct{})
	go func() {
		defer close(wait)
		assert.NoError(t, ExportAsyncRecordBatchStream(reclist[0].Schema(), stream, handler))
	}()

	asyncStream := <-ch
	require.NoError(t, asyncStream.Err)

	assert.True(t, reclist[0].Schema().Equal(asyncStream.Schema))
	var idx int
	for r := range asyncStream.Stream {
		require.NoError(t, r.Err)
		assert.True(t, array.RecordEqual(reclist[idx], r.Record))
		idx++
		r.Record.Release()
	}

	<-wait
}

func TestAsyncSchemaError(t *testing.T) {
	handler := testAsyncHandler()
	defer freeAsyncHandler(handler)

	ctx := context.Background()
	ch := CreateAsyncDeviceStreamHandler(ctx, 1, handler)

	wait := make(chan struct{})
	go func() {
		defer close(wait)
		err := ExportAsyncRecordBatchStream(nil, nil, handler)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
		assert.ErrorContains(t, err, "must have non-nil schema")
	}()

	asyncStream := <-ch
	require.Error(t, asyncStream.Err)

	var asyncErr AsyncStreamError
	assert.ErrorAs(t, asyncStream.Err, &asyncErr)
	assert.Equal(t, 22, int(asyncErr.Code))

	<-wait
}

// After on_schema fails, a producer calls release on the handler instead of
// on_error, and that release must not touch the state on_schema freed.
func TestAsyncReleaseAfterOnSchemaFailure(t *testing.T) {
	tests := []struct {
		name   string
		format string
		cpu    bool
		errMsg string
	}{
		{"unsupported device", "i", false, "unsupported device type"},
		{"invalid schema", "~bogus", true, "unimplemented type"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := testAsyncHandler()
			defer freeAsyncHandler(handler)

			ch := CreateAsyncDeviceStreamHandler(context.Background(), 1, handler)
			schema := testPrimitive(tt.format)

			type result struct {
				status   int
				released bool
			}
			done := make(chan result, 1)
			go func() {
				status, released := asyncOnSchemaThenRelease(handler, &schema, tt.cpu)
				done <- result{status, released}
			}()

			asyncStream := <-ch
			assert.ErrorContains(t, asyncStream.Err, tt.errMsg)

			res := <-done
			assert.Equal(t, 22, res.status)
			assert.True(t, res.released)
			if !schemaIsReleased(&schema) {
				releaseSchema(&schema)
			}
		})
	}
}

// A producer may free its ArrowAsyncProducer once release returns, so the
// consumer must not call request() for tasks still buffered at that point.
func TestAsyncNoRequestAfterRelease(t *testing.T) {
	handler := testAsyncHandler()
	defer freeAsyncHandler(handler)

	ch := CreateAsyncDeviceStreamHandler(context.Background(), 4, handler)
	var schema CArrowSchema
	ExportArrowSchema(arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32}}, nil), &schema)

	done := make(chan struct{})
	go func() {
		defer close(done)
		asyncProduceThenRelease(handler, &schema, 3)
	}()

	asyncStream := <-ch
	require.NoError(t, asyncStream.Err)
	for range asyncStream.Stream {
	}
	<-done
	defer freeAsyncProducer()

	late, extracts := asyncProducerCounts()
	assert.Zero(t, late, "request called after release")
	assert.Equal(t, 3, extracts, "buffered tasks must still be extracted")
}

// A consumer may pass NULL to extract_data when it doesn't want the data.
func TestAsyncTaskExtractNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues([]int32{1, 2, 3}, nil)
	arr := bldr.NewArray()
	defer arr.Release()
	rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32}}, nil), []arrow.Array{arr}, 3)

	hnd := cgo.NewHandle(rec)
	task := CArrowAsyncTask{private_data: createHandle(hnd)}
	assert.Zero(t, int(asyncTaskExtract(&task, nil)))
	// extract_data owns the task's handle (and its slot, which ASan checks)
	assert.Panics(t, func() { hnd.Value() }, "handle not deleted")
}

// A second extract_data call on the same task is a consumer bug; it must
// fail with EINVAL, not touch the freed handle.
func TestAsyncTaskExtractTwice(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues([]int32{1, 2, 3}, nil)
	arr := bldr.NewArray()
	defer arr.Release()
	rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32}}, nil), []arrow.Array{arr}, 3)

	task := CArrowAsyncTask{private_data: createHandle(cgo.NewHandle(rec))}
	assert.Zero(t, int(asyncTaskExtract(&task, nil)))
	assert.Equal(t, cEINVAL, int(asyncTaskExtract(&task, nil)))
}

// A producer may send tasks after cancel; the consumer must still pass each
// to extract_data, with NULL, so the producer can clean up.
func TestAsyncDrainTasksAfterCancel(t *testing.T) {
	const queueSize, nTasks = 2, 6 // more tasks than the queue holds

	handler := testAsyncHandler()
	defer freeAsyncHandler(handler)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := CreateAsyncDeviceStreamHandler(ctx, queueSize, handler)
	var schema CArrowSchema
	ExportArrowSchema(arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32}}, nil), &schema)

	done := make(chan struct{})
	go func() {
		defer close(done)
		asyncCancelThenProduce(handler, &schema, nTasks)
	}()
	// even if the test fails early: cancel (the producer waits for it), wait
	// for the producer, then free it
	defer freeAsyncProducer()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second): // producer blocked on a full queue
			t.Error("producer never finished: tasks after cancel are not drained")
		}
	}()

	asyncStream := <-ch
	require.NoError(t, asyncStream.Err)
	cancel()
	for range asyncStream.Stream {
	}

	assert.Eventually(t, func() bool {
		_, extracts := asyncProducerCounts()
		return extracts == nTasks
	}, 5*time.Second, time.Millisecond, "tasks sent after cancel must be extracted with NULL")
}

func TestAsyncPropagateError(t *testing.T) {
	reclist := arrdata.Records["primitives"]

	handler := testAsyncHandler()
	defer freeAsyncHandler(handler)

	ctx := context.Background()
	ch := CreateAsyncDeviceStreamHandler(ctx, 1, handler)

	stream := make(chan RecordMessage, 2)
	go func() {
		defer close(stream)
		reclist[0].Retain()
		stream <- RecordMessage{Record: reclist[0]}
		stream <- RecordMessage{Err: assert.AnError}
	}()

	wait := make(chan struct{})
	go func() {
		defer close(wait)
		err := ExportAsyncRecordBatchStream(reclist[0].Schema(), stream, handler)
		assert.ErrorIs(t, err, assert.AnError)
	}()

	asyncStream := <-ch
	require.NoError(t, asyncStream.Err)

	assert.True(t, reclist[0].Schema().Equal(asyncStream.Schema))
	rec1 := <-asyncStream.Stream
	require.NoError(t, rec1.Err)
	assert.True(t, array.RecordEqual(reclist[0], rec1.Record))
	rec1.Record.Release()

	rec2 := <-asyncStream.Stream
	var err AsyncStreamError
	assert.ErrorContains(t, rec2.Err, assert.AnError.Error())
	assert.ErrorAs(t, rec2.Err, &err)
	assert.Equal(t, 22, int(err.Code))

	<-wait
}

func TestImportMapNullability(t *testing.T) {
	for _, path := range []string{"array", "record", "stream", "nested"} {
		for _, child := range []string{"keys", "entries"} {
			for _, count := range []string{"known", "unknown", "valid", "offset", "offsetnull"} {
				if (child == "entries" && count == "valid") || (path == "nested" && (child != "keys" || count != "unknown")) {
					continue // covered by another case
				}
				t.Run(path+"/"+child+"/"+count, func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
					defer mem.AssertSize(t, 0)
					b := array.NewMapBuilder(mem, arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64, false)
					b.Append(true)
					b.KeyBuilder().(*array.StringBuilder).AppendValues([]string{"a", "b"}, nil)
					b.ItemBuilder().(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
					arr := b.NewMapArray()
					b.Release()
					defer arr.Release()
					schema := arrow.NewSchema([]arrow.Field{{Name: "map", Type: arr.DataType(), Nullable: true}}, nil)
					var root CArrowArray
					var nested arrow.Array
					if path == "nested" {
						lb := array.NewListBuilder(mem, arr.DataType())
						lb.Append(true)
						mb := lb.ValueBuilder().(*array.MapBuilder)
						mb.Append(true)
						mb.KeyBuilder().(*array.StringBuilder).AppendValues([]string{"a", "b"}, nil)
						mb.ItemBuilder().(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
						nested = lb.NewArray()
						lb.Release()
						defer nested.Release()
						ExportArrowArray(nested, &root, nil)
					} else if path == "array" {
						ExportArrowArray(arr, &root, nil)
					} else {
						rec := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
						ExportArrowRecordBatch(rec, &root, nil)
						rec.Release()
					}
					cr := wrapCountingRelease(&root)
					defer freeCountingRelease(cr)
					defer ReleaseCArrowArray(&root)
					m := &root
					if path != "array" {
						m = unsafe.Slice(root.children, root.n_children)[0]
					}
					entries := unsafe.Slice(m.children, m.n_children)[0]
					target := entries
					if child == "keys" {
						target = unsafe.Slice(entries.children, entries.n_children)[0]
					}
					// The exported key bitmap is present; entries need their own bitmap.
					buffers := unsafe.Slice(target.buffers, target.n_buffers)
					if child == "entries" {
						buffers[0] = testBitmap()
						defer freeTestBitmap(buffers[0])
					}
					require.NotNil(t, buffers[0])
					bits := unsafe.Slice((*byte)(buffers[0]), 1)
					switch count {
					case "known": // A producer reports a known null count.
						target.null_count = 1
					case "unknown": // Resolve a null from the bitmap.
						target.null_count = -1
						bits[0] &^= 1
					case "valid": // An unknown count with all bits set is valid.
						target.null_count = -1
					case "offset": // The null is outside the visible window.
						target.null_count = -1
						bits[0] &^= 1
						target.offset, target.length = 1, 1
						if child == "keys" {
							entries.offset, entries.length = 1, 1
						}
					case "offsetnull": // The null is inside the visible window.
						target.null_count = -1
						bits[0] &^= 2
						target.offset, target.length = 1, 1
						if child == "keys" {
							entries.offset, entries.length = 1, 1
						}
					}
					var err error
					switch path {
					case "array":
						var imported arrow.Array
						imported, err = ImportCArrayWithType(&root, arr.DataType())
						if imported != nil {
							imported.Release()
						}
					case "nested":
						var imported arrow.Array
						imported, err = ImportCArrayWithType(&root, nested.DataType())
						if imported != nil {
							imported.Release()
						}
					case "record":
						var imported arrow.RecordBatch
						imported, err = ImportCRecordBatchWithSchema(&root, schema)
						if imported != nil {
							imported.Release()
						}
					case "stream":
						var csc CArrowSchema
						ExportArrowSchema(schema, &csc)
						defer ReleaseCArrowSchema(&csc)
						var stream CArrowArrayStream
						state := setupSingleArrayStream(&root, &csc, &stream)
						defer freeSingleArrayStreamState(state)
						rdr, e := ImportCRecordReader(&stream, schema)
						require.NoError(t, e)
						_, err = rdr.Read()
						rdr.(interface{ Release() }).Release()
						assert.Equal(t, 1, getSingleArrayStreamReleaseCount(state))
					}
					if count == "known" || count == "unknown" || count == "offsetnull" {
						assert.ErrorIs(t, err, arrow.ErrInvalid)
					} else {
						assert.NoError(t, err)
					}
					assert.Equal(t, 1, getCountingReleaseCount(cr))
				})
			}
		}
	}
}

// streamLifetimeBatch builds batch i of the stream used by
// TestImportedStreamRelease. It mixes a nested column, a dictionary column
// and a null column, which has no buffers at all.
func streamLifetimeBatch(t testing.TB, mem memory.Allocator, i int) arrow.RecordBatch {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "list", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
		{Name: "dict", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}, Nullable: true},
		{Name: "null", Type: arrow.Null, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	lb := b.Field(0).(*array.ListBuilder)
	lb.Append(true)
	lb.ValueBuilder().(*array.Int32Builder).AppendValues([]int32{int32(i), int32(i + 1)}, nil)
	lb.AppendNull()
	db := b.Field(1).(*array.BinaryDictionaryBuilder)
	require.NoError(t, db.AppendString(fmt.Sprintf("v%d", i)))
	db.AppendNull()
	b.Field(2).(*array.NullBuilder).AppendNulls(2)
	return b.NewRecordBatch()
}

// TestImportedStreamRelease checks the release contract documented on
// ImportCRecordReader with a stream whose release callbacks are counted.
// Expected counts follow the C stream interface spec, "Result lifetimes":
// arrays returned by get_next are released on their own and their lifetime
// is not tied to the stream. No subtest calls runtime.GC, so every release
// seen here comes from an explicit Release.
func TestImportedStreamRelease(t *testing.T) {
	const nbatches = 3

	type counted struct {
		rdr interface {
			arrio.Reader
			array.RecordReader
		}
		state unsafe.Pointer
	}

	// newStream exports a Go reader over nbatches batches allocated from
	// mem and wraps it in a counting stream.
	newStream := func(t *testing.T, mem memory.Allocator, failSchema bool, failNextAt int) (*CArrowArrayStream, unsafe.Pointer) {
		recs := make([]arrow.RecordBatch, nbatches)
		for i := range recs {
			recs[i] = streamLifetimeBatch(t, mem, i)
		}
		src, err := array.NewRecordReader(recs[0].Schema(), recs)
		require.NoError(t, err)
		for _, r := range recs {
			r.Release()
		}
		var inner, out CArrowArrayStream
		ExportRecordReader(src, &inner)
		src.Release()
		state := setupCountingStream(&inner, failSchema, failNextAt, &out)
		t.Cleanup(func() { freeCountingStream(state) })
		return &out, state
	}

	open := func(t *testing.T, mem memory.Allocator, failNextAt int) counted {
		stream, state := newStream(t, mem, false, failNextAt)
		r, err := ImportCRecordReader(stream, nil)
		require.NoError(t, err)
		// the documented way to reach Release is a type assertion
		rdr, ok := r.(interface {
			arrio.Reader
			array.RecordReader
		})
		require.True(t, ok, "ImportCRecordReader must return an array.RecordReader")
		return counted{rdr: rdr, state: state}
	}

	// balanced checks that the stream was released once, that every batch
	// handed out was released once, and (when mem is non-nil) that the Go
	// memory behind the exported stream is gone.
	balanced := func(t *testing.T, mem *memory.CheckedAllocator, state unsafe.Pointer) {
		sr, out, br := countingStreamCounts(state)
		assert.Equal(t, 1, sr, "stream release callback")
		assert.Equal(t, out, br, "batch release callbacks")
		if mem != nil {
			mem.AssertSize(t, 0)
		}
	}

	// streamErrno checks that err wraps a nonzero syscall.Errno from the C
	// stream. The numeric value is not compared to a Go errno constant,
	// because MinGW EIO does not match syscall.EIO on windows.
	streamErrno := func(t *testing.T, err error) {
		t.Helper()
		var errno syscall.Errno
		assert.ErrorAs(t, err, &errno)
		assert.NotZero(t, errno)
		assert.ErrorContains(t, err, "injected error")
	}

	t.Run("read to end", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		c := open(t, mem, -1)
		for i := 0; ; i++ {
			rec, err := c.rdr.Read()
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
			want := streamLifetimeBatch(t, memory.DefaultAllocator, i)
			assert.Truef(t, array.RecordEqual(want, rec), "batch %d: want %s, got %s", i, want, rec)
			want.Release()
		}
		// the reader drops each batch on the next Read, so after io.EOF
		// all batches are released but the stream is still open
		sr, out, br := countingStreamCounts(c.state)
		assert.Equal(t, [3]int{0, nbatches, nbatches}, [3]int{sr, out, br})
		c.rdr.Release()
		balanced(t, mem, c.state)
	})

	t.Run("release before first read", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		c := open(t, mem, -1)
		c.rdr.Release()
		sr, out, _ := countingStreamCounts(c.state)
		assert.Equal(t, [2]int{1, 0}, [2]int{sr, out})
		balanced(t, mem, c.state)
	})

	t.Run("release mid stream", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		c := open(t, mem, -1)
		_, err := c.rdr.Read()
		require.NoError(t, err)
		// Release also drops the batch the reader still holds
		c.rdr.Release()
		_, out, _ := countingStreamCounts(c.state)
		assert.Equal(t, 1, out)
		balanced(t, mem, c.state)
	})

	t.Run("retain reader", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		c := open(t, mem, -1)
		c.rdr.Retain()
		c.rdr.Release()
		sr, _, _ := countingStreamCounts(c.state)
		assert.Equal(t, 0, sr, "stream released while a reference is left")
		c.rdr.Release()
		balanced(t, mem, c.state)
	})

	t.Run("get_next error", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		c := open(t, mem, 1)
		_, err := c.rdr.Read()
		require.NoError(t, err)
		_, err = c.rdr.Read()
		streamErrno(t, err)
		streamErrno(t, c.rdr.Err())
		// the failed Read already dropped the previous batch
		sr, out, br := countingStreamCounts(c.state)
		assert.Equal(t, [3]int{0, 1, 1}, [3]int{sr, out, br})
		c.rdr.Release()
		balanced(t, mem, c.state)
	})

	t.Run("get_schema error", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		stream, state := newStream(t, mem, true, -1)
		r, err := ImportCRecordReader(stream, nil)
		streamErrno(t, err)
		assert.Nil(t, r)
		// on error the stream is already released, the caller owns nothing
		balanced(t, mem, state)
	})

	t.Run("retained batch outlives reader", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		c := open(t, mem, -1)
		rec, err := c.rdr.Read()
		require.NoError(t, err)
		rec.Retain()
		c.rdr.Release()

		// the stream is gone, but the retained batch must keep its foreign
		// buffers: its release callback has not run and the exported Go
		// memory behind it is still allocated
		sr, out, br := countingStreamCounts(c.state)
		assert.Equal(t, [3]int{1, 1, 0}, [3]int{sr, out, br})
		assert.NotZero(t, mem.CurrentAlloc())
		want := streamLifetimeBatch(t, memory.DefaultAllocator, 0)
		assert.Truef(t, array.RecordEqual(want, rec), "want %s, got %s", want, rec)
		want.Release()

		rec.Release()
		balanced(t, mem, c.state)
	})

	t.Run("zero buffer batch", func(t *testing.T) {
		schema := arrow.NewSchema([]arrow.Field{{Name: "null", Type: arrow.Null, Nullable: true}}, nil)
		col := array.NewNull(4)
		rec := array.NewRecordBatch(schema, []arrow.Array{col}, 4)
		col.Release()
		src, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
		require.NoError(t, err)
		rec.Release()
		var inner, stream CArrowArrayStream
		ExportRecordReader(src, &inner)
		src.Release()
		state := setupCountingStream(&inner, false, -1, &stream)
		defer freeCountingStream(state)

		r, err := ImportCRecordReader(&stream, nil)
		require.NoError(t, err)
		got, err := r.Read()
		require.NoError(t, err)
		// nothing was imported that needs the C memory, so the importer
		// runs the batch release callback right away; the batch stays usable
		_, out, br := countingStreamCounts(state)
		assert.Equal(t, [2]int{1, 1}, [2]int{out, br})
		assert.EqualValues(t, 4, got.NumRows())
		assert.Equal(t, 4, got.Column(0).NullN())
		r.(array.RecordReader).Release()
		balanced(t, nil, state)
	})
}
