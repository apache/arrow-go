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

//go:build go1.18

package exec_test

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/apache/arrow-go/v18/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArraySpanOwnsMultiBufferView(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	b := array.NewStringViewBuilder(mem)
	defer b.Release()
	first, second := strings.Repeat("a", 20000), strings.Repeat("b", 20000)
	b.Append(first)
	b.Append(second)
	input := b.NewArray()
	require.Greater(t, len(input.Data().Buffers()), 3)

	var span, discarded exec.ArraySpan
	span.TakeOwnership(input.Data())
	discarded.TakeOwnership(input.Data())
	input.Release()
	discarded.Release()

	// The remaining span owns the buffers until MakeArray transfers them.
	got := span.MakeArray().(*array.StringView)
	defer got.Release()
	assert.Equal(t, first, got.Value(0))
	assert.Equal(t, second, got.Value(1))
}

func TestBufferSpan_SetBuffer(t *testing.T) {
	type fields struct {
		Buf       []byte
		Owner     *memory.Buffer
		SelfAlloc bool
	}
	type args struct {
		buf *memory.Buffer
	}
	foo := []byte{0xde, 0xad, 0xbe, 0xef}
	own := memory.NewBufferBytes(foo)
	tests := []struct {
		name   string
		fields fields
		args   args
	}{
		{"simple", fields{SelfAlloc: true}, args{own}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &exec.BufferSpan{
				Buf:       tt.fields.Buf,
				Owner:     tt.fields.Owner,
				SelfAlloc: tt.fields.SelfAlloc,
			}
			b.SetBuffer(tt.args.buf)
			assert.Same(t, &foo[0], &b.Buf[0])
			assert.Same(t, own, b.Owner)
			assert.False(t, b.SelfAlloc)
		})
	}
}

func TestBufferSpan_WrapBuffer(t *testing.T) {
	type fields struct {
		Buf       []byte
		Owner     *memory.Buffer
		SelfAlloc bool
	}
	type args struct {
		buf *memory.Buffer
	}
	foo := []byte{0xde, 0xad, 0xbe, 0xef}
	own := memory.NewBufferBytes(foo)
	tests := []struct {
		name   string
		fields fields
		args   args
	}{
		{"simple", fields{SelfAlloc: false}, args{own}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := &exec.BufferSpan{
				Buf:       tt.fields.Buf,
				Owner:     tt.fields.Owner,
				SelfAlloc: tt.fields.SelfAlloc,
			}
			b.WrapBuffer(tt.args.buf)
			assert.Same(t, &foo[0], &b.Buf[0])
			assert.Same(t, own, b.Owner)
			assert.True(t, b.SelfAlloc)
		})
	}
}

func TestArraySpan_UpdateNullCount(t *testing.T) {
	type fields struct {
		Type     arrow.DataType
		Len      int64
		Nulls    int64
		Offset   int64
		Buffers  [3]exec.BufferSpan
		Scratch  [2]uint64
		Children []exec.ArraySpan
	}
	tests := []struct {
		name   string
		fields fields
		want   int64
	}{
		{"known", fields{Nulls: 25}, 25},
		{"unknown without validity", fields{
			Nulls: array.UnknownNullCount,
			Len:   8,
		}, 0},
		{"unknown", fields{
			Nulls:   array.UnknownNullCount,
			Len:     8, // 0b01101101
			Buffers: [3]exec.BufferSpan{{Buf: []byte{109}}, {}, {}}}, 3},
		{"unknown with offset", fields{
			Nulls:   array.UnknownNullCount,
			Len:     4,
			Offset:  2, // 0b01101101
			Buffers: [3]exec.BufferSpan{{Buf: []byte{109}}, {}, {}}}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &exec.ArraySpan{
				Type:     tt.fields.Type,
				Len:      tt.fields.Len,
				Nulls:    tt.fields.Nulls,
				Offset:   tt.fields.Offset,
				Buffers:  tt.fields.Buffers,
				Scratch:  tt.fields.Scratch,
				Children: tt.fields.Children,
			}
			if got := a.UpdateNullCount(); got != tt.want {
				t.Errorf("ArraySpan.UpdateNullCount() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestArraySpan_Dictionary(t *testing.T) {
	type fields struct {
		Type     arrow.DataType
		Len      int64
		Nulls    int64
		Offset   int64
		Buffers  [3]exec.BufferSpan
		Scratch  [2]uint64
		Children []exec.ArraySpan
	}
	children := []exec.ArraySpan{{}}
	tests := []struct {
		name   string
		fields fields
		want   *exec.ArraySpan
	}{
		{"basic", fields{Children: children}, &children[0]},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &exec.ArraySpan{
				Type:     tt.fields.Type,
				Len:      tt.fields.Len,
				Nulls:    tt.fields.Nulls,
				Offset:   tt.fields.Offset,
				Buffers:  tt.fields.Buffers,
				Scratch:  tt.fields.Scratch,
				Children: tt.fields.Children,
			}
			if got := a.Dictionary(); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("ArraySpan.Dictionary() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestArraySpan_NumBuffers(t *testing.T) {
	type fields struct {
		Type     arrow.DataType
		Len      int64
		Nulls    int64
		Offset   int64
		Buffers  [3]exec.BufferSpan
		Scratch  [2]uint64
		Children []exec.ArraySpan
	}

	tests := []struct {
		name   string
		fields fields
		want   int
	}{
		{"null", fields{Type: arrow.Null}, 1},
		{"struct", fields{Type: arrow.StructOf()}, 1},
		{"fixed size list", fields{Type: arrow.FixedSizeListOf(4, arrow.PrimitiveTypes.Int32)}, 1},
		{"run end encoded", fields{Type: arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32)}, 1},
		{"binary", fields{Type: arrow.BinaryTypes.Binary}, 3},
		{"large binary", fields{Type: arrow.BinaryTypes.LargeBinary}, 3},
		{"string", fields{Type: arrow.BinaryTypes.String}, 3},
		{"large string", fields{Type: arrow.BinaryTypes.LargeString}, 3},
		{"list view", fields{Type: arrow.ListViewOf(arrow.PrimitiveTypes.Int32)}, 3},
		{"large list view", fields{Type: arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32)}, 3},
		{"extension", fields{Type: extensions.NewUUIDType()}, 2},
		{"int32", fields{Type: arrow.PrimitiveTypes.Int32}, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &exec.ArraySpan{
				Type:     tt.fields.Type,
				Len:      tt.fields.Len,
				Nulls:    tt.fields.Nulls,
				Offset:   tt.fields.Offset,
				Buffers:  tt.fields.Buffers,
				Scratch:  tt.fields.Scratch,
				Children: tt.fields.Children,
			}
			if got := a.NumBuffers(); got != tt.want {
				t.Errorf("ArraySpan.NumBuffers() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestArraySpanFillZeroLengthRunEndEncoded(t *testing.T) {
	typ := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32)
	var span exec.ArraySpan
	exec.FillZeroLength(typ, &span)

	actual := span.MakeArray()
	defer actual.Release()
	require.NoError(t, array.ValidateFull(actual))
}

func TestArraySpan_MakeArrayPreservesListViewBuffers(t *testing.T) {
	tests := []struct {
		name  string
		build func(memory.Allocator) arrow.Array
	}{
		{"list view", func(mem memory.Allocator) arrow.Array {
			builder := array.NewListViewBuilder(mem, arrow.PrimitiveTypes.Int32)
			values := builder.ValueBuilder().(*array.Int32Builder)
			values.AppendValues([]int32{10, 11, 12}, nil)
			builder.AppendDimensions(1, 2)
			result := builder.NewArray()
			builder.Release()
			return result
		}},
		{"large list view", func(mem memory.Allocator) arrow.Array {
			builder := array.NewLargeListViewBuilder(mem, arrow.PrimitiveTypes.Int32)
			values := builder.ValueBuilder().(*array.Int32Builder)
			values.AppendValues([]int32{10, 11, 12}, nil)
			builder.AppendDimensions(1, 2)
			result := builder.NewArray()
			builder.Release()
			return result
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			input := tt.build(mem)
			defer input.Release()

			var span exec.ArraySpan
			span.SetMembers(input.Data())
			actual := span.MakeArray()
			defer actual.Release()

			assert.NoError(t, array.ValidateFull(actual))
			assert.True(t, array.Equal(input, actual), "expected: %s\ngot: %s", input, actual)
		})
	}
}

func TestArraySpan_MakeData(t *testing.T) {
	type fields struct {
		Type     arrow.DataType
		Len      int64
		Nulls    int64
		Offset   int64
		Buffers  [3]exec.BufferSpan
		Scratch  [2]uint64
		Children []exec.ArraySpan
	}

	var (
		buf1 *memory.Buffer
	)
	arrow.RegisterExtensionType(types.NewDictExtensionType())
	defer arrow.UnregisterExtensionType("dict-extension")

	tests := []struct {
		name   string
		fields func(mem memory.Allocator) fields
		want   func(mem memory.Allocator) arrow.ArrayData
	}{
		{"null type", func(mem memory.Allocator) fields {
			return fields{
				Type:  arrow.Null,
				Len:   5,
				Nulls: array.UnknownNullCount,
			}
		}, func(mem memory.Allocator) arrow.ArrayData {
			return array.NewData(arrow.Null, 5, []*memory.Buffer{nil}, nil, 5, 0)
		}},
		{"zero len", func(mem memory.Allocator) fields {
			return fields{Type: arrow.PrimitiveTypes.Int32}
		}, func(mem memory.Allocator) arrow.ArrayData {
			return array.NewData(arrow.PrimitiveTypes.Int32, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
		}},
		{"non-owning offset", func(mem memory.Allocator) fields {
			ret := fields{
				Type:   arrow.PrimitiveTypes.Int8,
				Len:    4,
				Nulls:  1,
				Offset: 1,
			}
			buf1 = memory.NewResizableBuffer(mem)
			buf1.Resize(1)
			buf1.Bytes()[0] = 109
			ret.Buffers[0].SetBuffer(buf1)
			ret.Buffers[1].SetBuffer(memory.NewBufferBytes([]byte{5, 5, 5, 5, 5}))
			return ret
		}, func(mem memory.Allocator) arrow.ArrayData {
			// created in the above func, we release after constructing
			// the NewData so the refcount is as expected
			defer buf1.Release()
			return array.NewData(arrow.PrimitiveTypes.Int8, 4,
				[]*memory.Buffer{buf1, memory.NewBufferBytes([]byte{5, 5, 5, 5, 5})}, nil, 1, 1)
		}},
		{"self-alloc", func(mem memory.Allocator) fields {
			ret := fields{
				Type: arrow.PrimitiveTypes.Int8,
				Len:  4,
			}
			buf := memory.NewResizableBuffer(mem)
			buf.Resize(1)
			ret.Buffers[0].WrapBuffer(buf)
			buf2 := memory.NewResizableBuffer(mem)
			buf2.Resize(4)
			ret.Buffers[1].WrapBuffer(buf2)
			return ret
		}, func(mem memory.Allocator) arrow.ArrayData {
			buf := memory.NewResizableBuffer(mem)
			buf.Resize(1)
			defer buf.Release()
			buf2 := memory.NewResizableBuffer(mem)
			buf2.Resize(4)
			defer buf2.Release()
			return array.NewData(arrow.PrimitiveTypes.Int8, 4, []*memory.Buffer{buf, buf2}, nil, 0, 0)
		}},
		{"with children", func(mem memory.Allocator) fields {
			ret := fields{
				Type: arrow.ListOf(arrow.PrimitiveTypes.Int8),
				Len:  1,
				Children: []exec.ArraySpan{{
					Type: arrow.PrimitiveTypes.Int8,
					Len:  4,
				}},
			}
			var offsets [8]byte
			endian.Native.PutUint32(offsets[4:], 4)
			ret.Buffers[1].SetBuffer(memory.NewBufferBytes(offsets[:]))
			buf := memory.NewResizableBuffer(mem)
			buf.Resize(4)
			buf.Bytes()[0] = 1
			buf.Bytes()[1] = 2
			buf.Bytes()[2] = 3
			buf.Bytes()[3] = 4

			ret.Children[0].Buffers[1].WrapBuffer(buf)
			return ret
		}, func(mem memory.Allocator) arrow.ArrayData {
			buf := memory.NewResizableBuffer(mem)
			buf.Resize(4)
			buf.Bytes()[0] = 1
			buf.Bytes()[1] = 2
			buf.Bytes()[2] = 3
			buf.Bytes()[3] = 4
			defer buf.Release()
			child := array.NewData(arrow.PrimitiveTypes.Int8, 4, []*memory.Buffer{nil, buf}, nil, 0, 0)
			defer child.Release()

			var offsets [8]byte
			endian.Native.PutUint32(offsets[4:], 4)

			return array.NewData(arrow.ListOf(arrow.PrimitiveTypes.Int8), 1,
				[]*memory.Buffer{nil, memory.NewBufferBytes(offsets[:])},
				[]arrow.ArrayData{child}, 0, 0)
		}},
		{"dict-extension-type", func(mem memory.Allocator) fields {
			// dict-extension-type is dict(Index: int8, Value: string)
			// so there should be an int8 in the arrayspan and
			// a child of a string arrayspan in the first index of
			// Children
			ret := fields{
				Type: types.NewDictExtensionType(),
				Len:  1,
				Children: []exec.ArraySpan{{
					Type: arrow.BinaryTypes.String,
					Len:  2,
				}},
			}

			indices := memory.NewResizableBuffer(mem)
			indices.Resize(1)
			indices.Bytes()[0] = 1
			ret.Buffers[1].WrapBuffer(indices)

			offsets := memory.NewResizableBuffer(mem)
			offsets.Resize(3 * arrow.Int32SizeBytes)
			copy(offsets.Bytes(), arrow.Int32Traits.CastToBytes([]int32{0, 5, 10}))

			values := memory.NewResizableBuffer(mem)
			values.Resize(len("HelloWorld"))
			copy(values.Bytes(), []byte("HelloWorld"))

			nulls := memory.NewResizableBuffer(mem)
			nulls.Resize(1)
			nulls.Bytes()[0] = 3
			ret.Children[0].Buffers[0].WrapBuffer(nulls)
			ret.Children[0].Buffers[1].WrapBuffer(offsets)
			ret.Children[0].Buffers[2].WrapBuffer(values)

			return ret
		}, func(mem memory.Allocator) arrow.ArrayData {
			dict, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["Hello", "World"]`))
			defer dict.Release()
			index, _, _ := array.FromJSON(mem, arrow.PrimitiveTypes.Int8, strings.NewReader(`[1]`))
			defer index.Release()

			out := array.NewData(types.NewDictExtensionType(), 1, []*memory.Buffer{nil, index.Data().Buffers()[1]}, nil, 0, 0)
			out.SetDictionary(dict.Data())
			return out
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			t.Run("MakeData", func(t *testing.T) {
				f := tt.fields(mem)
				a := &exec.ArraySpan{
					Type:     f.Type,
					Len:      f.Len,
					Nulls:    f.Nulls,
					Offset:   f.Offset,
					Buffers:  f.Buffers,
					Scratch:  f.Scratch,
					Children: f.Children,
				}
				got := a.MakeData()
				want := tt.want(mem)
				if !reflect.DeepEqual(got, want) {
					t.Errorf("ArraySpan.MakeData() = %v, want %v", got, want)
				}
				want.Release()
				got.Release()
			})

			t.Run("MakeArray", func(t *testing.T) {
				f := tt.fields(mem)
				a := &exec.ArraySpan{
					Type:     f.Type,
					Len:      f.Len,
					Nulls:    f.Nulls,
					Offset:   f.Offset,
					Buffers:  f.Buffers,
					Scratch:  f.Scratch,
					Children: f.Children,
				}
				arr := a.MakeArray()
				want := tt.want(mem)
				defer want.Release()
				exp := array.MakeFromData(want)

				assert.Truef(t, array.Equal(arr, exp), "expected: %s\ngot: %s", exp, arr)

				exp.Release()
				arr.Release()
			})
		})
	}
}

func TestArraySpan_SetSlice(t *testing.T) {
	type fields struct {
		Type     arrow.DataType
		Len      int64
		Nulls    int64
		Offset   int64
		Buffers  [3]exec.BufferSpan
		Scratch  [2]uint64
		Children []exec.ArraySpan
	}
	type args struct {
		off    int64
		length int64
	}
	tests := []struct {
		name      string
		fields    fields
		args      args
		wantNulls int64
	}{
		{"null type", fields{Type: arrow.Null}, args{5, 10}, 10},
		{"not-null type", fields{Type: arrow.PrimitiveTypes.Int8}, args{5, 10}, 0},
		{"not-null type with nulls", fields{Type: arrow.PrimitiveTypes.Int8, Nulls: -1}, args{5, 10}, array.UnknownNullCount},
		{"no nulls but a validity bitmap", fields{Type: arrow.PrimitiveTypes.Int8, Len: 16, Buffers: [3]exec.BufferSpan{{Buf: []byte{0xff, 0xff}}}}, args{5, 10}, array.UnknownNullCount},
		{"all null before the slice", fields{Type: arrow.PrimitiveTypes.Int8, Len: 16, Nulls: 16, Buffers: [3]exec.BufferSpan{{Buf: []byte{0, 0}}}}, args{5, 10}, array.UnknownNullCount},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &exec.ArraySpan{
				Type:     tt.fields.Type,
				Len:      tt.fields.Len,
				Nulls:    tt.fields.Nulls,
				Offset:   tt.fields.Offset,
				Buffers:  tt.fields.Buffers,
				Scratch:  tt.fields.Scratch,
				Children: tt.fields.Children,
			}
			a.SetSlice(tt.args.off, tt.args.length)
			assert.Equal(t, tt.args.off, a.Offset)
			assert.Equal(t, tt.args.length, a.Len)
			assert.Equal(t, tt.wantNulls, a.Nulls)
		})
	}
}

func TestArraySpan_FillFromScalar(t *testing.T) {
	var (
		expDecimalBuf [arrow.Decimal128SizeBytes]byte
		expScratch    [2]uint64
	)

	endian.Native.PutUint64(expDecimalBuf[:], 1234)
	endian.Native.PutUint32(arrow.Uint64Traits.CastToBytes(expScratch[:])[4:], 10)

	dict, _, _ := array.FromJSON(memory.DefaultAllocator, arrow.BinaryTypes.String, strings.NewReader(`["Hello", "World"]`))
	defer dict.Release()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	longView := memory.NewResizableBuffer(mem)
	longView.Resize(24)
	copy(longView.Bytes(), "long string; not inlined")
	inlineView := scalar.NewStringViewScalar("hello")
	defer inlineView.Release()
	outOfLineView := scalar.NewBinaryViewScalar(longView)
	defer outOfLineView.Release()
	longView.Release()

	tests := []struct {
		name string
		args scalar.Scalar
		exp  exec.ArraySpan
	}{
		{"string view inline",
			inlineView,
			exec.ArraySpan{
				Type:    arrow.BinaryTypes.StringView,
				Len:     1,
				Scratch: viewHeaderScratch(5, "hello"),
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x01}},
					{Buf: viewHeaderBytes(5, "hello")},
					{}},
			}},
		{"binary view out of line",
			outOfLineView,
			exec.ArraySpan{
				Type:    arrow.BinaryTypes.BinaryView,
				Len:     1,
				Scratch: viewHeaderScratch(24, "long"),
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x01}},
					{Buf: viewHeaderBytes(24, "long")},
					{Buf: longView.Bytes(), Owner: longView}},
			}},
		{"string view null",
			scalar.MakeNullScalar(arrow.BinaryTypes.StringView),
			exec.ArraySpan{
				Type:    arrow.BinaryTypes.StringView,
				Len:     1,
				Nulls:   1,
				Scratch: viewHeaderScratch(0, ""),
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x00}},
					{Buf: viewHeaderBytes(0, "")},
					{}},
			}},
		{"null-type",
			scalar.MakeNullScalar(arrow.Null),
			exec.ArraySpan{Type: arrow.Null, Len: 1, Nulls: 1}},
		{"bool valid",
			scalar.MakeScalar(true),
			exec.ArraySpan{
				Type:    arrow.FixedWidthTypes.Boolean,
				Len:     1,
				Nulls:   0,
				Buffers: [3]exec.BufferSpan{{Buf: []byte{0x01}}, {Buf: []byte{0x01}}, {}},
			}},
		{"bool valid false",
			scalar.MakeScalar(false),
			exec.ArraySpan{
				Type:    arrow.FixedWidthTypes.Boolean,
				Len:     1,
				Nulls:   0,
				Buffers: [3]exec.BufferSpan{{Buf: []byte{0x01}}, {Buf: []byte{0x00}}, {}},
			}},
		{"primitive null",
			scalar.MakeNullScalar(arrow.PrimitiveTypes.Int32),
			exec.ArraySpan{
				Type:    arrow.PrimitiveTypes.Int32,
				Len:     1,
				Nulls:   1,
				Buffers: [3]exec.BufferSpan{{Buf: []byte{0x00}}, {Buf: []byte{0, 0, 0, 0}}, {}},
			}},
		{"decimal valid",
			scalar.NewDecimal128Scalar(decimal128.FromU64(1234), &arrow.Decimal128Type{Precision: 12, Scale: 2}),
			exec.ArraySpan{
				Type:    &arrow.Decimal128Type{Precision: 12, Scale: 2},
				Len:     1,
				Nulls:   0,
				Buffers: [3]exec.BufferSpan{{Buf: []byte{0x01}}, {Buf: expDecimalBuf[:]}, {}},
			}},
		{"dictionary scalar",
			scalar.NewDictScalar(scalar.NewInt8Scalar(1), dict),
			exec.ArraySpan{
				Type:  &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String},
				Len:   1,
				Nulls: 0,
				Buffers: [3]exec.BufferSpan{{Buf: []byte{0x01}},
					{Buf: []byte{1}}, {},
				},
				Children: []exec.ArraySpan{{
					Type: arrow.BinaryTypes.String,
					Len:  2,
					Buffers: [3]exec.BufferSpan{
						{Buf: dict.NullBitmapBytes(), Owner: dict.Data().Buffers()[0]},
						{Buf: dict.Data().Buffers()[1].Bytes(), Owner: dict.Data().Buffers()[1]},
						{Buf: dict.Data().Buffers()[2].Bytes(), Owner: dict.Data().Buffers()[2]},
					},
				}},
			},
		},
		{"binary scalar",
			scalar.NewBinaryScalar(dict.Data().Buffers()[2], arrow.BinaryTypes.String),
			exec.ArraySpan{
				Type:    arrow.BinaryTypes.String,
				Len:     1,
				Nulls:   0,
				Scratch: expScratch,
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x01}},
					{Buf: arrow.Uint64Traits.CastToBytes(expScratch[:1])},
					{Buf: dict.Data().Buffers()[2].Bytes(), Owner: dict.Data().Buffers()[2]}},
			},
		},
		{"large binary",
			scalar.NewLargeStringScalarFromBuffer(dict.Data().Buffers()[2]),
			exec.ArraySpan{
				Type:    arrow.BinaryTypes.LargeString,
				Len:     1,
				Nulls:   0,
				Scratch: [2]uint64{0, 10},
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x01}},
					{Buf: arrow.Uint64Traits.CastToBytes([]uint64{0, 10})},
					{Buf: dict.Data().Buffers()[2].Bytes(), Owner: dict.Data().Buffers()[2]}},
			}},
		{"fixed size binary",
			scalar.NewFixedSizeBinaryScalar(dict.Data().Buffers()[2], &arrow.FixedSizeBinaryType{ByteWidth: 10}),
			exec.ArraySpan{
				Type: &arrow.FixedSizeBinaryType{ByteWidth: 10},
				Len:  1,
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x01}},
					{Buf: dict.Data().Buffers()[2].Bytes(), Owner: dict.Data().Buffers()[2]}, {},
				},
			}},
		{"map scalar null value",
			scalar.MakeNullScalar(arrow.MapOf(arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String)),
			exec.ArraySpan{
				Type:  arrow.MapOf(arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String),
				Len:   1,
				Nulls: 1,
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0}},
					{Buf: []byte{0, 0, 0, 0, 0, 0, 0, 0}},
					{},
				},
				Children: []exec.ArraySpan{{
					Type: arrow.StructOf(arrow.Field{Name: "key", Type: arrow.PrimitiveTypes.Int8},
						arrow.Field{Name: "value", Type: arrow.BinaryTypes.String, Nullable: true}),
					Len:   0,
					Nulls: 0,
					Buffers: [3]exec.BufferSpan{
						{Buf: []byte{}}, {}, {},
					},
					Children: []exec.ArraySpan{
						{
							Type: arrow.PrimitiveTypes.Int8,
							Buffers: [3]exec.BufferSpan{
								{Buf: []byte{}}, {Buf: []byte{}}, {},
							},
						},
						{
							Type: arrow.BinaryTypes.String,
							Buffers: [3]exec.BufferSpan{
								{Buf: []byte{}}, {Buf: []byte{}}, {Buf: []byte{}},
							},
						},
					},
				}},
			}},
		{"list scalar",
			scalar.NewListScalarData(dict.Data()),
			exec.ArraySpan{
				Type: arrow.ListOf(arrow.BinaryTypes.String),
				Len:  1,
				Scratch: [2]uint64{
					*(*uint64)(unsafe.Pointer(&[]int32{0, 2}[0])),
					0,
				},
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x1}},
					{Buf: arrow.Int32Traits.CastToBytes([]int32{0, 2})},
				},
				Children: []exec.ArraySpan{{
					Type: arrow.BinaryTypes.String,
					Len:  2,
					Buffers: [3]exec.BufferSpan{
						{Buf: dict.NullBitmapBytes(), Owner: dict.Data().Buffers()[0]},
						{Buf: dict.Data().Buffers()[1].Bytes(), Owner: dict.Data().Buffers()[1]},
						{Buf: dict.Data().Buffers()[2].Bytes(), Owner: dict.Data().Buffers()[2]},
					},
				}},
			},
		},
		{"large list scalar",
			scalar.NewLargeListScalarData(dict.Data()),
			exec.ArraySpan{
				Type:    arrow.LargeListOf(arrow.BinaryTypes.String),
				Len:     1,
				Scratch: [2]uint64{0, 2},
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x1}},
					{Buf: arrow.Int64Traits.CastToBytes([]int64{0, 2})},
				},
				Children: []exec.ArraySpan{{
					Type: arrow.BinaryTypes.String,
					Len:  2,
					Buffers: [3]exec.BufferSpan{
						{Buf: dict.NullBitmapBytes(), Owner: dict.Data().Buffers()[0]},
						{Buf: dict.Data().Buffers()[1].Bytes(), Owner: dict.Data().Buffers()[1]},
						{Buf: dict.Data().Buffers()[2].Bytes(), Owner: dict.Data().Buffers()[2]},
					},
				}},
			},
		},
		{"fixed size list",
			scalar.NewFixedSizeListScalar(dict),
			exec.ArraySpan{
				Type: arrow.FixedSizeListOf(2, arrow.BinaryTypes.String),
				Len:  1,
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x1}},
					{}, {},
				},
				Children: []exec.ArraySpan{{
					Type: arrow.BinaryTypes.String,
					Len:  2,
					Buffers: [3]exec.BufferSpan{
						{Buf: dict.NullBitmapBytes(), Owner: dict.Data().Buffers()[0]},
						{Buf: dict.Data().Buffers()[1].Bytes(), Owner: dict.Data().Buffers()[1]},
						{Buf: dict.Data().Buffers()[2].Bytes(), Owner: dict.Data().Buffers()[2]},
					},
				}},
			},
		},
		{"struct scalar",
			func() scalar.Scalar {
				s, _ := scalar.NewStructScalarWithNames([]scalar.Scalar{
					scalar.MakeScalar(int32(5)), scalar.MakeScalar(uint8(10)),
				}, []string{"int32", "uint8"})
				return s
			}(),
			exec.ArraySpan{
				Type: arrow.StructOf(
					arrow.Field{Name: "int32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
					arrow.Field{Name: "uint8", Type: arrow.PrimitiveTypes.Uint8, Nullable: true}),
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x1}}, {}, {},
				},
				Len: 1,
				Children: []exec.ArraySpan{
					{
						Type: arrow.PrimitiveTypes.Int32,
						Len:  1,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{0x1}},
							{Buf: arrow.Int32Traits.CastToBytes([]int32{5})},
							{},
						},
					},
					{
						Type: arrow.PrimitiveTypes.Uint8,
						Len:  1,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{0x1}},
							{Buf: []byte{10}},
							{},
						},
					},
				},
			},
		},
		{"dense union scalar",
			func() scalar.Scalar {
				dt := arrow.UnionOf(arrow.DenseMode, []arrow.Field{
					{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
					{Name: "number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
					{Name: "other_number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
				}, []arrow.UnionTypeCode{3, 42, 43})
				return scalar.NewDenseUnionScalar(scalar.MakeScalar(uint64(25)), 42, dt.(*arrow.DenseUnionType))
			}(),
			exec.ArraySpan{
				Type: arrow.UnionOf(arrow.DenseMode, []arrow.Field{
					{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
					{Name: "number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
					{Name: "other_number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
				}, []arrow.UnionTypeCode{3, 42, 43}),
				Len:     1,
				Scratch: [2]uint64{42, 1},
				Buffers: [3]exec.BufferSpan{{},
					{Buf: []byte{42}}, {Buf: arrow.Int32Traits.CastToBytes([]int32{0, 1})},
				},
				Children: []exec.ArraySpan{
					{
						Type: arrow.BinaryTypes.String,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{}}, {Buf: []byte{}}, {Buf: []byte{}},
						},
					},
					{
						Type: arrow.PrimitiveTypes.Uint64,
						Len:  1,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{0x1}},
							{Buf: arrow.Uint64Traits.CastToBytes([]uint64{25})},
							{},
						},
					},
					{
						Type: arrow.PrimitiveTypes.Uint64,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{}}, {Buf: []byte{}}, {},
						},
					},
				},
			},
		},
		{"sparse union",
			func() scalar.Scalar {
				dt := arrow.UnionOf(arrow.SparseMode, []arrow.Field{
					{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
					{Name: "number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
					{Name: "other_number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
				}, []arrow.UnionTypeCode{3, 42, 43})
				return scalar.NewSparseUnionScalarFromValue(scalar.MakeScalar(uint64(25)), 1, dt.(*arrow.SparseUnionType))
			}(),
			exec.ArraySpan{
				Type: arrow.UnionOf(arrow.SparseMode, []arrow.Field{
					{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
					{Name: "number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
					{Name: "other_number", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
				}, []arrow.UnionTypeCode{3, 42, 43}),
				Len:     1,
				Scratch: [2]uint64{42, 0},
				Buffers: [3]exec.BufferSpan{{},
					{Buf: []byte{42}}, {},
				},
				Children: []exec.ArraySpan{
					{
						Type:  arrow.BinaryTypes.String,
						Len:   1,
						Nulls: 1,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{0x0}},
							{Buf: []byte{0, 0, 0, 0, 0, 0, 0, 0}},
							{},
						},
					},
					{
						Type: arrow.PrimitiveTypes.Uint64,
						Len:  1,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{0x1}},
							{Buf: arrow.Uint64Traits.CastToBytes([]uint64{25})},
							{},
						},
					},
					{
						Type:  arrow.PrimitiveTypes.Uint64,
						Len:   1,
						Nulls: 1,
						Buffers: [3]exec.BufferSpan{
							{Buf: []byte{0x0}}, {Buf: []byte{0, 0, 0, 0, 0, 0, 0, 0}}, {},
						},
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &exec.ArraySpan{
				Nulls:   array.UnknownNullCount,
				Buffers: [3]exec.BufferSpan{{SelfAlloc: true, Owner: &memory.Buffer{}}, {SelfAlloc: true, Owner: &memory.Buffer{}}, {}},
			}
			a.FillFromScalar(tt.args)
			assert.Equal(t, tt.exp, *a)
		})
	}
}

// viewHeaderBytes returns the 16-byte view header for a value of the given
// size whose inline bytes or 4-byte prefix are data, with buffer index and
// offset 0.
func viewHeaderBytes(size int, data string) []byte {
	raw := make([]byte, arrow.ViewHeaderSizeBytes)
	endian.Native.PutUint32(raw, uint32(size))
	copy(raw[4:], data)
	return raw
}

func viewHeaderScratch(size int, data string) [2]uint64 {
	raw := viewHeaderBytes(size, data)
	return [2]uint64{endian.Native.Uint64(raw[:8]), endian.Native.Uint64(raw[8:])}
}

func TestArraySpan_FillFromScalarViewOverwritesSpan(t *testing.T) {
	long := scalar.NewLargeStringScalar("long string; not inlined")
	defer long.Release()
	longView := scalar.NewStringViewScalar("long string; not inlined")
	defer longView.Release()
	short := scalar.NewStringViewScalar("hi")
	defer short.Release()

	for _, previous := range []scalar.Scalar{long, longView} {
		t.Run(previous.DataType().String(), func(t *testing.T) {
			var span exec.ArraySpan
			span.FillFromScalar(previous)
			span.FillFromScalar(short)
			assert.Equal(t, exec.ArraySpan{
				Type:    arrow.BinaryTypes.StringView,
				Len:     1,
				Scratch: viewHeaderScratch(2, "hi"),
				Buffers: [3]exec.BufferSpan{
					{Buf: []byte{0x01}},
					{Buf: viewHeaderBytes(2, "hi")},
					{}},
			}, span)

			out := span.MakeArray()
			defer out.Release()
			require.NoError(t, array.ValidateFull(out))
			assert.Equal(t, "hi", out.(*array.StringView).Value(0))
		})
	}
}

func TestArraySpan_FillFromScalarListViewOverwritesScratch(t *testing.T) {
	longView := scalar.NewStringViewScalar("long string; not inlined")
	defer longView.Release()
	values, _, err := array.FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2]`))
	require.NoError(t, err)
	defer values.Release()

	for _, list := range []scalar.Scalar{scalar.NewListViewScalar(values), scalar.NewLargeListViewScalar(values)} {
		t.Run(list.DataType().String(), func(t *testing.T) {
			defer list.(scalar.Releasable).Release()
			var span exec.ArraySpan
			span.FillFromScalar(longView)
			span.FillFromScalar(list)

			out := span.MakeArray()
			defer out.Release()
			require.NoError(t, array.ValidateFull(out))
			assert.Truef(t, array.Equal(out.(array.VarLenListLike).ListValues(), values), "got %s", out)
			start, end := out.(array.VarLenListLike).ValueOffsets(0)
			assert.Equal(t, [2]int64{0, 2}, [2]int64{start, end})
		})
	}
}

func TestArraySpan_FillFromScalarListViewSizeLimit(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("lists above the list view size limit require 64-bit lengths")
	}
	size := int(math.MaxInt32)
	atLimit := array.NewNull(size)
	defer atLimit.Release()
	oversize := array.NewNull(size + 1)
	defer oversize.Release()

	var span exec.ArraySpan
	listView := scalar.NewListViewScalar(oversize)
	defer listView.Release()
	want := fmt.Sprintf("invalid: %s value of %d elements exceeds the list view size limit", listView.DataType(), size+1)
	assert.PanicsWithError(t, want, func() { span.FillFromScalar(listView) })

	sizeOf := func(sc scalar.Scalar) int64 {
		span.FillFromScalar(sc)
		if sc.DataType().ID() == arrow.LIST_VIEW {
			return int64(arrow.Int32Traits.CastFromBytes(span.Buffers[2].Buf)[0])
		}
		return arrow.Int64Traits.CastFromBytes(span.Buffers[2].Buf)[0]
	}
	atLimitView := scalar.NewListViewScalar(atLimit)
	defer atLimitView.Release()
	assert.Equal(t, int64(size), sizeOf(atLimitView))
	large := scalar.NewLargeListViewScalar(oversize)
	defer large.Release()
	assert.Equal(t, int64(size+1), sizeOf(large))
}

func TestArraySpan_MakeDataNilEmptyDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	emptyData := array.NewData(dt, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer emptyData.Release()

	var span exec.ArraySpan
	span.SetMembers(emptyData)
	out := span.MakeArray()
	defer out.Release()
	require.NoError(t, array.ValidateFull(out))
	assert.Zero(t, out.Len())
	assert.Nil(t, out.(*array.Dictionary).Dictionary())

	// Reusing a span from a populated dictionary to an empty nil-dictionary must clear the stale child.
	populated, err := array.DictArrayFromJSON(mem, dt, `[0]`, `["a"]`)
	require.NoError(t, err)
	defer populated.Release()

	span.SetMembers(populated.Data())
	span.SetMembers(emptyData)
	reused := span.MakeArray()
	defer reused.Release()
	require.NoError(t, array.ValidateFull(reused))
	assert.Nil(t, reused.(*array.Dictionary).Dictionary())

	// Rebinding an owned span (TakeOwnership -> empty nil-dictionary) must release prior owned buffers and child.
	var ownedSpan exec.ArraySpan
	ownedSpan.TakeOwnership(populated.Data())
	ownedSpan.TakeOwnership(emptyData)
	reusedOwned := ownedSpan.MakeArray()
	defer reusedOwned.Release()
	require.NoError(t, array.ValidateFull(reusedOwned))
	assert.Nil(t, reusedOwned.(*array.Dictionary).Dictionary())

	t.Run("release_after_make_data_with_owned_child", func(t *testing.T) {
		nestedMem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer nestedMem.AssertSize(t, 0)

		parentBuf := memory.NewResizableBuffer(nestedMem)
		parentBuf.Resize(1)
		parentBuf.Bytes()[0] = 1
		childBuf := memory.NewResizableBuffer(nestedMem)
		childBuf.Resize(4)

		structType := arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
		owned := exec.ArraySpan{
			Type:     structType,
			Len:      1,
			Children: []exec.ArraySpan{{Type: arrow.PrimitiveTypes.Int32, Len: 1}},
		}
		owned.Buffers[0].WrapBuffer(parentBuf)
		owned.Children[0].Buffers[1].WrapBuffer(childBuf)

		allocBefore := nestedMem.CurrentAlloc()
		require.Greater(t, allocBefore, 0)

		made := owned.MakeData()
		assert.Nil(t, owned.Buffers[0].Buf)
		assert.Nil(t, owned.Children[0].Buffers[1].Buf)

		// Repeated Release after MakeData must not prematurely free parent or child buffers.
		owned.Release()
		owned.Release()
		assert.Equal(t, allocBefore, nestedMem.CurrentAlloc())

		made.Release()
	})

	t.Run("release_frees_owned_child_buffers", func(t *testing.T) {
		nestedMem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer nestedMem.AssertSize(t, 0)

		parentBuf := memory.NewResizableBuffer(nestedMem)
		parentBuf.Resize(1)
		childBuf := memory.NewResizableBuffer(nestedMem)
		childBuf.Resize(4)

		structType := arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
		owned := exec.ArraySpan{
			Type:     structType,
			Len:      1,
			Children: []exec.ArraySpan{{Type: arrow.PrimitiveTypes.Int32, Len: 1}},
		}
		owned.Buffers[0].WrapBuffer(parentBuf)
		owned.Children[0].Buffers[1].WrapBuffer(childBuf)

		owned.Release()
		assert.Nil(t, owned.Buffers[0].Buf)
		assert.Nil(t, owned.Children[0].Buffers[1].Buf)
		assert.Zero(t, nestedMem.CurrentAlloc())
		owned.Release()
	})
}

func TestArraySpan_FillFromScalarRoundTripsViews(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sv, bv := arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView
	jsonType, err := extensions.NewJSONType(sv)
	require.NoError(t, err)

	fromJSON := func(t *testing.T, dt arrow.DataType, data string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(data))
		require.NoError(t, err)
		return arr
	}

	tests := []struct {
		name  string
		build func(t *testing.T) arrow.Array
	}{
		{"string_view", func(t *testing.T) arrow.Array {
			return fromJSON(t, sv, `["", "hello", "twelve bytes", "thirteen byte", null]`)
		}},
		{"binary_view", func(t *testing.T) arrow.Array {
			return fromJSON(t, bv, `["", "aGk=", "dGhpcyBpcyBieXRlcyBiZXlvbmQgdHdlbHZlIGNoYXJz", null]`)
		}},
		{"struct<string_view, binary_view>", func(t *testing.T) arrow.Array {
			return fromJSON(t, arrow.StructOf(
				arrow.Field{Name: "sv", Type: sv, Nullable: true},
				arrow.Field{Name: "bv", Type: bv, Nullable: true},
			), `[{"sv": "a", "bv": "dGhpcyBpcyBieXRlcyBiZXlvbmQgdHdlbHZlIGNoYXJz"}, null, {"sv": "long string; not inlined", "bv": null}]`)
		}},
		{"dense_union<string_view, int32>", func(t *testing.T) arrow.Array {
			return fromJSON(t, arrow.DenseUnionOf([]arrow.Field{
				{Name: "sv", Type: sv, Nullable: true},
				{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			}, []arrow.UnionTypeCode{0, 1}), `[[0, "a"], [1, 5], [0, null], [0, "long string; not inlined"], [0, ""]]`)
		}},
		{"extension<string_view>", func(t *testing.T) arrow.Array {
			storage := fromJSON(t, sv, `["1", "{\"key\": \"long string; not inlined\"}", null]`)
			defer storage.Release()
			return array.NewExtensionArrayWithStorage(jsonType, storage)
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			arr := tc.build(t)
			defer arr.Release()

			var span exec.ArraySpan
			for i := 0; i < arr.Len(); i++ {
				sc, err := scalar.GetScalar(arr, i)
				require.NoError(t, err, "index %d", i)

				span.FillFromScalar(sc)
				out := span.MakeArray()
				require.NoError(t, array.ValidateFull(out), "index %d", i)
				// Concatenate does not support dense unions.
				if arr.DataType().ID() != arrow.DENSE_UNION {
					concatenated, err := array.Concatenate([]arrow.Array{out, out, arr}, mem)
					require.NoError(t, err, "index %d", i)
					require.NoError(t, array.ValidateFull(concatenated), "index %d", i)
					concatenated.Release()
				}
				expected := array.NewSlice(arr, int64(i), int64(i+1))
				assert.Truef(t, array.Equal(expected, out), "index %d: expected %s, got %s", i, expected, out)

				roundTripped, err := scalar.GetScalar(out, 0)
				require.NoError(t, err, "index %d", i)
				assert.Truef(t, scalar.Equals(sc, roundTripped), "index %d: expected %s, got %s", i, sc, roundTripped)

				for _, s := range []scalar.Scalar{sc, roundTripped} {
					if r, ok := s.(scalar.Releasable); ok {
						r.Release()
					}
				}
				expected.Release()
				out.Release()
			}
		})
	}
}

func TestArraySpan_SetMembersPreservesMultiBufferViews(t *testing.T) {
	for _, dt := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView} {
		t.Run(dt.Name(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			b := array.NewBuilder(mem, dt)
			defer b.Release()
			appendString := b.(interface{ AppendString(string) }).AppendString
			appendString(strings.Repeat("a", 20000))
			b.AppendNull()
			appendString("inline")
			appendString(strings.Repeat("b", 20000))
			appendString(strings.Repeat("c", 20000))
			input := b.NewArray()
			defer input.Release()
			slice := array.NewSlice(input, 1, 5)
			defer slice.Release()
			var span exec.ArraySpan
			for _, values := range []arrow.Array{input, slice} {
				bufs := values.Data().Buffers()
				require.Greater(t, len(bufs), 3)
				span.SetMembers(values.Data())
				require.Equal(t, len(bufs), span.NumBuffers())
				got := span.MakeArray()
				defer got.Release()
				require.Len(t, got.Data().Buffers(), len(bufs))
				for i, buf := range bufs {
					assert.Same(t, buf, span.GetBuffer(i))
					assert.Same(t, buf, got.Data().Buffers()[i])
				}
				assert.True(t, array.Equal(values, got))
				span.Release()
			}

			// A subsequent inline-only chunk must not inherit any data buffers.
			appendString("short")
			inline := b.NewArray()
			defer inline.Release()
			span.SetMembers(inline.Data())
			out := span.MakeData()
			defer out.Release()
			assert.Len(t, out.Buffers(), 2)
		})
	}
}

func TestArraySpan_MakeDataInlineOnlyViews(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView} {
		t.Run(dt.String(), func(t *testing.T) {
			inline, _, err := array.FromJSON(mem, dt, strings.NewReader(`["", "aGk=", null]`))
			require.NoError(t, err)
			defer inline.Release()
			mixed, _, err := array.FromJSON(mem, dt, strings.NewReader(`["aGk=", "dGhpcyBpcyBieXRlcyBiZXlvbmQgdHdlbHZlIGNoYXJz"]`))
			require.NoError(t, err)
			defer mixed.Release()

			var span exec.ArraySpan
			span.SetMembers(inline.Data())
			out := span.MakeArray()
			defer out.Release()
			require.NoError(t, array.ValidateFull(out))
			assert.Truef(t, array.Equal(inline, out), "expected %s, got %s", inline, out)

			concatenated, err := array.Concatenate([]arrow.Array{out, mixed, out}, mem)
			require.NoError(t, err)
			defer concatenated.Release()
			require.NoError(t, array.ValidateFull(concatenated))
			assert.Equal(t, 8, concatenated.Len())
		})
	}
}
