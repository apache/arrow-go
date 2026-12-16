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

package compute_test

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newCastBufferTestInput(mem memory.Allocator, dt arrow.DataType, values []string, valid []bool) arrow.Array {
	b := array.NewBuilder(mem, dt)
	defer b.Release()
	for i, v := range values {
		if valid != nil && !valid[i] {
			b.AppendNull()
			continue
		}
		switch bb := b.(type) {
		case *array.BinaryBuilder:
			bb.Append([]byte(v))
		case *array.StringBuilder:
			bb.Append(v)
		case *array.LargeStringBuilder:
			bb.Append(v)
		case *array.FixedSizeBinaryBuilder:
			bb.Append([]byte(v))
		case *array.BinaryViewBuilder:
			bb.Append([]byte(v))
		case *array.StringViewBuilder:
			bb.Append(v)
		default:
			panic("unexpected binary-like builder")
		}
	}
	return b.NewArray()
}

func castBufferTestValue(a arrow.Array, i int) string {
	switch v := a.(type) {
	case *array.Binary:
		return string(v.Value(i))
	case *array.LargeBinary:
		return string(v.Value(i))
	case *array.String:
		return v.Value(i)
	case *array.LargeString:
		return v.Value(i)
	case *array.BinaryView:
		return string(v.Value(i))
	case *array.StringView:
		return v.Value(i)
	case *array.FixedSizeBinary:
		return string(v.Value(i))
	default:
		panic("unexpected binary-like array")
	}
}

func assertCastBufferContents(t *testing.T, expected, got arrow.Array) {
	t.Helper()
	if got.Len() != expected.Len() || got.NullN() != expected.NullN() {
		t.Fatalf("length/null count mismatch: got (%d, %d), want (%d, %d)",
			got.Len(), got.NullN(), expected.Len(), expected.NullN())
	}
	if v, ok := got.(interface{ ValidateFull() error }); ok {
		if err := v.ValidateFull(); err != nil {
			t.Fatalf("invalid cast output: %v", err)
		}
	}
	for i := 0; i < expected.Len(); i++ {
		if got.IsNull(i) != expected.IsNull(i) {
			t.Fatalf("null mismatch at %d", i)
		}
		if !expected.IsNull(i) && castBufferTestValue(got, i) != castBufferTestValue(expected, i) {
			t.Fatalf("value mismatch at %d: got %q want %q",
				i, castBufferTestValue(got, i), castBufferTestValue(expected, i))
		}
	}
}

func TestCastBinaryLikeViewRoundTrip(t *testing.T) {
	values := []string{"slice-prefix", "", "a", "123456789012", "1234567890123",
		strings.Repeat("hello", 16), "héllo 🌍", strings.Repeat("data", 32), "tail"}
	validity := []struct {
		name  string
		valid []bool
	}{
		{"all-valid", []bool{true, true, true, true, true, true, true, true, true}},
		{"mixed", []bool{true, false, true, true, false, true, false, true, true}},
		{"all-null", []bool{false, false, false, false, false, false, false, false, false}},
	}
	physicalTypes := []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString,
	}
	viewTypes := []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView}

	for _, dt := range physicalTypes {
		for _, validityCase := range validity {
			t.Run(dt.String()+"/"+validityCase.name, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				input := newCastBufferTestInput(mem, dt, values, validityCase.valid)
				defer input.Release()
				// Non-zero offsets exercise both sliced input data and bitmap alignment.
				sliced := array.NewSlice(input, 1, int64(input.Len()-1))
				defer sliced.Release()

				for _, viewType := range viewTypes {
					t.Run(viewType.String(), func(t *testing.T) {
						view, err := compute.CastArray(ctx, sliced, compute.SafeCastOptions(viewType))
						if err != nil {
							t.Fatal(err)
						}
						defer view.Release()
						assertCastBufferContents(t, sliced, view)
						if len(view.Data().Buffers()) > 3 {
							t.Fatalf("view uses %d buffers, expected at most 3", len(view.Data().Buffers()))
						}

						for _, targetType := range physicalTypes {
							t.Run(targetType.String(), func(t *testing.T) {
								got, err := compute.CastArray(ctx, view, compute.SafeCastOptions(targetType))
								if err != nil {
									t.Fatal(err)
								}
								defer got.Release()
								assertCastBufferContents(t, sliced, got)
								if arrow.TypeEqual(targetType, dt) && !array.Equal(sliced, got) {
									t.Fatal("round-trip changed the input array")
								}
							})
						}
					})
				}
			})
		}
	}
}

func TestCastFixedSizeBinaryToView(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	b := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 16})
	b.Append([]byte("abcdefghijklmnop"))
	b.AppendNull()
	b.Append([]byte("1234567890abcdef"))
	b.Append([]byte("16-bytes-of-data"))
	input := b.NewArray()
	b.Release()
	defer input.Release()

	for _, viewType := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
		view, err := compute.CastArray(ctx, input, compute.SafeCastOptions(viewType))
		if err != nil {
			t.Fatal(err)
		}
		assertCastBufferContents(t, input, view)
		view.Release()
	}
}

// dirtyAllocator hands out memory filled with set bits, like an allocator
// that does not zero its buffers.
type dirtyAllocator struct{ memory.Allocator }

func (a dirtyAllocator) Allocate(size int) []byte {
	buf := a.Allocator.Allocate(size)
	for i := range buf {
		buf[i] = 0xff
	}
	return buf
}

func (a dirtyAllocator) Reallocate(size int, b []byte) []byte {
	oldLen := len(b)
	buf := a.Allocator.Reallocate(size, b)
	for i := oldLen; i < len(buf); i++ {
		buf[i] = 0xff
	}
	return buf
}

// TestCastBinaryViewValidityPadding checks that the bits past the array length
// in the last byte of the validity bitmap are zero, even when the allocator
// does not zero its memory.
func TestCastBinaryViewValidityPadding(t *testing.T) {
	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)
	mem := dirtyAllocator{checked}
	ctx := compute.WithAllocator(context.Background(), mem)

	// 3 values, so bits 3 to 7 of the bitmap's only byte are padding.
	values, valid := []string{"a", "", strings.Repeat("long", 8)}, []bool{true, false, true}
	for _, tc := range []struct{ from, to arrow.DataType }{
		{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView},
		{arrow.BinaryTypes.StringView, arrow.BinaryTypes.String},
	} {
		t.Run(tc.from.String()+"->"+tc.to.String(), func(t *testing.T) {
			input := newCastBufferTestInput(memory.DefaultAllocator, tc.from, values, valid)
			defer input.Release()
			got, err := compute.CastArray(ctx, input, compute.SafeCastOptions(tc.to))
			if err != nil {
				t.Fatal(err)
			}
			defer got.Release()
			assertCastBufferContents(t, input, got)
			if padding := got.Data().Buffers()[0].Bytes()[0] >> 3; padding != 0 {
				t.Fatalf("validity padding bits are %05b, want 0", padding)
			}
		})
	}
}

func rootBuffer(b *memory.Buffer) *memory.Buffer {
	for b != nil && b.Parent() != nil {
		b = b.Parent()
	}
	return b
}

func valuesDataBuffer(a arrow.Array) *memory.Buffer {
	if a.DataType().ID() == arrow.FIXED_SIZE_BINARY {
		return a.Data().Buffers()[1]
	}
	return a.Data().Buffers()[2]
}

func TestCastBinaryToViewZeroCopy(t *testing.T) {
	fsb16 := &arrow.FixedSizeBinaryType{ByteWidth: 16}
	varVals := []string{"prefix-0123456789", "short", "out-of-line-value-1", "out-of-line-value-2"}
	fsbVals := []string{"0000000000000000", "1111111111111111", "2222222222222222", "3333333333333333"}

	cases := []struct {
		from   arrow.DataType
		to     arrow.DataType
		values []string
	}{
		{arrow.BinaryTypes.Binary, arrow.BinaryTypes.BinaryView, varVals},
		{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, varVals},
		{arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.StringView, varVals},
		{arrow.BinaryTypes.LargeString, arrow.BinaryTypes.BinaryView, varVals},
		{fsb16, arrow.BinaryTypes.StringView, fsbVals},
	}

	for _, tc := range cases {
		for _, sliced := range []bool{false, true} {
			name := tc.from.String() + "->" + tc.to.String()
			if sliced {
				name += "/sliced"
			}
			t.Run(name, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				valid := []bool{true, false, true, true}
				in := newCastBufferTestInput(mem, tc.from, tc.values, valid)
				target := in
				if sliced {
					target = array.NewSlice(in, 1, int64(in.Len()))
				}
				inBuf := rootBuffer(valuesDataBuffer(target))

				out, err := compute.CastArray(ctx, target, compute.SafeCastOptions(tc.to))
				require.NoError(t, err)
				defer out.Release()

				require.Len(t, out.Data().Buffers(), 3)
				assert.Same(t, inBuf, rootBuffer(out.Data().Buffers()[2]))

				// Release inputs before reading output to verify buffer ownership.
				if sliced {
					target.Release()
				}
				in.Release()

				require.NoError(t, out.(interface{ ValidateFull() error }).ValidateFull())
				start := 0
				if sliced {
					start = 1
				}
				require.Equal(t, len(tc.values)-start, out.Len())
				for i := start; i < len(tc.values); i++ {
					if !valid[i] {
						assert.True(t, out.IsNull(i-start))
					} else {
						assert.False(t, out.IsNull(i-start))
						assert.Equal(t, tc.values[i], castBufferTestValue(out, i-start))
					}
				}
			})
		}
	}
}

func TestCastBinaryToViewNoDataBuffer(t *testing.T) {
	fsb8 := &arrow.FixedSizeBinaryType{ByteWidth: 8}
	fsb16 := &arrow.FixedSizeBinaryType{ByteWidth: 16}

	cases := []struct {
		name   string
		dt     arrow.DataType
		values []string
		valid  []bool
	}{
		{"binary/inline", arrow.BinaryTypes.Binary, []string{"", "a", "123456789012"}, []bool{true, true, true}},
		{"string/all-null", arrow.BinaryTypes.String, []string{"", ""}, []bool{false, false}},
		{"string/empty", arrow.BinaryTypes.String, nil, nil},
		{"large_binary/inline", arrow.BinaryTypes.LargeBinary, []string{"tiny", "123456789012"}, []bool{true, true}},
		{"large_string/all-null", arrow.BinaryTypes.LargeString, []string{"", ""}, []bool{false, false}},
		{"fsb8/inline", fsb8, []string{"12345678", "abcdefgh"}, []bool{true, true}},
		{"fsb16/all-null", fsb16, []string{"0123456789abcdef"}, []bool{false}},
		{"fsb16/empty", fsb16, nil, nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			in := newCastBufferTestInput(mem, tc.dt, tc.values, tc.valid)
			defer in.Release()

			out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
			require.NoError(t, err)
			defer out.Release()

			assert.Len(t, out.Data().Buffers(), 2)
			assertCastBufferContents(t, in, out)
		})
	}
}

func TestCastBinaryCorruptOffsetsReturnError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	for _, tc := range []struct {
		name    string
		offsets []int32
	}{
		{"oob-end", []int32{0, 100}},
		{"negative", []int32{-1, 2}},
		{"decreasing", []int32{3, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes(tc.offsets)...))
			valBuf := memory.NewBufferBytes([]byte("abcd"))
			data := array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{nil, offBuf, valBuf}, nil, 0, 0)
			defer data.Release()

			_, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: data}, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}

	t.Run("dict-truncated-offset-buffer", func(t *testing.T) {
		// Truncated int64 offset buffer (only 8 bytes for len=2, needs 24 bytes).
		shortOffBuf := memory.NewBufferBytes(make([]byte, 8))
		valBuf := memory.NewBufferBytes([]byte("abcd"))
		badDictData := array.NewData(arrow.BinaryTypes.LargeBinary, 2, []*memory.Buffer{nil, shortOffBuf, valBuf}, nil, 0, 0)
		defer badDictData.Release()

		idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0})...))
		dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.LargeBinary}
		dData := array.NewDataWithDictionary(dt, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, badDictData)
		defer dData.Release()
		dictArr := array.NewDictionaryData(dData)
		defer dictArr.Release()

		_, err := compute.CastArray(ctx, dictArr, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	})
}

func makeDictArray(mem memory.Allocator, idxType arrow.DataType, dict arrow.Array, indices []int64, valid []bool) *array.Dictionary {
	ib := array.NewBuilder(mem, idxType)
	defer ib.Release()
	for i, v := range indices {
		if valid != nil && !valid[i] {
			ib.AppendNull()
			continue
		}
		switch b := ib.(type) {
		case *array.Int8Builder:
			b.Append(int8(v))
		case *array.Uint8Builder:
			b.Append(uint8(v))
		case *array.Int16Builder:
			b.Append(int16(v))
		case *array.Uint16Builder:
			b.Append(uint16(v))
		case *array.Int32Builder:
			b.Append(int32(v))
		case *array.Uint32Builder:
			b.Append(uint32(v))
		case *array.Int64Builder:
			b.Append(v)
		case *array.Uint64Builder:
			b.Append(uint64(v))
		default:
			panic("unexpected index type")
		}
	}
	idxArr := ib.NewArray()
	defer idxArr.Release()

	dt := &arrow.DictionaryType{IndexType: idxType, ValueType: dict.DataType()}
	return array.NewDictionaryArray(dt, idxArr, dict)
}

func TestCastDictToViewZeroCopy(t *testing.T) {
	fsb16 := &arrow.FixedSizeBinaryType{ByteWidth: 16}
	varVals := []string{"skip-01234567890", "short", "", "long-dict-entry-01", "long-dict-entry-02"}
	fsbVals := []string{"0000000000000000", "1111111111111111", "2222222222222222", "3333333333333333", "4444444444444444"}
	dictValid := []bool{true, true, false, true, true}

	cases := []struct {
		from   arrow.DataType
		to     arrow.DataType
		values []string
	}{
		{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView, varVals},
		{arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView, varVals},
		{arrow.BinaryTypes.Binary, arrow.BinaryTypes.StringView, varVals},
		{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, varVals},
		{arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView, varVals},
		{arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView, varVals},
		{fsb16, arrow.BinaryTypes.StringView, fsbVals},
	}

	for _, tc := range cases {
		t.Run(tc.from.String()+"->"+tc.to.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			fullDict := newCastBufferTestInput(mem, tc.from, tc.values, dictValid)
			slicedDict := array.NewSlice(fullDict, 1, int64(fullDict.Len()))
			dictBuf := rootBuffer(valuesDataBuffer(slicedDict))

			fullDictArr := makeDictArray(mem, arrow.PrimitiveTypes.Int32, slicedDict,
				[]int64{0, 2, 1, 3, 0, 2}, []bool{true, true, true, false, true, true})
			slicedDictArr := array.NewSlice(fullDictArr, 1, int64(fullDictArr.Len()))

			out, err := compute.CastArray(ctx, slicedDictArr, compute.SafeCastOptions(tc.to))
			require.NoError(t, err)
			defer out.Release()

			require.Len(t, out.Data().Buffers(), 3)
			assert.Same(t, dictBuf, rootBuffer(out.Data().Buffers()[2]))

			slicedDictArr.Release()
			fullDictArr.Release()
			slicedDict.Release()
			fullDict.Release()

			require.NoError(t, out.(interface{ ValidateFull() error }).ValidateFull())
			require.Equal(t, 5, out.Len())
			assert.Equal(t, 2, out.NullN())
			assert.Equal(t, tc.values[3], castBufferTestValue(out, 0))
			assert.True(t, out.IsNull(1))
			assert.True(t, out.IsNull(2))
			assert.Equal(t, tc.values[1], castBufferTestValue(out, 3))
			assert.Equal(t, tc.values[3], castBufferTestValue(out, 4))
		})
	}
}

func TestCastDictToViewIndexTypesAndBounds(t *testing.T) {
	modes := []struct {
		name     string
		dictVals []string
		indices  []int64
	}{
		{
			name:     "dense",
			dictVals: []string{"short", "a-longer-dictionary-value"},
			indices:  []int64{1, 0, 1},
		},
		{
			name: "sparse",
			dictVals: []string{
				"short", "out-of-line-value-one", "ok", "out-of-line-value-three",
				"unused-4", "unused-5", "unused-6", "unused-7",
			},
			indices: []int64{1, 0, 3},
		},
	}

	for _, mode := range modes {
		for _, idxType := range integerTypes {
			t.Run(mode.name+"/"+idxType.String(), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				dict := newCastBufferTestInput(mem, arrow.BinaryTypes.String, mode.dictVals, nil)
				defer dict.Release()

				d := makeDictArray(mem, idxType, dict, mode.indices, nil)
				defer d.Release()
				out, err := compute.CastArray(ctx, d, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				require.NoError(t, err)
				require.NoError(t, out.(*array.StringView).ValidateFull())
				assert.Nil(t, out.Data().Buffers()[0])
				require.Len(t, out.Data().Buffers(), 3)
				assert.Same(t, rootBuffer(valuesDataBuffer(dict)), rootBuffer(out.Data().Buffers()[2]))
				for i, idx := range mode.indices {
					assert.Equal(t, mode.dictVals[idx], castBufferTestValue(out, i))
				}
				out.Release()

				oob := makeDictArray(mem, idxType, dict, []int64{0, int64(dict.Len())}, nil)
				defer oob.Release()
				_, err = compute.CastArray(ctx, oob, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				assert.ErrorIs(t, err, arrow.ErrIndex)

				if !arrow.IsUnsignedInteger(idxType.ID()) {
					neg := makeDictArray(mem, idxType, dict, []int64{0, -1}, nil)
					defer neg.Release()
					_, err = compute.CastArray(ctx, neg, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
					assert.ErrorIs(t, err, arrow.ErrIndex)
				}
			})
		}
	}
}

func TestCastDictToViewNullHandlingAndNoDataBuffer(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	dict := newCastBufferTestInput(mem, arrow.BinaryTypes.String,
		[]string{"inline", "", "out-of-line-unreferenced"}, []bool{true, false, true})
	defer dict.Release()

	for _, tc := range []struct {
		name    string
		indices []int64
		valid   []bool
		nilNull bool
	}{
		{"inline-only-unreferenced-dict-null", []int64{0, 0}, nil, true},
		{"all-null", []int64{2, 2}, []bool{false, false}, false},
		{"empty", nil, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := makeDictArray(mem, arrow.PrimitiveTypes.Int32, dict, tc.indices, tc.valid)
			defer d.Release()
			out, err := compute.CastArray(ctx, d, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
			require.NoError(t, err)
			defer out.Release()
			assert.Len(t, out.Data().Buffers(), 2)
			if tc.nilNull {
				assert.Nil(t, out.Data().Buffers()[0])
			}
		})
	}

	// Null-masked out-of-bounds index in raw index buffer must be ignored.
	rawIdx := []int32{0, 99, 0}
	idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes(rawIdx)...))
	nullBuf := memory.NewBufferBytes([]byte{0b0000_0101})
	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: dict.DataType()}
	dData := array.NewDataWithDictionary(dt, 3, []*memory.Buffer{nullBuf, idxBuf}, 1, 0, dict.Data().(*array.Data))
	defer dData.Release()
	maskedDict := array.NewDictionaryData(dData)
	defer maskedDict.Release()

	out, err := compute.CastArray(ctx, maskedDict, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
	require.NoError(t, err)
	defer out.Release()
	assert.Equal(t, "inline", castBufferTestValue(out, 0))
	assert.True(t, out.IsNull(1))
	assert.Equal(t, "inline", castBufferTestValue(out, 2))
}

func TestCastDictBinaryToStringViewUTF8(t *testing.T) {
	fsb16 := &arrow.FixedSizeBinaryType{ByteWidth: 16}

	for _, sparse := range []bool{false, true} {
		mode := "dense"
		if sparse {
			mode = "sparse"
		}
		for _, tc := range []struct {
			dt   arrow.DataType
			good string
			bad  string
			pad  string
		}{
			{arrow.BinaryTypes.Binary, "valid-out-of-line-str", "invalid-utf8-\xff\xfe-bytes", "unused-padding"},
			{arrow.BinaryTypes.LargeBinary, "valid-out-of-line-str", "invalid-utf8-\xff\xfe-bytes", "unused-padding"},
			{arrow.BinaryTypes.BinaryView, "valid-out-of-line-str", "invalid-utf8-\xff\xfe-bytes", "unused-padding"},
			{fsb16, "good-utf8-012345", "bad-utf8-\xff\xfe01234", "pad-utf8-0123456"},
		} {
			t.Run(mode+"/"+tc.dt.String(), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				dictVals := []string{tc.good, tc.bad, tc.pad}
				dictValid := []bool{true, true, false}
				if sparse {
					for i := 0; i < 5; i++ {
						dictVals = append(dictVals, tc.pad)
						dictValid = append(dictValid, true)
					}
				}
				dict := newCastBufferTestInput(mem, tc.dt, dictVals, dictValid)
				defer dict.Release()

				// Unreferenced invalid UTF-8 entry (and null-masked invalid entry) must succeed.
				unreferenced := makeDictArray(mem, arrow.PrimitiveTypes.Int32, dict, []int64{0, 1, 0}, []bool{true, false, true})
				defer unreferenced.Release()
				out, err := compute.CastArray(ctx, unreferenced, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				require.NoError(t, err)
				assert.Equal(t, tc.good, castBufferTestValue(out, 0))
				assert.True(t, out.IsNull(1))
				assert.Equal(t, tc.good, castBufferTestValue(out, 2))
				out.Release()

				// Referenced invalid UTF-8 entry must fail unless AllowInvalidUtf8 is set.
				referenced := makeDictArray(mem, arrow.PrimitiveTypes.Int32, dict, []int64{0, 1, 0}, nil)
				defer referenced.Release()
				_, err = compute.CastArray(ctx, referenced, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				assert.ErrorIs(t, err, arrow.ErrInvalid)

				unsafeOpts := compute.SafeCastOptions(arrow.BinaryTypes.StringView)
				unsafeOpts.AllowInvalidUtf8 = true
				out, err = compute.CastArray(ctx, referenced, unsafeOpts)
				require.NoError(t, err)
				require.Len(t, out.Data().Buffers(), 3)
				assert.Same(t, rootBuffer(valuesDataBuffer(dict)), rootBuffer(out.Data().Buffers()[2]))
				assert.Equal(t, tc.bad, castBufferTestValue(out, 1))
				out.Release()

				// ErrIndex takes precedence over UTF-8 ErrInvalid even when the OOB index appears later.
				oobAfterBad := makeDictArray(mem, arrow.PrimitiveTypes.Int32, dict, []int64{1, 0, int64(dict.Len())}, nil)
				defer oobAfterBad.Release()
				_, err = compute.CastArray(ctx, oobAfterBad, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				assert.ErrorIs(t, err, arrow.ErrIndex)

				// Valid indices pointing exclusively to a null dictionary entry produce an all-null view.
				allDictNull := makeDictArray(mem, arrow.PrimitiveTypes.Int32, dict, []int64{2, 2, 2}, nil)
				defer allDictNull.Release()
				nullOut, err := compute.CastArray(ctx, allDictNull, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				require.NoError(t, err)
				assert.Equal(t, 3, nullOut.NullN())
				assert.Len(t, nullOut.Data().Buffers(), 2)
				nullOut.Release()
			})
		}
	}
}

func TestCastBinaryAndDictToViewFastPathInvariants(t *testing.T) {
	t.Run("chunk_size", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		ctx := compute.WithAllocator(context.Background(), mem)
		execCtx := compute.GetExecCtx(ctx)
		execCtx.ChunkSize = 2
		ctx = compute.SetExecCtx(ctx, execCtx)

		vals := []string{"short", "out-of-line-value-1", "", "out-of-line-value-2", "tail"}
		valid := []bool{true, true, false, true, true}
		strIn := newCastBufferTestInput(mem, arrow.BinaryTypes.String, vals, valid)
		defer strIn.Release()

		dictIn := makeDictArray(mem, arrow.PrimitiveTypes.Int32, strIn, []int64{0, 1, 2, 3, 4}, nil)
		defer dictIn.Release()

		sparseDictVals := make([]string, 64)
		for i := range sparseDictVals {
			sparseDictVals[i] = strings.Repeat("c", 20) + string(rune('a'+(i%26)))
		}
		sparseDict := newCastBufferTestInput(mem, arrow.BinaryTypes.String, sparseDictVals, nil)
		defer sparseDict.Release()
		sparseIndices := []int64{0, 5, 10, 15, 20}
		sparseDictIn := makeDictArray(mem, arrow.PrimitiveTypes.Int32, sparseDict, sparseIndices, nil)
		defer sparseDictIn.Release()

		for _, tc := range []struct {
			name        string
			in          arrow.Array
			wantDataBuf *memory.Buffer
			wantVals    []string
		}{
			{"string", strIn, nil, nil},
			{"dict_string", dictIn, nil, nil},
			{
				"sparse_dict_string", sparseDictIn, rootBuffer(valuesDataBuffer(sparseDict)),
				[]string{sparseDictVals[0], sparseDictVals[5], sparseDictVals[10], sparseDictVals[15], sparseDictVals[20]},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				inDatum := compute.NewDatum(tc.in)
				defer inDatum.Release()

				out, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				require.NoError(t, err)
				defer out.Release()

				cd, ok := out.(*compute.ChunkedDatum)
				require.True(t, ok, "expected ChunkedDatum when len > ExecCtx.ChunkSize")
				require.Equal(t, 3, len(cd.Value.Chunks()))
				assert.Equal(t, 2, cd.Value.Chunk(0).Len())
				assert.Equal(t, 2, cd.Value.Chunk(1).Len())
				assert.Equal(t, 1, cd.Value.Chunk(2).Len())

				row := 0
				for _, ch := range cd.Value.Chunks() {
					require.NoError(t, ch.(interface{ ValidateFull() error }).ValidateFull())
					if tc.wantDataBuf != nil {
						require.Len(t, ch.Data().Buffers(), 3)
						assert.Same(t, tc.wantDataBuf, rootBuffer(ch.Data().Buffers()[2]))
					}
					for j := 0; j < ch.Len(); j++ {
						if tc.wantVals != nil {
							assert.Equal(t, tc.wantVals[row], castBufferTestValue(ch, j))
						}
						row++
					}
				}
			})
		}
	})

	t.Run("unknown_null_count", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		vals := []string{"short", "out-of-line-value-1", "", "out-of-line-value-2"}
		valid := []bool{true, true, false, true}
		base := newCastBufferTestInput(mem, arrow.BinaryTypes.String, vals, valid)
		defer base.Release()

		unkStrData := base.Data().(*array.Data).Copy()
		defer unkStrData.Release()
		unkStrData.SetNullN(array.UnknownNullCount)

		out, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: unkStrData}, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		assert.Equal(t, int64(1), out.(*compute.ArrayDatum).NullN())
		out.Release()

		dictBase := makeDictArray(mem, arrow.PrimitiveTypes.Int32, base, []int64{0, 1, 2, 3}, []bool{true, false, true, true})
		defer dictBase.Release()
		unkDictData := array.NewDataWithDictionary(dictBase.DataType(), dictBase.Len(),
			dictBase.Data().Buffers(), array.UnknownNullCount, dictBase.Data().Offset(), unkStrData)
		defer unkDictData.Release()

		dictOut, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: unkDictData}, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		assert.Equal(t, int64(2), dictOut.(*compute.ArrayDatum).NullN())
		dictOut.Release()
	})

	t.Run("multi_buffer_view_dict_zero_copy", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		const dictCount = 400
		longVal := []byte(strings.Repeat("v", 200))
		dict := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, dictCount, func(i int) ([]byte, bool) {
			if i%5 == 0 {
				return nil, false
			}
			return longVal, true
		})
		dictBufs := append([]*memory.Buffer(nil), dict.Data().Buffers()...)
		dictArr := makeDictArray(mem, arrow.PrimitiveTypes.Int32, dict, []int64{1, 0, dictCount - 1, 2}, nil)

		out, err := compute.CastArray(ctx, dictArr, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		defer out.Release()

		require.Equal(t, len(dictBufs), len(out.Data().Buffers()))
		for i := 2; i < len(dictBufs); i++ {
			assert.Same(t, dictBufs[i], out.Data().Buffers()[i])
		}

		dictArr.Release()
		dict.Release()

		sv := out.(*array.StringView)
		require.NoError(t, sv.ValidateFull())
		assert.Equal(t, string(longVal), sv.Value(0))
		assert.True(t, sv.IsNull(1))
		assert.Equal(t, string(longVal), sv.Value(2))
		assert.Equal(t, string(longVal), sv.Value(3))
	})

	t.Run("chunk_size_shares_prepared_dict", func(t *testing.T) {
		checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer checked.AssertSize(t, 0)

		const dictLen = 256
		dictVals := make([]string, dictLen)
		for i := range dictVals {
			dictVals[i] = strings.Repeat("d", 32)
		}
		dict := newCastBufferTestInput(checked, arrow.BinaryTypes.String, dictVals, nil)
		defer dict.Release()
		dictBuf := rootBuffer(valuesDataBuffer(dict))

		const numChunks = 16
		const chunkSize = 16
		indices := make([]int64, numChunks*chunkSize)
		for i := range indices {
			indices[i] = int64(i % dictLen)
		}
		dictArr := makeDictArray(checked, arrow.PrimitiveTypes.Int32, dict, indices, nil)
		defer dictArr.Release()

		dictHeaderBytes := arrow.ViewHeaderTraits.BytesRequired(dictLen)
		largeAllocs := 0
		alloc := &funcAllocator{
			Allocator: checked,
			onAlloc: func(size int) {
				if size >= dictHeaderBytes {
					largeAllocs++
				}
			},
		}

		ctx := compute.WithAllocator(context.Background(), alloc)
		execCtx := compute.GetExecCtx(ctx)
		execCtx.ChunkSize = chunkSize
		ctx = compute.SetExecCtx(ctx, execCtx)

		inDatum := compute.NewDatum(dictArr)
		defer inDatum.Release()
		out, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		defer out.Release()

		cd, ok := out.(*compute.ChunkedDatum)
		require.True(t, ok)
		require.Equal(t, numChunks, len(cd.Value.Chunks()))
		assert.Equal(t, 1, largeAllocs, "dictionary view headers must be prepared once per ArrayData, not once per output chunk")
		for _, ch := range cd.Value.Chunks() {
			sv := ch.(*array.StringView)
			require.NoError(t, sv.ValidateFull())
			require.Equal(t, chunkSize, sv.Len())
			require.Len(t, sv.Data().Buffers(), 3)
			assert.Same(t, dictBuf, rootBuffer(sv.Data().Buffers()[2]))
		}
	})
}

type funcAllocator struct {
	memory.Allocator
	onAlloc func(size int)
}

func (a *funcAllocator) Allocate(size int) []byte {
	if a.onAlloc != nil {
		a.onAlloc(size)
	}
	return a.Allocator.Allocate(size)
}

func (a *funcAllocator) Reallocate(size int, b []byte) []byte {
	if a.onAlloc != nil {
		a.onAlloc(size)
	}
	return a.Allocator.Reallocate(size, b)
}

func TestCastBinaryAndDictToViewInvalidMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	offBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 1})...))
	valBuf := memory.NewBufferBytes([]byte("a"))
	emptyBuf := memory.NewBufferBytes([]byte{})
	shortBitmap := memory.NewBufferBytes([]byte{0xff})
	idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0})...))
	validDict := newCastBufferTestInput(mem, arrow.BinaryTypes.String, []string{"ok"}, nil)
	defer validDict.Release()
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}

	cases := []struct {
		name string
		data func() arrow.ArrayData
	}{
		{
			name: "binary/offset+len-overflow",
			data: func() arrow.ArrayData {
				return array.NewData(arrow.BinaryTypes.Binary, 4, []*memory.Buffer{shortBitmap, offBuf, valBuf}, nil, 0, math.MaxInt-2)
			},
		},
		{
			name: "binary/offset+len-near-maxint-bitmap-overflow",
			data: func() arrow.ArrayData {
				return array.NewData(arrow.BinaryTypes.Binary, 2, []*memory.Buffer{shortBitmap, offBuf, valBuf}, nil, 0, math.MaxInt-5)
			},
		},
		{
			name: "binary/zero-len-bitmap-positive-nulln",
			data: func() arrow.ArrayData {
				off2 := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 1, 1})...))
				return array.NewData(arrow.BinaryTypes.Binary, 2, []*memory.Buffer{emptyBuf, off2, valBuf}, nil, 1, 0)
			},
		},
		{
			name: "binary/empty-input-nonzero-nulln",
			data: func() arrow.ArrayData {
				return array.NewData(arrow.BinaryTypes.Binary, 0, []*memory.Buffer{nil, offBuf, valBuf}, nil, 1, 0)
			},
		},
		{
			name: "binary/4-buffers",
			data: func() arrow.ArrayData {
				return array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{nil, offBuf, valBuf, emptyBuf}, nil, 0, 0)
			},
		},
		{
			name: "dict/absent-index-bitmap-nonzero-nulln",
			data: func() arrow.ArrayData {
				idx2 := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 0})...))
				return array.NewDataWithDictionary(dictType, 2, []*memory.Buffer{nil, idx2}, 1, 0, validDict.Data().(*array.Data))
			},
		},
		{
			name: "dict/empty-index-bitmap-nonzero-nulln",
			data: func() arrow.ArrayData {
				idx2 := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 0})...))
				return array.NewDataWithDictionary(dictType, 2, []*memory.Buffer{emptyBuf, idx2}, 1, 0, validDict.Data().(*array.Data))
			},
		},
		{
			name: "dict/empty-input-nonzero-nulln",
			data: func() arrow.ArrayData {
				return array.NewDataWithDictionary(dictType, 0, []*memory.Buffer{nil, idxBuf}, 1, 0, validDict.Data().(*array.Data))
			},
		},
		{
			name: "dict/4-buffers",
			data: func() arrow.ArrayData {
				return array.NewDataWithDictionary(dictType, 1, []*memory.Buffer{nil, idxBuf, emptyBuf, emptyBuf}, 0, 0, validDict.Data().(*array.Data))
			},
		},
		{
			name: "dict/values-4-buffers",
			data: func() arrow.ArrayData {
				badDict := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, offBuf, valBuf, emptyBuf}, nil, 0, 0)
				defer badDict.Release()
				return array.NewDataWithDictionary(dictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, badDict)
			},
		},
		{
			name: "dict/absent-values-bitmap-nonzero-nulln",
			data: func() arrow.ArrayData {
				badDict := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, offBuf, valBuf}, nil, 1, 0)
				defer badDict.Release()
				return array.NewDataWithDictionary(dictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, badDict)
			},
		},
		{
			name: "dict/empty-values-bitmap-nonzero-nulln",
			data: func() arrow.ArrayData {
				badDict := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{emptyBuf, offBuf, valBuf}, nil, 1, 0)
				defer badDict.Release()
				return array.NewDataWithDictionary(dictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, badDict)
			},
		},
		{
			name: "dict/typed-nil-dictionary",
			data: func() arrow.ArrayData {
				return array.NewData(dictType, 1, []*memory.Buffer{nil, idxBuf}, nil, 0, 0)
			},
		},
		{
			name: "dict/values-type-mismatch-binary-vs-string",
			data: func() arrow.ArrayData {
				badUTF8 := memory.NewBufferBytes([]byte{0xff})
				strDict := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, offBuf, badUTF8}, nil, 0, 0)
				defer strDict.Release()
				binDictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.Binary}
				return array.NewDataWithDictionary(binDictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, strDict)
			},
		},
		{
			name: "dict/values-type-mismatch-non-binary-4-buffers",
			data: func() arrow.ArrayData {
				badDict := array.NewData(arrow.PrimitiveTypes.Int32, 1, []*memory.Buffer{nil, idxBuf, emptyBuf, emptyBuf}, nil, 0, 0)
				defer badDict.Release()
				return array.NewDataWithDictionary(dictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, badDict)
			},
		},
		{
			name: "binary/contradictory-nulln-hides-invalid-utf8",
			data: func() arrow.ArrayData {
				validBmp := memory.NewBufferBytes([]byte{0x01})
				badUTF8 := memory.NewBufferBytes([]byte{0xff})
				return array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{validBmp, offBuf, badUTF8}, nil, 1, 0)
			},
		},
		{
			name: "binary/contradictory-zero-nulln-with-null-bit",
			data: func() arrow.ArrayData {
				nullBmp := memory.NewBufferBytes([]byte{0x00})
				return array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{nullBmp, offBuf, valBuf}, nil, 0, 0)
			},
		},
		{
			name: "dict/contradictory-index-nulln-hides-invalid-utf8",
			data: func() arrow.ArrayData {
				validBmp := memory.NewBufferBytes([]byte{0x01})
				badUTF8 := memory.NewBufferBytes([]byte{0xff})
				binDict := array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{nil, offBuf, badUTF8}, nil, 0, 0)
				defer binDict.Release()
				binDictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.Binary}
				return array.NewDataWithDictionary(binDictType, 1, []*memory.Buffer{validBmp, idxBuf}, 1, 0, binDict)
			},
		},
		{
			name: "dict/contradictory-values-nulln-hides-invalid-utf8",
			data: func() arrow.ArrayData {
				validBmp := memory.NewBufferBytes([]byte{0x01})
				badUTF8 := memory.NewBufferBytes([]byte{0xff})
				binDict := array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{validBmp, offBuf, badUTF8}, nil, 1, 0)
				defer binDict.Release()
				binDictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.Binary}
				return array.NewDataWithDictionary(binDictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, binDict)
			},
		},
		{
			name: "dict/view-malformed-inline-padding",
			data: func() arrow.ArrayData {
				var hdr [1]arrow.ViewHeader
				hdr[0].SetBytes([]byte("abc"))
				raw := append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(hdr[:])...)
				raw[10] = 0xff // non-zero trailing inline padding
				hdrBuf := memory.NewBufferBytes(raw)
				viewDict := array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, hdrBuf}, nil, 0, 0)
				defer viewDict.Release()
				viewDictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.BinaryView}
				return array.NewDataWithDictionary(viewDictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, viewDict)
			},
		},
		{
			name: "dict/view-malformed-prefix",
			data: func() arrow.ArrayData {
				val := []byte("0123456789abcdef")
				var hdr [1]arrow.ViewHeader
				hdr[0].SetBytes(val)
				hdr[0].SetIndexOffset(0, 0)
				raw := append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(hdr[:])...)
				copy(raw[4:8], "XXXX") // mismatched 4-byte prefix
				hdrBuf := memory.NewBufferBytes(raw)
				dataBuf := memory.NewBufferBytes(val)
				viewDict := array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, hdrBuf, dataBuf}, nil, 0, 0)
				defer viewDict.Release()
				viewDictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.BinaryView}
				return array.NewDataWithDictionary(viewDictType, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, viewDict)
			},
		},
	}

	for _, chunkSize := range []int64{0, 1} {
		runCtx := ctx
		suffix := ""
		if chunkSize > 0 {
			execCtx := compute.GetExecCtx(ctx)
			execCtx.ChunkSize = chunkSize
			runCtx = compute.SetExecCtx(ctx, execCtx)
			suffix = "/chunk_size=1"
		}
		for _, tc := range cases {
			t.Run(tc.name+suffix, func(t *testing.T) {
				d := tc.data()
				defer d.Release()
				_, err := compute.CastDatum(runCtx, &compute.ArrayDatum{Value: d}, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				assert.ErrorIs(t, err, arrow.ErrInvalid)
				if strings.HasPrefix(tc.name, "dict/view-malformed-") {
					_, err = compute.CastDatum(runCtx, &compute.ArrayDatum{Value: d}, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
					assert.ErrorIs(t, err, arrow.ErrInvalid)
				}
			})
		}
	}
}

func TestCastDictViewInteriorNilVariadicBuffer(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	val := []byte("interior-nil-variadic-buffer-value")
	var hdr [1]arrow.ViewHeader
	hdr[0].SetBytes(val)
	hdr[0].SetIndexOffset(1, 0) // references variadic buffer index 1 (buffers[3]), leaving buffers[2] == nil
	hdrBuf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(hdr[:])...))
	dataBuf := memory.NewBufferBytes(val)

	// buffers: [validity=nil, headers, variadic[0]=nil (interior), variadic[1]=dataBuf, variadic[2]=nil (trailing)]
	dictData := array.NewData(arrow.BinaryTypes.BinaryView, 1,
		[]*memory.Buffer{nil, hdrBuf, nil, dataBuf, nil}, nil, 0, 0)
	defer dictData.Release()

	idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 0})...))
	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.BinaryView}
	arrData := array.NewDataWithDictionary(dt, 2, []*memory.Buffer{nil, idxBuf}, 0, 0, dictData)
	defer arrData.Release()

	outDatum, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: arrData}, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
	require.NoError(t, err)
	defer outDatum.Release()

	out := outDatum.(*compute.ArrayDatum).MakeArray()
	defer out.Release()

	sv := out.(*array.StringView)
	require.NoError(t, sv.ValidateFull())
	require.Len(t, sv.Data().Buffers(), 4)
	assert.NotNil(t, sv.Data().Buffers()[2])
	assert.Equal(t, string(val), sv.Value(0))
	assert.Equal(t, string(val), sv.Value(1))

	concat, err := array.Concatenate([]arrow.Array{out, out}, mem)
	require.NoError(t, err)
	defer concat.Release()
	csv := concat.(*array.StringView)
	require.NoError(t, csv.ValidateFull())
	require.Equal(t, 4, csv.Len())
	for i := 0; i < 4; i++ {
		assert.Equal(t, string(val), csv.Value(i))
	}
}

func TestCastSparseDictToViewZeroCopy(t *testing.T) {
	fsb16 := &arrow.FixedSizeBinaryType{ByteWidth: 16}
	fsb4 := &arrow.FixedSizeBinaryType{ByteWidth: 4}

	makeVarDict := func(n int) ([]string, []bool) {
		vals := make([]string, n)
		valid := make([]bool, n)
		for i := range vals {
			valid[i] = i != 4 // dict[2] after slicing [2:] will be null
			if i%2 == 0 {
				vals[i] = "short"
			} else {
				vals[i] = strings.Repeat("v", 20) + string(rune('a'+(i%26)))
			}
		}
		return vals, valid
	}
	makeFixedDict := func(n, bw int) ([]string, []bool) {
		vals := make([]string, n)
		valid := make([]bool, n)
		for i := range vals {
			valid[i] = i != 4
			vals[i] = strings.Repeat(string(rune('a'+(i%26))), bw)
		}
		return vals, valid
	}

	varVals, varValid := makeVarDict(18)
	fsb16Vals, fsb16Valid := makeFixedDict(18, 16)
	fsb4Vals, fsb4Valid := makeFixedDict(18, 4)

	cases := []struct {
		name      string
		valType   arrow.DataType
		toType    arrow.DataType
		vals      []string
		valid     []bool
		outOfLine bool
	}{
		{"binary->binary_view", arrow.BinaryTypes.Binary, arrow.BinaryTypes.BinaryView, varVals, varValid, true},
		{"string->string_view", arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, varVals, varValid, true},
		{"large_binary->string_view", arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.StringView, varVals, varValid, true},
		{"large_string->binary_view", arrow.BinaryTypes.LargeString, arrow.BinaryTypes.BinaryView, varVals, varValid, true},
		{"fsb16->string_view", fsb16, arrow.BinaryTypes.StringView, fsb16Vals, fsb16Valid, true},
		{"fsb4->binary_view", fsb4, arrow.BinaryTypes.BinaryView, fsb4Vals, fsb4Valid, false},
	}

	// 5 rows indexing into a 16-entry sliced dictionary (offset 2) so inputLen < dictLen.
	indices := []int64{0, 1, 2, 0, 7}
	idxValid := []bool{true, true, true, false, true}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			fullDict := newCastBufferTestInput(mem, tc.valType, tc.vals, tc.valid)
			defer fullDict.Release()
			slicedDict := array.NewSlice(fullDict, 2, int64(fullDict.Len()))
			defer slicedDict.Release()
			require.Greater(t, slicedDict.Len(), len(indices))

			dictArr := makeDictArray(mem, arrow.PrimitiveTypes.Int32, slicedDict, indices, idxValid)
			defer dictArr.Release()

			out, err := compute.CastArray(ctx, dictArr, compute.SafeCastOptions(tc.toType))
			require.NoError(t, err)
			defer out.Release()

			require.NoError(t, out.(interface{ ValidateFull() error }).ValidateFull())
			require.Equal(t, len(indices), out.Len())
			assert.Equal(t, 2, out.NullN())

			for i, idx := range indices {
				wantNull := !idxValid[i] || slicedDict.IsNull(int(idx))
				assert.Equal(t, wantNull, out.IsNull(i), "row %d", i)
				if !wantNull {
					assert.Equal(t, castBufferTestValue(slicedDict, int(idx)), castBufferTestValue(out, i), "row %d", i)
				}
			}

			if tc.outOfLine {
				require.Len(t, out.Data().Buffers(), 3)
				assert.Same(t, rootBuffer(valuesDataBuffer(slicedDict)), rootBuffer(out.Data().Buffers()[2]))
			} else {
				assert.Len(t, out.Data().Buffers(), 2)
			}
		})
	}
}

func TestCastSparseDictCorruptOffsets(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	valBuf := memory.NewBufferBytes([]byte("0123456789abcdef"))
	idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0})...))

	offsetCases := []struct {
		name    string
		offsets []int64
	}{
		{"negative", []int64{-1, 4, 4, 4}},
		{"decreasing", []int64{5, 3, 4, 4}},
		{"out-of-bounds", []int64{0, 32, 16, 16}},
		{"terminal-out-of-bounds", []int64{0, 4, 8, 32}},
	}
	for _, valType := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
		for _, tc := range offsetCases {
			t.Run(valType.String()+"/"+tc.name, func(t *testing.T) {
				var offBuf *memory.Buffer
				if valType.ID() == arrow.BINARY {
					o32 := make([]int32, len(tc.offsets))
					for i, v := range tc.offsets {
						o32[i] = int32(v)
					}
					offBuf = memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes(o32)...))
				} else {
					offBuf = memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes(tc.offsets)...))
				}
				dictData := array.NewData(valType, len(tc.offsets)-1, []*memory.Buffer{nil, offBuf, valBuf}, nil, 0, 0)
				defer dictData.Release()
				dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valType}
				arrData := array.NewDataWithDictionary(dt, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, dictData)
				defer arrData.Release()

				_, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: arrData}, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
				assert.ErrorIs(t, err, arrow.ErrInvalid)
			})
		}
	}
}

func TestCastSparseDictNilValuesBuffer(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 2})...))
	off32Buf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 0, 0, 0, 0, 0})...))
	off64Buf := memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes([]int64{0, 0, 0, 0, 0, 0})...))

	for _, tc := range []struct {
		valType arrow.DataType
		toType  arrow.DataType
		offBuf  *memory.Buffer
	}{
		{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, off32Buf},
		{arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView, off64Buf},
	} {
		t.Run(tc.valType.String(), func(t *testing.T) {
			dictData := array.NewData(tc.valType, 5, []*memory.Buffer{nil, tc.offBuf, nil}, nil, 0, 0)
			defer dictData.Release()
			dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: tc.valType}
			arrData := array.NewDataWithDictionary(dt, 2, []*memory.Buffer{nil, idxBuf}, 0, 0, dictData)
			defer arrData.Release()

			outDatum, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: arrData}, compute.SafeCastOptions(tc.toType))
			require.NoError(t, err)
			defer outDatum.Release()

			out := outDatum.(*compute.ArrayDatum).MakeArray()
			defer out.Release()
			require.NoError(t, out.(interface{ ValidateFull() error }).ValidateFull())
			assert.Len(t, out.Data().Buffers(), 2)
			assert.Empty(t, castBufferTestValue(out, 0))
			assert.Empty(t, castBufferTestValue(out, 1))
		})
	}
}

func TestCastBinaryToViewRejectsTruncatedBuffersWithoutAllocating(t *testing.T) {
	const largeLen = 1 << 20

	off32 := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 0})...))
	off64 := memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes([]int64{0, 0})...))
	emptyBuf := memory.NewBufferBytes(nil)
	idx32 := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0})...))

	dictVal := array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{nil, off32, emptyBuf}, nil, 0, 0)
	defer dictVal.Release()

	cases := []struct {
		name    string
		wantMsg string
		data    func() arrow.ArrayData
	}{
		{
			name:    "binary",
			wantMsg: "offset buffer too short",
			data: func() arrow.ArrayData {
				return array.NewData(arrow.BinaryTypes.Binary, largeLen, []*memory.Buffer{nil, off32, emptyBuf}, nil, 0, 0)
			},
		},
		{
			name:    "large_binary",
			wantMsg: "offset buffer too short",
			data: func() arrow.ArrayData {
				return array.NewData(arrow.BinaryTypes.LargeBinary, largeLen, []*memory.Buffer{nil, off64, emptyBuf}, nil, 0, 0)
			},
		},
		{
			name:    "fixed_size_binary_16",
			wantMsg: "out of bounds for values buffer",
			data: func() arrow.ArrayData {
				return array.NewData(&arrow.FixedSizeBinaryType{ByteWidth: 16}, largeLen, []*memory.Buffer{nil, emptyBuf}, nil, 0, 0)
			},
		},
		{
			name:    "dict_int32_binary",
			wantMsg: "dictionary index buffer too short",
			data: func() arrow.ArrayData {
				dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.Binary}
				return array.NewDataWithDictionary(dt, largeLen, []*memory.Buffer{nil, idx32}, 0, 0, dictVal)
			},
		},
		{
			name:    "dict_nil_index_type",
			wantMsg: "unsupported dictionary index type",
			data: func() arrow.ArrayData {
				dt := &arrow.DictionaryType{IndexType: nil, ValueType: arrow.BinaryTypes.Binary}
				return array.NewDataWithDictionary(dt, 1, []*memory.Buffer{nil, idx32}, 0, 0, dictVal)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			allocCalls := 0
			alloc := &funcAllocator{
				Allocator: memory.DefaultAllocator,
				onAlloc:   func(int) { allocCalls++ },
			}
			ctx := compute.WithAllocator(context.Background(), alloc)

			d := tc.data()
			defer d.Release()

			_, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: d}, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
			require.ErrorIs(t, err, arrow.ErrInvalid)
			assert.ErrorContains(t, err, tc.wantMsg)
			assert.Zero(t, allocCalls, "expected 0 allocator calls on malformed input")
		})
	}
}

func TestCastDictViewOutOfBoundsIndexPrecedesMalformedHeader(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	var hdr [1]arrow.ViewHeader
	hdr[0].SetBytes([]byte("out-of-line-value-for-bad-buffer-index"))
	hdr[0].SetIndexOffset(5, 0)
	hdrBuf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(hdr[:])...))

	dictData := array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, hdrBuf}, nil, 0, 0)
	defer dictData.Release()

	idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 1})...))
	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.BinaryView}
	arrData := array.NewDataWithDictionary(dt, 2, []*memory.Buffer{nil, idxBuf}, 0, 0, dictData)
	defer arrData.Release()

	for _, toType := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
		t.Run(toType.String(), func(t *testing.T) {
			_, err := compute.CastDatum(ctx, &compute.ArrayDatum{Value: arrData}, compute.SafeCastOptions(toType))
			assert.ErrorIs(t, err, arrow.ErrIndex)
		})
	}
}

func TestBinaryViewBuilderDirtyAllocatorCast(t *testing.T) {
	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)
	mem := dirtyAllocator{checked}
	ctx := compute.WithAllocator(context.Background(), mem)

	b := array.NewBinaryViewBuilder(mem)
	defer b.Release()
	b.Append([]byte("hi"))
	b.AppendNull()
	b.AppendEmptyValue()
	b.Append([]byte("out-of-line-binary-value"))
	b.Resize(64)
	b.AppendEmptyValues(30)
	b.Append([]byte("ok"))
	src := b.NewArray()
	defer src.Release()

	out, err := compute.CastArray(ctx, src, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
	require.NoError(t, err)
	defer out.Release()
	require.NoError(t, out.(*array.StringView).ValidateFull())
	assert.Equal(t, "hi", castBufferTestValue(out, 0))
	assert.True(t, out.IsNull(1))
	assert.Equal(t, "ok", castBufferTestValue(out, out.Len()-1))
}

func TestCastDictToViewInvalidMetadataEmptyAndAllNull(t *testing.T) {
	offBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 1})...))
	valBuf := memory.NewBufferBytes([]byte("a"))
	emptyBuf := memory.NewBufferBytes([]byte{})
	allNullBmp := memory.NewBufferBytes([]byte{0x00})
	idxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0, 0})...))
	strDictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}

	validStrDict := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, offBuf, valBuf}, nil, 0, 0)
	defer validStrDict.Release()
	mismatchedBinDict := array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{nil, offBuf, valBuf}, nil, 0, 0)
	defer mismatchedBinDict.Release()
	badBmpDict := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, offBuf, valBuf}, nil, 1, 0)
	defer badBmpDict.Release()
	badBufCountDict := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, offBuf, valBuf, emptyBuf}, nil, 0, 0)
	defer badBufCountDict.Release()
	shortViewDict := array.NewData(arrow.BinaryTypes.BinaryView, 0, []*memory.Buffer{nil}, nil, 0, 0)
	defer shortViewDict.Release()
	negFSBType := &arrow.FixedSizeBinaryType{ByteWidth: -1}
	negFSBDict := array.NewData(negFSBType, 0, []*memory.Buffer{nil, emptyBuf}, nil, 0, 0)
	defer negFSBDict.Release()

	// Empty dictionary with nil Dictionary() is valid in Arrow.
	t.Run("empty/missing-dictionary-succeeds", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		d := array.NewDataWithDictionary(strDictType, 0, []*memory.Buffer{nil, emptyBuf}, 0, 0, nil)
		defer d.Release()
		res, err := compute.CastDatum(compute.WithAllocator(context.Background(), mem),
			&compute.ArrayDatum{Value: d}, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		defer res.Release()
		out := res.(*compute.ArrayDatum).Value
		assert.Equal(t, 0, out.Len())
		assert.Equal(t, 0, out.NullN())
	})

	cases := []struct {
		name       string
		dtype      *arrow.DictionaryType
		dict       *array.Data
		emptyValid bool
	}{
		{"missing-dictionary", strDictType, nil, true},
		{"mismatched-value-type", strDictType, mismatchedBinDict, false},
		{"bad-dict-validity-bitmap", strDictType, badBmpDict, false},
		{"bad-nonview-buffer-count", strDictType, badBufCountDict, false},
		{"bad-view-buffer-count", &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.BinaryView}, shortViewDict, false},
		{"negative-fsb-byte-width", &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: negFSBType}, negFSBDict, false},
		{"unsupported-index-type", &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Float32, ValueType: arrow.BinaryTypes.String}, validStrDict, false},
	}
	if int64(math.MaxInt) > math.MaxInt32 {
		width := int64(math.MaxInt32) + 1
		oversizedFSB := &arrow.FixedSizeBinaryType{ByteWidth: int(width)}
		oversizedDict := array.NewData(oversizedFSB, 0, []*memory.Buffer{nil, emptyBuf}, nil, 0, 0)
		defer oversizedDict.Release()
		cases = append(cases, struct {
			name       string
			dtype      *arrow.DictionaryType
			dict       *array.Data
			emptyValid bool
		}{"oversized-fsb-byte-width", &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: oversizedFSB}, oversizedDict, false})
	}

	for _, shape := range []struct {
		name   string
		length int
		nulls  int
		bufs   []*memory.Buffer
	}{
		{"empty", 0, 0, []*memory.Buffer{nil, emptyBuf}},
		{"all-null", 2, 2, []*memory.Buffer{allNullBmp, idxBuf}},
	} {
		for _, tc := range cases {
			if shape.length == 0 && tc.emptyValid {
				continue
			}
			t.Run(shape.name+"/"+tc.name, func(t *testing.T) {
				allocCalls := 0
				alloc := &funcAllocator{Allocator: memory.DefaultAllocator, onAlloc: func(int) { allocCalls++ }}
				d := array.NewDataWithDictionary(tc.dtype, shape.length, shape.bufs, shape.nulls, 0, tc.dict)
				defer d.Release()

				_, err := compute.CastDatum(compute.WithAllocator(context.Background(), alloc),
					&compute.ArrayDatum{Value: d}, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
				require.ErrorIs(t, err, arrow.ErrInvalid)
				assert.Zero(t, allocCalls)
			})
		}
	}
}

func TestCastViewToViewInvalidMetadataNoUTF8Check(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)
	execCtx := compute.GetExecCtx(ctx)
	execCtx.ChunkSize = 1
	chunkedCtx := compute.SetExecCtx(ctx, execCtx)

	var hdrs [2]arrow.ViewHeader
	hdrs[0].SetBytes([]byte("a"))
	hdrs[1].SetBytes([]byte("b"))
	hdr2Buf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(hdrs[:])...))
	shortHdrBuf := memory.NewBufferBytes([]byte{0, 0, 0, 0})
	allValidBmp := memory.NewBufferBytes([]byte{0b0000_0011})

	for _, tc := range []struct {
		name string
		data *array.Data
	}{
		{"fewer-than-2-buffers", array.NewData(arrow.BinaryTypes.StringView, 0, []*memory.Buffer{nil}, nil, 0, 0)},
		{"empty-nonzero-nulln", array.NewData(arrow.BinaryTypes.StringView, 0, []*memory.Buffer{nil, nil}, nil, 1, 0)},
		{"nonempty-nil-headers", array.NewData(arrow.BinaryTypes.StringView, 1, []*memory.Buffer{nil, nil}, nil, 0, 0)},
		{"nonempty-truncated-headers", array.NewData(arrow.BinaryTypes.StringView, 1, []*memory.Buffer{nil, shortHdrBuf}, nil, 0, 0)},
		{"contradictory-nulln", array.NewData(arrow.BinaryTypes.StringView, 2, []*memory.Buffer{allValidBmp, hdr2Buf}, nil, 2, 0)},
	} {
		defer tc.data.Release()
		for _, toType := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.Binary} {
			for _, run := range []struct {
				suffix string
				ctx    context.Context
			}{{"", ctx}, {"/chunked", chunkedCtx}} {
				t.Run(tc.name+"/"+toType.String()+run.suffix, func(t *testing.T) {
					_, err := compute.CastDatum(run.ctx, &compute.ArrayDatum{Value: tc.data}, compute.SafeCastOptions(toType))
					require.ErrorIs(t, err, arrow.ErrInvalid)
				})
			}
		}
	}
}
