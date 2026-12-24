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

//go:build go1.18

package compute_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildViewArray(mem memory.Allocator, dt arrow.DataType, vals []*string) arrow.Array {
	b := array.NewBinaryViewBuilder(mem)
	defer b.Release()
	for _, v := range vals {
		if v == nil {
			b.AppendNull()
		} else {
			b.Append([]byte(*v))
		}
	}
	arr := b.NewArray()
	if dt.ID() == arrow.BINARY_VIEW {
		return arr
	}
	defer arr.Release()
	data := array.NewData(dt, arr.Len(), arr.Data().Buffers(), nil, arr.NullN(), arr.Data().Offset())
	defer data.Release()
	return array.MakeFromData(data)
}

func mustFromJSON(t *testing.T, mem memory.Allocator, dt arrow.DataType, j string) arrow.Array {
	t.Helper()
	arr, _, err := array.FromJSON(mem, dt, strings.NewReader(j))
	require.NoError(t, err)
	return arr
}

func makeDataBuf(mem memory.Allocator, s string) *memory.Buffer {
	buf := memory.NewResizableBuffer(mem)
	buf.Resize(len(s))
	copy(buf.Bytes(), s)
	return buf
}

func makeRawStringView(mem memory.Allocator, validBuf *memory.Buffer, headers []arrow.ViewHeader, dataBufs ...*memory.Buffer) *array.StringView {
	hdrBuf := memory.NewResizableBuffer(mem)
	hdrBuf.Resize(arrow.ViewHeaderTraits.BytesRequired(len(headers)))
	copy(arrow.ViewHeaderTraits.CastFromBytes(hdrBuf.Bytes()), headers)
	defer hdrBuf.Release()

	bufs := make([]*memory.Buffer, 2+len(dataBufs))
	bufs[0] = validBuf
	bufs[1] = hdrBuf
	copy(bufs[2:], dataBufs)

	data := array.NewData(arrow.BinaryTypes.StringView, len(headers), bufs, nil, 0, 0)
	defer data.Release()
	return array.NewStringViewData(data)
}

func strPtr(s string) *string { return &s }

func TestBinaryViewTakeAndFilter(t *testing.T) {
	s0, s1, s2 := "", "short", "exactly12chr"
	s3 := "longer_than_twelve_bytes_payload"
	s4 := "another_outline_value_over_12_bytes"

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView} {
		t.Run(dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			values := buildViewArray(mem, dt, []*string{strPtr(s0), strPtr(s1), nil, strPtr(s2), strPtr(s3), strPtr(s4)})
			defer values.Release()

			takeCases := []struct {
				name    string
				indices string
				slice   [2]int64
				want    []*string
			}{
				{"mixed_inline_outline_nulls", `[4, 0, null, 2, 1, 5, 3, 4]`, [2]int64{}, []*string{strPtr(s3), strPtr(s0), nil, nil, strPtr(s1), strPtr(s4), strPtr(s2), strPtr(s3)}},
				{"empty_indices", `[]`, [2]int64{}, nil},
				{"all_null_output", `[null, 2, null]`, [2]int64{}, []*string{nil, nil, nil}},
				{"sliced_input", `[2, 0, 3, null]`, [2]int64{2, 6}, []*string{strPtr(s3), nil, strPtr(s4), nil}},
			}
			for _, tc := range takeCases {
				t.Run("take/"+tc.name, func(t *testing.T) {
					in := values
					if tc.slice[1] > 0 {
						in = array.NewSlice(values, tc.slice[0], tc.slice[1])
						defer in.Release()
					}
					idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, tc.indices)
					defer idx.Release()

					got, err := compute.TakeArray(ctx, in, idx)
					require.NoError(t, err)
					defer got.Release()

					want := buildViewArray(mem, dt, tc.want)
					defer want.Release()
					assert.Truef(t, array.Equal(want, got), "want=%s got=%s", want, got)
				})
			}

			filterCases := []struct {
				name     string
				filter   string
				behavior compute.NullSelectionBehavior
				slice    [2]int64
				want     []*string
			}{
				{"drop_nulls", `[true, false, true, null, true, false]`, compute.SelectionDropNulls, [2]int64{}, []*string{strPtr(s0), nil, strPtr(s3)}},
				{"emit_nulls", `[true, false, true, null, true, false]`, compute.SelectionEmitNulls, [2]int64{}, []*string{strPtr(s0), nil, nil, strPtr(s3)}},
				{"empty_output", `[false, false, false, false, false, false]`, compute.SelectionDropNulls, [2]int64{}, nil},
				{"all_null_output", `[false, false, true, null, false, false]`, compute.SelectionEmitNulls, [2]int64{}, []*string{nil, nil}},
				{"sliced_input_and_filter", `[false, true, null, true, false, true]`, compute.SelectionEmitNulls, [2]int64{1, 5}, []*string{strPtr(s1), nil, strPtr(s2)}},
			}
			for _, tc := range filterCases {
				t.Run("filter/"+tc.name, func(t *testing.T) {
					in := values
					flt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, tc.filter)
					defer flt.Release()
					if tc.slice[1] > 0 {
						in = array.NewSlice(values, tc.slice[0], tc.slice[1])
						defer in.Release()
						flt = array.NewSlice(flt, tc.slice[0], tc.slice[1])
						defer flt.Release()
					}

					got, err := compute.FilterArray(ctx, in, flt, compute.FilterOptions{NullSelection: tc.behavior})
					require.NoError(t, err)
					defer got.Release()

					want := buildViewArray(mem, dt, tc.want)
					defer want.Release()
					assert.Truef(t, array.Equal(want, got), "want=%s got=%s", want, got)
				})
			}

			t.Run("empty_input", func(t *testing.T) {
				empty := buildViewArray(mem, dt, nil)
				defer empty.Release()

				emptyIdx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[]`)
				defer emptyIdx.Release()
				got, err := compute.TakeArray(ctx, empty, emptyIdx)
				require.NoError(t, err)
				defer got.Release()
				assert.Equal(t, 0, got.Len())

				nullIdx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[null]`)
				defer nullIdx.Release()
				gotNull, err := compute.TakeArray(ctx, empty, nullIdx)
				require.NoError(t, err)
				defer gotNull.Release()
				wantNull := buildViewArray(mem, dt, []*string{nil})
				defer wantNull.Release()
				assert.True(t, array.Equal(wantNull, gotNull))

				emptyFlt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[]`)
				defer emptyFlt.Release()
				gotFlt, err := compute.FilterArray(ctx, empty, emptyFlt, *compute.DefaultFilterOptions())
				require.NoError(t, err)
				defer gotFlt.Release()
				assert.Equal(t, 0, gotFlt.Len())
			})

			t.Run("oob_indices", func(t *testing.T) {
				for _, idxJSON := range []string{`[-1]`, `[6]`} {
					idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, idxJSON)
					defer idx.Release()
					got, err := compute.TakeArray(ctx, values, idx)
					if got != nil {
						got.Release()
					}
					assert.ErrorIs(t, err, arrow.ErrIndex)
				}
			})

			t.Run("chunked", func(t *testing.T) {
				c0 := buildViewArray(mem, dt, []*string{strPtr(s1), strPtr(s3)})
				c1 := buildViewArray(mem, dt, []*string{nil, strPtr(s4)})
				defer c0.Release()
				defer c1.Release()

				chunked := arrow.NewChunked(dt, []arrow.Array{c0, c1})
				defer chunked.Release()
				valDatum := compute.NewDatum(chunked)
				defer valDatum.Release()

				idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[3, 1, null, 2, 0]`)
				defer idx.Release()
				idxDatum := compute.NewDatum(idx)
				defer idxDatum.Release()

				taken, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, idxDatum)
				require.NoError(t, err)
				defer taken.Release()
				gotTake, err := array.Concatenate(taken.(*compute.ChunkedDatum).Chunks(), mem)
				require.NoError(t, err)
				defer gotTake.Release()
				wantTake := buildViewArray(mem, dt, []*string{strPtr(s4), strPtr(s3), nil, nil, strPtr(s1)})
				defer wantTake.Release()
				assert.True(t, array.Equal(wantTake, gotTake))

				flt0 := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[false, true]`)
				flt1 := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[null, true]`)
				defer flt0.Release()
				defer flt1.Release()
				fltChunked := arrow.NewChunked(arrow.FixedWidthTypes.Boolean, []arrow.Array{flt0, flt1})
				defer fltChunked.Release()
				fltDatum := compute.NewDatum(fltChunked)
				defer fltDatum.Release()

				filtered, err := compute.Filter(ctx, valDatum, fltDatum, compute.FilterOptions{NullSelection: compute.SelectionEmitNulls})
				require.NoError(t, err)
				defer filtered.Release()
				gotFilter, err := array.Concatenate(filtered.(*compute.ChunkedDatum).Chunks(), mem)
				require.NoError(t, err)
				defer gotFilter.Release()
				wantFilter := buildViewArray(mem, dt, []*string{strPtr(s3), nil, strPtr(s4)})
				defer wantFilter.Release()
				assert.True(t, array.Equal(wantFilter, gotFilter))
			})
		})
	}
}

func TestBinaryViewMultiBufferRemap(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	payload0 := strings.Repeat("buffer_zero_unreferenced_0000000", 2) // 64 bytes
	payload1 := strings.Repeat("buffer_one_referenced_ok_1111111", 2) // 64 bytes
	payload2 := strings.Repeat("buffer_two_referenced_ok_2222222", 2) // 64 bytes

	buf0 := makeDataBuf(mem, payload0)
	buf1 := makeDataBuf(mem, payload1)
	buf2 := makeDataBuf(mem, payload2)

	var h0, h1, h2, h3 arrow.ViewHeader
	h0.SetString(payload0)
	h0.SetIndexOffset(0, 0)
	h1.SetString(payload1)
	h1.SetIndexOffset(1, 0)
	h2.SetString(payload2)
	h2.SetIndexOffset(2, 0)
	h3.SetString("inline")

	arr := makeRawStringView(mem, nil, []arrow.ViewHeader{h0, h1, h2, h3}, buf0, buf1, buf2)
	// Release independent buffer handles now so only arr (and later retained outputs) hold references.
	buf0.Release()
	buf1.Release()
	buf2.Release()

	idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1, 2]`)
	defer idx.Release()
	gotTake, err := compute.TakeArray(ctx, arr, idx)
	require.NoError(t, err)
	defer gotTake.Release()

	flt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[false, true, true, false]`)
	defer flt.Release()
	gotFilter, err := compute.FilterArray(ctx, arr, flt, *compute.DefaultFilterOptions())
	require.NoError(t, err)
	defer gotFilter.Release()

	inlineFlt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[false, false, false, true]`)
	defer inlineFlt.Release()
	gotInline, err := compute.FilterArray(ctx, arr, inlineFlt, *compute.DefaultFilterOptions())
	require.NoError(t, err)
	defer gotInline.Release()

	// Release input before reading outputs to verify retained buffer lifetimes.
	arr.Release()

	for _, got := range []arrow.Array{gotTake, gotFilter} {
		outBufs := got.Data().Buffers()
		require.Len(t, outBufs, 4)
		assert.Same(t, buf1, outBufs[2])
		assert.Same(t, buf2, outBufs[3])
		outHdrs := arrow.ViewHeaderTraits.CastFromBytes(outBufs[1].Bytes())
		assert.Equal(t, int32(0), outHdrs[0].BufferIndex())
		assert.Equal(t, int32(1), outHdrs[1].BufferIndex())
		sv := got.(*array.StringView)
		assert.Equal(t, payload1, sv.Value(0))
		assert.Equal(t, payload2, sv.Value(1))
	}

	assert.Len(t, gotInline.Data().Buffers(), 2)
	assert.Equal(t, "inline", gotInline.(*array.StringView).Value(0))
}

func TestBinaryViewSharedPayloadNoAmplification(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	payload := strings.Repeat("abcdefgh", 512) // 4096 bytes
	buf := makeDataBuf(mem, payload)
	defer buf.Release()

	var h0, h1 arrow.ViewHeader
	h0.SetString(payload)
	h0.SetIndexOffset(0, 0)
	h1.SetString(payload[10 : 10+24])
	h1.SetIndexOffset(0, 10)

	arr := makeRawStringView(mem, nil, []arrow.ViewHeader{h0, h1}, buf)
	defer arr.Release()

	repeatTake := func(target int32, count int) arrow.Array {
		ib := array.NewInt32Builder(mem)
		for i := 0; i < count; i++ {
			ib.Append(target)
		}
		idx := ib.NewArray()
		ib.Release()
		defer idx.Release()
		got, err := compute.TakeArray(ctx, arr, idx)
		require.NoError(t, err)
		return got
	}

	// Repeating a 4096B view 50 times must retain buf instead of copying 200 KiB.
	allocBefore := mem.CurrentAlloc()
	got := repeatTake(0, 50)
	defer got.Release()
	require.Len(t, got.Data().Buffers(), 3)
	assert.Same(t, buf, got.Data().Buffers()[2])
	assert.Less(t, mem.CurrentAlloc()-allocBefore, len(payload))
	assert.Equal(t, payload, got.(*array.StringView).Value(49))

	// Repeating a 24B slice 171 times (4104B >= 4096B) must count buf once and retain it.
	repeatedSmall := repeatTake(1, 171)
	defer repeatedSmall.Release()
	require.Len(t, repeatedSmall.Data().Buffers(), 3)
	assert.Same(t, buf, repeatedSmall.Data().Buffers()[2])
	assert.Equal(t, payload[10:34], repeatedSmall.(*array.StringView).Value(170))

	// Selecting a single 24B slice compacts into a 24B buffer.
	compacted := repeatTake(1, 1)
	defer compacted.Release()
	require.Len(t, compacted.Data().Buffers(), 3)
	assert.Equal(t, 24, compacted.Data().Buffers()[2].Len())
	assert.Equal(t, payload[10:34], compacted.(*array.StringView).Value(0))

	// A 24B SliceBuffer of a 4096B parent must count the parent's root capacity (4096B),
	// so selecting one 24B view copies instead of pinning the 4096B parent.
	sliceA := memory.SliceBuffer(buf, 10, 24)
	sliceB := memory.SliceBuffer(buf, 100, 24)
	var sh0, sh1 arrow.ViewHeader
	sh0.SetString(payload[10:34])
	sh0.SetIndexOffset(0, 0)
	sh1.SetString(payload[100:124])
	sh1.SetIndexOffset(1, 0)
	slicedArr := makeRawStringView(mem, nil, []arrow.ViewHeader{sh0, sh1}, sliceA, sliceB)
	sliceA.Release()
	sliceB.Release()
	defer slicedArr.Release()

	oneIdx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0]`)
	defer oneIdx.Release()
	copiedSlice, err := compute.TakeArray(ctx, slicedArr, oneIdx)
	require.NoError(t, err)
	defer copiedSlice.Release()
	require.Len(t, copiedSlice.Data().Buffers(), 3)
	assert.Nil(t, copiedSlice.Data().Buffers()[2].Parent())
	assert.Equal(t, 24, copiedSlice.Data().Buffers()[2].Len())
	assert.Equal(t, payload[10:34], copiedSlice.(*array.StringView).Value(0))

	// Two SliceBuffers sharing the same 4096B parent deduplicate the root capacity once,
	// so 171 alternating takes (4104B >= 4096B) retain both slices instead of copying.
	ib := array.NewInt32Builder(mem)
	for i := 0; i < 171; i++ {
		ib.Append(int32(i % 2))
	}
	altIdx := ib.NewArray()
	ib.Release()
	defer altIdx.Release()
	retainedSlices, err := compute.TakeArray(ctx, slicedArr, altIdx)
	require.NoError(t, err)
	defer retainedSlices.Release()
	require.Len(t, retainedSlices.Data().Buffers(), 4)
	assert.Same(t, sliceA, retainedSlices.Data().Buffers()[2])
	assert.Same(t, sliceB, retainedSlices.Data().Buffers()[3])
	assert.Equal(t, payload[10:34], retainedSlices.(*array.StringView).Value(0))
	assert.Equal(t, payload[100:124], retainedSlices.(*array.StringView).Value(1))

	// A Buffer created via NewBufferBytes(large[:24]) has Go backing capacity len(large),
	// so selecting 24 bytes must copy instead of pinning the large backing array.
	largeBacking := make([]byte, 4096)
	copy(largeBacking, payload[10:34])
	subSliceBuf := memory.NewBufferBytes(largeBacking[:24])
	var bh0 arrow.ViewHeader
	bh0.SetString(payload[10:34])
	bh0.SetIndexOffset(0, 0)
	subSliceArr := makeRawStringView(mem, nil, []arrow.ViewHeader{bh0}, subSliceBuf)
	defer subSliceArr.Release()

	copiedBacking, err := compute.TakeArray(ctx, subSliceArr, oneIdx)
	require.NoError(t, err)
	defer copiedBacking.Release()
	require.Len(t, copiedBacking.Data().Buffers(), 3)
	assert.NotSame(t, subSliceBuf, copiedBacking.Data().Buffers()[2])
	assert.Less(t, cap(copiedBacking.Data().Buffers()[2].Buf()), len(largeBacking))
	assert.Equal(t, payload[10:34], copiedBacking.(*array.StringView).Value(0))
}

func TestBinaryViewNestedSelection(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	longA := "nested_outline_string_alpha"
	longB := "nested_outline_string_beta_"

	idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[2, 0, null]`)
	defer idx.Release()
	flt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, false, true]`)
	defer flt.Release()

	cases := []struct {
		name       string
		dt         arrow.DataType
		inJSON     string
		wantTake   string
		wantFilter string
	}{
		{
			name: "struct",
			dt: arrow.StructOf(
				arrow.Field{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true},
				arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			),
			inJSON:     `[{"s":"in","i":1},{"s":null,"i":2},{"s":"` + longA + `","i":3}]`,
			wantTake:   `[{"s":"` + longA + `","i":3},{"s":"in","i":1},null]`,
			wantFilter: `[{"s":"in","i":1},{"s":"` + longA + `","i":3}]`,
		},
		{
			name:       "list",
			dt:         arrow.ListOf(arrow.BinaryTypes.StringView),
			inJSON:     `[["in","` + longA + `"],null,["` + longB + `"]]`,
			wantTake:   `[["` + longB + `"],["in","` + longA + `"],null]`,
			wantFilter: `[["in","` + longA + `"],["` + longB + `"]]`,
		},
		{
			name:       "fixed_size_list",
			dt:         arrow.FixedSizeListOf(2, arrow.BinaryTypes.StringView),
			inJSON:     `[["a","` + longA + `"],null,["` + longB + `","b"]]`,
			wantTake:   `[["` + longB + `","b"],["a","` + longA + `"],null]`,
			wantFilter: `[["a","` + longA + `"],["` + longB + `","b"]]`,
		},
		{
			name: "dense_union",
			dt: arrow.DenseUnionOf([]arrow.Field{
				{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true},
				{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			}, []arrow.UnionTypeCode{0, 1}),
			inJSON:     `[[0,"` + longA + `"],[1,42],[0,"short"]]`,
			wantTake:   `[[0,"short"],[0,"` + longA + `"],[0,null]]`,
			wantFilter: `[[0,"` + longA + `"],[0,"short"]]`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := mustFromJSON(t, mem, tc.dt, tc.inJSON)
			defer in.Release()

			gotTake, err := compute.TakeArray(ctx, in, idx)
			require.NoError(t, err)
			defer gotTake.Release()
			wantTake := mustFromJSON(t, mem, tc.dt, tc.wantTake)
			defer wantTake.Release()
			assert.True(t, array.Equal(wantTake, gotTake))

			gotFlt, err := compute.FilterArray(ctx, in, flt, *compute.DefaultFilterOptions())
			require.NoError(t, err)
			defer gotFlt.Release()
			wantFlt := mustFromJSON(t, mem, tc.dt, tc.wantFilter)
			defer wantFlt.Release()
			assert.True(t, array.Equal(wantFlt, gotFlt))
		})
	}
}

func TestBinaryViewEdgeCases(t *testing.T) {
	t.Run("non_nil_empty_validity", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		payload := "outline_value_with_empty_valid"
		buf := makeDataBuf(mem, payload)
		defer buf.Release()
		var h0, h1 arrow.ViewHeader
		h0.SetString("short")
		h1.SetString(payload)
		h1.SetIndexOffset(0, 0)

		arr := makeRawStringView(mem, memory.NewBufferBytes([]byte{}), []arrow.ViewHeader{h0, h1}, buf)
		defer arr.Release()

		idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1, 0]`)
		defer idx.Release()
		gotTake, err := compute.TakeArray(ctx, arr, idx)
		require.NoError(t, err)
		defer gotTake.Release()
		assert.Equal(t, payload, gotTake.(*array.StringView).Value(0))
		assert.Equal(t, "short", gotTake.(*array.StringView).Value(1))

		fltData := array.NewData(arrow.FixedWidthTypes.Boolean, 2, []*memory.Buffer{memory.NewBufferBytes([]byte{}), memory.NewBufferBytes([]byte{0b11})}, nil, 0, 0)
		flt := array.MakeFromData(fltData)
		fltData.Release()
		defer flt.Release()
		gotFlt, err := compute.FilterArray(ctx, arr, flt, *compute.DefaultFilterOptions())
		require.NoError(t, err)
		defer gotFlt.Release()
		assert.Equal(t, "short", gotFlt.(*array.StringView).Value(0))
		assert.Equal(t, payload, gotFlt.(*array.StringView).Value(1))

		idxData := array.NewData(arrow.PrimitiveTypes.Int32, 2, []*memory.Buffer{memory.NewBufferBytes([]byte{}), memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{1, 0}))}, nil, 0, 0)
		idxEmptyValid := array.MakeFromData(idxData)
		idxData.Release()
		defer idxEmptyValid.Release()
		gotTakeSel, err := compute.TakeArray(ctx, arr, idxEmptyValid)
		require.NoError(t, err)
		defer gotTakeSel.Release()
		assert.Equal(t, payload, gotTakeSel.(*array.StringView).Value(0))
		assert.Equal(t, "short", gotTakeSel.(*array.StringView).Value(1))
	})

	t.Run("dirty_allocator_validity_padding", func(t *testing.T) {
		checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer checked.AssertSize(t, 0)
		mem := dirtyAllocator{checked}
		ctx := compute.WithAllocator(context.Background(), mem)

		in := buildViewArray(memory.DefaultAllocator, arrow.BinaryTypes.StringView, []*string{
			strPtr("a"), nil, strPtr("outline_dirty_allocator_value"), strPtr("b"),
		})
		defer in.Release()

		idx := mustFromJSON(t, memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, `[0, 1, 2]`)
		defer idx.Release()
		gotTake, err := compute.TakeArray(ctx, in, idx)
		require.NoError(t, err)
		defer gotTake.Release()
		require.NoError(t, array.ValidateFull(gotTake))
		assert.Zero(t, gotTake.Data().Buffers()[0].Bytes()[0]>>3)

		flt := mustFromJSON(t, memory.DefaultAllocator, arrow.FixedWidthTypes.Boolean, `[true, true, true, false]`)
		defer flt.Release()
		gotFlt, err := compute.FilterArray(ctx, in, flt, *compute.DefaultFilterOptions())
		require.NoError(t, err)
		defer gotFlt.Release()
		require.NoError(t, array.ValidateFull(gotFlt))
		assert.Zero(t, gotFlt.Data().Buffers()[0].Bytes()[0]>>3)
	})

	t.Run("scalar_value_array_filter", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		sc := compute.NewDatum(scalar.NewStringViewScalar("scalar_outline_string_value"))
		defer sc.Release()
		flt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, false]`)
		defer flt.Release()
		fltDatum := compute.NewDatum(flt)
		defer fltDatum.Release()

		out, err := compute.Filter(ctx, sc, fltDatum, *compute.DefaultFilterOptions())
		if out != nil {
			out.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrNotImplemented)
	})
}

func TestBinaryViewMalformedMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	dataBuf := memory.NewBufferBytes([]byte("0123456789abcdef"))
	makeHdrBuf := func(size, bufIdx, bufOff int32) *memory.Buffer {
		raw := make([]byte, arrow.ViewHeaderSizeBytes)
		endian.Native.PutUint32(raw[0:4], uint32(size))
		endian.Native.PutUint32(raw[8:12], uint32(bufIdx))
		endian.Native.PutUint32(raw[12:16], uint32(bufOff))
		return memory.NewBufferBytes(raw)
	}

	cases := []struct {
		name string
		data arrow.ArrayData
		flt  string
	}{
		{"truncated_headers", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, memory.NewBufferBytes(make([]byte, 8))}, nil, 0, 0), `[true]`},
		{"negative_length", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, makeHdrBuf(-1, 0, 0)}, nil, 0, 0), `[true]`},
		{"oob_buffer_index", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, makeHdrBuf(16, 1, 0), dataBuf}, nil, 0, 0), `[true]`},
		{"negative_buffer_index", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, makeHdrBuf(16, -1, 0), dataBuf}, nil, 0, 0), `[true]`},
		{"negative_buffer_offset", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, makeHdrBuf(16, 0, -1), dataBuf}, nil, 0, 0), `[true]`},
		{"oob_buffer_offset", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, makeHdrBuf(16, 0, 4), dataBuf}, nil, 0, 0), `[true]`},
		{"truncated_validity", array.NewData(arrow.BinaryTypes.BinaryView, 9, []*memory.Buffer{memory.NewBufferBytes([]byte{0xff}), memory.NewBufferBytes(make([]byte, 9*arrow.ViewHeaderSizeBytes))}, nil, 1, 0), `[true,false,false,false,false,false,false,false,false]`},
	}

	idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0]`)
	defer idx.Release()
	idxDatum := compute.NewDatum(idx)
	defer idxDatum.Release()

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.data.Release()
			valDatum := compute.NewDatum(tc.data)
			defer valDatum.Release()

			out, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, idxDatum)
			if out != nil {
				out.Release()
			}
			assert.ErrorIs(t, err, arrow.ErrInvalid)

			flt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, tc.flt)
			defer flt.Release()
			fltDatum := compute.NewDatum(flt)
			defer fltDatum.Release()

			out, err = compute.Filter(ctx, valDatum, fltDatum, *compute.DefaultFilterOptions())
			if out != nil {
				out.Release()
			}
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestBinaryViewSelectionValidationAndNestedErrorCleanup(t *testing.T) {
	t.Run("truncated_and_empty_unknown_nulls_selection", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		vals := mustFromJSON(t, mem, arrow.BinaryTypes.StringView,
			`["a0","a1","a2","a3","a4","a5","a6","a7","outline_value_nine"]`)
		defer vals.Release()
		valDatum := compute.NewDatum(vals)
		defer valDatum.Release()

		// 9 elements require 2 validity bytes; 1 byte must return ErrInvalid instead of panicking.
		truncFltData := array.NewData(arrow.FixedWidthTypes.Boolean, 9,
			[]*memory.Buffer{memory.NewBufferBytes([]byte{0xff}), memory.NewBufferBytes([]byte{0xff, 0x01})},
			nil, 1, 0)
		defer truncFltData.Release()
		truncFltDatum := compute.NewDatum(truncFltData)
		defer truncFltDatum.Release()
		out, err := compute.Filter(ctx, valDatum, truncFltDatum, *compute.DefaultFilterOptions())
		if out != nil {
			out.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrInvalid)

		idxRaw := make([]int32, 9)
		truncIdxData := array.NewData(arrow.PrimitiveTypes.Int32, 9,
			[]*memory.Buffer{memory.NewBufferBytes([]byte{0xff}), memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(idxRaw))},
			nil, 1, 0)
		defer truncIdxData.Release()
		truncIdxDatum := compute.NewDatum(truncIdxData)
		defer truncIdxDatum.Release()
		out, err = compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, truncIdxDatum)
		if out != nil {
			out.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrInvalid)

		// Non-nil 0-byte validity bitmap with UnknownNullCount must normalize cleanly in Filter and Take.
		emptyValidFltData := array.NewData(arrow.FixedWidthTypes.Boolean, 9,
			[]*memory.Buffer{memory.NewBufferBytes([]byte{}), memory.NewBufferBytes([]byte{0x01, 0x01})},
			nil, array.UnknownNullCount, 0)
		defer emptyValidFltData.Release()
		emptyValidFltDatum := compute.NewDatum(emptyValidFltData)
		defer emptyValidFltDatum.Release()
		for _, behavior := range []compute.NullSelectionBehavior{compute.SelectionDropNulls, compute.SelectionEmitNulls} {
			got, err := compute.Filter(ctx, valDatum, emptyValidFltDatum, compute.FilterOptions{NullSelection: behavior})
			require.NoError(t, err)
			gotArr := got.(*compute.ArrayDatum).MakeArray()
			got.Release()
			assert.Equal(t, 2, gotArr.Len())
			assert.Equal(t, "a0", gotArr.(*array.StringView).Value(0))
			assert.Equal(t, "outline_value_nine", gotArr.(*array.StringView).Value(1))
			gotArr.Release()
		}

		emptyValidIdxData := array.NewData(arrow.PrimitiveTypes.Int32, 2,
			[]*memory.Buffer{memory.NewBufferBytes([]byte{}), memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{8, 0}))},
			nil, array.UnknownNullCount, 0)
		defer emptyValidIdxData.Release()
		emptyValidIdxDatum := compute.NewDatum(emptyValidIdxData)
		defer emptyValidIdxDatum.Release()
		gotTake, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, emptyValidIdxDatum)
		require.NoError(t, err)
		gotTakeArr := gotTake.(*compute.ArrayDatum).MakeArray()
		gotTake.Release()
		assert.Equal(t, "outline_value_nine", gotTakeArr.(*array.StringView).Value(0))
		assert.Equal(t, "a0", gotTakeArr.(*array.StringView).Value(1))
		gotTakeArr.Release()

		// Struct<StringView, int32> where int32 has nulls: Take with non-nil empty index bitmap
		// and Filter with empty UnknownNullCount or truncated filter bitmap must not panic.
		stType := arrow.StructOf(
			arrow.Field{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true},
			arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		)
		stArr := mustFromJSON(t, mem, stType, `[
			{"s": "a0", "i": 1}, {"s": "a1", "i": null}, {"s": "a2", "i": 3},
			{"s": "a3", "i": null}, {"s": "a4", "i": 5}, {"s": "a5", "i": 6},
			{"s": "a6", "i": 7}, {"s": "a7", "i": 8}, {"s": "outline_value_nine", "i": null}
		]`)
		defer stArr.Release()
		stDatum := compute.NewDatum(stArr)
		defer stDatum.Release()

		stTake, err := compute.Take(ctx, *compute.DefaultTakeOptions(), stDatum, emptyValidIdxDatum)
		require.NoError(t, err)
		stTakeArr := stTake.(*compute.ArrayDatum).MakeArray().(*array.Struct)
		stTake.Release()
		assert.Equal(t, "outline_value_nine", stTakeArr.Field(0).(*array.StringView).Value(0))
		assert.True(t, stTakeArr.Field(1).IsNull(0))
		assert.Equal(t, "a0", stTakeArr.Field(0).(*array.StringView).Value(1))
		assert.Equal(t, int32(1), stTakeArr.Field(1).(*array.Int32).Value(1))
		stTakeArr.Release()

		for _, behavior := range []compute.NullSelectionBehavior{compute.SelectionDropNulls, compute.SelectionEmitNulls} {
			stFlt, err := compute.Filter(ctx, stDatum, emptyValidFltDatum, compute.FilterOptions{NullSelection: behavior})
			require.NoError(t, err)
			stFltArr := stFlt.(*compute.ArrayDatum).MakeArray().(*array.Struct)
			stFlt.Release()
			assert.Equal(t, 2, stFltArr.Len())
			assert.Equal(t, "a0", stFltArr.Field(0).(*array.StringView).Value(0))
			assert.Equal(t, "outline_value_nine", stFltArr.Field(0).(*array.StringView).Value(1))
			stFltArr.Release()
		}

		out, err = compute.Filter(ctx, stDatum, truncFltDatum, *compute.DefaultFilterOptions())
		if out != nil {
			out.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrInvalid)

		// FilterRecordBatch and FilterTable fast paths with empty UnknownNullCount validity,
		// truncated mask data, and multi-chunk error cleanup under CheckedAllocator.
		schema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true}}, nil)
		rb := array.NewRecordBatch(schema, []arrow.Array{vals}, int64(vals.Len()))
		defer rb.Release()

		allTrueEmptyValidData := array.NewData(arrow.FixedWidthTypes.Boolean, 9,
			[]*memory.Buffer{memory.NewBufferBytes([]byte{}), memory.NewBufferBytes([]byte{0xff, 0x01})},
			nil, array.UnknownNullCount, 0)
		allTrueEmptyValid := array.NewBooleanData(allTrueEmptyValidData)
		allTrueEmptyValidData.Release()
		defer allTrueEmptyValid.Release()

		gotRB, err := compute.FilterRecordBatch(ctx, rb, allTrueEmptyValid, compute.DefaultFilterOptions())
		require.NoError(t, err)
		assert.Equal(t, int64(9), gotRB.NumRows())
		gotRB.Release()

		truncDataMaskData := array.NewData(arrow.FixedWidthTypes.Boolean, 9,
			[]*memory.Buffer{nil, memory.NewBufferBytes([]byte{0xff})},
			nil, 0, 0)
		truncDataMask := array.NewBooleanData(truncDataMaskData)
		truncDataMaskData.Release()
		defer truncDataMask.Release()

		badRB, err := compute.FilterRecordBatch(ctx, rb, truncDataMask, compute.DefaultFilterOptions())
		if badRB != nil {
			badRB.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrInvalid)

		// Multi-chunk FilterTable: chunk 0 passes, chunk 1 fails mask validation, chunk 2 remains unprocessed.
		// All rechunked column and filter slices must be released (0 leaked bytes).
		colC0 := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `["outline_chunk_zero_a","b"]`)
		colC1 := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `["c0","c1","c2","c3","c4","c5","c6","c7","outline_chunk_one_z"]`)
		colC2 := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `["outline_chunk_two_ok"]`)
		colChunked := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{colC0, colC1, colC2})
		colC0.Release()
		colC1.Release()
		colC2.Release()
		col := arrow.NewColumn(schema.Field(0), colChunked)
		colChunked.Release()
		tbl := array.NewTable(schema, []arrow.Column{*col}, int64(col.Len()))
		col.Release()
		defer tbl.Release()

		fltC0 := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, false]`)
		fltC2 := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true]`)
		fltChunked := arrow.NewChunked(arrow.FixedWidthTypes.Boolean, []arrow.Array{fltC0, truncDataMask, fltC2})
		fltC0.Release()
		fltC2.Release()
		defer fltChunked.Release()
		fltTblDatum := compute.NewDatum(fltChunked)
		defer fltTblDatum.Release()

		badTbl, err := compute.FilterTable(ctx, tbl, fltTblDatum, compute.DefaultFilterOptions())
		if badTbl != nil {
			badTbl.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	})

	t.Run("nested_child_selection_error_releases_parent", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		// Malformed StringView child: non-inline header pointing to out-of-range buffer index 1.
		badHdr := make([]byte, arrow.ViewHeaderSizeBytes)
		endian.Native.PutUint32(badHdr[0:4], 16)
		endian.Native.PutUint32(badHdr[8:12], 1)
		badChild := array.NewData(arrow.BinaryTypes.StringView, 1,
			[]*memory.Buffer{nil, memory.NewBufferBytes(badHdr), memory.NewBufferBytes([]byte("0123456789abcdef"))},
			nil, 0, 0)
		defer badChild.Release()

		idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0]`)
		defer idx.Release()
		idxDatum := compute.NewDatum(idx)
		defer idxDatum.Release()

		flt := mustFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true]`)
		defer flt.Release()
		fltDatum := compute.NewDatum(flt)
		defer fltDatum.Release()

		checkNestedErr := func(name string, parentData arrow.ArrayData) {
			t.Run(name, func(t *testing.T) {
				defer parentData.Release()
				pd := compute.NewDatum(parentData)
				defer pd.Release()

				out, err := compute.Take(ctx, *compute.DefaultTakeOptions(), pd, idxDatum)
				if out != nil {
					out.Release()
				}
				assert.ErrorIs(t, err, arrow.ErrInvalid)

				out, err = compute.Filter(ctx, pd, fltDatum, *compute.DefaultFilterOptions())
				if out != nil {
					out.Release()
				}
				assert.ErrorIs(t, err, arrow.ErrInvalid)
			})
		}

		// List<StringView>
		listOffs := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1}))
		checkNestedErr("list", array.NewData(arrow.ListOf(arrow.BinaryTypes.StringView), 1,
			[]*memory.Buffer{nil, listOffs}, []arrow.ArrayData{badChild}, 0, 0))

		// Struct<i: int32, s: StringView> (first child allocates before second fails)
		okInt := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[42]`)
		defer okInt.Release()
		structType := arrow.StructOf(
			arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			arrow.Field{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true},
		)
		checkNestedErr("struct", array.NewData(structType, 1,
			[]*memory.Buffer{nil}, []arrow.ArrayData{okInt.Data(), badChild}, 0, 0))

		// Map<int32, StringView>
		mapType := arrow.MapOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.StringView)
		entriesData := array.NewData(mapType.Elem(), 1,
			[]*memory.Buffer{nil}, []arrow.ArrayData{okInt.Data(), badChild}, 0, 0)
		mapData := array.NewData(mapType, 1,
			[]*memory.Buffer{nil, listOffs}, []arrow.ArrayData{entriesData}, 0, 0)
		entriesData.Release()
		checkNestedErr("map", mapData)

		// DenseUnion<i: int32, s: StringView>
		unionType := arrow.DenseUnionOf([]arrow.Field{
			{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true},
		}, []arrow.UnionTypeCode{0, 1})
		typeCodes := memory.NewBufferBytes([]byte{1})
		offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0}))
		checkNestedErr("dense_union", array.NewData(unionType, 1,
			[]*memory.Buffer{nil, typeCodes, offsets}, []arrow.ArrayData{okInt.Data(), badChild}, 0, 0))
	})
}

func TestBinaryViewChunkedTake(t *testing.T) {
	t.Run("multi_chunk_values_and_indices", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		c0 := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `["short_0", null, "outline_value_from_chunk_zero"]`)
		defer c0.Release()
		cEmpty := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `[]`)
		defer cEmpty.Release()
		c1 := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `["outline_value_from_chunk_one", "inline_1", null]`)
		defer c1.Release()

		chunkedVals := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{c0, cEmpty, c1})
		defer chunkedVals.Release()
		valDatum := compute.NewDatum(chunkedVals)
		defer valDatum.Release()

		for _, idxType := range []arrow.DataType{
			arrow.PrimitiveTypes.Int8,
			arrow.PrimitiveTypes.Int32,
			arrow.PrimitiveTypes.Uint64,
		} {
			ic0 := mustFromJSON(t, mem, idxType, `[3, 1, null, 0]`)
			ic1 := mustFromJSON(t, mem, idxType, `[5, 2, 4]`)
			chunkedIdx := arrow.NewChunked(idxType, []arrow.Array{ic0, ic1})
			ic0.Release()
			ic1.Release()
			idxDatum := compute.NewDatum(chunkedIdx)

			out, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, idxDatum)
			require.NoError(t, err)
			res := out.(*compute.ChunkedDatum).Value
			require.Len(t, res.Chunks(), 2)
			for _, ch := range res.Chunks() {
				require.NoError(t, array.ValidateFull(ch))
			}

			want0 := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `["outline_value_from_chunk_one", null, null, "short_0"]`)
			want1 := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `[null, "outline_value_from_chunk_zero", "inline_1"]`)
			assert.Truef(t, array.Equal(want0, res.Chunk(0)), "chunk0 mismatch for %s", idxType)
			assert.Truef(t, array.Equal(want1, res.Chunk(1)), "chunk1 mismatch for %s", idxType)

			want0.Release()
			want1.Release()
			out.Release()
			idxDatum.Release()
			chunkedIdx.Release()
		}
	})

	t.Run("sparse_and_empty_take_do_not_copy_all_headers", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		// 2 chunks × 8192 rows = 256 KiB of headers if concatenated.
		makeChunk := func(prefix string) arrow.Array {
			b := array.NewStringViewBuilder(mem)
			defer b.Release()
			for i := 0; i < 8192; i++ {
				b.Append(fmt.Sprintf("%s_outline_payload_%05d", prefix, i))
			}
			return b.NewArray()
		}
		c0 := makeChunk("c0")
		defer c0.Release()
		c1 := makeChunk("c1")
		defer c1.Release()

		chunkedVals := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{c0, c1})
		defer chunkedVals.Release()
		valDatum := compute.NewDatum(chunkedVals)
		defer valDatum.Release()

		sparseIdx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[16000]`)
		defer sparseIdx.Release()
		idxDatum := compute.NewDatum(sparseIdx)
		defer idxDatum.Release()

		allocBefore := mem.CurrentAlloc()
		out, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, idxDatum)
		require.NoError(t, err)
		defer out.Release()
		assert.Less(t, mem.CurrentAlloc()-allocBefore, 4096)

		res := out.(*compute.ChunkedDatum).Value
		require.Len(t, res.Chunks(), 1)
		assert.Equal(t, "c1_outline_payload_07808", res.Chunk(0).(*array.StringView).Value(0))

		emptyIdx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[]`)
		defer emptyIdx.Release()
		emptyDatum := compute.NewDatum(emptyIdx)
		defer emptyDatum.Release()
		emptyOut, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, emptyDatum)
		require.NoError(t, err)
		defer emptyOut.Release()
		assert.Zero(t, emptyOut.(*compute.ChunkedDatum).Value.Len())
	})

	t.Run("unused_nil_variadic_slot_and_dirty_allocator", func(t *testing.T) {
		checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer checked.AssertSize(t, 0)
		dirty := &dirtyAllocator{Allocator: checked}
		ctx := compute.WithAllocator(context.Background(), dirty)

		payload0 := "chunk0_outline_payload_valid"
		payload1 := "chunk1_outline_payload_valid"
		buf0 := makeDataBuf(checked, payload0)
		buf1 := makeDataBuf(checked, payload1)
		defer buf0.Release()
		defer buf1.Release()

		var h0, h1 arrow.ViewHeader
		h0.SetString(payload0)
		h0.SetIndexOffset(0, 0)
		h1.SetString(payload1)
		h1.SetIndexOffset(1, 0)

		// Chunk 0 has an unused nil variadic slot at Buffers[3]; chunk 1 has an unused nil slot at Buffers[2].
		c0 := makeRawStringView(checked, nil, []arrow.ViewHeader{h0}, buf0, nil)
		defer c0.Release()
		c1 := makeRawStringView(checked, nil, []arrow.ViewHeader{h1}, nil, buf1)
		defer c1.Release()

		chunkedVals := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{c0, c1})
		defer chunkedVals.Release()
		valDatum := compute.NewDatum(chunkedVals)
		defer valDatum.Release()

		idx := mustFromJSON(t, checked, arrow.PrimitiveTypes.Int32, `[1, null, 0]`)
		defer idx.Release()
		idxDatum := compute.NewDatum(idx)
		defer idxDatum.Release()

		out, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, idxDatum)
		require.NoError(t, err)
		defer out.Release()

		res := out.(*compute.ChunkedDatum).Value
		require.Len(t, res.Chunks(), 1)
		sv := res.Chunk(0).(*array.StringView)
		require.NoError(t, array.ValidateFull(sv))
		assert.Equal(t, payload1, sv.Value(0))
		assert.True(t, sv.IsNull(1))
		assert.Equal(t, payload0, sv.Value(2))

		// Verify zeroed null header and zeroed trailing validity padding bits under dirtyAllocator.
		hdrs := arrow.ViewHeaderTraits.CastFromBytes(sv.Data().Buffers()[1].Bytes())
		assert.Equal(t, arrow.ViewHeader{}, hdrs[1])
		validByte := sv.Data().Buffers()[0].Bytes()[0]
		assert.Zero(t, validByte&^byte(0b111))
	})

	t.Run("error_cleanup_across_chunks", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		good := mustFromJSON(t, mem, arrow.BinaryTypes.StringView, `["good_outline_payload_value"]`)
		defer good.Release()
		badHdr := make([]byte, arrow.ViewHeaderSizeBytes)
		endian.Native.PutUint32(badHdr[0:4], 16)
		endian.Native.PutUint32(badHdr[8:12], 1)
		badData := array.NewData(arrow.BinaryTypes.StringView, 1,
			[]*memory.Buffer{nil, memory.NewBufferBytes(badHdr), memory.NewBufferBytes([]byte("0123456789abcdef"))},
			nil, 0, 0)
		bad := array.MakeFromData(badData)
		badData.Release()
		defer bad.Release()

		chunkedVals := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{good, bad})
		defer chunkedVals.Release()
		valDatum := compute.NewDatum(chunkedVals)
		defer valDatum.Release()

		// Output chunk 0 succeeds; output chunk 1 fails on malformed view — chunk 0 must be released.
		ic0 := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0]`)
		ic1 := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1]`)
		chunkedIdx := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{ic0, ic1})
		ic0.Release()
		ic1.Release()
		defer chunkedIdx.Release()
		idxDatum := compute.NewDatum(chunkedIdx)
		defer idxDatum.Release()

		out, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, idxDatum)
		if out != nil {
			out.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrInvalid)

		// Truncated index validity bitmap must return ErrInvalid instead of panicking.
		truncIdxData := array.NewData(arrow.PrimitiveTypes.Int32, 9,
			[]*memory.Buffer{memory.NewBufferBytes([]byte{0xff}), memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(make([]int32, 9)))},
			nil, 1, 0)
		truncIdx := array.MakeFromData(truncIdxData)
		truncIdxData.Release()
		defer truncIdx.Release()
		truncChunked := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{truncIdx})
		defer truncChunked.Release()
		truncDatum := compute.NewDatum(truncChunked)
		defer truncDatum.Release()

		out, err = compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, truncDatum)
		if out != nil {
			out.Release()
		}
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	})

	t.Run("retains_shared_source_buffers_across_chunks", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		payloadA := strings.Repeat("shared_chunk_payload_a00", 64) // 1536 bytes
		payloadB := strings.Repeat("shared_chunk_payload_b11", 64) // 1536 bytes
		sharedBuf := makeDataBuf(mem, payloadA+payloadB)           // 3072 bytes (multiple of 64)
		extraBuf := makeDataBuf(mem, strings.Repeat("extra_chunk_payload_c222", 64))
		unusedBuf := makeDataBuf(mem, strings.Repeat("unused_chunk_payload_000", 64))

		var h0, h1, h2 arrow.ViewHeader
		h0.SetString(payloadA)
		h0.SetIndexOffset(1, 0) // buffer index 1 in chunk 0 (after unusedBuf)
		h1.SetString(payloadB)
		h1.SetIndexOffset(0, int32(len(payloadA))) // buffer index 0 in chunk 1 (same sharedBuf)
		h2.SetString(strings.Repeat("extra_chunk_payload_c222", 64))
		h2.SetIndexOffset(1, 0) // buffer index 1 in chunk 1

		c0 := makeRawStringView(mem, nil, []arrow.ViewHeader{h0}, unusedBuf, sharedBuf)
		c1 := makeRawStringView(mem, nil, []arrow.ViewHeader{h1, h2}, sharedBuf, extraBuf)
		unusedBuf.Release()
		sharedBuf.Release()
		extraBuf.Release()

		chunkedVals := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{c0, c1})
		c0.Release()
		c1.Release()
		valDatum := compute.NewDatum(chunkedVals)

		// Repeat indices across both chunks so copiedBytes >> roots.totalBytes (retention path).
		idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0, 1, 2, 0, 1, 2, 0, 1, 2]`)
		defer idx.Release()
		idxDatum := compute.NewDatum(idx)
		defer idxDatum.Release()

		out, err := compute.Take(ctx, *compute.DefaultTakeOptions(), valDatum, idxDatum)
		require.NoError(t, err)
		defer out.Release()

		// Release chunked inputs before verifying retained buffer identity and readable output.
		valDatum.Release()
		chunkedVals.Release()

		res := out.(*compute.ChunkedDatum).Value
		require.Len(t, res.Chunks(), 1)
		sv := res.Chunk(0).(*array.StringView)
		require.NoError(t, array.ValidateFull(sv))

		outBufs := sv.Data().Buffers()
		// sharedBuf appears in both chunks but must be deduplicated into one output slot, followed by extraBuf.
		require.Len(t, outBufs, 4)
		assert.Same(t, sharedBuf, outBufs[2])
		assert.Same(t, extraBuf, outBufs[3])
		outHdrs := arrow.ViewHeaderTraits.CastFromBytes(outBufs[1].Bytes())
		assert.Equal(t, int32(0), outHdrs[0].BufferIndex())
		assert.Equal(t, int32(0), outHdrs[1].BufferIndex())
		assert.Equal(t, int32(1), outHdrs[2].BufferIndex())
		assert.Equal(t, payloadA, sv.Value(0))
		assert.Equal(t, payloadB, sv.Value(1))
		assert.Equal(t, strings.Repeat("extra_chunk_payload_c222", 64), sv.Value(2))
	})

	t.Run("nested_chunked_take_with_nil_variadic_slots", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		p0 := "nested_chunk0_outline_payload"
		p1 := "nested_chunk1_outline_payload"
		b0 := makeDataBuf(mem, p0)
		b1 := makeDataBuf(mem, p1)
		defer b0.Release()
		defer b1.Release()

		var h0, h1 arrow.ViewHeader
		h0.SetString(p0)
		h0.SetIndexOffset(0, 0)
		h1.SetString(p1)
		h1.SetIndexOffset(1, 0)

		sv0 := makeRawStringView(mem, nil, []arrow.ViewHeader{h0}, b0, nil)
		defer sv0.Release()
		sv1 := makeRawStringView(mem, nil, []arrow.ViewHeader{h1}, nil, b1)
		defer sv1.Release()

		// Multi-chunk List<StringView> with unused nil payload-buffer slots.
		listOff := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1}))
		l0Data := array.NewData(arrow.ListOf(arrow.BinaryTypes.StringView), 1, []*memory.Buffer{nil, listOff}, []arrow.ArrayData{sv0.Data()}, 0, 0)
		l1Data := array.NewData(arrow.ListOf(arrow.BinaryTypes.StringView), 1, []*memory.Buffer{nil, listOff}, []arrow.ArrayData{sv1.Data()}, 0, 0)
		l0 := array.NewListData(l0Data)
		l1 := array.NewListData(l1Data)
		l0Data.Release()
		l1Data.Release()
		defer l0.Release()
		defer l1.Release()

		chunkedList := arrow.NewChunked(l0.DataType(), []arrow.Array{l0, l1})
		defer chunkedList.Release()
		listDatum := compute.NewDatum(chunkedList)
		defer listDatum.Release()

		idx := mustFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1, 0]`)
		defer idx.Release()
		idxDatum := compute.NewDatum(idx)
		defer idxDatum.Release()

		gotList, err := compute.Take(ctx, *compute.DefaultTakeOptions(), listDatum, idxDatum)
		require.NoError(t, err)
		defer gotList.Release()
		listRes := gotList.(*compute.ChunkedDatum).Value.Chunk(0).(*array.List)
		require.NoError(t, array.ValidateFull(listRes))
		listVals := listRes.ListValues().(*array.StringView)
		assert.Equal(t, p1, listVals.Value(0))
		assert.Equal(t, p0, listVals.Value(1))

		// Multi-chunk Struct<s: StringView> with unused nil payload-buffer slots.
		st0, err := array.NewStructArrayWithFields([]arrow.Array{sv0}, []arrow.Field{{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true}})
		require.NoError(t, err)
		defer st0.Release()
		st1, err := array.NewStructArrayWithFields([]arrow.Array{sv1}, []arrow.Field{{Name: "s", Type: arrow.BinaryTypes.StringView, Nullable: true}})
		require.NoError(t, err)
		defer st1.Release()

		chunkedStruct := arrow.NewChunked(st0.DataType(), []arrow.Array{st0, st1})
		defer chunkedStruct.Release()
		structDatum := compute.NewDatum(chunkedStruct)
		defer structDatum.Release()

		gotStruct, err := compute.Take(ctx, *compute.DefaultTakeOptions(), structDatum, idxDatum)
		require.NoError(t, err)
		defer gotStruct.Release()
		stRes := gotStruct.(*compute.ChunkedDatum).Value.Chunk(0).(*array.Struct)
		require.NoError(t, array.ValidateFull(stRes))
		assert.Equal(t, p1, stRes.Field(0).(*array.StringView).Value(0))
		assert.Equal(t, p0, stRes.Field(0).(*array.StringView).Value(1))
	})
}
