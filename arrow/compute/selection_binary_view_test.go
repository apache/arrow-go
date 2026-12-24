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

	payload0 := "buffer_zero_unreferenced_payload"
	payload1 := "buffer_one_referenced_payload_ok"
	payload2 := "buffer_two_referenced_payload_ok"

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
