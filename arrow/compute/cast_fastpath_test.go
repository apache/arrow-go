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
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildMultiBufferView(t *testing.T, mem memory.Allocator, dt arrow.DataType, count int, makeVal func(i int) ([]byte, bool)) arrow.Array {
	t.Helper()
	bldr := array.NewBuilder(mem, dt)
	defer bldr.Release()

	for i := 0; i < count; i++ {
		val, valid := makeVal(i)
		if !valid {
			bldr.AppendNull()
			continue
		}
		switch b := bldr.(type) {
		case *array.BinaryViewBuilder:
			b.Append(val)
		case *array.StringViewBuilder:
			b.Append(string(val))
		default:
			t.Fatalf("unexpected view builder %T", bldr)
		}
	}
	arr := bldr.NewArray()
	require.Greater(t, len(arr.Data().Buffers()), 3, "test precondition: expected multi-buffer view")
	return arr
}

func makeNullMaskedView(t *testing.T, mem memory.Allocator, base arrow.Array, nullIndices []int, unknownNullCount bool) arrow.Array {
	t.Helper()
	d := base.Data().(*array.Data).Copy()
	defer d.Release()
	if d.Buffers()[0] != nil {
		d.Buffers()[0].Release()
	}
	bm := memory.NewResizableBuffer(mem)
	bm.Resize(int(bitutil.BytesForBits(int64(base.Len()))))
	if orig := base.NullBitmapBytes(); len(orig) > 0 {
		bitutil.CopyBitmap(orig, base.Data().Offset(), base.Len(), bm.Bytes(), 0)
	} else {
		bitutil.SetBitsTo(bm.Bytes(), 0, int64(base.Len()), true)
	}
	for _, idx := range nullIndices {
		bitutil.SetBitTo(bm.Bytes(), idx, false)
	}
	d.Buffers()[0] = bm
	if unknownNullCount {
		d.SetNullN(array.UnknownNullCount)
	} else {
		d.SetNullN(base.Len() - bitutil.CountSetBits(bm.Bytes(), 0, base.Len()))
	}
	return array.MakeFromData(d)
}

func TestCastViewZeroCopyFastPath(t *testing.T) {
	const count = 400
	longValid := []byte(strings.Repeat("a", 200))
	inlineValid := []byte("short")

	makeMixed := func(i int) ([]byte, bool) {
		if i%7 == 0 {
			return nil, false
		}
		if i%3 == 0 {
			return inlineValid, true
		}
		return longValid, true
	}

	for _, tc := range []struct {
		name     string
		from, to arrow.DataType
	}{
		{"binary_view_to_string_view", arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView},
		{"string_view_to_binary_view", arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView},
	} {
		t.Run(tc.name+"/array_release_input_first", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			in := buildMultiBufferView(t, mem, tc.from, count, makeMixed)
			inBufs := append([]*memory.Buffer(nil), in.Data().Buffers()...)

			got, err := compute.CastArray(ctx, in, compute.SafeCastOptions(tc.to))
			require.NoError(t, err)

			assert.Equal(t, len(inBufs), len(got.Data().Buffers()))
			for i := range inBufs {
				assert.Same(t, inBufs[i], got.Data().Buffers()[i])
			}

			// Release input before reading output to verify buffer refcounts.
			in.Release()
			defer got.Release()

			assert.Equal(t, count, got.Len())
			for i := 0; i < count; i++ {
				want, valid := makeMixed(i)
				assert.Equal(t, !valid, got.IsNull(i))
				if valid {
					assert.Equal(t, string(want), castBufferTestValue(got, i))
				}
			}
		})

		t.Run(tc.name+"/sliced_and_empty", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			base := buildMultiBufferView(t, mem, tc.from, count, makeMixed)
			defer base.Release()

			sliced := array.NewSlice(base, 13, count-5)
			defer sliced.Release()

			got, err := compute.CastArray(ctx, sliced, compute.SafeCastOptions(tc.to))
			require.NoError(t, err)
			defer got.Release()

			assert.Equal(t, sliced.Data().Offset(), got.Data().Offset())
			assert.Equal(t, len(sliced.Data().Buffers()), len(got.Data().Buffers()))
			for i := range sliced.Data().Buffers() {
				assert.Same(t, sliced.Data().Buffers()[i], got.Data().Buffers()[i])
			}
			assertCastBufferContents(t, sliced, got)

			empty := array.NewSlice(base, 10, 10)
			defer empty.Release()
			gotEmpty, err := compute.CastArray(ctx, empty, compute.SafeCastOptions(tc.to))
			require.NoError(t, err)
			defer gotEmpty.Release()
			assert.Equal(t, 0, gotEmpty.Len())
		})

		t.Run(tc.name+"/chunked", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			c1 := buildMultiBufferView(t, mem, tc.from, count, makeMixed)
			c2Base := buildMultiBufferView(t, mem, tc.from, count, makeMixed)
			c2 := array.NewSlice(c2Base, 5, 100)
			c2Base.Release()

			chunked := arrow.NewChunked(tc.from, []arrow.Array{c1, c2})
			c1Bufs := append([]*memory.Buffer(nil), c1.Data().Buffers()...)
			c2Bufs := append([]*memory.Buffer(nil), c2.Data().Buffers()...)
			c1.Release()
			c2.Release()

			inDatum := compute.NewDatum(chunked)
			chunked.Release()

			outDatum, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(tc.to))
			require.NoError(t, err)
			inDatum.Release()
			defer outDatum.Release()

			outChunked := outDatum.(*compute.ChunkedDatum).Value
			require.Equal(t, 2, len(outChunked.Chunks()))
			for i := range c1Bufs {
				assert.Same(t, c1Bufs[i], outChunked.Chunk(0).Data().Buffers()[i])
			}
			for i := range c2Bufs {
				assert.Same(t, c2Bufs[i], outChunked.Chunk(1).Data().Buffers()[i])
			}
			assert.Equal(t, count+95, outChunked.Len())
		})
	}

	t.Run("scalar_fallback", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		bvBuf := memory.NewBufferBytes([]byte("hello view scalar"))
		bvScalar := scalar.NewBinaryViewScalar(bvBuf)
		bvDatum := compute.NewDatum(bvScalar)
		defer bvDatum.Release()

		svOut, err := compute.CastDatum(ctx, bvDatum, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		defer svOut.Release()
		assert.Equal(t, "hello view scalar", string(svOut.(*compute.ScalarDatum).Value.(*scalar.StringView).Value.Bytes()))

		bvBack, err := compute.CastDatum(ctx, svOut, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
		require.NoError(t, err)
		defer bvBack.Release()
		assert.Equal(t, "hello view scalar", string(bvBack.(*compute.ScalarDatum).Value.(*scalar.BinaryView).Value.Bytes()))

		strOut, err := compute.CastDatum(ctx, bvDatum, compute.SafeCastOptions(arrow.BinaryTypes.String))
		require.NoError(t, err)
		defer strOut.Release()
		assert.Equal(t, "hello view scalar", string(strOut.(*compute.ScalarDatum).Value.(*scalar.String).Value.Bytes()))
	})
}

func TestCastBinaryViewUTF8Validation(t *testing.T) {
	const count = 400
	longValid := []byte(strings.Repeat("b", 200))
	longInvalid := append([]byte(strings.Repeat("x", 198)), 0xff, 0xfe)
	inlineInvalid := []byte{0xff, 0xfe, 'a'}

	targets := []arrow.DataType{
		arrow.BinaryTypes.StringView,
		arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeString,
	}

	for _, target := range targets {
		t.Run(target.String()+"/invalid_out_of_line", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			in := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, count, func(i int) ([]byte, bool) {
				if i == count-1 {
					return longInvalid, true
				}
				return longValid, true
			})
			defer in.Release()

			_, err := compute.CastArray(ctx, in, compute.SafeCastOptions(target))
			require.ErrorIs(t, err, arrow.ErrInvalid)

			// Slice excluding the trailing invalid element succeeds.
			validSlice := array.NewSlice(in, 0, count-1)
			defer validSlice.Release()
			gotValid, err := compute.CastArray(ctx, validSlice, compute.SafeCastOptions(target))
			require.NoError(t, err)
			gotValid.Release()

			// AllowInvalidUtf8 accepts the invalid element.
			opts := compute.SafeCastOptions(target)
			opts.AllowInvalidUtf8 = true
			gotUnsafe, err := compute.CastArray(ctx, in, opts)
			require.NoError(t, err)
			gotUnsafe.Release()
		})

		t.Run(target.String()+"/slice_past_leading_invalid", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			in := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, count, func(i int) ([]byte, bool) {
				if i == 0 {
					return longInvalid, true
				}
				return longValid, true
			})
			defer in.Release()

			_, err := compute.CastArray(ctx, in, compute.SafeCastOptions(target))
			require.ErrorIs(t, err, arrow.ErrInvalid)

			validSlice := array.NewSlice(in, 1, count)
			defer validSlice.Release()
			got, err := compute.CastArray(ctx, validSlice, compute.SafeCastOptions(target))
			require.NoError(t, err)
			assertCastBufferContents(t, validSlice, got)
			got.Release()
		})

		t.Run(target.String()+"/invalid_inline", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			in := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, count, func(i int) ([]byte, bool) {
				if i == 10 {
					return inlineInvalid, true
				}
				return longValid, true
			})
			defer in.Release()

			_, err := compute.CastArray(ctx, in, compute.SafeCastOptions(target))
			require.ErrorIs(t, err, arrow.ErrInvalid)
		})

		t.Run(target.String()+"/invalid_in_null_slot_ignored", func(t *testing.T) {
			for _, unknownNulls := range []bool{false, true} {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				base := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, count, func(i int) ([]byte, bool) {
					if i == 5 {
						return inlineInvalid, true
					}
					if i == count-2 {
						return longInvalid, true
					}
					return longValid, true
				})
				masked := makeNullMaskedView(t, mem, base, []int{5, count - 2}, unknownNulls)
				base.Release()
				defer masked.Release()

				got, err := compute.CastArray(ctx, masked, compute.SafeCastOptions(target))
				require.NoError(t, err)
				assertCastBufferContents(t, masked, got)
				got.Release()
			}
		})

		t.Run(target.String()+"/chunked_error_releases_prior_chunks", func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			ctx := compute.WithAllocator(context.Background(), mem)

			c1 := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, count, func(i int) ([]byte, bool) {
				return longValid, true
			})
			c2 := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, count, func(i int) ([]byte, bool) {
				if i == 10 {
					return longInvalid, true
				}
				return longValid, true
			})
			chunked := arrow.NewChunked(arrow.BinaryTypes.BinaryView, []arrow.Array{c1, c2})
			c1.Release()
			c2.Release()
			inDatum := compute.NewDatum(chunked)
			chunked.Release()
			defer inDatum.Release()

			_, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(target))
			require.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestCastMultiBufferViewToBinaryFastPath(t *testing.T) {
	const count = 405
	longStr := []byte(strings.Repeat("z", 200))
	inlineStr := []byte("inline")

	makeMixed := func(i int) ([]byte, bool) {
		if i%6 == 0 {
			return nil, false
		}
		if i%4 == 0 {
			return inlineStr, true
		}
		return longStr, true
	}

	viewTypes := []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView}
	targetTypes := []arrow.DataType{
		arrow.BinaryTypes.Binary,
		arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.LargeString,
	}

	for _, from := range viewTypes {
		for _, to := range targetTypes {
			t.Run(from.String()+"->"+to.String(), func(t *testing.T) {
				checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer checked.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), dirtyAllocator{checked})

				in := buildMultiBufferView(t, checked, from, count, makeMixed)
				// Length 401 (401%8 == 1) leaves 7 trailing padding bits in the last validity byte.
				sliced := array.NewSlice(in, 3, 404)
				in.Release()

				got, err := compute.CastArray(ctx, sliced, compute.SafeCastOptions(to))
				require.NoError(t, err)
				assertCastBufferContents(t, sliced, got)
				sliced.Release()
				defer got.Release()

				bm := got.Data().Buffers()[0].Bytes()
				assert.Equal(t, byte(0), bm[len(bm)-1]>>1, "trailing validity padding bits must be zero")
			})
		}
	}

	t.Run("all_null_and_empty_sliced_multi_buffer", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), dirtyAllocator{mem})

		base := buildMultiBufferView(t, mem, arrow.BinaryTypes.StringView, count, func(i int) ([]byte, bool) {
			return longStr, true
		})
		defer base.Release()

		empty := array.NewSlice(base, 10, 10)
		defer empty.Release()
		gotEmpty, err := compute.CastArray(ctx, empty, compute.SafeCastOptions(arrow.BinaryTypes.String))
		require.NoError(t, err)
		assert.Equal(t, 0, gotEmpty.Len())
		gotEmpty.Release()

		allNullIdx := make([]int, count)
		for i := range allNullIdx {
			allNullIdx[i] = i
		}
		allNull := makeNullMaskedView(t, mem, base, allNullIdx, true)
		defer allNull.Release()

		gotAllNull, err := compute.CastArray(ctx, allNull, compute.SafeCastOptions(arrow.BinaryTypes.LargeString))
		require.NoError(t, err)
		assertCastBufferContents(t, allNull, gotAllNull)
		bm := gotAllNull.Data().Buffers()[0].Bytes()
		assert.Equal(t, byte(0), bm[len(bm)-1]>>5, "trailing validity padding bits must be zero")
		gotAllNull.Release()
	})

	t.Run("mixed_single_and_multi_buffer_chunked", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		b := array.NewStringViewBuilder(mem)
		b.Append("small")
		b.AppendNull()
		c1 := b.NewArray()
		b.Release()
		c2 := buildMultiBufferView(t, mem, arrow.BinaryTypes.StringView, count, makeMixed)

		chunked := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{c1, c2})
		inDatum := compute.NewDatum(chunked)
		chunked.Release()

		outDatum, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(arrow.BinaryTypes.String))
		require.NoError(t, err)
		inDatum.Release()
		defer outDatum.Release()

		outChunked := outDatum.(*compute.ChunkedDatum).Value
		require.Equal(t, 2, len(outChunked.Chunks()))
		assertCastBufferContents(t, c1, outChunked.Chunk(0))
		assertCastBufferContents(t, c2, outChunked.Chunk(1))
		c1.Release()
		c2.Release()
	})

	t.Run("int32_offset_overflow", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		// Build a multi-buffer BinaryView whose headers reuse a 1 MiB buffer 2049 times (> 2 GiB total).
		const (
			bufSize = 1 << 20
			n       = 2049
		)
		dataBuf1 := memory.NewResizableBuffer(mem)
		dataBuf1.Resize(bufSize)
		dataBuf2 := memory.NewResizableBuffer(mem)
		dataBuf2.Resize(16)

		headersBuf := memory.NewResizableBuffer(mem)
		headersBuf.Resize(arrow.ViewHeaderTraits.BytesRequired(n))
		headers := arrow.ViewHeaderTraits.CastFromBytes(headersBuf.Bytes())
		for i := range headers {
			headers[i].SetBytes(dataBuf1.Bytes())
			headers[i].SetIndexOffset(0, 0)
		}

		viewData := array.NewData(arrow.BinaryTypes.BinaryView, n,
			[]*memory.Buffer{nil, headersBuf, dataBuf1, dataBuf2}, nil, 0, 0)
		headersBuf.Release()
		dataBuf1.Release()
		dataBuf2.Release()
		arr := array.MakeFromData(viewData)
		viewData.Release()
		defer arr.Release()

		for _, to := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.String} {
			opts := compute.SafeCastOptions(to)
			opts.AllowInvalidUtf8 = true
			_, err := compute.CastArray(ctx, arr, opts)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			assert.ErrorContains(t, err, "input array too large")
		}
	})
}

func TestCastViewMalformedHeadersAndMetadataEdgeCases(t *testing.T) {
	writeRawHeader := func(buf []byte, size, bufIdx, bufOff int32) {
		endian.Native.PutUint32(buf[0:4], uint32(size))
		endian.Native.PutUint32(buf[8:12], uint32(bufIdx))
		endian.Native.PutUint32(buf[12:16], uint32(bufOff))
	}

	malformedCases := []struct {
		name               string
		size, bufIdx, boff int32
	}{
		{"negative_length", -1, 0, 0},
		{"negative_buf_index", 20, -1, 0},
		{"oob_buf_index", 20, 1, 0},
		{"negative_buf_offset", 20, 0, -1},
		{"oob_buf_offset_len", 20, 0, 12},
	}

	targets := []arrow.DataType{
		arrow.BinaryTypes.StringView,
		arrow.BinaryTypes.Binary,
		arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.LargeString,
	}

	for _, mc := range malformedCases {
		for _, to := range targets {
			t.Run(mc.name+"/"+to.String(), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				headersBuf := memory.NewResizableBuffer(mem)
				headersBuf.Resize(arrow.ViewHeaderTraits.BytesRequired(1))
				writeRawHeader(headersBuf.Bytes(), mc.size, mc.bufIdx, mc.boff)

				dataBuf := memory.NewResizableBuffer(mem)
				dataBuf.Resize(24)

				d := array.NewData(arrow.BinaryTypes.BinaryView, 1,
					[]*memory.Buffer{nil, headersBuf, dataBuf}, nil, 0, 0)
				headersBuf.Release()
				dataBuf.Release()
				arr := array.MakeFromData(d)
				d.Release()
				defer arr.Release()

				_, err := compute.CastArray(ctx, arr, compute.SafeCastOptions(to))
				require.ErrorIs(t, err, arrow.ErrInvalid)
			})
		}
	}

	t.Run("non_nil_empty_validity_buffer", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		b := array.NewBinaryViewBuilder(mem)
		b.Append([]byte("hello"))
		b.Append([]byte(strings.Repeat("x", 32)))
		base := b.NewArray()
		b.Release()

		emptyValidity := memory.NewResizableBuffer(mem)
		emptyValidity.Resize(0)
		bufs := append([]*memory.Buffer(nil), base.Data().Buffers()...)
		bufs[0] = emptyValidity
		d := array.NewData(arrow.BinaryTypes.BinaryView, base.Len(), bufs, nil, array.UnknownNullCount, 0)
		emptyValidity.Release()
		base.Release()
		arr := array.MakeFromData(d)
		d.Release()
		defer arr.Release()

		for _, to := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.String} {
			got, err := compute.CastArray(ctx, arr, compute.SafeCastOptions(to))
			require.NoError(t, err)
			assert.Equal(t, 0, got.NullN())
			assert.Equal(t, 2, got.Len())
			got.Release()
		}
	})

	t.Run("unknown_null_count_with_nil_bitmap", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		// View array with nil validity bitmap and UnknownNullCount.
		b := array.NewBinaryViewBuilder(mem)
		b.Append([]byte("abc"))
		b.Append([]byte(strings.Repeat("y", 32)))
		baseView := b.NewArray()
		b.Release()

		viewBufs := append([]*memory.Buffer(nil), baseView.Data().Buffers()...)
		viewBufs[0] = nil
		viewData := array.NewData(arrow.BinaryTypes.BinaryView, baseView.Len(),
			viewBufs, nil, array.UnknownNullCount, 0)
		baseView.Release()
		require.Nil(t, viewData.Buffers()[0])
		viewArr := array.MakeFromData(viewData)
		viewData.Release()
		defer viewArr.Release()

		for _, to := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.String} {
			got, err := compute.CastArray(ctx, viewArr, compute.SafeCastOptions(to))
			require.NoError(t, err)
			assert.Equal(t, 0, got.NullN())
			got.Release()
		}

		// Timestamp array with nil validity bitmap and UnknownNullCount.
		tsFrom := &arrow.TimestampType{Unit: arrow.Microsecond}
		tsTo := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
		baseTS, _, err := array.FromJSON(mem, tsFrom, strings.NewReader(`[1, 2, 3]`))
		require.NoError(t, err)
		tsBufs := append([]*memory.Buffer(nil), baseTS.Data().Buffers()...)
		tsBufs[0] = nil
		tsData := array.NewData(tsFrom, baseTS.Len(),
			tsBufs, nil, array.UnknownNullCount, 0)
		baseTS.Release()
		require.Nil(t, tsData.Buffers()[0])
		tsArr := array.MakeFromData(tsData)
		tsData.Release()
		defer tsArr.Release()

		gotTS, err := compute.CastArray(ctx, tsArr, compute.SafeCastOptions(tsTo))
		require.NoError(t, err)
		assert.Equal(t, 0, gotTS.NullN())
		gotTS.Release()
	})
}

func TestCastTimestampTimezoneZeroCopyFastPath(t *testing.T) {
	units := []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond}

	for _, unit := range units {
		for _, dir := range []struct {
			name     string
			from, to *arrow.TimestampType
		}{
			{"naive_to_utc", &arrow.TimestampType{Unit: unit}, &arrow.TimestampType{Unit: unit, TimeZone: "UTC"}},
			{"utc_to_naive", &arrow.TimestampType{Unit: unit, TimeZone: "UTC"}, &arrow.TimestampType{Unit: unit}},
		} {
			t.Run(unit.String()+"/"+dir.name, func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				ctx := compute.WithAllocator(context.Background(), mem)

				in, _, err := array.FromJSON(mem, dir.from, strings.NewReader(`[10, 20, null, 40, 50]`))
				require.NoError(t, err)
				sliced := array.NewSlice(in, 1, 4)
				in.Release()

				inBufs := append([]*memory.Buffer(nil), sliced.Data().Buffers()...)
				got, err := compute.CastArray(ctx, sliced, compute.SafeCastOptions(dir.to))
				require.NoError(t, err)

				assert.Equal(t, len(inBufs), len(got.Data().Buffers()))
				for i := range inBufs {
					assert.Same(t, inBufs[i], got.Data().Buffers()[i])
				}
				assert.Equal(t, sliced.Data().Offset(), got.Data().Offset())

				// Release input first to confirm buffer ownership.
				sliced.Release()
				defer got.Release()

				tsOut := got.(*array.Timestamp)
				outType := tsOut.DataType().(*arrow.TimestampType)
				assert.Equal(t, dir.to.Unit, outType.Unit)
				assert.Equal(t, dir.to.TimeZone, outType.TimeZone)
				assert.True(t, arrow.TypeEqual(dir.to, tsOut.DataType()))
				require.Equal(t, 3, tsOut.Len())
				assert.Equal(t, arrow.Timestamp(20), tsOut.Value(0))
				assert.True(t, tsOut.IsNull(1))
				assert.Equal(t, arrow.Timestamp(40), tsOut.Value(2))
			})
		}
	}

	t.Run("chunked_zero_copy", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		from := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "America/New_York"}
		to := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}

		a1, _, err := array.FromJSON(mem, from, strings.NewReader(`[1, null, 3]`))
		require.NoError(t, err)
		a2 := array.NewSlice(a1, 1, 3)

		c1Bufs := append([]*memory.Buffer(nil), a1.Data().Buffers()...)
		c2Bufs := append([]*memory.Buffer(nil), a2.Data().Buffers()...)

		chunked := arrow.NewChunked(from, []arrow.Array{a1, a2})
		a1.Release()
		a2.Release()
		inDatum := compute.NewDatum(chunked)
		chunked.Release()

		outDatum, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(to))
		require.NoError(t, err)
		inDatum.Release()
		defer outDatum.Release()

		outChunked := outDatum.(*compute.ChunkedDatum).Value
		outType := outChunked.DataType().(*arrow.TimestampType)
		assert.Equal(t, to.Unit, outType.Unit)
		assert.Equal(t, to.TimeZone, outType.TimeZone)
		assert.True(t, arrow.TypeEqual(to, outChunked.DataType()))
		require.Equal(t, 2, len(outChunked.Chunks()))
		for _, ch := range outChunked.Chunks() {
			chType := ch.DataType().(*arrow.TimestampType)
			assert.Equal(t, to.Unit, chType.Unit)
			assert.Equal(t, to.TimeZone, chType.TimeZone)
			assert.True(t, arrow.TypeEqual(to, ch.DataType()))
		}
		for i := range c1Bufs {
			assert.Same(t, c1Bufs[i], outChunked.Chunk(0).Data().Buffers()[i])
		}
		for i := range c2Bufs {
			assert.Same(t, c2Bufs[i], outChunked.Chunk(1).Data().Buffers()[i])
		}
	})

	t.Run("scalar_fallback", func(t *testing.T) {
		from := &arrow.TimestampType{Unit: arrow.Microsecond}
		to := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
		inDatum := compute.NewDatum(scalar.NewTimestampScalar(42, from))
		defer inDatum.Release()

		outDatum, err := compute.CastDatum(context.Background(), inDatum, compute.SafeCastOptions(to))
		require.NoError(t, err)
		defer outDatum.Release()

		sc := outDatum.(*compute.ScalarDatum).Value.(*scalar.Timestamp)
		assert.Equal(t, arrow.Timestamp(42), sc.Value)
		assert.True(t, arrow.TypeEqual(to, sc.DataType()))
	})
}

type cancelOnAlloc struct {
	memory.Allocator
	cancel func()
	fired  bool
}

func (a *cancelOnAlloc) Allocate(size int) []byte {
	if !a.fired {
		a.fired = true
		a.cancel()
	}
	return a.Allocator.Allocate(size)
}

func TestCastFastPathsCanceledContext(t *testing.T) {
	t.Run("pre_canceled", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		sentinel := errors.New("cast canceled")
		ctx, cancel := context.WithCancelCause(compute.WithAllocator(context.Background(), mem))
		cancel(sentinel)

		longValid := []byte(strings.Repeat("a", 200))
		bv := buildMultiBufferView(t, mem, arrow.BinaryTypes.BinaryView, 400, func(i int) ([]byte, bool) {
			return longValid, true
		})
		defer bv.Release()

		_, err := compute.CastArray(ctx, bv, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.ErrorIs(t, err, sentinel)

		_, err = compute.CastArray(ctx, bv, compute.SafeCastOptions(arrow.BinaryTypes.String))
		require.ErrorIs(t, err, sentinel)

		ts, _, err := array.FromJSON(mem, &arrow.TimestampType{Unit: arrow.Microsecond}, strings.NewReader(`[1, 2, 3]`))
		require.NoError(t, err)
		defer ts.Release()

		_, err = compute.CastArray(ctx, ts, compute.SafeCastOptions(&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}))
		require.ErrorIs(t, err, sentinel)
	})

	t.Run("mid_chunk_canceled_releases_prior_chunks", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		longValid := []byte(strings.Repeat("a", 200))
		c1 := buildMultiBufferView(t, mem, arrow.BinaryTypes.StringView, 400, func(i int) ([]byte, bool) {
			return longValid, true
		})
		c2 := buildMultiBufferView(t, mem, arrow.BinaryTypes.StringView, 400, func(i int) ([]byte, bool) {
			return longValid, true
		})
		chunked := arrow.NewChunked(arrow.BinaryTypes.StringView, []arrow.Array{c1, c2})
		c1.Release()
		c2.Release()
		inDatum := compute.NewDatum(chunked)
		chunked.Release()
		defer inDatum.Release()

		sentinel := errors.New("canceled mid chunk")
		ctx, cancel := context.WithCancelCause(context.Background())
		ctx = compute.WithAllocator(ctx, &cancelOnAlloc{
			Allocator: mem,
			cancel:    func() { cancel(sentinel) },
		})

		_, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(arrow.BinaryTypes.String))
		require.ErrorIs(t, err, sentinel)
	})
}

func TestCastFastPathRespectsExecChunkSize(t *testing.T) {
	withChunkSize := func(mem memory.Allocator, sz int64) context.Context {
		ctx := compute.WithAllocator(context.Background(), mem)
		ectx := compute.GetExecCtx(ctx)
		ectx.ChunkSize = sz
		return compute.SetExecCtx(ctx, ectx)
	}

	t.Run("array_datum_within_and_exceeding_chunk_size", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := withChunkSize(mem, 2)

		longA := strings.Repeat("a", 20)
		longB := strings.Repeat("b", 20)

		buildView := func(vals []string, valid []bool) arrow.Array {
			b := array.NewBinaryViewBuilder(mem)
			defer b.Release()
			for i, v := range vals {
				if !valid[i] {
					b.AppendNull()
				} else {
					b.Append([]byte(v))
				}
			}
			return b.NewArray()
		}

		// len == chunkSize -> ArrayDatum.
		smallView := buildView([]string{"hi", longA}, []bool{true, true})
		defer smallView.Release()
		smallDatum := compute.NewDatum(smallView)
		defer smallDatum.Release()

		for _, to := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.Binary} {
			out, err := compute.CastDatum(ctx, smallDatum, compute.SafeCastOptions(to))
			require.NoError(t, err)
			ad, ok := out.(*compute.ArrayDatum)
			require.True(t, ok, "expected ArrayDatum for len<=ChunkSize (%s)", to)
			assert.Equal(t, int64(2), ad.Len())
			out.Release()
		}

		// len > chunkSize -> ChunkedDatum with chunks [2, 2, 1].
		largeView := buildView(
			[]string{"v0", longA, "", longB, "v4"},
			[]bool{true, true, false, true, true},
		)
		defer largeView.Release()
		largeDatum := compute.NewDatum(largeView)
		defer largeDatum.Release()

		for _, to := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.Binary} {
			out, err := compute.CastDatum(ctx, largeDatum, compute.SafeCastOptions(to))
			require.NoError(t, err)
			cd, ok := out.(*compute.ChunkedDatum)
			require.True(t, ok, "expected ChunkedDatum for len>ChunkSize (%s)", to)
			require.Equal(t, 3, len(cd.Value.Chunks()))
			assert.Equal(t, 2, cd.Value.Chunk(0).Len())
			assert.Equal(t, 2, cd.Value.Chunk(1).Len())
			assert.Equal(t, 1, cd.Value.Chunk(2).Len())
			assert.Equal(t, 1, cd.Value.NullN())
			out.Release()
		}

		// Timestamp same-unit timezone cast: with default PreallocContiguous=true,
		// len=5 with ChunkSize=2 stays a single ArrayDatum so CastArray never panics.
		tsFrom := &arrow.TimestampType{Unit: arrow.Microsecond}
		tsTo := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
		tsArr, _, err := array.FromJSON(mem, tsFrom, strings.NewReader(`[1, null, 3, 4, 5]`))
		require.NoError(t, err)
		defer tsArr.Release()
		tsDatum := compute.NewDatum(tsArr)
		defer tsDatum.Release()

		outTS, err := compute.CastDatum(ctx, tsDatum, compute.SafeCastOptions(tsTo))
		require.NoError(t, err)
		adTS, ok := outTS.(*compute.ArrayDatum)
		require.True(t, ok, "expected single ArrayDatum when PreallocContiguous=true")
		assert.Equal(t, int64(5), adTS.Len())
		assert.Equal(t, int64(1), adTS.NullN())
		outTS.Release()

		castedTS, err := compute.CastArray(ctx, tsArr, compute.SafeCastOptions(tsTo))
		require.NoError(t, err)
		assert.True(t, arrow.TypeEqual(tsTo, castedTS.DataType()))
		assert.Equal(t, 5, castedTS.Len())
		assert.Equal(t, 1, castedTS.NullN())
		castedTS.Release()

		// With PreallocContiguous=false, ChunkSize=2 splits into chunks [2, 2, 1].
		ectxSplit := compute.GetExecCtx(ctx)
		ectxSplit.PreallocContiguous = false
		ctxSplit := compute.SetExecCtx(ctx, ectxSplit)
		outTSSplit, err := compute.CastDatum(ctxSplit, tsDatum, compute.SafeCastOptions(tsTo))
		require.NoError(t, err)
		cdTS, ok := outTSSplit.(*compute.ChunkedDatum)
		require.True(t, ok)
		require.Equal(t, 3, len(cdTS.Value.Chunks()))
		assert.Equal(t, []int{2, 2, 1}, []int{cdTS.Value.Chunk(0).Len(), cdTS.Value.Chunk(1).Len(), cdTS.Value.Chunk(2).Len()})
		assert.Equal(t, 1, cdTS.Value.NullN())
		outTSSplit.Release()
	})

	t.Run("chunked_datum_splits_chunks_and_binary_view_to_binary", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := withChunkSize(mem, 2)

		long1 := []byte(strings.Repeat("m", 20))
		long2 := []byte(strings.Repeat("n", 20))

		b1 := array.NewBinaryViewBuilder(mem)
		b1.Append([]byte("a0"))
		b1.AppendNull()
		b1.Append(long1)
		c1 := b1.NewArray()
		b1.Release()

		b2 := array.NewBinaryViewBuilder(mem)
		b2.Append([]byte("b0"))
		b2.Append(long2)
		b2.Append([]byte("b2"))
		b2.AppendNull()
		b2.Append([]byte("b4"))
		c2 := b2.NewArray()
		b2.Release()

		chunked := arrow.NewChunked(arrow.BinaryTypes.BinaryView, []arrow.Array{c1, c2})
		c1.Release()
		c2.Release()
		inDatum := compute.NewDatum(chunked)
		chunked.Release()
		defer inDatum.Release()

		out, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(arrow.BinaryTypes.Binary))
		require.NoError(t, err)
		defer out.Release()

		cd, ok := out.(*compute.ChunkedDatum)
		require.True(t, ok)
		// Input chunks [3, 5] split by ChunkSize=2 -> [2, 1, 2, 2, 1].
		wantLens := []int{2, 1, 2, 2, 1}
		require.Equal(t, len(wantLens), len(cd.Value.Chunks()))
		for i, want := range wantLens {
			assert.Equal(t, want, cd.Value.Chunk(i).Len())
		}

		// Verify values across all resulting chunks.
		concat, err := array.Concatenate(cd.Value.Chunks(), mem)
		require.NoError(t, err)
		defer concat.Release()
		binOut := concat.(*array.Binary)
		require.Equal(t, 8, binOut.Len())
		assert.Equal(t, []byte("a0"), binOut.Value(0))
		assert.True(t, binOut.IsNull(1))
		assert.Equal(t, long1, binOut.Value(2))
		assert.Equal(t, []byte("b0"), binOut.Value(3))
		assert.Equal(t, long2, binOut.Value(4))
		assert.Equal(t, []byte("b2"), binOut.Value(5))
		assert.True(t, binOut.IsNull(6))
		assert.Equal(t, []byte("b4"), binOut.Value(7))
	})
}

func TestCastFastPathResolvesUnknownNullCount(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	t.Run("binary_view_to_string_view_sliced_mixed_and_all_null", func(t *testing.T) {
		b := array.NewBinaryViewBuilder(mem)
		b.Append([]byte("a"))
		b.AppendNull()
		b.AppendNull()
		b.Append([]byte(strings.Repeat("z", 24)))
		b.AppendNull()
		base := b.NewArray()
		b.Release()
		defer base.Release()

		// Slice [1:4] has 2 nulls, UnknownNullCount on input.
		mixed := array.NewSlice(base, 1, 4)
		defer mixed.Release()
		require.Equal(t, array.UnknownNullCount, mixed.Data().NullN())

		mixedIn := compute.NewDatum(mixed)
		defer mixedIn.Release()
		mixedOut, err := compute.CastDatum(ctx, mixedIn, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		defer mixedOut.Release()
		assert.Equal(t, int64(2), mixedOut.(*compute.ArrayDatum).NullN())

		// Slice [1:3] is all-null (2 nulls), UnknownNullCount on input.
		allNull := array.NewSlice(base, 1, 3)
		defer allNull.Release()
		require.Equal(t, array.UnknownNullCount, allNull.Data().NullN())

		allNullIn := compute.NewDatum(allNull)
		defer allNullIn.Release()
		allNullOut, err := compute.CastDatum(ctx, allNullIn, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		defer allNullOut.Release()
		assert.Equal(t, int64(2), allNullOut.(*compute.ArrayDatum).NullN())
	})

	t.Run("timestamp_sliced_all_null", func(t *testing.T) {
		from := &arrow.TimestampType{Unit: arrow.Microsecond}
		to := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
		base, _, err := array.FromJSON(mem, from, strings.NewReader(`[1, null, null, 4]`))
		require.NoError(t, err)
		defer base.Release()

		allNull := array.NewSlice(base, 1, 3)
		defer allNull.Release()
		require.Equal(t, array.UnknownNullCount, allNull.Data().NullN())

		inDatum := compute.NewDatum(allNull)
		defer inDatum.Release()
		outDatum, err := compute.CastDatum(ctx, inDatum, compute.SafeCastOptions(to))
		require.NoError(t, err)
		defer outDatum.Release()
		assert.Equal(t, int64(2), outDatum.(*compute.ArrayDatum).NullN())
	})
}

func TestCastViewFastPathTrimsTrailingNilVariadicBuffers(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	b := array.NewBinaryViewBuilder(mem)
	b.Append([]byte("short1"))
	b.Append([]byte("short2"))
	base := b.NewArray()
	b.Release()

	// Construct an inline-only BinaryView with a trailing nil variadic buffer: [nil, headers, nil].
	rawBufs := []*memory.Buffer{nil, base.Data().Buffers()[1], nil}
	rawData := array.NewData(arrow.BinaryTypes.BinaryView, base.Len(), rawBufs, nil, 0, 0)
	base.Release()
	inArr := array.MakeFromData(rawData)
	rawData.Release()
	defer inArr.Release()
	require.Equal(t, 3, len(inArr.Data().Buffers()))
	require.Nil(t, inArr.Data().Buffers()[2])

	got, err := compute.CastArray(ctx, inArr, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
	require.NoError(t, err)
	defer got.Release()
	assert.Equal(t, 2, len(got.Data().Buffers()))

	concat, err := array.Concatenate([]arrow.Array{got, got}, mem)
	require.NoError(t, err)
	defer concat.Release()
	sv := concat.(*array.StringView)
	require.Equal(t, 4, sv.Len())
	assert.Equal(t, "short1", sv.Value(0))
	assert.Equal(t, "short2", sv.Value(1))
	assert.Equal(t, "short1", sv.Value(2))
	assert.Equal(t, "short2", sv.Value(3))
}

func TestTemporalStringFallback(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)
	check := func(in arrow.Array, want []string) {
		t.Helper()
		defer in.Release()
		for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView} {
			out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(dt))
			require.NoError(t, err)
			defer out.Release()
			for i, v := range want {
				require.Equal(t, v == "", out.IsNull(i))
				if v != "" {
					require.Equal(t, v, out.ValueStr(i))
				}
			}
		}
	}
	dates := array.NewDate64Builder(mem)
	defer dates.Release()
	dates.AppendValues([]arrow.Date64{-1, 253402300800000, 0, -86400000}, []bool{true, true, false, true})
	check(dates.NewArray(), []string{"1970-01-01", "10000-01-01", "", "1969-12-31"})
	ts := array.NewTimestampBuilder(mem, &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "-03:30"})
	defer ts.Release()
	ts.AppendValues([]arrow.Timestamp{-1, 253402300800000, 2534023008000000, 0}, nil)
	check(ts.NewArray(), []string{"1969-12-31 20:29:59.999-0330", "9999-12-31 20:30:00.000-0330", "2534023008000000", "1969-12-31 20:30:00.000-0330"})
}
