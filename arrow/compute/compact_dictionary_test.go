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

//go:build go1.23

package compute_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cancelAfterErrChecksCtx struct {
	context.Context
	cancel context.CancelCauseFunc
	cause  error
	limit  int
	calls  int
}

func (c *cancelAfterErrChecksCtx) Err() error {
	c.calls++
	if c.calls >= c.limit {
		c.cancel(c.cause)
	}
	return c.Context.Err()
}

func makeDictFromJSON(t *testing.T, mem memory.Allocator, idxType, valType arrow.DataType, ordered bool, idxJSON, dictJSON string) *array.Dictionary {
	t.Helper()
	indices, _, err := array.FromJSON(mem, idxType, strings.NewReader(idxJSON))
	require.NoError(t, err)
	defer indices.Release()
	dict, _, err := array.FromJSON(mem, valType, strings.NewReader(dictJSON))
	require.NoError(t, err)
	defer dict.Release()
	return array.NewDictionaryArray(&arrow.DictionaryType{IndexType: idxType, ValueType: valType, Ordered: ordered}, indices, dict)
}

func assertDictLogicalEqual(t *testing.T, expected, actual *array.Dictionary) {
	t.Helper()
	require.NoError(t, array.ValidateFull(actual))
	require.Equal(t, expected.Len(), actual.Len())
	require.Equal(t, expected.NullN(), actual.NullN())
	require.True(t, arrow.TypeEqual(expected.DataType(), actual.DataType()))
	for i := range expected.Len() {
		if expected.IsNull(i) {
			assert.True(t, actual.IsNull(i), "row %d", i)
			continue
		}
		require.False(t, actual.IsNull(i), "row %d", i)
		assert.Equal(t, expected.ValueStr(i), actual.ValueStr(i), "row %d", i)
	}
}

func assertPass2ZeroAllocIdempotent(t *testing.T, mem *memory.CheckedAllocator, compacted *array.Dictionary) {
	t.Helper()
	before := mem.CurrentAlloc()
	pass2, err := compute.CompactDictionaryArray(compute.WithAllocator(context.Background(), mem), compacted)
	require.NoError(t, err)
	defer pass2.Release()
	assert.Same(t, compacted, pass2)
	assert.Equal(t, before, mem.CurrentAlloc())
}

func TestCompactDictionaryRegistry(t *testing.T) {
	fn, ok := compute.GetFunctionRegistry().GetFunction("compact_dictionary")
	require.True(t, ok)
	assert.Equal(t, compute.FuncMeta, fn.Kind())

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	in := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[2, null, 0, 2]`, `["a", "b", "c", "d"]`)
	defer in.Release()
	inDatum := compute.NewDatum(in)
	defer inDatum.Release()

	outDatum, err := compute.CallFunction(compute.WithAllocator(context.Background(), mem), "compact_dictionary", nil, inDatum)
	require.NoError(t, err)
	defer outDatum.Release()
	out := outDatum.(*compute.ArrayDatum).MakeArray().(*array.Dictionary)
	defer out.Release()
	assert.Equal(t, 2, out.Dictionary().Len())
	assertDictLogicalEqual(t, in, out)

	unchangedDatum := compute.NewDatum(out)
	defer unchangedDatum.Release()
	outSame, err := compute.CallFunction(compute.WithAllocator(context.Background(), mem), "compact_dictionary", nil, unchangedDatum)
	require.NoError(t, err)
	defer outSame.Release()
	assert.Same(t, out.Data(), outSame.(*compute.ArrayDatum).Value)
}

func TestCompactDictionaryIndexTypesAndOrdered(t *testing.T) {
	indexTypes := []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Uint64,
	}
	for _, idxType := range indexTypes {
		for _, ordered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/ordered=%v", idxType, ordered), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				in := makeDictFromJSON(t, mem, idxType, arrow.BinaryTypes.String, ordered, `[4, null, 1, 4, 1]`, `["u0", "k1", "u2", "u3", "k4", "u5"]`)
				defer in.Release()

				out, err := compute.CompactDictionaryArray(compute.WithAllocator(context.Background(), mem), in)
				require.NoError(t, err)
				defer out.Release()
				assert.Equal(t, 2, out.Dictionary().Len())
				assert.Equal(t, ordered, out.DataType().(*arrow.DictionaryType).Ordered)
				assertDictLogicalEqual(t, in, out)
				assert.Equal(t, 1, out.GetValueIndex(0))
				assert.Equal(t, 0, out.GetValueIndex(2))
				assertPass2ZeroAllocIdempotent(t, mem, out)
			})
		}
	}
}

func TestCompactDictionaryValueTypes(t *testing.T) {
	cases := []struct {
		name     string
		valType  arrow.DataType
		dictJSON string
	}{
		{"int64", arrow.PrimitiveTypes.Int64, `[10, 20, 30, 40]`},
		{"string", arrow.BinaryTypes.String, `["alpha", "beta", "gamma", "delta"]`},
		{"large_string", arrow.BinaryTypes.LargeString, `["a", "bb", "ccc", "dddd"]`},
		{"bool", arrow.FixedWidthTypes.Boolean, `[true, false, true, null]`},
		{"fsb", &arrow.FixedSizeBinaryType{ByteWidth: 3}, `["YWFh", "YmJi", "Y2Nj", "ZGRk"]`},
		{"decimal128", &arrow.Decimal128Type{Precision: 10, Scale: 2}, `["1.00", "2.50", "3.75", "4.00"]`},
		{"list_int32", arrow.ListOf(arrow.PrimitiveTypes.Int32), `[[1, 2], [], [3], [4, 5, 6]]`},
		{"struct", arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32}, arrow.Field{Name: "b", Type: arrow.BinaryTypes.String}), `[{"a":1,"b":"x"},{"a":2,"b":"y"},{"a":3,"b":"z"},{"a":4,"b":"w"}]`},
		{"map", arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32), `[[{"key":"a","value":1}], [{"key":"b","value":2}], [], [{"key":"d","value":4}]]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			in := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, tc.valType, false, `[3, null, 0, 3]`, tc.dictJSON)
			defer in.Release()
			out, err := compute.CompactDictionaryArray(compute.WithAllocator(context.Background(), mem), in)
			require.NoError(t, err)
			defer out.Release()
			assert.Equal(t, 2, out.Dictionary().Len())
			assertDictLogicalEqual(t, in, out)
			assertPass2ZeroAllocIdempotent(t, mem, out)
		})
	}

	t.Run("dense_union", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ut := arrow.DenseUnionOf([]arrow.Field{
			{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
		}, []arrow.UnionTypeCode{0, 1})
		ub := array.NewDenseUnionBuilder(mem, ut)
		defer ub.Release()
		ub.Append(0)
		ub.Child(0).(*array.Int32Builder).Append(10)
		ub.Append(1)
		ub.Child(1).(*array.StringBuilder).Append("drop")
		ub.Append(1)
		ub.Child(1).(*array.StringBuilder).Append("keep")
		dict := ub.NewArray()
		defer dict.Release()
		idx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[2, null, 0]`))
		require.NoError(t, err)
		defer idx.Release()
		in := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: ut}, idx, dict)
		defer in.Release()

		out, err := compute.CompactDictionaryArray(compute.WithAllocator(context.Background(), mem), in)
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, 2, out.Dictionary().Len())
		assertDictLogicalEqual(t, in, out)
		assertPass2ZeroAllocIdempotent(t, mem, out)
	})

	t.Run("nested_dictionary", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		for _, tc := range []struct {
			outerIdx, innerIdx, innerDict string
			wantOuterDict, wantInnerDict  int
		}{
			{`[3, null, 1, 3]`, `[3, 1, 0, 3]`, `["u0", "k1", "u2", "k3"]`, 2, 2},
			{`[0, 1]`, `[2, 0]`, `["a", "drop", "c"]`, 2, 2},
		} {
			inner := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, tc.innerIdx, tc.innerDict)
			outerIdx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(tc.outerIdx))
			require.NoError(t, err)
			outer := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: inner.DataType()}, outerIdx, inner)
			outerIdx.Release()
			inner.Release()

			out, err := compute.CompactDictionaryArray(ctx, outer)
			require.NoError(t, err)
			assert.Equal(t, tc.wantOuterDict, out.Dictionary().Len())
			assert.Equal(t, tc.wantInnerDict, out.Dictionary().(*array.Dictionary).Dictionary().Len())
			assertDictLogicalEqual(t, outer, out)
			assertPass2ZeroAllocIdempotent(t, mem, out)
			out.Release()
			outer.Release()
		}
	})

	t.Run("extension_nested_storage", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		fslType := arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Int32)
		storage, _, err := array.FromJSON(mem, fslType, strings.NewReader(`[[1, 2], [3, 4], [5, 6]]`))
		require.NoError(t, err)
		defer storage.Release()

		extType := extensions.NewOpaqueType(fslType, "test.opaque_fsl", "")
		extDict := array.NewExtensionArrayWithStorage(extType, storage)
		defer extDict.Release()

		idx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[2, null, 0]`))
		require.NoError(t, err)
		defer idx.Release()

		in := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: extType}, idx, extDict)
		defer in.Release()

		out, err := compute.CompactDictionaryArray(ctx, in)
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, 2, out.Dictionary().Len())
		outStorage := out.Dictionary().(array.ExtensionArray).Storage()
		require.NoError(t, array.ValidateFull(outStorage))
		assert.Equal(t, 0, out.GetValueIndex(2))
		assert.Equal(t, 1, out.GetValueIndex(0))
		assert.True(t, out.IsNull(1))
		assert.Equal(t, "[1,2]", outStorage.ValueStr(0))
		assert.Equal(t, "[5,6]", outStorage.ValueStr(1))
	})

	t.Run("string_and_large_string_invalid_utf8_in_null_slot", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		ctx := compute.WithAllocator(context.Background(), mem)

		validity := memory.NewBufferBytes([]byte{0b101})
		rawBytes := memory.NewBufferBytes([]byte{'a', 0xff, 0xfe, 'o', 'k'})
		defer validity.Release()
		defer rawBytes.Release()

		off32 := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 3, 5}))
		off64 := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{0, 1, 3, 5}))
		defer off32.Release()
		defer off64.Release()

		idx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[2, 1]`))
		require.NoError(t, err)
		defer idx.Release()

		for _, tc := range []struct {
			name string
			dt   arrow.DataType
			off  *memory.Buffer
		}{
			{"string", arrow.BinaryTypes.String, off32},
			{"large_string", arrow.BinaryTypes.LargeString, off64},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dictData := array.NewData(tc.dt, 3, []*memory.Buffer{validity, tc.off, rawBytes}, nil, 1, 0)
				dictArr := array.MakeFromData(dictData)
				dictData.Release()
				defer dictArr.Release()

				in := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: tc.dt}, idx, dictArr)
				defer in.Release()

				out, err := compute.CompactDictionaryArray(ctx, in)
				require.NoError(t, err)
				defer out.Release()
				assert.Equal(t, 2, out.Dictionary().Len())
				assert.Equal(t, 1, out.GetValueIndex(0))
				assert.Equal(t, 0, out.GetValueIndex(1))
				assert.True(t, out.Dictionary().IsNull(0))
				assert.Equal(t, "ok", out.Dictionary().ValueStr(1))
			})
		}
	})
}

func TestCompactDictionaryEdgeCases(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	t.Run("empty_and_all_used", func(t *testing.T) {
		emptyDrop := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[]`, `["a", "b"]`)
		defer emptyDrop.Release()
		out, err := compute.CompactDictionaryArray(ctx, emptyDrop)
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, 0, out.Dictionary().Len())
		assertDictLogicalEqual(t, emptyDrop, out)
		assertPass2ZeroAllocIdempotent(t, mem, out)

		emptyKeep := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[]`, `[]`)
		defer emptyKeep.Release()
		assertPass2ZeroAllocIdempotent(t, mem, emptyKeep)

		allUsed := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[1, 0, 2, 1]`, `["a", "b", "c"]`)
		defer allUsed.Release()
		assertPass2ZeroAllocIdempotent(t, mem, allUsed)

		dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
		nilDictData := array.NewDataWithDictionary(dt, 0, []*memory.Buffer{nil, nil}, 0, 0, nil)
		nilDict := array.NewDictionaryData(nilDictData)
		nilDictData.Release()
		defer nilDict.Release()
		assertPass2ZeroAllocIdempotent(t, mem, nilDict)
	})

	t.Run("all_null_sliced", func(t *testing.T) {
		in := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[0, null, null, null]`, `["a", "b"]`)
		defer in.Release()
		sliced := array.NewSlice(in, 1, 4).(*array.Dictionary)
		defer sliced.Release()
		out, err := compute.CompactDictionaryArray(ctx, sliced)
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, 3, out.NullN())
		assert.Equal(t, 0, out.Dictionary().Len())
		assertDictLogicalEqual(t, sliced, out)
		assertPass2ZeroAllocIdempotent(t, mem, out)
	})

	t.Run("sliced_indices_and_dictionary", func(t *testing.T) {
		dictFull, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["pre", "k0", "k1", "k2", "k3", "post"]`))
		require.NoError(t, err)
		defer dictFull.Release()
		dictSliced := array.NewSlice(dictFull, 1, 5)
		defer dictSliced.Release()
		idxFull, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[null, 1, null, 3]`))
		require.NoError(t, err)
		defer idxFull.Release()
		full := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}, idxFull, dictSliced)
		defer full.Release()
		sliced := array.NewSlice(full, 1, 4).(*array.Dictionary)
		defer sliced.Release()

		out, err := compute.CompactDictionaryArray(ctx, sliced)
		require.NoError(t, err)
		defer out.Release()
		assert.Equal(t, 2, out.Dictionary().Len())
		assertDictLogicalEqual(t, sliced, out)
		assertPass2ZeroAllocIdempotent(t, mem, out)
	})

	t.Run("unknown_null_count_nil_bitmap", func(t *testing.T) {
		dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
		for _, tc := range []struct {
			name, dictJSON string
			rawIdx         []uint32
			wantDictLen    int
			wantVals       []string
		}{
			{"compacted", `["a", "b", "c"]`, []uint32{2, 0}, 2, []string{"c", "a"}},
			{"unchanged", `["a", "b"]`, []uint32{1, 0}, 2, []string{"b", "a"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dict, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(tc.dictJSON))
				require.NoError(t, err)
				defer dict.Release()
				idxBuf := memory.NewResizableBuffer(mem)
				idxBuf.Resize(len(tc.rawIdx) * arrow.Int32SizeBytes)
				copy(idxBuf.Bytes(), arrow.Uint32Traits.CastToBytes(tc.rawIdx))
				d := array.NewDataWithDictionary(dt, len(tc.rawIdx), []*memory.Buffer{nil, idxBuf}, array.UnknownNullCount, 0, dict.Data().(*array.Data))
				idxBuf.Release()
				in := array.NewDictionaryData(d)
				d.Release()
				defer in.Release()

				out, err := compute.CompactDictionaryArray(ctx, in)
				require.NoError(t, err)
				defer out.Release()
				require.NoError(t, array.ValidateFull(out))
				assert.Equal(t, tc.wantDictLen, out.Dictionary().Len())
				assert.Equal(t, 0, out.NullN())
				for i, want := range tc.wantVals {
					assert.Equal(t, want, out.ValueStr(i))
				}
				assertPass2ZeroAllocIdempotent(t, mem, out)
			})
		}
	})

	t.Run("wide_sparse_and_heap_bitset", func(t *testing.T) {
		const wideLen = 1 << 28
		nullDict := array.NewNull(wideLen)
		defer nullDict.Release()
		idx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(fmt.Sprintf(`[0, %d, null, 0]`, wideLen-1)))
		require.NoError(t, err)
		defer idx.Release()
		wideIn := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.Null}, idx, nullDict)
		defer wideIn.Release()
		wideOut, err := compute.CompactDictionaryArray(ctx, wideIn)
		require.NoError(t, err)
		defer wideOut.Release()
		assert.Equal(t, 2, wideOut.Dictionary().Len())
		assert.Equal(t, 0, wideOut.GetValueIndex(0))
		assert.Equal(t, 1, wideOut.GetValueIndex(1))
		assert.True(t, wideOut.IsNull(2))
		assertPass2ZeroAllocIdempotent(t, mem, wideOut)

		// Sparse sliced indices over distinct values (exercises sparse validity offset and value mapping).
		const sparseLen = 10000
		sb := array.NewInt32Builder(mem)
		for i := range sparseLen {
			sb.Append(int32(i*7 + 1))
		}
		sparseVals := sb.NewArray()
		sb.Release()
		defer sparseVals.Release()
		sIdx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[null, 5, null, 9000]`))
		require.NoError(t, err)
		defer sIdx.Release()
		sFull := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int32}, sIdx, sparseVals)
		defer sFull.Release()
		sSliced := array.NewSlice(sFull, 1, 4).(*array.Dictionary)
		defer sSliced.Release()
		sOut, err := compute.CompactDictionaryArray(ctx, sSliced)
		require.NoError(t, err)
		defer sOut.Release()
		assert.Equal(t, 2, sOut.Dictionary().Len())
		assertDictLogicalEqual(t, sSliced, sOut)
		assertPass2ZeroAllocIdempotent(t, mem, sOut)

		const n = 5000
		db := array.NewInt32Builder(mem)
		ib := array.NewInt32Builder(mem)
		for i := range n {
			db.Append(int32(i * 3))
			if i != 1 {
				ib.Append(int32(i))
			}
		}
		dArr, iArr := db.NewArray(), ib.NewArray()
		db.Release()
		ib.Release()
		defer dArr.Release()
		defer iArr.Release()
		heapIn := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int32}, iArr, dArr)
		defer heapIn.Release()
		heapOut, err := compute.CompactDictionaryArray(ctx, heapIn)
		require.NoError(t, err)
		defer heapOut.Release()
		assert.Equal(t, n-1, heapOut.Dictionary().Len())
		assertDictLogicalEqual(t, heapIn, heapOut)
		assertPass2ZeroAllocIdempotent(t, mem, heapOut)
	})
}

func TestCompactDictionaryChunked(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)
	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}

	cEmpty := arrow.NewChunked(dt, nil)
	defer cEmpty.Release()
	outEmpty, err := compute.CompactDictionary(ctx, &compute.ChunkedDatum{Value: cEmpty})
	require.NoError(t, err)
	defer outEmpty.Release()
	assert.Same(t, cEmpty, outEmpty.(*compute.ChunkedDatum).Value)

	c0 := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[0, 1]`, `["a", "b"]`)
	defer c0.Release()
	c1 := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[1, 0]`, `["x", "y"]`)
	defer c1.Release()
	chkSame := arrow.NewChunked(dt, []arrow.Array{c0, c1})
	defer chkSame.Release()
	before := mem.CurrentAlloc()
	outSame, err := compute.CompactDictionary(ctx, &compute.ChunkedDatum{Value: chkSame})
	require.NoError(t, err)
	defer outSame.Release()
	assert.Same(t, chkSame, outSame.(*compute.ChunkedDatum).Value)
	assert.Equal(t, before, mem.CurrentAlloc())

	cSparse := makeDictFromJSON(t, mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String, false, `[2, null]`, `["x", "y", "z"]`)
	defer cSparse.Release()
	chkMixed := arrow.NewChunked(dt, []arrow.Array{c0, cSparse})
	defer chkMixed.Release()
	outMixed, err := compute.CompactDictionary(ctx, &compute.ChunkedDatum{Value: chkMixed})
	require.NoError(t, err)
	defer outMixed.Release()
	outChk := outMixed.(*compute.ChunkedDatum).Value
	assert.Same(t, c0, outChk.Chunk(0))
	assert.Equal(t, 1, outChk.Chunk(1).(*array.Dictionary).Dictionary().Len())
	assertDictLogicalEqual(t, cSparse, outChk.Chunk(1).(*array.Dictionary))

	chkChangedFirst := arrow.NewChunked(dt, []arrow.Array{cSparse, c0})
	defer chkChangedFirst.Release()
	outCF, err := compute.CompactDictionary(ctx, &compute.ChunkedDatum{Value: chkChangedFirst})
	require.NoError(t, err)
	defer outCF.Release()
	assert.Same(t, c0, outCF.(*compute.ChunkedDatum).Value.Chunk(1))

	badIdx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[5]`))
	require.NoError(t, err)
	defer badIdx.Release()
	smallDict, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["only"]`))
	require.NoError(t, err)
	defer smallDict.Release()
	cBad := array.NewDictionaryArray(dt, badIdx, smallDict)
	defer cBad.Release()
	chkErr := arrow.NewChunked(dt, []arrow.Array{cSparse, cBad})
	defer chkErr.Release()
	_, err = compute.CompactDictionary(ctx, &compute.ChunkedDatum{Value: chkErr})
	require.ErrorIs(t, err, arrow.ErrInvalid)

	t.Run("shared_dictionary_dedup", func(t *testing.T) {
		sharedDict, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a", "b", "c", "d"]`))
		require.NoError(t, err)
		defer sharedDict.Release()

		makeChunk := func(idxJSON string) *array.Dictionary {
			idx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(idxJSON))
			require.NoError(t, err)
			defer idx.Release()
			return array.NewDictionaryArray(dt, idx, sharedDict)
		}

		ch0 := makeChunk(`[2, 0, null]`)
		ch1 := makeChunk(`[3, 1]`)
		ch2 := makeChunk(`[0, 2, 2]`)
		ch3 := makeChunk(`[null, null]`)
		ch4 := makeChunk(`[null]`)
		defer ch0.Release()
		defer ch1.Release()
		defer ch2.Release()
		defer ch3.Release()
		defer ch4.Release()

		chk := arrow.NewChunked(dt, []arrow.Array{ch0, ch1, ch2, ch3, ch4})
		defer chk.Release()
		out, err := compute.CompactDictionary(ctx, &compute.ChunkedDatum{Value: chk})
		require.NoError(t, err)
		defer out.Release()

		outChk := out.(*compute.ChunkedDatum).Value
		d0 := outChk.Chunk(0).(*array.Dictionary)
		d1 := outChk.Chunk(1).(*array.Dictionary)
		d2 := outChk.Chunk(2).(*array.Dictionary)
		d3 := outChk.Chunk(3).(*array.Dictionary)
		d4 := outChk.Chunk(4).(*array.Dictionary)

		assert.Same(t, d0.Dictionary().Data(), d2.Dictionary().Data())
		assert.NotSame(t, d0.Dictionary().Data(), d1.Dictionary().Data())
		assert.Same(t, d3.Dictionary().Data(), d4.Dictionary().Data())
		assert.Equal(t, 2, d0.Dictionary().Len())
		assert.Equal(t, 2, d1.Dictionary().Len())
		assert.Equal(t, 0, d3.Dictionary().Len())
		assertDictLogicalEqual(t, ch0, d0)
		assertDictLogicalEqual(t, ch1, d1)
		assertDictLogicalEqual(t, ch2, d2)
		assertDictLogicalEqual(t, ch3, d3)
		assertDictLogicalEqual(t, ch4, d4)
	})

	t.Run("shared_dictionary_dedup_across_dense_and_sparse", func(t *testing.T) {
		const dictSize = 5000
		sb := array.NewInt32Builder(mem)
		for i := range dictSize {
			sb.Append(int32(i * 10))
		}
		bigDict := sb.NewArray()
		sb.Release()
		defer bigDict.Release()

		intDT := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int32}
		// Chunk 0 has 1,000 valid rows with span 5000 (5000 <= 1000*8 -> dense).
		ibDense := array.NewInt32Builder(mem)
		for i := range 1000 {
			if i%2 == 0 {
				ibDense.Append(0)
			} else {
				ibDense.Append(dictSize - 1)
			}
		}
		denseIdx := ibDense.NewArray()
		ibDense.Release()
		defer denseIdx.Release()
		chDense := array.NewDictionaryArray(intDT, denseIdx, bigDict)
		defer chDense.Release()

		// Chunk 1 has 2 valid rows with the exact same retained set [0, 4999] (5000 > 2*8 -> sparse).
		sparseIdx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(fmt.Sprintf(`[%d, 0]`, dictSize-1)))
		require.NoError(t, err)
		defer sparseIdx.Release()
		chSparse := array.NewDictionaryArray(intDT, sparseIdx, bigDict)
		defer chSparse.Release()

		chk := arrow.NewChunked(intDT, []arrow.Array{chDense, chSparse})
		defer chk.Release()
		out, err := compute.CompactDictionary(ctx, &compute.ChunkedDatum{Value: chk})
		require.NoError(t, err)
		defer out.Release()

		outChk := out.(*compute.ChunkedDatum).Value
		d0 := outChk.Chunk(0).(*array.Dictionary)
		d1 := outChk.Chunk(1).(*array.Dictionary)
		assert.Same(t, d0.Dictionary().Data(), d1.Dictionary().Data())
		assertDictLogicalEqual(t, chDense, d0)
		assertDictLogicalEqual(t, chSparse, d1)
	})

	t.Run("context_cancellation", func(t *testing.T) {
		cause := errors.New("custom cancel cause")
		cancelCtx, cancel := context.WithCancelCause(ctx)
		cancel(cause)

		_, err := compute.CompactDictionaryArray(cancelCtx, c0)
		require.ErrorIs(t, err, cause)

		_, err = compute.CompactDictionary(cancelCtx, &compute.ArrayDatum{Value: c0.Data()})
		require.ErrorIs(t, err, cause)

		_, err = compute.CompactDictionary(cancelCtx, &compute.ChunkedDatum{Value: chkSame})
		require.ErrorIs(t, err, cause)

		// Mid-scan cancellation inside a large array must abort promptly with 0 leaks.
		const bigLen = 10_000
		ib := array.NewInt32Builder(mem)
		for i := range bigLen {
			ib.Append(int32(i % 2))
		}
		bigIdx := ib.NewArray()
		ib.Release()
		defer bigIdx.Release()
		bigDict, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a", "b", "c"]`))
		require.NoError(t, err)
		defer bigDict.Release()
		bigArr := array.NewDictionaryArray(dt, bigIdx, bigDict)
		defer bigArr.Release()

		midCause := errors.New("mid-scan cancel")
		midBase, midCancel := context.WithCancelCause(ctx)
		defer midCancel(nil)
		midCtx := &cancelAfterErrChecksCtx{Context: midBase, cancel: midCancel, cause: midCause, limit: 3}
		_, err = compute.CompactDictionaryArray(midCtx, bigArr)
		require.ErrorIs(t, err, midCause)
	})
}

func TestCompactDictionaryDirtyAllocator(t *testing.T) {
	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), dirtyAllocator{Allocator: checked})

	for _, tc := range []struct {
		name      string
		valType   arrow.DataType
		idxJSON   string
		dictJSON  string
		sliceFrom int64
	}{
		{"string_partial_null", arrow.BinaryTypes.String, `[2, null, 0, null]`, `["a", "b", "c"]`, 0},
		{"string_all_null", arrow.BinaryTypes.String, `[null, null]`, `["a", "b"]`, 0},
		{"nullable_int32_vals", arrow.PrimitiveTypes.Int32, `[null, 1, 1, 1]`, `[10, null, 30]`, 0},
		{"nullable_bool_vals", arrow.FixedWidthTypes.Boolean, `[2, null, 1]`, `[true, null, false]`, 0},
		{"sliced_partial_null", arrow.PrimitiveTypes.Int32, `[0, 2, null, 0]`, `[10, null, 30]`, 1},
		{"sliced_all_null", arrow.BinaryTypes.String, `[0, null, null]`, `["a", "b"]`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := makeDictFromJSON(t, checked, arrow.PrimitiveTypes.Int32, tc.valType, false, tc.idxJSON, tc.dictJSON)
			defer raw.Release()
			in := raw
			if tc.sliceFrom > 0 {
				in = array.NewSlice(raw, tc.sliceFrom, int64(raw.Len())).(*array.Dictionary)
				defer in.Release()
			}
			out, err := compute.CompactDictionaryArray(ctx, in)
			require.NoError(t, err)
			defer out.Release()
			assertDictLogicalEqual(t, in, out)
			rawIdx := arrow.Int32Traits.CastFromBytes(out.Data().Buffers()[1].Bytes())
			for i := range out.Len() {
				if out.IsNull(i) {
					assert.Equal(t, int32(0), rawIdx[i])
				}
			}
		})
	}

	inner := makeDictFromJSON(t, checked, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, false, `[2, null, 0]`, `[10, null, 30]`)
	defer inner.Release()
	outerIdx, _, err := array.FromJSON(checked, arrow.PrimitiveTypes.Int32, strings.NewReader(`[2, null, 1]`))
	require.NoError(t, err)
	defer outerIdx.Release()
	nestedIn := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: inner.DataType()}, outerIdx, inner)
	defer nestedIn.Release()
	nestedOut, err := compute.CompactDictionaryArray(ctx, nestedIn)
	require.NoError(t, err)
	defer nestedOut.Release()
	assertDictLogicalEqual(t, nestedIn, nestedOut)

	ut := arrow.DenseUnionOf([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, []arrow.UnionTypeCode{0})
	ub := array.NewDenseUnionBuilder(checked, ut)
	defer ub.Release()
	ub.Append(0)
	ub.Child(0).(*array.Int32Builder).Append(7)
	uDict := ub.NewArray()
	defer uDict.Release()
	idx, _, err := array.FromJSON(checked, arrow.PrimitiveTypes.Int32, strings.NewReader(`[null]`))
	require.NoError(t, err)
	defer idx.Release()
	uIn := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: ut}, idx, uDict)
	defer uIn.Release()
	uOut, err := compute.CompactDictionaryArray(ctx, uIn)
	require.NoError(t, err)
	defer uOut.Release()
	require.NoError(t, array.ValidateFull(uOut))
}

func TestCompactDictionaryErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	_, err := compute.CompactDictionaryArray(ctx, nil)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	_, err = compute.CompactDictionaryArray(ctx, &array.Dictionary{})
	require.ErrorIs(t, err, arrow.ErrInvalid)

	var (
		nilArrDatum  *compute.ArrayDatum
		nilChkDatum  *compute.ChunkedDatum
		nilScalDatum *compute.ScalarDatum
		nilData      *array.Data
	)
	nonDict, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2]`))
	require.NoError(t, err)
	defer nonDict.Release()
	nonDictChk := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{nonDict})
	defer nonDictChk.Release()
	badEmptyChk := arrow.NewChunked(&arrow.DictionaryType{IndexType: arrow.BinaryTypes.String, ValueType: arrow.BinaryTypes.String}, nil)
	defer badEmptyChk.Release()
	badNestedDT := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: &arrow.DictionaryType{IndexType: arrow.BinaryTypes.String, ValueType: arrow.BinaryTypes.String},
	}
	badNestedChk := arrow.NewChunked(badNestedDT, nil)
	defer badNestedChk.Release()
	badNestedOuter := array.NewDataWithDictionary(badNestedDT, 1, []*memory.Buffer{memory.NewBufferBytes([]byte{0}), memory.NewBufferBytes(make([]byte, 4))}, 1, 0, nil)
	defer badNestedOuter.Release()

	for _, tc := range []struct {
		name    string
		datum   compute.Datum
		wantErr error
	}{
		{"nil_datum", nil, arrow.ErrInvalid},
		{"typed_nil_array", nilArrDatum, arrow.ErrInvalid},
		{"array_nil_value", &compute.ArrayDatum{}, arrow.ErrInvalid},
		{"typed_nil_data", &compute.ArrayDatum{Value: nilData}, arrow.ErrInvalid},
		{"typed_nil_chunked", nilChkDatum, arrow.ErrInvalid},
		{"chunked_nil_value", &compute.ChunkedDatum{}, arrow.ErrInvalid},
		{"typed_nil_scalar", nilScalDatum, arrow.ErrNotImplemented},
		{"empty_datum", compute.EmptyDatum{}, arrow.ErrNotImplemented},
		{"non_dict_array", &compute.ArrayDatum{Value: nonDict.Data()}, arrow.ErrInvalid},
		{"non_dict_chunked", &compute.ChunkedDatum{Value: nonDictChk}, arrow.ErrInvalid},
		{"malformed_empty_chunked", &compute.ChunkedDatum{Value: badEmptyChk}, arrow.ErrInvalid},
		{"bad_nested_empty_chunked", &compute.ChunkedDatum{Value: badNestedChk}, arrow.ErrInvalid},
		{"bad_nested_all_null", &compute.ArrayDatum{Value: badNestedOuter}, arrow.ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := compute.CompactDictionary(ctx, tc.datum)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}

	for _, tc := range []struct {
		name    string
		idxType arrow.DataType
		idxJSON string
	}{
		{"negative_int32", arrow.PrimitiveTypes.Int32, `[-1]`},
		{"oob_int32", arrow.PrimitiveTypes.Int32, `[2]`},
		{"high_bit_uint64", arrow.PrimitiveTypes.Uint64, fmt.Sprintf(`[%d]`, uint64(math.MaxUint64))},
		{"high_bit_uint8", arrow.PrimitiveTypes.Uint8, `[255]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := makeDictFromJSON(t, mem, tc.idxType, arrow.BinaryTypes.String, false, tc.idxJSON, `["a", "b"]`)
			defer in.Release()
			before := mem.CurrentAlloc()
			_, err := compute.CompactDictionaryArray(ctx, in)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			assert.Equal(t, before, mem.CurrentAlloc())
		})
	}

	t.Run("truncated_and_malformed_buffers", func(t *testing.T) {
		dict, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a", "b"]`))
		require.NoError(t, err)
		defer dict.Release()
		dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
		zeroIdx := memory.NewBufferBytes(make([]byte, 4))
		defer zeroIdx.Release()
		before := mem.CurrentAlloc()

		nestedNilInner := array.NewDataWithDictionary(dt, 2, []*memory.Buffer{nil, memory.NewBufferBytes(make([]byte, 8))}, 0, 0, nil)
		defer nestedNilInner.Release()

		// Outer structural checks.
		for _, d := range []*array.Data{
			array.NewDataWithDictionary(dt, 2, []*memory.Buffer{nil, memory.NewBufferBytes([]byte{0, 0})}, 0, 0, dict.Data().(*array.Data)),
			array.NewDataWithDictionary(dt, 10, []*memory.Buffer{memory.NewBufferBytes([]byte{0xFF}), memory.NewBufferBytes(make([]byte, 40))}, array.UnknownNullCount, 0, dict.Data().(*array.Data)),
			array.NewDataWithDictionary(dt, 1, []*memory.Buffer{memory.NewBufferBytes([]byte{0xFF}), memory.NewBufferBytes(make([]byte, 36))}, array.UnknownNullCount, 8, dict.Data().(*array.Data)),
			array.NewData(dt, 1, []*memory.Buffer{nil}, nil, 0, 0),
			array.NewDataWithDictionary(dt, -1, []*memory.Buffer{nil, zeroIdx}, 0, 0, dict.Data().(*array.Data)),
			array.NewDataWithDictionary(dt, 1, []*memory.Buffer{nil, zeroIdx}, 0, -1, dict.Data().(*array.Data)),
			array.NewData(dt, 1, []*memory.Buffer{nil, zeroIdx}, []arrow.ArrayData{nonDict.Data()}, 0, 0),
			array.NewDataWithDictionary(dt, 1, []*memory.Buffer{memory.NewBufferBytes([]byte{0}), zeroIdx}, 2, 0, dict.Data().(*array.Data)),
			array.NewDataWithDictionary(dt, 1, []*memory.Buffer{nil, zeroIdx}, 1, 0, dict.Data().(*array.Data)),
			array.NewDataWithDictionary(dt, 1, []*memory.Buffer{nil, zeroIdx}, 0, 0, nonDict.Data().(*array.Data)),
			// Empty slice with non-zero offset and undersized index buffer.
			array.NewDataWithDictionary(dt, 0, []*memory.Buffer{nil, memory.NewBufferBytes([]byte{})}, 0, 1, dict.Data().(*array.Data)),
			// Partly used outer dictionary whose nested inner dictionary is non-empty with nil values.
			array.NewDataWithDictionary(
				&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: dt},
				1, []*memory.Buffer{nil, zeroIdx}, 0, 0, nestedNilInner,
			),
		} {
			_, err := compute.CompactDictionary(ctx, &compute.ArrayDatum{Value: d})
			d.Release()
			require.ErrorIs(t, err, arrow.ErrInvalid)
			assert.Equal(t, before, mem.CurrentAlloc())
		}
	})

	t.Run("listview_unsupported_by_take", func(t *testing.T) {
		b := array.NewListViewBuilder(mem, arrow.PrimitiveTypes.Int32)
		defer b.Release()
		vb := b.ValueBuilder().(*array.Int32Builder)
		b.AppendWithSize(true, 1)
		vb.Append(1)
		b.AppendWithSize(true, 1)
		vb.Append(2)
		dict := b.NewArray()
		defer dict.Release()
		idx, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1]`))
		require.NoError(t, err)
		defer idx.Release()
		in := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.ListViewOf(arrow.PrimitiveTypes.Int32)}, idx, dict)
		defer in.Release()
		_, err = compute.CompactDictionaryArray(ctx, in)
		require.ErrorIs(t, err, arrow.ErrNotImplemented)
	})
}

func TestCompactDictionaryRandomizedProperty(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)
	rng := rand.New(rand.NewPCG(42, 99))

	sizes := []int{63, 64, 65, 4095, 4096, 4097}
	for range 20 {
		sizes = append(sizes, rng.IntN(64)+1)
	}
	for _, dictLen := range sizes {
		arrLen := rng.IntN(128)
		if dictLen >= 4095 {
			arrLen = 256
		}
		db := array.NewInt64Builder(mem)
		for i := range dictLen {
			db.Append(int64(i * 10))
		}
		dict := db.NewArray()
		db.Release()

		ib := array.NewInt32Builder(mem)
		seen := make(map[int32]struct{})
		for range arrLen {
			if rng.IntN(5) == 0 {
				ib.AppendNull()
			} else {
				k := int32(rng.IntN(dictLen))
				ib.Append(k)
				seen[k] = struct{}{}
			}
		}
		idx := ib.NewArray()
		ib.Release()
		in := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int64, Ordered: true}, idx, dict)
		idx.Release()
		dict.Release()

		out, err := compute.CompactDictionaryArray(ctx, in)
		require.NoError(t, err)
		assert.Equal(t, len(seen), out.Dictionary().Len())
		assertDictLogicalEqual(t, in, out)
		outVals := out.Dictionary().(*array.Int64)
		for i := 1; i < outVals.Len(); i++ {
			assert.Less(t, outVals.Value(i-1), outVals.Value(i))
		}
		assertPass2ZeroAllocIdempotent(t, mem, out)
		out.Release()
		in.Release()
	}
}

func BenchmarkCompactDictionary(b *testing.B) {
	const n = 100_000
	mem := memory.DefaultAllocator
	ctx := compute.WithAllocator(context.Background(), mem)
	sb := array.NewStringBuilder(mem)
	for i := range n {
		sb.Append(fmt.Sprintf("val_%06d", i))
	}
	dict := sb.NewArray()
	sb.Release()
	defer dict.Release()

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	makeArr := func(count int, fn func(i int) int32) *array.Dictionary {
		ib := array.NewInt32Builder(mem)
		for i := range count {
			ib.Append(fn(i))
		}
		idx := ib.NewArray()
		ib.Release()
		defer idx.Release()
		return array.NewDictionaryArray(dt, idx, dict)
	}
	slicedBase := makeArr(n+128, func(i int) int32 { return int32(i % 100) })
	defer slicedBase.Release()
	cases := []struct {
		name string
		arr  *array.Dictionary
	}{
		{"100k_to_100_sliced", array.NewSlice(slicedBase, 64, n+64).(*array.Dictionary)},
		{"100k_to_50k_half_filtered", makeArr(n, func(i int) int32 { return int32((i % 50_000) * 2) })},
		{"100k_to_100k_already_compact", makeArr(n, func(i int) int32 { return int32(i) })},
		{"100k_to_2_wildly_sparse", makeArr(1024, func(i int) int32 {
			if i%2 == 0 {
				return 0
			}
			return n - 1
		})},
	}
	for _, tc := range cases {
		defer tc.arr.Release()
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out, err := compute.CompactDictionaryArray(ctx, tc.arr)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}
