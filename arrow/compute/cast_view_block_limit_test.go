//go:build darwin || linux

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

package compute_test

import (
	"bytes"
	"context"
	"math"
	"strconv"
	"syscall"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCastBinaryViewToStringViewChecksUTF8OfValueEndingAtInt32Limit(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("blocks above the int32 range require a 64-bit int")
	}
	const (
		tailLen    = 48
		tailOffset = math.MaxInt32 + 1 - tailLen
	)
	var size int64 = math.MaxInt32 + 1
	// The system commits mapped pages only when they are touched.
	block, err := syscall.Mmap(-1, 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	require.NoError(t, err)
	defer func() { require.NoError(t, syscall.Munmap(block)) }()

	tail := bytes.Repeat([]byte("tail"), tailLen/4)
	tail[tailLen-1] = 0xff
	copy(block[tailOffset:], tail)

	var headers [1]arrow.ViewHeader
	headers[0].SetBytes(tail)
	headers[0].SetIndexOffset(0, tailOffset)
	viewBuf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(headers[:])...))
	data := array.NewData(arrow.BinaryTypes.BinaryView, 1,
		[]*memory.Buffer{nil, viewBuf, memory.NewBufferBytes(block)}, nil, 0, 0)
	defer data.Release()
	in := array.NewBinaryViewData(data)
	defer in.Release()

	_, err = compute.CastArray(context.Background(), in, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
	assert.ErrorIs(t, err, arrow.ErrInvalid)
}

func TestCastLargeBinarySpanOverInt32FallsBackToCopy(t *testing.T) {
	if strconv.IntSize < 64 {
		t.Skip("blocks above the int32 range require a 64-bit int")
	}
	const elemLen = 20
	var (
		secondOff int64 = math.MaxInt32 + 16
		totalSize       = secondOff + elemLen
	)
	// The system commits mapped pages only when they are touched.
	block, err := syscall.Mmap(-1, 0, int(totalSize), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	require.NoError(t, err)
	defer func() { require.NoError(t, syscall.Munmap(block)) }()

	firstVal := []byte("first-out-of-line-20")
	secondVal := []byte("second-out-of-line20")
	copy(block[0:], firstVal)
	copy(block[secondOff:], secondVal)

	// Element 1 is null and spans the >2GiB gap so non-null out-of-line bytes are only 40 bytes.
	offsets := []int64{0, elemLen, secondOff, secondOff + elemLen}
	offBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes(offsets)...))
	nullBuf := memory.NewBufferBytes([]byte{0b0000_0101})
	valBuf := memory.NewBufferBytes(block)

	data := array.NewData(arrow.BinaryTypes.LargeBinary, 3,
		[]*memory.Buffer{nullBuf, offBuf, valBuf}, nil, 1, 0)
	defer data.Release()
	in := array.NewLargeBinaryData(data)
	defer in.Release()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	out, err := compute.CastArray(ctx, in, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	require.NoError(t, err)
	defer out.Release()

	bv := out.(*array.BinaryView)
	require.NoError(t, bv.ValidateFull())
	require.Equal(t, 3, bv.Len())
	assert.Equal(t, firstVal, bv.Value(0))
	assert.True(t, bv.IsNull(1))
	assert.Equal(t, secondVal, bv.Value(2))
	assert.Equal(t, 40, bv.Data().Buffers()[2].Len())

	// Same >2GiB span dictionary materializes only the referenced entries
	// directly (3 x 20 = 60 bytes).
	dictArr := makeDictArray(mem, arrow.PrimitiveTypes.Int32, in, []int64{0, 2, 0, 1}, nil)
	defer dictArr.Release()
	dictOut, err := compute.CastArray(ctx, dictArr, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	require.NoError(t, err)
	defer dictOut.Release()

	dbv := dictOut.(*array.BinaryView)
	require.NoError(t, dbv.ValidateFull())
	require.Equal(t, 4, dbv.Len())
	assert.Equal(t, firstVal, dbv.Value(0))
	assert.Equal(t, secondVal, dbv.Value(1))
	assert.Equal(t, firstVal, dbv.Value(2))
	assert.True(t, dbv.IsNull(3))
	assert.Equal(t, 60, dbv.Data().Buffers()[2].Len())

	// Oversized-dictionary materializer validates UTF-8 on referenced entries
	// and honors AllowInvalidUtf8 when casting LargeBinary -> StringView.
	badUTF8 := []byte("bad-utf8-\xff\xfe-payload!")
	copy(block[secondOff:], badUTF8)
	_, err = compute.CastArray(ctx, dictArr, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
	assert.ErrorIs(t, err, arrow.ErrInvalid)

	allowOpts := compute.SafeCastOptions(arrow.BinaryTypes.StringView)
	allowOpts.AllowInvalidUtf8 = true
	badUTF8Out, err := compute.CastArray(ctx, dictArr, allowOpts)
	require.NoError(t, err)
	defer badUTF8Out.Release()
	badSV := badUTF8Out.(*array.StringView)
	require.NoError(t, badSV.Validate())
	assert.Equal(t, string(badUTF8), badSV.Value(1))
	copy(block[secondOff:], secondVal)

	// Single element > math.MaxInt32 must be rejected on both flat and dictionary LargeBinary.
	hugeOffsets := []int64{0, int64(math.MaxInt32) + 1}
	hugeOffBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes(hugeOffsets)...))
	hugeData := array.NewData(arrow.BinaryTypes.LargeBinary, 1,
		[]*memory.Buffer{nil, hugeOffBuf, valBuf}, nil, 0, 0)
	defer hugeData.Release()
	hugeIn := array.NewLargeBinaryData(hugeData)
	defer hugeIn.Release()

	_, err = compute.CastArray(ctx, hugeIn, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	assert.ErrorIs(t, err, arrow.ErrInvalid)

	hugeDict := makeDictArray(mem, arrow.PrimitiveTypes.Int32, hugeIn, []int64{0}, nil)
	defer hugeDict.Release()
	_, err = compute.CastArray(ctx, hugeDict, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	assert.ErrorIs(t, err, arrow.ErrInvalid)

	// Unreferenced oversized dictionary entry must not reject valid casts,
	// while referencing it still fails with arrow.ErrInvalid without OOM.
	mixedOffsets := []int64{0, elemLen, elemLen + int64(math.MaxInt32) + 1}
	mixedOffBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes(mixedOffsets)...))
	mixedData := array.NewData(arrow.BinaryTypes.LargeBinary, 2,
		[]*memory.Buffer{nil, mixedOffBuf, valBuf}, nil, 0, 0)
	defer mixedData.Release()
	mixedIn := array.NewLargeBinaryData(mixedData)
	defer mixedIn.Release()

	unrefOversized := makeDictArray(mem, arrow.PrimitiveTypes.Int32, mixedIn, []int64{0}, nil)
	defer unrefOversized.Release()
	unrefOut, err := compute.CastArray(ctx, unrefOversized, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	require.NoError(t, err)
	defer unrefOut.Release()
	assert.Equal(t, firstVal, unrefOut.(*array.BinaryView).Value(0))

	refOversized := makeDictArray(mem, arrow.PrimitiveTypes.Int32, mixedIn, []int64{0, 1}, nil)
	defer refOversized.Release()
	_, err = compute.CastArray(ctx, refOversized, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	assert.ErrorIs(t, err, arrow.ErrInvalid)

	// ErrIndex takes precedence over oversized entry when an OOB index appears later.
	oobAfterOversized := makeDictArray(mem, arrow.PrimitiveTypes.Int32, mixedIn, []int64{1, 5}, nil)
	defer oobAfterOversized.Release()
	_, err = compute.CastArray(ctx, oobAfterOversized, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	assert.ErrorIs(t, err, arrow.ErrIndex)

	// Negative OOB index formats with its signed value on the oversized materializer path.
	negOversized := makeDictArray(mem, arrow.PrimitiveTypes.Int32, mixedIn, []int64{-1}, nil)
	defer negOversized.Release()
	_, err = compute.CastArray(ctx, negOversized, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	assert.ErrorIs(t, err, arrow.ErrIndex)
	assert.Contains(t, err.Error(), "-1")

	// Sparse dictionary with an unreferenced 64 MiB entry + >2GiB gap + 13-byte
	// referenced entry and ChunkSize=1 must not copy the unreferenced 64 MiB entry.
	const unrefBigLen = 64 << 20
	ref13 := []byte("thirteen-byte")
	copy(block[secondOff:], ref13)
	sparseOffsets := []int64{0, unrefBigLen, secondOff, secondOff + int64(len(ref13))}
	sparseOffBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes(sparseOffsets)...))
	sparseNullBuf := memory.NewBufferBytes([]byte{0b0000_0101})
	sparseDictData := array.NewData(arrow.BinaryTypes.LargeBinary, 3,
		[]*memory.Buffer{sparseNullBuf, sparseOffBuf, valBuf}, nil, 1, 0)
	defer sparseDictData.Release()
	sparseDict := array.NewLargeBinaryData(sparseDictData)
	defer sparseDict.Release()

	sparseChecked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer sparseChecked.AssertSize(t, 0)
	sparsePeak := 0
	sparseAlloc := &funcAllocator{
		Allocator: sparseChecked,
		onAlloc: func(size int) {
			if size > sparsePeak {
				sparsePeak = size
			}
		},
	}
	sparseCtx := compute.WithAllocator(context.Background(), sparseAlloc)
	sparseExecCtx := compute.GetExecCtx(sparseCtx)
	sparseExecCtx.ChunkSize = 1
	sparseCtx = compute.SetExecCtx(sparseCtx, sparseExecCtx)

	sparseDictArr := makeDictArray(sparseChecked, arrow.PrimitiveTypes.Int32, sparseDict, []int64{2, 2, 2}, nil)
	defer sparseDictArr.Release()
	sparseDatum := compute.NewDatum(sparseDictArr)
	defer sparseDatum.Release()

	sparseOut, err := compute.CastDatum(sparseCtx, sparseDatum, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	require.NoError(t, err)
	defer sparseOut.Release()

	sparseChunked, ok := sparseOut.(*compute.ChunkedDatum)
	require.True(t, ok)
	require.Equal(t, 3, len(sparseChunked.Value.Chunks()))
	for _, ch := range sparseChunked.Value.Chunks() {
		bv := ch.(*array.BinaryView)
		require.NoError(t, bv.ValidateFull())
		require.Equal(t, 1, bv.Len())
		assert.Equal(t, ref13, bv.Value(0))
		assert.Equal(t, len(ref13), bv.Data().Buffers()[2].Len())
		assert.LessOrEqual(t, cap(bv.Data().Buffers()[2].Bytes()), 128, "must not retain over-allocated variadic buffer")
	}
	assert.Less(t, sparsePeak, 1<<12, "must allocate only for referenced 13-byte values")

	// Oversized dictionary with a non-nil zero-length index validity bitmap and NullN=0
	// must materialize cleanly without panicking or leaking.
	emptyIdxBitmap := memory.NewBufferBytes([]byte{})
	sparseIdxBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{2})...))
	sparseDictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.LargeBinary}
	emptyBmpDictData := array.NewDataWithDictionary(sparseDictType, 1,
		[]*memory.Buffer{emptyIdxBitmap, sparseIdxBuf}, 0, 0, sparseDictData)
	defer emptyBmpDictData.Release()
	emptyBmpOut, err := compute.CastDatum(sparseCtx, &compute.ArrayDatum{Value: emptyBmpDictData}, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	require.NoError(t, err)
	defer emptyBmpOut.Release()
	ebv := emptyBmpOut.(*compute.ArrayDatum).MakeArray().(*array.BinaryView)
	defer ebv.Release()
	require.NoError(t, ebv.ValidateFull())
	assert.Equal(t, ref13, ebv.Value(0))
	assert.Equal(t, len(ref13), ebv.Data().Buffers()[2].Len())
	assert.LessOrEqual(t, cap(ebv.Data().Buffers()[2].Bytes()), 128)

	// Unreferenced oversized entry with out-of-bounds terminal offset must return
	// ErrInvalid rather than panicking when constructing the fallback dictionary.
	badTermOffsets := []int64{0, 1, int64(math.MaxInt32) + 2, totalSize + 64}
	badTermOffBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int64Traits.CastToBytes(badTermOffsets)...))
	badTermDictData := array.NewData(arrow.BinaryTypes.LargeBinary, 3,
		[]*memory.Buffer{nil, badTermOffBuf, valBuf}, nil, 0, 0)
	defer badTermDictData.Release()
	idxZeroBuf := memory.NewBufferBytes(append([]byte(nil), arrow.Int32Traits.CastToBytes([]int32{0})...))
	badTermType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.LargeBinary}
	badTermArrData := array.NewData(badTermType, 1, []*memory.Buffer{nil, idxZeroBuf}, nil, 0, 0)
	badTermArrData.SetDictionary(badTermDictData)
	defer badTermArrData.Release()
	badTermArr := array.NewDictionaryData(badTermArrData)
	defer badTermArr.Release()
	_, err = compute.CastArray(ctx, badTermArr, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	assert.ErrorIs(t, err, arrow.ErrInvalid)

	// FixedSizeBinary with >2GiB span between first and last valid elements falls back to copy.
	const (
		fsbWidth = 1024
		fsbCount = (math.MaxInt32 / fsbWidth) + 2
	)
	var fsbTotal = int64(fsbCount) * fsbWidth
	fsbBlock, err := syscall.Mmap(-1, 0, int(fsbTotal), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	require.NoError(t, err)
	defer func() { require.NoError(t, syscall.Munmap(fsbBlock)) }()

	fsbFirst := bytes.Repeat([]byte("a"), fsbWidth)
	fsbLast := bytes.Repeat([]byte("z"), fsbWidth)
	copy(fsbBlock[0:fsbWidth], fsbFirst)
	copy(fsbBlock[fsbTotal-fsbWidth:fsbTotal], fsbLast)

	fsbNullBytes := make([]byte, (fsbCount+7)/8)
	fsbNullBytes[0] = 1
	fsbNullBytes[(fsbCount-1)/8] |= 1 << uint((fsbCount-1)%8)
	fsbData := array.NewData(&arrow.FixedSizeBinaryType{ByteWidth: fsbWidth}, fsbCount,
		[]*memory.Buffer{memory.NewBufferBytes(fsbNullBytes), memory.NewBufferBytes(fsbBlock)}, nil, fsbCount-2, 0)
	defer fsbData.Release()
	fsbIn := array.NewFixedSizeBinaryData(fsbData)
	defer fsbIn.Release()

	fsbOut, err := compute.CastArray(ctx, fsbIn, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	require.NoError(t, err)
	defer fsbOut.Release()
	fbv := fsbOut.(*array.BinaryView)
	assert.Equal(t, fsbFirst, fbv.Value(0))
	assert.True(t, fbv.IsNull(1))
	assert.Equal(t, fsbLast, fbv.Value(fsbCount-1))
	assert.Equal(t, 2*fsbWidth, fbv.Data().Buffers()[2].Len())

	// Mostly-null dictionary over >2GiB FixedSizeBinary must allocate only for referenced non-null values,
	// never converting or allocating view headers for the full dictionary.
	fsbDictIdx := []int64{0, 1, 1, 1, 1, 1, 1, fsbCount - 1}
	fsbDictValid := []bool{true, true, false, false, false, false, false, true}
	fsbDictArr := makeDictArray(mem, arrow.PrimitiveTypes.Int32, fsbIn, fsbDictIdx, fsbDictValid)
	defer fsbDictArr.Release()
	fsbDictChecked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer fsbDictChecked.AssertSize(t, 0)
	fsbDictPeak := 0
	fsbDictAlloc := &funcAllocator{
		Allocator: fsbDictChecked,
		onAlloc: func(size int) {
			if size > fsbDictPeak {
				fsbDictPeak = size
			}
		},
	}
	fsbDictCtx := compute.WithAllocator(context.Background(), fsbDictAlloc)
	fsbDictOut, err := compute.CastArray(fsbDictCtx, fsbDictArr, compute.SafeCastOptions(arrow.BinaryTypes.BinaryView))
	require.NoError(t, err)
	defer fsbDictOut.Release()
	fdbv := fsbDictOut.(*array.BinaryView)
	require.NoError(t, fdbv.ValidateFull())
	require.Equal(t, len(fsbDictIdx), fdbv.Len())
	assert.Equal(t, 6, fdbv.NullN())
	assert.Equal(t, fsbFirst, fdbv.Value(0))
	assert.True(t, fdbv.IsNull(1))
	assert.Equal(t, fsbLast, fdbv.Value(len(fsbDictIdx)-1))
	assert.Equal(t, 2*fsbWidth, fdbv.Data().Buffers()[2].Len())
	assert.LessOrEqual(t, cap(fdbv.Data().Buffers()[2].Bytes()), 2*fsbWidth+128)
	assert.Less(t, fsbDictPeak, 1<<12, "peak allocation must stay bounded to output size, not the >2GiB dictionary")
}
