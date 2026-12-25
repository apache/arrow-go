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
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// makeBinaryArrayRaw creates a Binary array directly from raw buffers,
// bypassing builder validation. Used to simulate corrupted IPC data.
func makeBinaryArrayRaw(t *testing.T, offsets []int32, data []byte, length, offset int) *Binary {
	t.Helper()
	offsetBuf := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))
	dataBuf := memory.NewBufferBytes(data)
	d := NewData(arrow.BinaryTypes.Binary, length, []*memory.Buffer{nil, offsetBuf, dataBuf}, nil, 0, offset)
	return NewBinaryData(d)
}

// makeLargeBinaryArrayRaw creates a LargeBinary array directly from raw buffers.
func makeLargeBinaryArrayRaw(t *testing.T, offsets []int64, data []byte, length, offset int) *LargeBinary {
	t.Helper()
	offsetBuf := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes(offsets))
	dataBuf := memory.NewBufferBytes(data)
	d := NewData(arrow.BinaryTypes.LargeBinary, length, []*memory.Buffer{nil, offsetBuf, dataBuf}, nil, 0, offset)
	return NewLargeBinaryData(d)
}

// makeStringArrayRaw creates a String array directly from raw buffers.
func makeStringArrayRaw(t *testing.T, offsets []int32, data string, length, offset int) *String {
	t.Helper()
	offsetBuf := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))
	dataBuf := memory.NewBufferBytes([]byte(data))
	d := NewData(arrow.BinaryTypes.String, length, []*memory.Buffer{nil, offsetBuf, dataBuf}, nil, 0, offset)
	return NewStringData(d)
}

// makeLargeStringArrayRaw creates a LargeString array directly from raw buffers.
func makeLargeStringArrayRaw(t *testing.T, offsets []int64, data string, length, offset int) *LargeString {
	t.Helper()
	offsetBuf := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes(offsets))
	dataBuf := memory.NewBufferBytes([]byte(data))
	d := NewData(arrow.BinaryTypes.LargeString, length, []*memory.Buffer{nil, offsetBuf, dataBuf}, nil, 0, offset)
	return NewLargeStringData(d)
}

func makeInt32ArrayRaw(t *testing.T, values []int32, validity []byte, nulls, length, offset int) *Int32 {
	t.Helper()
	valueBuf := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(values))
	var validityBuf *memory.Buffer
	if validity != nil {
		validityBuf = memory.NewBufferBytes(validity)
	}
	data := NewData(arrow.PrimitiveTypes.Int32, length, []*memory.Buffer{validityBuf, valueBuf}, nil, nulls, offset)
	arr := NewInt32Data(data)
	data.Release()
	return arr
}

func makeBinaryViewArrayRaw(t *testing.T, headerBytes []byte, dataBuffers []*memory.Buffer, validity []byte, nulls, length, offset int) *BinaryView {
	t.Helper()
	var validityBuf *memory.Buffer
	if validity != nil {
		validityBuf = memory.NewBufferBytes(validity)
	}
	viewBuf := memory.NewBufferBytes(headerBytes)
	buffers := append([]*memory.Buffer{validityBuf, viewBuf}, dataBuffers...)
	data := NewData(arrow.BinaryTypes.BinaryView, length, buffers, nil, nulls, offset)
	arr := NewBinaryViewData(data)
	data.Release()
	return arr
}

func makeStringViewArrayRaw(t *testing.T, headerBytes []byte, dataBuffers []*memory.Buffer, validity []byte, nulls, length, offset int) *StringView {
	t.Helper()
	var validityBuf *memory.Buffer
	if validity != nil {
		validityBuf = memory.NewBufferBytes(validity)
	}
	viewBuf := memory.NewBufferBytes(headerBytes)
	buffers := append([]*memory.Buffer{validityBuf, viewBuf}, dataBuffers...)
	data := NewData(arrow.BinaryTypes.StringView, length, buffers, nil, nulls, offset)
	arr := NewStringViewData(data)
	data.Release()
	return arr
}

func setViewHeaderBufferIndex(raw []byte, idx int32) {
	endian.Native.PutUint32(raw[8:12], uint32(idx))
}

func setViewHeaderOffset(raw []byte, offset int32) {
	endian.Native.PutUint32(raw[12:16], uint32(offset))
}

// Offsets are changed after construction because the constructors reject
// out of range last offsets on 64 bit platforms.
func largeBinaryWithOffsets(t *testing.T, first, last int64) *LargeBinary {
	t.Helper()
	arr := makeLargeBinaryArrayRaw(t, []int64{0, 5}, []byte("hello"), 1, 0)
	arr.valueOffsets[0], arr.valueOffsets[1] = first, last
	return arr
}

func largeStringWithOffsets(t *testing.T, first, last int64) *LargeString {
	t.Helper()
	arr := makeLargeStringArrayRaw(t, []int64{0, 5}, "hello", 1, 0)
	arr.offsets[0], arr.offsets[1] = first, last
	return arr
}

func TestBinaryValidate(t *testing.T) {
	t.Run("valid array passes", func(t *testing.T) {
		// offsets [0,3,6,9], data "abcdefghi" — 3 elements of 3 bytes each
		arr := makeBinaryArrayRaw(t, []int32{0, 3, 6, 9}, []byte("abcdefghi"), 3, 0)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("valid sliced array passes", func(t *testing.T) {
		arr := makeBinaryArrayRaw(t, []int32{0, 3, 6, 9}, []byte("abcdefghi"), 1, 1)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("empty array passes", func(t *testing.T) {
		arr := makeBinaryArrayRaw(t, nil, nil, 0, 0)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("non-monotonic offsets pass Validate but fail ValidateFull", func(t *testing.T) {
		// last offset (5) is within data bounds so setData/Validate pass,
		// but offset[1]=5 then offset[2]=3 is decreasing — ValidateFull must catch this.
		arr := makeBinaryArrayRaw(t, []int32{0, 5, 3, 5}, []byte("hello"), 3, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not monotonically non-decreasing")
	})

	t.Run("negative first offset passes Validate but fails ValidateFull", func(t *testing.T) {
		// last offset (5) is within bounds, but first offset is negative.
		arr := makeBinaryArrayRaw(t, []int32{-1, 2, 5}, []byte("hello"), 2, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative")
	})
}

func TestLargeBinaryValidate(t *testing.T) {
	t.Run("valid array passes", func(t *testing.T) {
		arr := makeLargeBinaryArrayRaw(t, []int64{0, 3, 6, 9}, []byte("abcdefghi"), 3, 0)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("non-monotonic offsets pass Validate but fail ValidateFull", func(t *testing.T) {
		arr := makeLargeBinaryArrayRaw(t, []int64{0, 5, 3, 5}, []byte("hello"), 3, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not monotonically non-decreasing")
	})

	t.Run("negative first offset passes Validate but fails ValidateFull", func(t *testing.T) {
		arr := makeLargeBinaryArrayRaw(t, []int64{-1, 2, 5}, []byte("hello"), 2, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative")
	})

	t.Run("offsets equal to the data length pass", func(t *testing.T) {
		arr := makeLargeBinaryArrayRaw(t, []int64{5, 5}, []byte("hello"), 1, 0)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("first offset beyond int32 fails ValidateFull", func(t *testing.T) {
		arr := largeBinaryWithOffsets(t, 1<<32+1, 5)
		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: large binary offset 4294967297 out of bounds of data buffer (length 5)")
	})

	t.Run("last offset beyond int32 fails ValidateFull", func(t *testing.T) {
		arr := largeBinaryWithOffsets(t, 0, 1<<31+2)
		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: large binary offset 2147483650 out of bounds of data buffer (length 5)")
	})
}

func TestStringValidate(t *testing.T) {
	t.Run("empty values allow a nil data buffer", func(t *testing.T) {
		offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 0, 0}))
		data := NewData(arrow.BinaryTypes.String, 2, []*memory.Buffer{nil, offsets, nil}, nil, 0, 0)
		offsets.Release()
		arr := NewStringData(data)
		data.Release()
		defer arr.Release()

		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("valid array passes", func(t *testing.T) {
		arr := makeStringArrayRaw(t, []int32{0, 3, 5, 10}, "abcdeabcde", 3, 0)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("non-monotonic offsets pass Validate but fail ValidateFull", func(t *testing.T) {
		arr := makeStringArrayRaw(t, []int32{0, 5, 3, 5}, "hello", 3, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not monotonically non-decreasing")
	})

	t.Run("intermediate offset past the data buffer passes Validate but fails ValidateFull", func(t *testing.T) {
		arr := makeStringArrayRaw(t, []int32{0, 100, 5}, "hello", 2, 0)
		assert.NoError(t, arr.Validate())
		var err error
		require.NotPanics(t, func() { err = arr.ValidateFull() })
		assert.EqualError(t, err, "arrow/array: string offset 100 at index 1 out of bounds of data buffer (length 5)")
	})

	t.Run("sliced array offset past the data buffer passes Validate but fails ValidateFull", func(t *testing.T) {
		arr := makeStringArrayRaw(t, []int32{0, 3, 100, 5}, "hello", 2, 1)
		assert.NoError(t, arr.Validate())
		var err error
		require.NotPanics(t, func() { err = arr.ValidateFull() })
		assert.EqualError(t, err, "arrow/array: string offset 100 at index 2 out of bounds of data buffer (length 5)")
	})

	t.Run("negative first offset passes Validate but fails ValidateFull", func(t *testing.T) {
		arr := makeStringArrayRaw(t, []int32{-1, 2, 5}, "hello", 2, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative")
	})
}

func TestLargeStringValidate(t *testing.T) {
	t.Run("valid array passes", func(t *testing.T) {
		arr := makeLargeStringArrayRaw(t, []int64{0, 3, 5, 10}, "abcdeabcde", 3, 0)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("non-monotonic offsets pass Validate but fail ValidateFull", func(t *testing.T) {
		arr := makeLargeStringArrayRaw(t, []int64{0, 5, 3, 5}, "hello", 3, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not monotonically non-decreasing")
	})

	t.Run("intermediate offset past the data buffer passes Validate but fails ValidateFull", func(t *testing.T) {
		arr := makeLargeStringArrayRaw(t, []int64{0, 100, 5}, "hello", 2, 0)
		assert.NoError(t, arr.Validate())
		var err error
		require.NotPanics(t, func() { err = arr.ValidateFull() })
		assert.EqualError(t, err, "arrow/array: large string offset 100 at index 1 out of bounds of data buffer (length 5)")
	})

	t.Run("sliced array offset past the data buffer passes Validate but fails ValidateFull", func(t *testing.T) {
		arr := makeLargeStringArrayRaw(t, []int64{0, 3, 100, 5}, "hello", 2, 1)
		assert.NoError(t, arr.Validate())
		var err error
		require.NotPanics(t, func() { err = arr.ValidateFull() })
		assert.EqualError(t, err, "arrow/array: large string offset 100 at index 2 out of bounds of data buffer (length 5)")
	})

	t.Run("negative first offset passes Validate but fails ValidateFull", func(t *testing.T) {
		arr := makeLargeStringArrayRaw(t, []int64{-1, 2, 5}, "hello", 2, 0)
		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative")
	})

	t.Run("offsets equal to the data length pass", func(t *testing.T) {
		arr := makeLargeStringArrayRaw(t, []int64{5, 5}, "hello", 1, 0)
		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("first offset beyond int32 fails ValidateFull", func(t *testing.T) {
		arr := largeStringWithOffsets(t, 1<<32+1, 5)
		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: large string offset 4294967297 out of bounds of data buffer (length 5)")
	})

	t.Run("last offset beyond int32 fails ValidateFull", func(t *testing.T) {
		arr := largeStringWithOffsets(t, 0, 1<<31+2)
		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: large string offset 2147483650 out of bounds of data buffer (length 5)")
	})
}

func TestBinaryViewValidate(t *testing.T) {
	t.Run("empty arrays pass top level validation", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		binaryArr := NewBinaryViewBuilder(mem).NewBinaryViewArray()
		defer binaryArr.Release()
		stringArr := NewStringViewBuilder(mem).NewStringViewArray()
		defer stringArr.Release()

		assert.NoError(t, Validate(binaryArr))
		assert.NoError(t, ValidateFull(binaryArr))
		assert.NoError(t, Validate(stringArr))
		assert.NoError(t, ValidateFull(stringArr))
	})

	t.Run("valid array passes", func(t *testing.T) {
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes([]byte("hello"))
		arr := makeBinaryViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), nil, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, arr.Validate())
		assert.NoError(t, arr.ValidateFull())
	})

	t.Run("out of line values pass top level validation", func(t *testing.T) {
		value := []byte("this payload is out of line")
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(value)
		headers[0].SetIndexOffset(0, 0)
		dataBuf := memory.NewBufferBytes(value)
		arr := makeBinaryViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), []*memory.Buffer{dataBuf}, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, Validate(arr))
		assert.NoError(t, ValidateFull(arr))
	})

	t.Run("offset arrays use the correct view slot", func(t *testing.T) {
		headers := [2]arrow.ViewHeader{}
		headers[0].SetBytes([]byte("skip"))
		headers[1].SetBytes([]byte("keep"))
		arr := makeBinaryViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), nil, nil, 0, 1, 1)
		defer arr.Release()

		assert.NoError(t, Validate(arr))
		assert.NoError(t, ValidateFull(arr))
	})

	t.Run("negative size passes Validate but fails ValidateFull", func(t *testing.T) {
		headerBytes := make([]byte, arrow.ViewHeaderSizeBytes)
		endian.Native.PutUint32(headerBytes[:4], ^uint32(0))
		arr := makeBinaryViewArrayRaw(t, headerBytes, nil, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative size")
	})

	t.Run("missing referenced buffer passes Validate but fails ValidateFull", func(t *testing.T) {
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes([]byte("this is longer than twelve"))
		headers[0].SetIndexOffset(0, 0)
		arr := makeBinaryViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), nil, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "references buffer 0")
	})

	t.Run("prefix mismatch passes Validate but fails ValidateFull", func(t *testing.T) {
		value := []byte("this payload is out of line")
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(value)
		headers[0].SetIndexOffset(0, 0)
		headerBytes := append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(headers[:])...)
		headerBytes[4] ^= 0xff
		dataBuf := memory.NewBufferBytes(value)
		arr := makeBinaryViewArrayRaw(t, headerBytes, []*memory.Buffer{dataBuf}, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, Validate(arr))
		err := ValidateFull(arr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "out-of-line data begins with")
	})

	t.Run("negative buffer offset passes Validate but fails ValidateFull", func(t *testing.T) {
		value := []byte("this payload is out of line")
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(value)
		headers[0].SetIndexOffset(0, 0)
		headerBytes := append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(headers[:])...)
		setViewHeaderOffset(headerBytes, -1)
		dataBuf := memory.NewBufferBytes(value)
		arr := makeBinaryViewArrayRaw(t, headerBytes, []*memory.Buffer{dataBuf}, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, Validate(arr))
		err := ValidateFull(arr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative offset")
	})

	t.Run("negative buffer index passes Validate but fails ValidateFull", func(t *testing.T) {
		value := []byte("this payload is out of line")
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(value)
		headers[0].SetIndexOffset(0, 0)
		headerBytes := append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(headers[:])...)
		setViewHeaderBufferIndex(headerBytes, -1)
		dataBuf := memory.NewBufferBytes(value)
		arr := makeBinaryViewArrayRaw(t, headerBytes, []*memory.Buffer{dataBuf}, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, Validate(arr))
		err := ValidateFull(arr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "negative buffer index")
	})

	t.Run("referenced range beyond buffer length passes Validate but fails ValidateFull", func(t *testing.T) {
		value := []byte("this payload is out of line")
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(value)
		headers[0].SetIndexOffset(0, 2)
		dataBuf := memory.NewBufferBytes(value)
		arr := makeBinaryViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), []*memory.Buffer{dataBuf}, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, Validate(arr))
		err := ValidateFull(arr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "references range")
	})

	t.Run("range ending one byte past the referenced buffer fails ValidateFull", func(t *testing.T) {
		value := []byte("this payload is out of line")
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(value)
		headers[0].SetIndexOffset(1, 1)
		arr := makeBinaryViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]),
			[]*memory.Buffer{memory.NewBufferBytes(make([]byte, 64)), memory.NewBufferBytes(value)}, nil, 0, 1, 0)
		defer arr.Release()

		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: view at slot 0 references range 1-28 of buffer 1 but that buffer is only 27 bytes long")
	})

	t.Run("offset plus size beyond int32 fails ValidateFull", func(t *testing.T) {
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(make([]byte, 32))
		headers[0].SetIndexOffset(0, 0x7FFFFFF0)
		dataBuf := memory.NewBufferBytes(make([]byte, 32))
		arr := makeBinaryViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), []*memory.Buffer{dataBuf}, nil, 0, 1, 0)
		defer arr.Release()

		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: view at slot 0 references range 2147483632-2147483664 of buffer 0 but that buffer is only 32 bytes long")
	})

	t.Run("offset plus length beyond int32 fails ValidateFull", func(t *testing.T) {
		arr := makeBinaryViewArrayRaw(t, make([]byte, arrow.ViewHeaderSizeBytes), nil, nil, 0, 2, math.MaxInt32)
		defer arr.Release()

		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: binary view buffer must have at least 2147483649 view values")
	})

	t.Run("inline padding bytes fail ValidateFull", func(t *testing.T) {
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes([]byte("x"))
		headerBytes := append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(headers[:])...)
		headerBytes[8] = 1
		arr := makeBinaryViewArrayRaw(t, headerBytes, nil, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "padding bytes were not all zero")
	})
}

func TestStringViewValidate(t *testing.T) {
	t.Run("offset plus size beyond int32 fails ValidateFull", func(t *testing.T) {
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes(make([]byte, 32))
		headers[0].SetIndexOffset(0, 0x7FFFFFF0)
		dataBuf := memory.NewBufferBytes(make([]byte, 32))
		arr := makeStringViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), []*memory.Buffer{dataBuf}, nil, 0, 1, 0)
		defer arr.Release()

		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: view at slot 0 references range 2147483632-2147483664 of buffer 0 but that buffer is only 32 bytes long")
	})

	t.Run("offset plus length beyond int32 fails ValidateFull", func(t *testing.T) {
		arr := makeStringViewArrayRaw(t, make([]byte, arrow.ViewHeaderSizeBytes), nil, nil, 0, 2, math.MaxInt32)
		defer arr.Release()

		assert.EqualError(t, arr.ValidateFull(),
			"arrow/array: string view buffer must have at least 2147483649 view values")
	})

	t.Run("invalid utf8 passes Validate but fails ValidateFull", func(t *testing.T) {
		var headers [1]arrow.ViewHeader
		headers[0].SetBytes([]byte{0xff})
		arr := makeStringViewArrayRaw(t, arrow.ViewHeaderTraits.CastToBytes(headers[:]), nil, nil, 0, 1, 0)
		defer arr.Release()

		assert.NoError(t, arr.Validate())
		err := arr.ValidateFull()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not valid utf8")
	})
}

func TestListViewValidate(t *testing.T) {
	t.Run("offset plus length beyond int32 fails ValidateFull", func(t *testing.T) {
		child := NewData(arrow.PrimitiveTypes.Int32, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
		defer child.Release()
		for _, dt := range []arrow.DataType{
			arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
			arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32),
		} {
			t.Run(dt.String(), func(t *testing.T) {
				buf := memory.NewBufferBytes(make([]byte, 16))
				data := NewData(dt, 2, []*memory.Buffer{nil, buf, buf}, []arrow.ArrayData{child}, 0, math.MaxInt32)
				defer data.Release()
				arr := MakeFromData(data)
				defer arr.Release()

				const msg = "offsets buffer size (bytes): 16 isn't large enough for length: 2 and offset: 2147483647"
				assert.EqualError(t, arr.(Validator).ValidateFull(), msg)
			})
		}
	})
}

func TestTopLevelValidate(t *testing.T) {
	t.Run("Validate dispatches to Validator", func(t *testing.T) {
		// non-monotonic string array: passes setData but ValidateFull must fail
		arr := makeStringArrayRaw(t, []int32{0, 5, 3, 5}, "hello", 3, 0)
		assert.NoError(t, Validate(arr))
		require.Error(t, ValidateFull(arr))
	})

	t.Run("known null count mismatch passes Validate but fails ValidateFull", func(t *testing.T) {
		validity := make([]byte, bitutil.BytesForBits(2))
		bitutil.SetBit(validity, 0)
		arr := makeInt32ArrayRaw(t, []int32{10, 20}, validity, 0, 2, 0)
		defer arr.Release()

		assert.NoError(t, Validate(arr))
		err := ValidateFull(arr)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "does not match actual number of nulls")
	})

	t.Run("Validate returns nil for non-Validator types", func(t *testing.T) {
		// Bool arrays don't implement Validator — should return nil
		bldr := NewBooleanBuilder(memory.NewGoAllocator())
		bldr.AppendValues([]bool{true, false}, nil)
		arr := bldr.NewBooleanArray()
		defer arr.Release()
		assert.NoError(t, Validate(arr))
		assert.NoError(t, ValidateFull(arr))
	})

	t.Run("ValidateRecord validates all columns", func(t *testing.T) {
		validArr := makeStringArrayRaw(t, []int32{0, 3, 6}, "abcdef", 2, 0)
		corruptArr := makeStringArrayRaw(t, []int32{0, 5, 3, 5}, "hello", 3, 0)

		schema := arrow.NewSchema([]arrow.Field{
			{Name: "ok", Type: arrow.BinaryTypes.String},
			{Name: "bad", Type: arrow.BinaryTypes.String},
		}, nil)
		rec := NewRecordBatch(schema, []arrow.Array{validArr, corruptArr}, 2)
		defer rec.Release()

		assert.NoError(t, ValidateRecord(rec))
		err := ValidateRecordFull(rec)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "column 1 (bad)")
	})
}

func TestTopLevelValidateUnions(t *testing.T) {
	type unionCase struct {
		name string
		arr  arrow.Array
	}

	typeIDs, _, err := FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, 1]`))
	require.NoError(t, err)
	defer typeIDs.Release()

	sparseChild0, _, err := FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, strings.NewReader(`[10, 20]`))
	require.NoError(t, err)
	defer sparseChild0.Release()
	sparseChild1, _, err := FromJSON(memory.DefaultAllocator, arrow.BinaryTypes.String, strings.NewReader(`["one", "two"]`))
	require.NoError(t, err)
	defer sparseChild1.Release()

	sparse, err := NewSparseUnionFromArrays(typeIDs, []arrow.Array{sparseChild0, sparseChild1})
	require.NoError(t, err)
	defer sparse.Release()

	offsets, _, err := FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, 0]`))
	require.NoError(t, err)
	defer offsets.Release()
	denseChild0, _, err := FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, strings.NewReader(`[10]`))
	require.NoError(t, err)
	defer denseChild0.Release()
	denseChild1, _, err := FromJSON(memory.DefaultAllocator, arrow.BinaryTypes.String, strings.NewReader(`["two"]`))
	require.NoError(t, err)
	defer denseChild1.Release()

	dense, err := NewDenseUnionFromArrays(typeIDs, offsets, []arrow.Array{denseChild0, denseChild1})
	require.NoError(t, err)
	defer dense.Release()

	for _, tc := range []unionCase{{"sparse", sparse}, {"dense", dense}} {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, Validate(tc.arr))
			assert.NoError(t, ValidateFull(tc.arr))

			nested, err := NewStructArrayWithFields([]arrow.Array{tc.arr}, []arrow.Field{
				{Name: "value", Type: tc.arr.DataType(), Nullable: true},
			})
			require.NoError(t, err)
			defer nested.Release()

			assert.NoError(t, Validate(nested))
			assert.NoError(t, ValidateFull(nested))
		})
	}
}

func TestTopLevelValidateFullRecursesThroughNestedChildren(t *testing.T) {
	badString := makeStringArrayRaw(t, []int32{0, 5, 3, 5}, "hello", 3, 0)
	defer badString.Release()

	inner, err := NewStructArrayWithFields([]arrow.Array{badString}, []arrow.Field{
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	})
	require.NoError(t, err)
	defer inner.Release()

	offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 3}))
	data := NewData(arrow.ListOf(inner.DataType()), 1,
		[]*memory.Buffer{nil, offsets}, []arrow.ArrayData{inner.Data()}, 0, 0)
	offsets.Release()
	list := NewListData(data)
	data.Release()
	defer list.Release()

	outer, err := NewStructArrayWithFields([]arrow.Array{list}, []arrow.Field{
		{Name: "orders", Type: list.DataType(), Nullable: true},
	})
	require.NoError(t, err)
	defer outer.Release()

	err = ValidateFull(outer)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `field "orders" -> list values -> field "name"`)
}

func TestListValidateFullChecksOffsets(t *testing.T) {
	values, _, err := FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2]`))
	require.NoError(t, err)
	defer values.Release()

	offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 2, 1}))
	data := NewData(arrow.ListOf(arrow.PrimitiveTypes.Int32), 2,
		[]*memory.Buffer{nil, offsets}, []arrow.ArrayData{values.Data()}, 0, 0)
	offsets.Release()
	list := NewListData(data)
	data.Release()
	defer list.Release()

	assert.NoError(t, list.Validate())
	err = list.ValidateFull()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not monotonically non-decreasing")
}

func TestTopLevelValidateFullRecursesDictionaryValues(t *testing.T) {
	badDictionary := makeStringArrayRaw(t, []int32{0, 5, 3, 5}, "hello", 3, 0)
	defer badDictionary.Release()
	indices, _, err := FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0]`))
	require.NoError(t, err)
	defer indices.Release()

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	dict := NewDictionaryArray(dt, indices, badDictionary)
	defer dict.Release()

	err = ValidateFull(dict)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dictionary")
	assert.Contains(t, err.Error(), "not monotonically non-decreasing")
}

func TestDictionaryIndexBoundsOnlyRunDuringValidateFull(t *testing.T) {
	indices, _, err := FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8, strings.NewReader(`[0, 1]`))
	require.NoError(t, err)
	defer indices.Release()
	values, _, err := FromJSON(memory.DefaultAllocator, arrow.BinaryTypes.String, strings.NewReader(`["only"]`))
	require.NoError(t, err)
	defer values.Release()

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	dict := NewDictionaryArray(dt, indices, values)
	defer dict.Release()

	assert.NoError(t, Validate(dict))
	err = ValidateFull(dict)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "dictionary indices")
}

type nestedExtArray struct {
	ExtensionArrayBase
}

type nestedExtType struct {
	arrow.ExtensionBase
}

func (*nestedExtType) ArrayType() reflect.Type { return reflect.TypeOf(nestedExtArray{}) }
func (*nestedExtType) ExtensionName() string   { return "test.nested_ext" }
func (*nestedExtType) Serialize() string       { return "" }
func (*nestedExtType) Deserialize(storage arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return &nestedExtType{ExtensionBase: arrow.ExtensionBase{Storage: storage}}, nil
}
func (t *nestedExtType) ExtensionEquals(other arrow.ExtensionType) bool {
	o, ok := other.(*nestedExtType)
	return ok && arrow.TypeEqual(t.Storage, o.Storage)
}

func TestNullNEmptyBitmapAndReset(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	valBuf := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{1, 2, 3}))
	defer valBuf.Release()

	// UnknownNullCount with nil or 0-byte validity bitmap must return 0 and cache 0.
	for _, validBuf := range []*memory.Buffer{nil, memory.NewBufferBytes([]byte{})} {
		data := NewData(arrow.PrimitiveTypes.Int32, 3, []*memory.Buffer{validBuf, valBuf}, nil, UnknownNullCount, 0)
		arr := NewInt32Data(data)
		assert.Equal(t, 0, arr.NullN())
		assert.Equal(t, 0, data.NullN())
		arr.Release()
		data.Release()
	}

	// Invalid negative null count (< UnknownNullCount) must be preserved and rejected by Validate.
	negNullData := NewData(arrow.PrimitiveTypes.Int32, 3, []*memory.Buffer{nil, valBuf}, nil, -2, 0)
	negNullArr := NewInt32Data(negNullData)
	negNullData.Release()
	assert.Equal(t, -2, negNullArr.NullN())
	assert.ErrorContains(t, Validate(negNullArr), "invalid null count -2")
	negNullArr.Release()

	// Sliced Extension over Null must report NullN() == Len() and pass Validate/ValidateFull.
	extNull := &nestedExtType{ExtensionBase: arrow.ExtensionBase{Storage: arrow.Null}}
	extNullData := NewData(extNull, 4, []*memory.Buffer{nil}, nil, 4, 0)
	extNullArr := MakeFromData(extNullData)
	extNullData.Release()
	slicedExtNull := NewSlice(extNullArr, 1, 4)
	extNullArr.Release()
	assert.Equal(t, 3, slicedExtNull.NullN())
	assert.NoError(t, Validate(slicedExtNull))
	assert.NoError(t, ValidateFull(slicedExtNull))
	slicedExtNull.Release()

	// Extension type with nil storage must fail Validate cleanly without panicking.
	nilStorageExt := &nestedExtType{}
	nilStorageData := NewData(nilStorageExt, 0, []*memory.Buffer{nil}, nil, 0, 0)
	nilStorageArr := &nestedExtArray{}
	nilStorageArr.refCount.Add(1)
	nilStorageArr.array.setData(nilStorageData)
	nilStorageData.Release()
	assert.ErrorContains(t, Validate(nilStorageArr), "nil storage type")
	nilStorageArr.array.Release()

	// Empty validity bitmap with NullN() == 0 must not panic in validateNullCount.
	emptyValid := memory.NewBufferBytes([]byte{})
	defer emptyValid.Release()
	emptyZeroData := NewData(arrow.PrimitiveTypes.Int32, 0, []*memory.Buffer{emptyValid, valBuf}, nil, 0, 0)
	emptyZeroArr := NewInt32Data(emptyZeroData)
	emptyZeroData.Release()
	assert.NoError(t, ValidateFull(emptyZeroArr))
	emptyZeroArr.Release()

	// Non-zero null count with nil validity bitmap must fail for non-Null types.
	badNullData := NewData(arrow.PrimitiveTypes.Int32, 3, []*memory.Buffer{nil, valBuf}, nil, 1, 0)
	badNullArr := NewInt32Data(badNullData)
	badNullData.Release()
	assert.ErrorContains(t, Validate(badNullArr), "non-zero null count")
	badNullArr.Release()

	// Non-empty Boolean array with nil values bitmap must fail.
	nilBoolData := NewData(arrow.FixedWidthTypes.Boolean, 2, []*memory.Buffer{nil, nil}, nil, 0, 0)
	nilBoolArr := NewBooleanData(nilBoolData)
	nilBoolData.Release()
	assert.ErrorContains(t, Validate(nilBoolArr), "buffer 1 is nil")
	nilBoolArr.Release()

	// Resetting a nullable array to a nil validity buffer must clear cached nullBitmapBytes.
	validity := memory.NewBufferBytes([]byte{0b101})
	rawBytes := memory.NewBufferBytes([]byte{'a', 0xff, 0xfe, 'o', 'k'})
	strOff := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 3, 5}))
	lstrOff := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{0, 1, 3, 5}))
	defer validity.Release()
	defer rawBytes.Release()
	defer strOff.Release()
	defer lstrOff.Release()

	s1 := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{validity, strOff, rawBytes}, nil, 1, 0)
	strArr := NewStringData(s1)
	s1.Release()
	assert.NoError(t, strArr.ValidateFull())
	assert.NoError(t, ValidateFull(strArr))
	s2 := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{nil, strOff, rawBytes}, nil, 0, 0)
	strArr.Reset(s2)
	s2.Release()
	assert.Nil(t, strArr.NullBitmapBytes())
	assert.ErrorContains(t, strArr.ValidateFull(), "not valid utf8")
	strArr.Release()

	ls1 := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{validity, lstrOff, rawBytes}, nil, 1, 0)
	lstrArr := NewLargeStringData(ls1)
	ls1.Release()
	assert.NoError(t, lstrArr.ValidateFull())
	assert.NoError(t, ValidateFull(lstrArr))
	ls2 := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{nil, lstrOff, rawBytes}, nil, 0, 0)
	lstrArr.Reset(ls2)
	ls2.Release()
	assert.Nil(t, lstrArr.NullBitmapBytes())
	assert.ErrorContains(t, lstrArr.ValidateFull(), "not valid utf8")
	lstrArr.Release()

	// Sliced String/LargeString with offset >= 8 must skip invalid UTF-8 on null slots across byte boundaries.
	wideValidity := memory.NewBufferBytes([]byte{0xff, 0b101})
	wideRaw := memory.NewBufferBytes([]byte{'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'x', 0xff, 'z'})
	wideOff32 := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}))
	wideOff64 := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}))
	defer wideValidity.Release()
	defer wideRaw.Release()
	defer wideOff32.Release()
	defer wideOff64.Release()

	slicedStrData := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{wideValidity, wideOff32, wideRaw}, nil, 1, 8)
	slicedStr := NewStringData(slicedStrData)
	slicedStrData.Release()
	assert.NoError(t, slicedStr.ValidateFull())
	assert.NoError(t, ValidateFull(slicedStr))
	slicedStr.Release()

	slicedLStrData := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{wideValidity, wideOff64, wideRaw}, nil, 1, 8)
	slicedLStr := NewLargeStringData(slicedLStrData)
	slicedLStrData.Release()
	assert.NoError(t, slicedLStr.ValidateFull())
	assert.NoError(t, ValidateFull(slicedLStr))
	slicedLStr.Release()

	// Direct ValidateFull must not skip invalid UTF-8 when NullN() == 0 even if bitmap has a zero bit.
	zeroNullStrData := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{validity, strOff, rawBytes}, nil, 0, 0)
	zeroNullStr := NewStringData(zeroNullStrData)
	zeroNullStrData.Release()
	assert.ErrorContains(t, zeroNullStr.ValidateFull(), "not valid utf8")
	zeroNullStr.Release()

	zeroNullLStrData := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{validity, lstrOff, rawBytes}, nil, 0, 0)
	zeroNullLStr := NewLargeStringData(zeroNullLStrData)
	zeroNullLStrData.Release()
	assert.ErrorContains(t, zeroNullLStr.ValidateFull(), "not valid utf8")
	zeroNullLStr.Release()

	// Direct String/LargeString.Validate must reject negative length, offset+length overflow, and undersized bitmap.
	negStrData := NewData(arrow.BinaryTypes.String, -1, []*memory.Buffer{nil, strOff, rawBytes}, nil, 0, 0)
	negStr := NewStringData(negStrData)
	negStrData.Release()
	assert.ErrorContains(t, negStr.Validate(), "array length is negative")
	negStr.Release()

	negLStrData := NewData(arrow.BinaryTypes.LargeString, -1, []*memory.Buffer{nil, lstrOff, rawBytes}, nil, 0, 0)
	negLStr := NewLargeStringData(negLStrData)
	negLStrData.Release()
	assert.ErrorContains(t, negLStr.Validate(), "array length is negative")
	negLStr.Release()

	shortValid := memory.NewBufferBytes([]byte{0xff})
	nineOff32 := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 0, 0, 0, 0, 0, 0, 0, 0, 0}))
	nineOff64 := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{0, 0, 0, 0, 0, 0, 0, 0, 0, 0}))
	defer shortValid.Release()
	defer nineOff32.Release()
	defer nineOff64.Release()

	shortStrData := NewData(arrow.BinaryTypes.String, 9, []*memory.Buffer{shortValid, nineOff32, rawBytes}, nil, 1, 0)
	shortStr := NewStringData(shortStrData)
	shortStrData.Release()
	assert.ErrorContains(t, shortStr.Validate(), "validity bitmap buffer is too small")
	shortStr.Release()

	shortLStrData := NewData(arrow.BinaryTypes.LargeString, 9, []*memory.Buffer{shortValid, nineOff64, rawBytes}, nil, 1, 0)
	shortLStr := NewLargeStringData(shortLStrData)
	shortLStrData.Release()
	assert.ErrorContains(t, shortLStr.Validate(), "validity bitmap buffer is too small")
	shortLStr.Release()

	// Non-nil 0-byte validity bitmap must also be rejected for non-empty String/LargeString.
	emptyStrValidData := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{emptyValid, strOff, rawBytes}, nil, 0, 0)
	emptyStrValid := NewStringData(emptyStrValidData)
	emptyStrValidData.Release()
	assert.ErrorContains(t, emptyStrValid.Validate(), "validity bitmap buffer is too small")
	emptyStrValid.Release()

	emptyLStrValidData := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{emptyValid, lstrOff, rawBytes}, nil, 0, 0)
	emptyLStrValid := NewLargeStringData(emptyLStrValidData)
	emptyLStrValidData.Release()
	assert.ErrorContains(t, emptyLStrValid.Validate(), "validity bitmap buffer is too small")
	emptyLStrValid.Release()
}

func TestMapUnknownNullCount(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	mapType := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)
	keys, _, err := FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["k1"]`))
	require.NoError(t, err)
	defer keys.Release()
	items, _, err := FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[10]`))
	require.NoError(t, err)
	defer items.Release()

	allValid := memory.NewBufferBytes([]byte{0b1})
	zeroValid := memory.NewBufferBytes([]byte{0b0})
	mapOff := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1}))
	defer allValid.Release()
	defer zeroValid.Release()
	defer mapOff.Release()

	// Null-free entries and keys with UnknownNullCount must construct cleanly and cache 0.
	ukKeys := NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{allValid, keys.Data().Buffers()[1], keys.Data().Buffers()[2]}, nil, UnknownNullCount, 0)
	ukEntries := NewData(mapType.Elem(), 1, []*memory.Buffer{allValid}, []arrow.ArrayData{ukKeys, items.Data()}, UnknownNullCount, 0)
	ukMapData := NewData(mapType, 1, []*memory.Buffer{nil, mapOff}, []arrow.ArrayData{ukEntries}, 0, 0)
	ukMap := NewMapData(ukMapData)
	assert.Equal(t, 0, ukEntries.NullN())
	assert.Equal(t, 0, ukKeys.NullN())
	assert.NoError(t, Validate(ukMap))
	assert.NoError(t, ValidateFull(ukMap))
	ukMap.Release()
	ukMapData.Release()
	ukEntries.Release()
	ukKeys.Release()

	// Actual null bit with UnknownNullCount must panic and cache non-zero count.
	nullBitKeys := NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{zeroValid, keys.Data().Buffers()[1], keys.Data().Buffers()[2]}, nil, UnknownNullCount, 0)
	nullBitEntries := NewData(mapType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{nullBitKeys, items.Data()}, 0, 0)
	nullBitMapData := NewData(mapType, 1, []*memory.Buffer{nil, mapOff}, []arrow.ArrayData{nullBitEntries}, 0, 0)
	assert.Panics(t, func() { _ = NewMapData(nullBitMapData) })
	assert.Equal(t, 1, nullBitKeys.NullN())
	nullBitMapData.Release()
	nullBitEntries.Release()
	nullBitKeys.Release()

	// Invalid negative null count (< UnknownNullCount) must panic without mutating data.NullN().
	negKeys := NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, keys.Data().Buffers()[1], keys.Data().Buffers()[2]}, nil, -2, 0)
	negEntries := NewData(mapType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{negKeys, items.Data()}, 0, 0)
	negMapData := NewData(mapType, 1, []*memory.Buffer{nil, mapOff}, []arrow.ArrayData{negEntries}, 0, 0)
	assert.Panics(t, func() { _ = NewMapData(negMapData) })
	assert.Equal(t, -2, negKeys.NullN())
	negMapData.Release()
	negEntries.Release()
	negKeys.Release()

	// Non-empty Null-typed keys must panic; empty Null-typed keys with UnknownNullCount must succeed and cache 0.
	nullKeyMapType := arrow.MapOf(arrow.Null, arrow.PrimitiveTypes.Int32)
	nullTypeKeys := NewData(arrow.Null, 1, []*memory.Buffer{nil}, nil, UnknownNullCount, 0)
	nullTypeEntries := NewData(nullKeyMapType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{nullTypeKeys, items.Data()}, 0, 0)
	nullTypeMapData := NewData(nullKeyMapType, 1, []*memory.Buffer{nil, mapOff}, []arrow.ArrayData{nullTypeEntries}, 0, 0)
	assert.Panics(t, func() { _ = NewMapData(nullTypeMapData) })
	nullTypeMapData.Release()
	nullTypeEntries.Release()
	nullTypeKeys.Release()

	emptyMapOff := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0}))
	defer emptyMapOff.Release()
	emptyNullKeys := NewData(arrow.Null, 0, []*memory.Buffer{nil}, nil, UnknownNullCount, 0)
	emptyItems := NewData(arrow.PrimitiveTypes.Int32, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	emptyNullEntries := NewData(nullKeyMapType.Elem(), 0, []*memory.Buffer{nil}, []arrow.ArrayData{emptyNullKeys, emptyItems}, 0, 0)
	emptyNullMapData := NewData(nullKeyMapType, 0, []*memory.Buffer{nil, emptyMapOff}, []arrow.ArrayData{emptyNullEntries}, 0, 0)
	emptyNullMap := NewMapData(emptyNullMapData)
	assert.Equal(t, 0, emptyNullKeys.NullN())
	assert.NoError(t, ValidateFull(emptyNullMap))
	emptyNullMap.Release()
	emptyNullMapData.Release()
	emptyNullEntries.Release()
	emptyItems.Release()
	emptyNullKeys.Release()
}
