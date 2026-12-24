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

func newNestedExtType(storage arrow.DataType) *nestedExtType {
	return &nestedExtType{ExtensionBase: arrow.ExtensionBase{Storage: storage}}
}

func (t *nestedExtType) ArrayType() reflect.Type { return reflect.TypeOf(nestedExtArray{}) }
func (t *nestedExtType) ExtensionName() string   { return "test.nested_ext" }
func (t *nestedExtType) Serialize() string       { return "" }
func (t *nestedExtType) Deserialize(storage arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return newNestedExtType(storage), nil
}
func (t *nestedExtType) ExtensionEquals(other arrow.ExtensionType) bool {
	o, ok := other.(*nestedExtType)
	return ok && arrow.TypeEqual(t.Storage, o.Storage)
}

type badExtNoEmbedArray struct{}

type badExtNoEmbedType struct {
	arrow.ExtensionBase
}

func (t *badExtNoEmbedType) ArrayType() reflect.Type { return reflect.TypeOf(badExtNoEmbedArray{}) }
func (t *badExtNoEmbedType) ExtensionName() string   { return "test.bad_no_embed" }
func (t *badExtNoEmbedType) Serialize() string       { return "" }
func (t *badExtNoEmbedType) Deserialize(storage arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return &badExtNoEmbedType{ExtensionBase: arrow.ExtensionBase{Storage: storage}}, nil
}
func (t *badExtNoEmbedType) ExtensionEquals(other arrow.ExtensionType) bool {
	_, ok := other.(*badExtNoEmbedType)
	return ok
}

type badExtShadowArray struct {
	ExtensionArrayBase
}

func (*badExtShadowArray) Len() string { return "wrong signature" }

type badExtShadowType struct {
	arrow.ExtensionBase
}

func (t *badExtShadowType) ArrayType() reflect.Type { return reflect.TypeOf(badExtShadowArray{}) }
func (t *badExtShadowType) ExtensionName() string   { return "test.bad_shadow" }
func (t *badExtShadowType) Serialize() string       { return "" }
func (t *badExtShadowType) Deserialize(storage arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return &badExtShadowType{ExtensionBase: arrow.ExtensionBase{Storage: storage}}, nil
}
func (t *badExtShadowType) ExtensionEquals(other arrow.ExtensionType) bool {
	_, ok := other.(*badExtShadowType)
	return ok
}

type badExtPtrHopHelper struct {
	ExtensionArrayBase
}

type badExtPtrHopArray struct {
	*badExtPtrHopHelper
}

type badExtPtrHopType struct {
	arrow.ExtensionBase
}

func (t *badExtPtrHopType) ArrayType() reflect.Type { return reflect.TypeOf(badExtPtrHopArray{}) }
func (t *badExtPtrHopType) ExtensionName() string   { return "test.bad_ptr_hop" }
func (t *badExtPtrHopType) Serialize() string       { return "" }
func (t *badExtPtrHopType) Deserialize(storage arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return &badExtPtrHopType{ExtensionBase: arrow.ExtensionBase{Storage: storage}}, nil
}
func (t *badExtPtrHopType) ExtensionEquals(other arrow.ExtensionType) bool {
	_, ok := other.(*badExtPtrHopType)
	return ok
}

type badIDType struct {
	arrow.DataType
	id arrow.Type
}

func (t badIDType) ID() arrow.Type               { return t.id }
func (t badIDType) Name() string                 { return "bad_id" }
func (t badIDType) String() string               { return "bad_id" }
func (t badIDType) Fingerprint() string          { return "" }
func (t badIDType) Layout() arrow.DataTypeLayout { return arrow.DataTypeLayout{} }

type badMismatchedFSBType struct {
	*arrow.FixedSizeBinaryType
	bitWidth int
}

func (t badMismatchedFSBType) BitWidth() int { return t.bitWidth }

type forgedInt32OverUint8Type struct {
	*arrow.Uint8Type
}

func (forgedInt32OverUint8Type) ID() arrow.Type { return arrow.INT32 }

func TestValidateDataAndLeakFreeErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	makeBuf := func(b []byte) *memory.Buffer {
		buf := memory.NewResizableBuffer(mem)
		buf.Resize(len(b))
		copy(buf.Bytes(), b)
		return buf
	}

	assert.NoError(t, Validate((*Int32)(nil)))
	assert.NoError(t, ValidateFull((*Int32)(nil)))
	assert.ErrorContains(t, ValidateData(nil), "array data is nil")
	assert.ErrorContains(t, ValidateDataFull((*Data)(nil)), "array data is nil")
	assert.ErrorContains(t, ValidateData(NewData(nil, 0, nil, nil, 0, 0)), "no data type")
	assert.ErrorContains(t, ValidateData(NewData((*arrow.DictionaryType)(nil), 0, nil, nil, 0, 0)), "no data type")
	assert.ErrorContains(t, ValidateData(NewData(badIDType{id: 63}, 0, nil, nil, 0, 0)), "unsupported data type")
	assert.ErrorContains(t, ValidateData(NewData(badIDType{id: arrow.INT32}, 1, nil, nil, 0, 0)), "invalid data type")
	assert.ErrorContains(t, ValidateData(NewData(badIDType{id: arrow.LIST}, 1, nil, nil, 0, 0)), "invalid data type")

	// Forged built-in datatype implementations must be rejected before arrow.TypeEqual or constructors run.
	forgedListChild := NewData(badIDType{id: arrow.LIST}, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	forgedListStruct := NewData(arrow.StructOf(arrow.Field{Name: "l", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true}),
		0, []*memory.Buffer{nil}, []arrow.ArrayData{forgedListChild}, 0, 0)
	forgedListChild.Release()
	defer forgedListStruct.Release()
	assert.ErrorContains(t, ValidateData(forgedListStruct), "invalid data type")
	assert.ErrorContains(t, ValidateDataFull(forgedListStruct), "invalid data type")

	forgedDictVal := NewData(badIDType{id: arrow.LIST}, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	forgedDictIdx := makeBuf([]byte{0, 0, 0, 0})
	forgedDict := NewData(&arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.ListOf(arrow.PrimitiveTypes.Int32),
	}, 0, []*memory.Buffer{nil, forgedDictIdx}, nil, 0, 0)
	forgedDict.SetDictionary(forgedDictVal)
	forgedDictVal.Release()
	forgedDictIdx.Release()
	defer forgedDict.Release()
	assert.ErrorContains(t, ValidateData(forgedDict), "invalid data type")
	assert.ErrorContains(t, ValidateDataFull(forgedDict), "invalid data type")

	oneByteBuf := makeBuf([]byte{0x01})
	mismatchedFSB := NewData(badMismatchedFSBType{
		FixedSizeBinaryType: &arrow.FixedSizeBinaryType{ByteWidth: 1},
		bitWidth:            16,
	}, 1, []*memory.Buffer{nil, oneByteBuf}, nil, 0, 0)
	defer mismatchedFSB.Release()
	assert.ErrorContains(t, ValidateData(mismatchedFSB), "invalid data type")
	assert.ErrorContains(t, ValidateDataFull(mismatchedFSB), "invalid data type")

	forgedInt32 := NewData(forgedInt32OverUint8Type{Uint8Type: arrow.PrimitiveTypes.Uint8.(*arrow.Uint8Type)},
		1, []*memory.Buffer{nil, oneByteBuf}, nil, 0, 0)
	defer forgedInt32.Release()
	assert.ErrorContains(t, ValidateData(forgedInt32), "invalid data type")
	assert.ErrorContains(t, ValidateDataFull(forgedInt32), "invalid data type")

	validDictStr, _, err := FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a"]`))
	require.NoError(t, err)
	defer validDictStr.Release()
	forgedIdxDict := NewData(&arrow.DictionaryType{
		IndexType: forgedInt32OverUint8Type{Uint8Type: arrow.PrimitiveTypes.Uint8.(*arrow.Uint8Type)},
		ValueType: arrow.BinaryTypes.String,
	}, 1, []*memory.Buffer{nil, oneByteBuf}, nil, 0, 0)
	forgedIdxDict.SetDictionary(validDictStr.Data())
	oneByteBuf.Release()
	defer forgedIdxDict.Release()
	assert.ErrorContains(t, ValidateData(forgedIdxDict), "invalid data type")
	assert.ErrorContains(t, ValidateDataFull(forgedIdxDict), "invalid data type")
	assert.ErrorContains(t, ValidateData(NewData(&arrow.MapType{}, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)), "nil internal list type")
	assert.ErrorContains(t, ValidateData(NewData(&arrow.ExtensionBase{}, 0, nil, nil, 0, 0)), "does not implement arrow.ExtensionType")
	assert.ErrorContains(t, ValidateData(NewData(arrow.RunEndEncodedOf(nil, nil), 0, nil, nil, 0, 0)), "nil child type")

	// Deeply nested malformed declared type (ListOf(&arrow.MapType{})) paired with valid child
	// must be caught recursively before arrow.TypeEqual dereferences the malformed MapType.
	validMapChild, _, err := FromJSON(mem, arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32), strings.NewReader(`[]`))
	require.NoError(t, err)
	defer validMapChild.Release()
	badDeclaredFieldStruct := NewData(arrow.StructOf(arrow.Field{Name: "m", Type: &arrow.MapType{}, Nullable: true}),
		0, []*memory.Buffer{nil}, []arrow.ArrayData{validMapChild.Data()}, 0, 0)
	defer badDeclaredFieldStruct.Release()
	assert.ErrorContains(t, ValidateData(badDeclaredFieldStruct), "nil internal list type")

	validListOfMap, _, err := FromJSON(mem, arrow.ListOf(arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)), strings.NewReader(`[]`))
	require.NoError(t, err)
	defer validListOfMap.Release()
	badNestedDeclaredStruct := NewData(arrow.StructOf(arrow.Field{Name: "lm", Type: arrow.ListOf(&arrow.MapType{}), Nullable: true}),
		0, []*memory.Buffer{nil}, []arrow.ArrayData{validListOfMap.Data()}, 0, 0)
	defer badNestedDeclaredStruct.Release()
	assert.ErrorContains(t, ValidateData(badNestedDeclaredStruct), "nil internal list type")
	assert.ErrorContains(t, ValidateDataFull(badNestedDeclaredStruct), "nil internal list type")

	// Zero-width FixedSizeBinary arrays with nil or empty value buffers are valid.
	zeroWidthFSBType := &arrow.FixedSizeBinaryType{ByteWidth: 0}
	for _, valBuf := range []*memory.Buffer{nil, memory.NewBufferBytes([]byte{})} {
		fsbData := NewData(zeroWidthFSBType, 2, []*memory.Buffer{nil, valBuf}, nil, 0, 0)
		assert.NoError(t, ValidateData(fsbData))
		assert.NoError(t, ValidateDataFull(fsbData))
		fsbArr := NewFixedSizeBinaryData(fsbData)
		assert.NoError(t, Validate(fsbArr))
		assert.NoError(t, ValidateFull(fsbArr))
		fsbArr.Release()
		fsbData.Release()
	}

	// Offset+length overflow and 64-bit bitmap size overflow near MaxInt.
	tinyBuf := makeBuf([]byte{0xff})
	defer tinyBuf.Release()
	ovfData := NewData(arrow.PrimitiveTypes.Int32, 1, []*memory.Buffer{nil, tinyBuf}, nil, 0, math.MaxInt)
	defer ovfData.Release()
	assert.ErrorContains(t, ValidateData(ovfData), "offset and length overflow")

	bmOvfBool := NewData(arrow.FixedWidthTypes.Boolean, 1, []*memory.Buffer{tinyBuf, tinyBuf}, nil, 0, math.MaxInt-1)
	defer bmOvfBool.Release()
	assert.ErrorContains(t, ValidateData(bmOvfBool), "bitmap buffer")
	assert.ErrorContains(t, ValidateDataFull(bmOvfBool), "bitmap buffer")

	// Empty boolean with nil values bitmap is valid; non-empty boolean with nil values bitmap is invalid.
	emptyBool := NewData(arrow.FixedWidthTypes.Boolean, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer emptyBool.Release()
	assert.NoError(t, ValidateData(emptyBool))
	assert.NoError(t, ValidateDataFull(emptyBool))

	badBool := NewData(arrow.FixedWidthTypes.Boolean, 2, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer badBool.Release()
	assert.ErrorContains(t, ValidateData(badBool), "buffer 1 is nil")
	assert.ErrorContains(t, ValidateDataFull(badBool), "buffer 1 is nil")

	// Non-zero null count with nil validity bitmap.
	intVals := makeBuf(arrow.Int32Traits.CastToBytes([]int32{1, 2}))
	badNulls := NewData(arrow.PrimitiveTypes.Int32, 2, []*memory.Buffer{nil, intVals}, nil, 1, 0)
	intVals.Release()
	defer badNulls.Release()
	assert.ErrorContains(t, ValidateData(badNulls), "non-zero null count")
	assert.ErrorContains(t, ValidateDataFull(badNulls), "non-zero null count")

	// Raw Null ArrayData with corrupt null count must fail both ValidateData and ValidateDataFull
	// without silently repairing data.NullN().
	badNullArrData := NewData(arrow.Null, 3, []*memory.Buffer{nil}, nil, 0, 0)
	defer badNullArrData.Release()
	assert.ErrorContains(t, ValidateData(badNullArrData), "does not match actual number of nulls")
	assert.ErrorContains(t, ValidateDataFull(badNullArrData), "does not match actual number of nulls")
	assert.Equal(t, 0, badNullArrData.NullN())

	// Nested malformed DictionaryType with nil IndexType must not panic in Layout().
	badNestedDictType := &arrow.DictionaryType{IndexType: nil, ValueType: arrow.BinaryTypes.String}
	badStructType := arrow.StructOf(arrow.Field{Name: "d", Type: badNestedDictType, Nullable: true})
	badChild := NewData(badNestedDictType, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	badStruct := NewData(badStructType, 0, []*memory.Buffer{nil}, []arrow.ArrayData{badChild}, 0, 0)
	badChild.Release()
	defer badStruct.Release()
	assert.ErrorContains(t, ValidateData(badStruct), "invalid index type")
	assert.ErrorContains(t, ValidateDataFull(badStruct), "invalid index type")

	// Malformed String & LargeString (short offsets, OOB terminal offset, negative terminal offset).
	shortStrOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 1})) // len 2 needs 3 offsets
	strDataBuf := makeBuf([]byte("abc"))
	defer strDataBuf.Release()
	shortStr := NewData(arrow.BinaryTypes.String, 2, []*memory.Buffer{nil, shortStrOff, strDataBuf}, nil, 0, 0)
	shortStrOff.Release()
	defer shortStr.Release()
	assert.ErrorContains(t, ValidateData(shortStr), "offset buffer must have at least 3")

	negStrOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, -5}))
	negStr := NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, negStrOff, strDataBuf}, nil, 0, 0)
	negStrOff.Release()
	defer negStr.Release()
	assert.ErrorContains(t, ValidateData(negStr), "offsets out of bounds")

	shortLStrOff := makeBuf(arrow.Int64Traits.CastToBytes([]int64{0, 1}))
	shortLStr := NewData(arrow.BinaryTypes.LargeString, 2, []*memory.Buffer{nil, shortLStrOff, strDataBuf}, nil, 0, 0)
	shortLStrOff.Release()
	defer shortLStr.Release()
	assert.ErrorContains(t, ValidateData(shortLStr), "offset buffer must have at least 3")

	oobLStrOff := makeBuf(arrow.Int64Traits.CastToBytes([]int64{0, 2, 99}))
	oobLStr := NewData(arrow.BinaryTypes.LargeString, 2, []*memory.Buffer{nil, oobLStrOff, strDataBuf}, nil, 0, 0)
	oobLStrOff.Release()
	defer oobLStr.Release()
	assert.ErrorContains(t, ValidateData(oobLStr), "offsets out of bounds")

	// Negative 64-bit terminal offset whose low 32 bits are positive (would panic on 386 narrowing).
	negLStrOff := makeBuf(arrow.Int64Traits.CastToBytes([]int64{0, -(1 << 32) + 100}))
	negLStr := NewData(arrow.BinaryTypes.LargeString, 1, []*memory.Buffer{nil, negLStrOff, strDataBuf}, nil, 0, 0)
	negLStrOff.Release()
	defer negLStr.Release()
	assert.ErrorContains(t, ValidateData(negLStr), "offsets out of bounds")

	badOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 2, 99}))
	badStr := NewData(arrow.BinaryTypes.String, 2, []*memory.Buffer{nil, badOff, strDataBuf}, nil, 0, 0)
	badOff.Release()
	defer badStr.Release()
	assert.ErrorContains(t, ValidateData(badStr), "offsets out of bounds")
	assert.ErrorContains(t, ValidateDataFull(badStr), "offsets out of bounds")

	// Malformed String under a List: exercises child recursion in pre-construct without leaking.
	listOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 2}))
	badList := NewData(arrow.ListOf(arrow.BinaryTypes.String), 1, []*memory.Buffer{nil, listOff}, []arrow.ArrayData{badStr}, 0, 0)
	listOff.Release()
	defer badList.Release()
	assert.ErrorContains(t, ValidateData(badList), "list values")

	// Sliced Struct and SparseUnion with valid full terminal offset [0, 99, 3] but OOB sliced offset 99.
	interiorOOBOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 99, 3}))
	interiorOOBStr := NewData(arrow.BinaryTypes.String, 2, []*memory.Buffer{nil, interiorOOBOff, strDataBuf}, nil, 0, 0)
	interiorOOBOff.Release()
	defer interiorOOBStr.Release()

	okInt, _, err := FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2]`))
	require.NoError(t, err)
	defer okInt.Release()

	slicedStructType := arrow.StructOf(
		arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
	)
	slicedStruct := NewData(slicedStructType, 1, []*memory.Buffer{nil}, []arrow.ArrayData{okInt.Data(), interiorOOBStr}, 0, 0)
	defer slicedStruct.Release()
	assert.ErrorContains(t, ValidateData(slicedStruct), `field "s"`)
	assert.ErrorContains(t, ValidateDataFull(slicedStruct), `field "s"`)

	// Sliced Struct with offset=1, len=1 over String child [0, 1, 99, 3]: window [1:2) has OOB end 99.
	offOOBStrOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 1, 99, 3}))
	offOOBStr := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{nil, offOOBStrOff, strDataBuf}, nil, 0, 0)
	offOOBStrOff.Release()
	defer offOOBStr.Release()
	okInt3, _, err := FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1, 2, 3]`))
	require.NoError(t, err)
	defer okInt3.Release()
	slicedOffStruct := NewData(slicedStructType, 1, []*memory.Buffer{nil}, []arrow.ArrayData{okInt3.Data(), offOOBStr}, 0, 1)
	defer slicedOffStruct.Release()
	assert.ErrorContains(t, ValidateData(slicedOffStruct), `field "s"`)

	// Sliced Struct whose window [0:1) is valid [0, 1] but full child [0, 1, 99] has OOB terminal offset:
	// must reject during full-child validation without panicking or leaking.
	validWinBadFullOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 1, 99}))
	validWinBadFullStr := NewData(arrow.BinaryTypes.String, 2, []*memory.Buffer{nil, validWinBadFullOff, strDataBuf}, nil, 0, 0)
	validWinBadFullOff.Release()
	defer validWinBadFullStr.Release()
	validWinStruct := NewData(slicedStructType, 1, []*memory.Buffer{nil}, []arrow.ArrayData{okInt.Data(), validWinBadFullStr}, 0, 0)
	defer validWinStruct.Release()
	assert.ErrorContains(t, ValidateData(validWinStruct), `field "s"`)

	// Sliced Struct containing a Null child with corrupt null count 0 must fail ValidateDataFull without mutating.
	corruptNullChild := NewData(arrow.Null, 2, []*memory.Buffer{nil}, nil, 0, 0)
	defer corruptNullChild.Release()
	slicedNullStruct := NewData(arrow.StructOf(arrow.Field{Name: "n", Type: arrow.Null, Nullable: true}),
		1, []*memory.Buffer{nil}, []arrow.ArrayData{corruptNullChild}, 0, 0)
	defer slicedNullStruct.Release()
	assert.ErrorContains(t, ValidateData(slicedNullStruct), "does not match actual number of nulls")
	assert.ErrorContains(t, ValidateDataFull(slicedNullStruct), "does not match actual number of nulls")
	assert.Equal(t, 0, corruptNullChild.NullN())

	// Stray dictionary attached to a non-dictionary array must be rejected without panicking or leaking.
	strayDictInt := NewDataWithDictionary(arrow.PrimitiveTypes.Int32, 1, okInt.Data().Buffers(), 0, 0, badStr)
	defer strayDictInt.Release()
	assert.ErrorContains(t, ValidateData(strayDictInt), "must not have dictionary data")
	assert.ErrorContains(t, ValidateDataFull(strayDictInt), "must not have dictionary data")

	// Sliced Map entries where window [0:1) is valid but full keys or items child has OOB terminal offset.
	mapStrStrType := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
	validTwoStr, _, err := FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a", "b"]`))
	require.NoError(t, err)
	defer validTwoStr.Release()
	mapOneOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 1}))
	defer mapOneOff.Release()
	slicedBadKeyEntries := NewData(mapStrStrType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{validWinBadFullStr, validTwoStr.Data()}, 0, 0)
	slicedBadKeyMap := NewData(mapStrStrType, 1, []*memory.Buffer{nil, mapOneOff}, []arrow.ArrayData{slicedBadKeyEntries}, 0, 0)
	slicedBadKeyEntries.Release()
	defer slicedBadKeyMap.Release()
	assert.ErrorContains(t, ValidateData(slicedBadKeyMap), "keys")

	slicedBadItemEntries := NewData(mapStrStrType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{validTwoStr.Data(), validWinBadFullStr}, 0, 0)
	slicedBadItemMap := NewData(mapStrStrType, 1, []*memory.Buffer{nil, mapOneOff}, []arrow.ArrayData{slicedBadItemEntries}, 0, 0)
	slicedBadItemEntries.Release()
	defer slicedBadItemMap.Release()
	assert.ErrorContains(t, ValidateData(slicedBadItemMap), "items")

	tcOne := makeBuf([]byte{0})
	slicedSUType := arrow.SparseUnionOf([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true}}, []arrow.UnionTypeCode{0})
	slicedSU := NewData(slicedSUType, 1, []*memory.Buffer{nil, tcOne}, []arrow.ArrayData{interiorOOBStr}, 0, 0)
	tcOne.Release()
	defer slicedSU.Release()
	assert.ErrorContains(t, ValidateData(slicedSU), `field "s"`)

	// Malformed dictionary child inside a Dictionary array: ValidateData, Validate, and ValidateFull must not leak.
	idxBuf := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0}))
	dictData := NewDataWithDictionary(&arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.BinaryTypes.String,
	}, 1, []*memory.Buffer{nil, idxBuf}, 0, 0, badStr)
	idxBuf.Release()
	assert.ErrorContains(t, ValidateData(dictData), "dictionary")
	dictArr := NewDictionaryData(dictData)
	dictData.Release()
	defer dictArr.Release()
	assert.ErrorContains(t, Validate(dictArr), "dictionary")
	assert.ErrorContains(t, ValidateFull(dictArr), "dictionary")

	// Empty dictionary with nil dictionary values is valid.
	emptyDictData := NewData(&arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.BinaryTypes.String,
	}, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer emptyDictData.Release()
	assert.NoError(t, ValidateData(emptyDictData))
	assert.NoError(t, ValidateDataFull(emptyDictData))

	// Malformed Map: null keys, null entries, and Null-typed non-empty keys.
	mapType := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)
	keysWithNull, _, err := FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`[null]`))
	require.NoError(t, err)
	defer keysWithNull.Release()
	validKeys, _, err := FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["k"]`))
	require.NoError(t, err)
	defer validKeys.Release()
	items, _, err := FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[1]`))
	require.NoError(t, err)
	defer items.Release()
	mapOffBuf := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 1}))
	defer mapOffBuf.Release()

	badKeyEntries := NewData(mapType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{keysWithNull.Data(), items.Data()}, 0, 0)
	badMapKeys := NewData(mapType, 1, []*memory.Buffer{nil, mapOffBuf}, []arrow.ArrayData{badKeyEntries}, 0, 0)
	badKeyEntries.Release()
	defer badMapKeys.Release()
	assert.ErrorContains(t, ValidateData(badMapKeys), "map keys cannot contain nulls")

	zeroValid := makeBuf([]byte{0})
	badNullEntries := NewData(mapType.Elem(), 1, []*memory.Buffer{zeroValid}, []arrow.ArrayData{validKeys.Data(), items.Data()}, 1, 0)
	zeroValid.Release()
	badMapEntries := NewData(mapType, 1, []*memory.Buffer{nil, mapOffBuf}, []arrow.ArrayData{badNullEntries}, 0, 0)
	badNullEntries.Release()
	defer badMapEntries.Release()
	assert.ErrorContains(t, ValidateData(badMapEntries), "map entries cannot contain nulls")

	// Valid Map with UnknownNullCount on null-free entries and keys must pass and cache computed null counts.
	ukKeyValid := makeBuf([]byte{0b1})
	ukEntryValid := makeBuf([]byte{0b1})
	ukKeys := NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{ukKeyValid, validKeys.Data().Buffers()[1], validKeys.Data().Buffers()[2]}, nil, UnknownNullCount, 0)
	ukEntries := NewData(mapType.Elem(), 1, []*memory.Buffer{ukEntryValid}, []arrow.ArrayData{ukKeys, items.Data()}, UnknownNullCount, 0)
	ukKeyValid.Release()
	ukEntryValid.Release()
	ukMap := NewData(mapType, 1, []*memory.Buffer{nil, mapOffBuf}, []arrow.ArrayData{ukEntries}, 0, 0)
	defer ukKeys.Release()
	defer ukEntries.Release()
	defer ukMap.Release()
	assert.NoError(t, ValidateData(ukMap))
	assert.Equal(t, 0, ukEntries.NullN())
	assert.Equal(t, 0, ukKeys.NullN())
	assert.NoError(t, ValidateDataFull(ukMap))

	// NewMapData directly over UnknownNullCount entries/keys must also cache computed null counts.
	ukKeys2 := NewData(arrow.BinaryTypes.String, 1, ukKeys.Buffers(), nil, UnknownNullCount, 0)
	ukEntries2 := NewData(mapType.Elem(), 1, ukEntries.Buffers(), []arrow.ArrayData{ukKeys2, items.Data()}, UnknownNullCount, 0)
	ukMap2 := NewData(mapType, 1, []*memory.Buffer{nil, mapOffBuf}, []arrow.ArrayData{ukEntries2}, 0, 0)
	mapArr2 := NewMapData(ukMap2)
	mapArr2.Release()
	assert.Equal(t, 0, ukEntries2.NullN())
	assert.Equal(t, 0, ukKeys2.NullN())
	ukKeys2.Release()
	ukEntries2.Release()
	ukMap2.Release()

	// Map<Null, Int32> with 1 entry has a null key and must fail (both valid nulls=1 and corrupt nulls=0).
	nullMapType := arrow.MapOf(arrow.Null, arrow.PrimitiveTypes.Int32)
	nullKeyCorrupt := NewData(arrow.Null, 1, []*memory.Buffer{nil}, nil, 0, 0)
	nullMapEntriesCorrupt := NewData(nullMapType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{nullKeyCorrupt, items.Data()}, 0, 0)
	nullMapCorrupt := NewData(nullMapType, 1, []*memory.Buffer{nil, mapOffBuf}, []arrow.ArrayData{nullMapEntriesCorrupt}, 0, 0)
	nullKeyCorrupt.Release()
	nullMapEntriesCorrupt.Release()
	defer nullMapCorrupt.Release()
	assert.ErrorContains(t, ValidateData(nullMapCorrupt), "does not match actual number of nulls")

	nullKeyData := NewData(arrow.Null, 1, []*memory.Buffer{nil}, nil, UnknownNullCount, 0)
	nullMapEntries := NewData(nullMapType.Elem(), 1, []*memory.Buffer{nil}, []arrow.ArrayData{nullKeyData, items.Data()}, 0, 0)
	nullMap := NewData(nullMapType, 1, []*memory.Buffer{nil, mapOffBuf}, []arrow.ArrayData{nullMapEntries}, 0, 0)
	nullKeyData.Release()
	nullMapEntries.Release()
	defer nullMap.Release()
	assert.ErrorContains(t, ValidateData(nullMap), "map keys cannot contain nulls")

	// Malformed SparseUnion (child shorter than parent) and DenseUnion (non-nil validity buffer).
	tcBuf := makeBuf([]byte{0, 0})
	shortChild := items.Data() // len 1 < 2
	suType := arrow.SparseUnionOf([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, []arrow.UnionTypeCode{0})
	badSU := NewData(suType, 2, []*memory.Buffer{nil, tcBuf}, []arrow.ArrayData{shortChild}, 0, 0)
	defer badSU.Release()
	assert.ErrorContains(t, ValidateData(badSU), "sparse union child 0")

	duType := arrow.DenseUnionOf([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, []arrow.UnionTypeCode{0})
	duOff := makeBuf(arrow.Int32Traits.CastToBytes([]int32{0, 0}))
	nonNilValid := makeBuf([]byte{0xff})
	badDU := NewData(duType, 2, []*memory.Buffer{nonNilValid, tcBuf, duOff}, []arrow.ArrayData{shortChild}, 0, 0)
	tcBuf.Release()
	duOff.Release()
	nonNilValid.Release()
	defer badDU.Release()
	assert.ErrorContains(t, ValidateData(badDU), "nil validity buffer slot")

	// ExtensionType validation errors: nil storage, missing ExtensionArrayBase embed, shadowed method,
	// and multi-layer extension wrapping malformed String.
	nilExt := newNestedExtType(nil)
	nilExtData := NewData(nilExt, 0, nil, nil, 0, 0)
	defer nilExtData.Release()
	assert.ErrorContains(t, ValidateData(nilExtData), "invalid storage type")

	noEmbedExt := &badExtNoEmbedType{ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32}}
	noEmbedData := NewData(noEmbedExt, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer noEmbedData.Release()
	assert.ErrorContains(t, ValidateData(noEmbedData), "does not embed ExtensionArrayBase")

	shadowExt := &badExtShadowType{ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32}}
	shadowData := NewData(shadowExt, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer shadowData.Release()
	assert.ErrorContains(t, ValidateData(shadowData), "does not implement ExtensionArray")

	ptrHopExt := &badExtPtrHopType{ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32}}
	ptrHopData := NewData(ptrHopExt, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer ptrHopData.Release()
	assert.ErrorContains(t, ValidateData(ptrHopData), "via non-struct field")

	var deepExt arrow.DataType = arrow.PrimitiveTypes.Int32
	for range maxTypeNestingDepth + 1 {
		deepExt = newNestedExtType(deepExt)
	}
	deepExtData := NewData(deepExt, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
	defer deepExtData.Release()
	assert.ErrorContains(t, ValidateData(deepExtData), "type nesting exceeds maximum depth")

	// 64 nested struct levels match IPC's kMaxNestingDepth and must pass; 65 must fail.
	makeNestedStructData := func(depth int) *Data {
		d := NewData(arrow.PrimitiveTypes.Int32, 0, []*memory.Buffer{nil, nil}, nil, 0, 0)
		for range depth {
			parent := NewData(arrow.StructOf(arrow.Field{Name: "f", Type: d.DataType(), Nullable: true}),
				0, []*memory.Buffer{nil}, []arrow.ArrayData{d}, 0, 0)
			d.Release()
			d = parent
		}
		return d
	}
	okDepthData := makeNestedStructData(maxTypeNestingDepth)
	defer okDepthData.Release()
	assert.NoError(t, ValidateData(okDepthData))
	assert.NoError(t, ValidateDataFull(okDepthData))
	okDepthArr := MakeFromData(okDepthData)
	assert.NoError(t, Validate(okDepthArr))
	assert.NoError(t, ValidateFull(okDepthArr))
	okDepthArr.Release()

	tooDeepData := makeNestedStructData(maxTypeNestingDepth + 1)
	defer tooDeepData.Release()
	assert.ErrorContains(t, ValidateData(tooDeepData), "type nesting exceeds maximum depth")
	assert.ErrorContains(t, ValidateDataFull(tooDeepData), "type nesting exceeds maximum depth")

	nestedBadStrExt := newNestedExtType(newNestedExtType(arrow.BinaryTypes.String))
	nestedBadStrData := NewData(nestedBadStrExt, 2, badStr.Buffers(), nil, 0, 0)
	defer nestedBadStrData.Release()
	assert.ErrorContains(t, ValidateData(nestedBadStrData), "offsets out of bounds")
}

func TestValidateFullNullStringInvalidUTF8(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Slot 0 is valid "a", slot 1 is null with invalid UTF-8 bytes, slot 2 is valid "ok".
	// Test both unsliced and sliced (offset=1) to verify bit-index alignment.
	validity := memory.NewBufferBytes([]byte{0b101})
	rawBytes := memory.NewBufferBytes([]byte{'a', 0xff, 0xfe, 'o', 'k'})

	strOff := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 3, 5}))
	for _, off := range []int{0, 1} {
		strData := NewData(arrow.BinaryTypes.String, 3-off, []*memory.Buffer{validity, strOff, rawBytes}, nil, 1, off)
		assert.NoError(t, ValidateDataFull(strData))
		strArr := NewStringData(strData)
		assert.NoError(t, ValidateFull(strArr))
		assert.NoError(t, strArr.ValidateFull())
		strArr.Release()
		strData.Release()
	}

	// Flipping slot 1 to valid must reject the invalid UTF-8.
	allValid := memory.NewBufferBytes([]byte{0b111})
	badStrData := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{allValid, strOff, rawBytes}, nil, 0, 0)
	defer badStrData.Release()
	assert.ErrorContains(t, ValidateDataFull(badStrData), "not valid utf8")

	// Direct Validate/ValidateFull with a truncated or non-nil zero-byte validity bitmap must fail.
	truncStrOff := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(make([]int32, 10)))
	for _, validBuf := range []*memory.Buffer{memory.NewBufferBytes([]byte{0xff}), memory.NewBufferBytes([]byte{})} {
		truncStrData := NewData(arrow.BinaryTypes.String, 9, []*memory.Buffer{validBuf, truncStrOff, rawBytes}, nil, 0, 0)
		truncStrArr := NewStringData(truncStrData)
		truncStrData.Release()
		assert.ErrorContains(t, truncStrArr.Validate(), "validity bitmap buffer is too small")
		assert.ErrorContains(t, truncStrArr.ValidateFull(), "validity bitmap buffer is too small")
		truncStrArr.Release()
	}

	// Resetting a nullable String/LargeString to bitmap-free data must clear cached nullBitmapBytes
	// so invalid UTF-8 in the replacement array is not skipped.
	nullableStrData := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{validity, strOff, rawBytes}, nil, 1, 0)
	resetStrArr := NewStringData(nullableStrData)
	nullableStrData.Release()
	assert.NoError(t, resetStrArr.ValidateFull())
	noValidBadStrData := NewData(arrow.BinaryTypes.String, 3, []*memory.Buffer{nil, strOff, rawBytes}, nil, 0, 0)
	resetStrArr.Reset(noValidBadStrData)
	noValidBadStrData.Release()
	assert.ErrorContains(t, resetStrArr.ValidateFull(), "not valid utf8")
	resetStrArr.Release()

	lstrOff := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{0, 1, 3, 5}))
	for _, off := range []int{0, 1} {
		lstrData := NewData(arrow.BinaryTypes.LargeString, 3-off, []*memory.Buffer{validity, lstrOff, rawBytes}, nil, 1, off)
		assert.NoError(t, ValidateDataFull(lstrData))
		lstrArr := NewLargeStringData(lstrData)
		assert.NoError(t, ValidateFull(lstrArr))
		assert.NoError(t, lstrArr.ValidateFull())
		lstrArr.Release()
		lstrData.Release()
	}

	badLstrData := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{allValid, lstrOff, rawBytes}, nil, 0, 0)
	defer badLstrData.Release()
	assert.ErrorContains(t, ValidateDataFull(badLstrData), "not valid utf8")

	truncLStrOff := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes(make([]int64, 10)))
	for _, validBuf := range []*memory.Buffer{memory.NewBufferBytes([]byte{0xff}), memory.NewBufferBytes([]byte{})} {
		truncLStrData := NewData(arrow.BinaryTypes.LargeString, 9, []*memory.Buffer{validBuf, truncLStrOff, rawBytes}, nil, 0, 0)
		truncLStrArr := NewLargeStringData(truncLStrData)
		truncLStrData.Release()
		assert.ErrorContains(t, truncLStrArr.Validate(), "validity bitmap buffer is too small")
		assert.ErrorContains(t, truncLStrArr.ValidateFull(), "validity bitmap buffer is too small")
		truncLStrArr.Release()
	}

	nullableLStrData := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{validity, lstrOff, rawBytes}, nil, 1, 0)
	resetLStrArr := NewLargeStringData(nullableLStrData)
	nullableLStrData.Release()
	assert.NoError(t, resetLStrArr.ValidateFull())
	noValidBadLStrData := NewData(arrow.BinaryTypes.LargeString, 3, []*memory.Buffer{nil, lstrOff, rawBytes}, nil, 0, 0)
	resetLStrArr.Reset(noValidBadLStrData)
	noValidBadLStrData.Release()
	assert.ErrorContains(t, resetLStrArr.ValidateFull(), "not valid utf8")
	resetLStrArr.Release()
}

func TestValidateNestedStorageExtensionType(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	fslType := arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Int32)
	fsl, _, err := FromJSON(mem, fslType, strings.NewReader(`[[1, 2], null, [3, 4]]`))
	require.NoError(t, err)
	defer fsl.Release()

	extType := newNestedExtType(fslType)
	extArr := NewExtensionArrayWithStorage(extType, fsl)
	defer extArr.Release()

	assert.NoError(t, Validate(extArr))
	assert.NoError(t, ValidateFull(extArr))
	assert.NoError(t, ValidateData(extArr.Data()))
	assert.NoError(t, ValidateDataFull(extArr.Data()))

	// Multi-layer nested extension type (ext<ext<FixedSizeList>>).
	doubleExtType := newNestedExtType(extType)
	doubleExtArr := NewExtensionArrayWithStorage(doubleExtType, extArr)
	defer doubleExtArr.Release()
	assert.NoError(t, Validate(doubleExtArr))
	assert.NoError(t, ValidateFull(doubleExtArr))
	assert.NoError(t, ValidateDataFull(doubleExtArr.Data()))

	// Malformed child under nested extension verifies storage-unwrapped validationChildPath.
	badChild := NewData(arrow.PrimitiveTypes.Int32, 6, []*memory.Buffer{nil, memory.NewBufferBytes([]byte{1, 2})}, nil, 0, 0)
	badExtFSL := NewData(extType, 3, []*memory.Buffer{nil}, []arrow.ArrayData{badChild}, 0, 0)
	badChild.Release()
	defer badExtFSL.Release()
	assert.ErrorContains(t, ValidateData(badExtFSL), "list values")

	// Also validate nested inside a Dictionary and a Struct.
	idx, _, err := FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[2, 0]`))
	require.NoError(t, err)
	defer idx.Release()
	dict := NewDictionaryArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: extType}, idx, extArr)
	defer dict.Release()
	assert.NoError(t, Validate(dict))
	assert.NoError(t, ValidateFull(dict))
	assert.NoError(t, ValidateDataFull(dict.Data()))

	st, err := NewStructArrayWithFields([]arrow.Array{extArr}, []arrow.Field{{Name: "ext", Type: extType, Nullable: true}})
	require.NoError(t, err)
	defer st.Release()
	assert.NoError(t, Validate(st))
	assert.NoError(t, ValidateFull(st))
	assert.NoError(t, ValidateDataFull(st.Data()))
}

func TestValidateRunEndEncodedUnknownNullCount(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	vals, _, err := FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["a", "b"]`))
	require.NoError(t, err)
	defer vals.Release()

	reBuf := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{2, 5}))
	reeType := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)

	// UnknownNullCount with nil bitmap, all-valid bitmap, and 0-buffer REE must pass;
	// null bit or known non-zero null count must fail ValidateData and ValidateDataFull.
	for _, tc := range []struct {
		name       string
		validity   *memory.Buffer
		nulls      int
		reeBuffers []*memory.Buffer
		wantErr    bool
	}{
		{"nil_bitmap", nil, UnknownNullCount, []*memory.Buffer{nil}, false},
		{"zero_buffers", nil, UnknownNullCount, nil, false},
		{"all_valid_bitmap", memory.NewBufferBytes([]byte{0b11}), UnknownNullCount, []*memory.Buffer{nil}, false},
		{"unknown_has_null_bit", memory.NewBufferBytes([]byte{0b01}), UnknownNullCount, []*memory.Buffer{nil}, true},
		{"known_null_count", memory.NewBufferBytes([]byte{0b01}), 1, []*memory.Buffer{nil}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runEnds := NewData(arrow.PrimitiveTypes.Int32, 2, []*memory.Buffer{tc.validity, reBuf}, nil, tc.nulls, 0)
			defer runEnds.Release()
			reeData := NewData(reeType, 5, tc.reeBuffers, []arrow.ArrayData{runEnds, vals.Data()}, 0, 0)
			defer reeData.Release()

			if tc.wantErr {
				assert.ErrorContains(t, ValidateData(reeData), "run ends array cannot contain nulls")
				assert.ErrorContains(t, ValidateDataFull(reeData), "run ends array cannot contain nulls")
			} else {
				assert.NoError(t, ValidateData(reeData))
				assert.NoError(t, ValidateDataFull(reeData))
			}
		})
	}

	// Invalid run-ends type (int8) must be rejected before MakeFromData panics.
	badREType := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int8, arrow.BinaryTypes.String)
	badRE := NewData(arrow.PrimitiveTypes.Int8, 2, []*memory.Buffer{nil, memory.NewBufferBytes([]byte{2, 5})}, nil, 0, 0)
	badREE := NewData(badREType, 5, []*memory.Buffer{nil}, []arrow.ArrayData{badRE, vals.Data()}, 0, 0)
	badRE.Release()
	defer badREE.Release()
	assert.ErrorContains(t, ValidateData(badREE), "invalid run ends type")
}

func TestNullNUnknownNullCountNilBitmap(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	valBuf := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{10, 20, 30}))
	data := NewData(arrow.PrimitiveTypes.Int32, 3, []*memory.Buffer{nil, valBuf}, nil, UnknownNullCount, 0)
	arr := NewInt32Data(data)
	data.Release()
	defer arr.Release()

	assert.Equal(t, 0, arr.NullN())
	assert.NoError(t, ValidateFull(arr))

	// Extension over Null with UnknownNullCount must report NullN() == Len() and pass ValidateFull.
	extNullType := newNestedExtType(arrow.Null)
	extNullData := NewData(extNullType, 3, []*memory.Buffer{nil}, nil, UnknownNullCount, 0)
	extNullArr := NewExtensionData(extNullData)
	extNullData.Release()
	defer extNullArr.Release()
	assert.Equal(t, 3, extNullArr.NullN())
	assert.NoError(t, ValidateFull(extNullArr))
}
