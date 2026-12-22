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

package kernels_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/compute/internal/kernels"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCastBinaryToViewDataTypeChecksEmptyAndAllNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	allNullBmp := []byte{0x00}
	for _, tc := range []struct {
		name    string
		dtype   arrow.DataType
		wantErr error
	}{
		{"unsupported-int32", arrow.PrimitiveTypes.Int32, arrow.ErrNotImplemented},
		{"negative-fsb-width", &arrow.FixedSizeBinaryType{ByteWidth: -1}, arrow.ErrInvalid},
	} {
		for _, span := range []exec.ArraySpan{
			{Type: tc.dtype, Len: 0, Nulls: 0},
			{Type: tc.dtype, Len: 2, Nulls: 2, Buffers: [3]exec.BufferSpan{{Buf: allNullBmp}}},
		} {
			_, err := kernels.CastBinaryToViewData(mem, &span, arrow.BinaryTypes.BinaryView, false)
			require.ErrorIs(t, err, tc.wantErr, "%s len=%d", tc.name, span.Len)
		}
	}
}

func TestViewDataInvalidMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	var hdr [1]arrow.ViewHeader
	hdr[0].SetBytes([]byte("a"))
	hdrBuf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(hdr[:])...))
	validBmp := memory.NewBufferBytes([]byte{0x01})

	var negHdr [1]arrow.ViewHeader
	negRaw := append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(negHdr[:])...)
	negRaw[0], negRaw[1], negRaw[2], negRaw[3] = 0xff, 0xff, 0xff, 0xff // length = -1
	negHdrBuf := memory.NewBufferBytes(negRaw)

	var oobIdxHdr [1]arrow.ViewHeader
	oobIdxHdr[0].SetBytes([]byte("0123456789abcdef"))
	oobIdxHdr[0].SetIndexOffset(1, 0)
	oobIdxHdrBuf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(oobIdxHdr[:])...))

	var oobOffHdr [1]arrow.ViewHeader
	oobOffHdr[0].SetBytes([]byte("0123456789abcdef"))
	oobOffHdr[0].SetIndexOffset(0, 8)
	oobOffHdrBuf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(oobOffHdr[:])...))
	dataBuf := memory.NewBufferBytes([]byte("0123456789abcdef"))

	for _, tc := range []struct {
		name string
		data *array.Data
	}{
		{"empty-lt2-buffers", array.NewData(arrow.BinaryTypes.BinaryView, 0, []*memory.Buffer{nil}, nil, 0, 0)},
		{"empty-positive-nulln", array.NewData(arrow.BinaryTypes.BinaryView, 0, []*memory.Buffer{nil, nil}, nil, 1, 0)},
		{"empty-bad-negative-nulln", array.NewData(arrow.BinaryTypes.BinaryView, 0, []*memory.Buffer{nil, nil}, nil, -2, 0)},
		{"nulln-exceeds-len", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{validBmp, hdrBuf}, nil, 2, 0)},
		{"nulln-positive-without-bitmap", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, hdrBuf}, nil, 1, 0)},
		{"truncated-validity-bitmap", array.NewData(arrow.BinaryTypes.BinaryView, 9, []*memory.Buffer{validBmp, memory.NewBufferBytes(make([]byte, 9*arrow.ViewHeaderSizeBytes))}, nil, 1, 0)},
		{"negative-header-length", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, negHdrBuf}, nil, 0, 0)},
		{"out-of-range-bufidx", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, oobIdxHdrBuf, dataBuf}, nil, 0, 0)},
		{"out-of-range-boff", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{nil, oobOffHdrBuf, dataBuf}, nil, 0, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.data.Release()
			_, err := kernels.ValidateUTF8ViewData(tc.data)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
			_, err = kernels.CastViewToBinaryData[int32](mem, tc.data, arrow.BinaryTypes.Binary, false)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestValidateUTF8ViewDataChecksSetBitsWhenCachedAllNull(t *testing.T) {
	validBmp := memory.NewBufferBytes([]byte{0x01})

	var badUTF8Hdr [1]arrow.ViewHeader
	badUTF8Hdr[0].SetBytes([]byte{0xff})
	badUTF8Buf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(badUTF8Hdr[:])...))

	var oobHdr [1]arrow.ViewHeader
	oobHdr[0].SetBytes([]byte("0123456789abcdef"))
	oobHdr[0].SetIndexOffset(1, 0)
	oobHdrBuf := memory.NewBufferBytes(append([]byte(nil), arrow.ViewHeaderTraits.CastToBytes(oobHdr[:])...))

	for _, tc := range []struct {
		name string
		data *array.Data
	}{
		{"invalid-utf8", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{validBmp, badUTF8Buf}, nil, 1, 0)},
		{"oob-header", array.NewData(arrow.BinaryTypes.BinaryView, 1, []*memory.Buffer{validBmp, oobHdrBuf}, nil, 1, 0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer tc.data.Release()
			_, err := kernels.ValidateUTF8ViewData(tc.data)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestCastFixedSizeBinaryToViewCachedNullsAllZeroBitmap(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Cached Nulls=1 on len=2, while the validity bitmap actually has all 0-bits.
	// Must not panic, leak, or read past values buffer.
	span := exec.ArraySpan{
		Type:  &arrow.FixedSizeBinaryType{ByteWidth: 16},
		Len:   2,
		Nulls: 1,
		Buffers: [3]exec.BufferSpan{
			{Buf: []byte{0x00}},
			{Buf: nil},
		},
	}
	out, err := kernels.CastBinaryToViewData(mem, &span, arrow.BinaryTypes.BinaryView, false)
	require.NoError(t, err)
	defer out.Release()
	assert.Equal(t, 2, out.Len())
	assert.Equal(t, 1, out.NullN())
	assert.Len(t, out.Buffers(), 2)
}
