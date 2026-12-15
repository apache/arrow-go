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

package kernels

import (
	"fmt"
	"math"
	"unicode/utf8"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/bitutils"
)

func viewBuffersAndHeaders(data arrow.ArrayData) ([]*memory.Buffer, []arrow.ViewHeader, []byte, error) {
	offset, n := data.Offset(), data.Len()
	if offset < 0 || n < 0 {
		return nil, nil, nil, fmt.Errorf("%w: negative view offset %d or length %d", arrow.ErrInvalid, offset, n)
	}
	bufs := data.Buffers()
	if len(bufs) < 2 || bufs[1] == nil {
		return nil, nil, nil, fmt.Errorf("%w: view array missing headers buffer", arrow.ErrInvalid)
	}
	views := arrow.ViewHeaderTraits.CastFromBytes(bufs[1].Bytes())
	if offset > len(views) || n > len(views)-offset {
		return nil, nil, nil, fmt.Errorf("%w: view headers buffer too small for offset %d and length %d",
			arrow.ErrInvalid, offset, n)
	}
	var validity []byte
	if bufs[0] != nil && bufs[0].Len() > 0 {
		validity = bufs[0].Bytes()
		if len(validity) < int(bitutil.BytesForBits(int64(offset)+int64(n))) {
			return nil, nil, nil, fmt.Errorf("%w: validity bitmap too small for offset %d and length %d",
				arrow.ErrInvalid, offset, n)
		}
	}
	return bufs, views, validity, nil
}

func viewHeaderBytes(bufs []*memory.Buffer, h *arrow.ViewHeader) ([]byte, error) {
	length := h.Len()
	if length < 0 {
		return nil, fmt.Errorf("%w: negative view header length %d", arrow.ErrInvalid, length)
	}
	if h.IsInline() {
		return h.InlineBytes(), nil
	}
	bufIdx := int(h.BufferIndex())
	if len(bufs) < 2 || bufIdx < 0 || bufIdx >= len(bufs)-2 || bufs[2+bufIdx] == nil {
		return nil, fmt.Errorf("%w: view header buffer index %d out of range", arrow.ErrInvalid, bufIdx)
	}
	dataBuf := bufs[2+bufIdx].Bytes()
	boff := int(h.BufferOffset())
	if boff < 0 || boff > len(dataBuf) || length > len(dataBuf)-boff {
		return nil, fmt.Errorf("%w: view header slice [%d:%d] out of range for buffer of length %d",
			arrow.ErrInvalid, boff, int64(boff)+int64(length), len(dataBuf))
	}
	return dataBuf[boff : boff+length], nil
}

func viewHeaderBytesUnchecked(bufs []*memory.Buffer, h *arrow.ViewHeader) []byte {
	if h.IsInline() {
		return h.InlineBytes()
	}
	dataBuf := bufs[2+int(h.BufferIndex())].Bytes()
	boff := int(h.BufferOffset())
	return dataBuf[boff : boff+h.Len()]
}

// ValidateUTF8ViewData validates that every non-null element of a BinaryView
// or StringView ArrayData is valid UTF-8, handling both inline and multi-buffer
// variadic payloads.
func ValidateUTF8ViewData(data arrow.ArrayData) error {
	n := data.Len()
	if n == 0 {
		if data.Offset() < 0 {
			return fmt.Errorf("%w: negative view offset %d", arrow.ErrInvalid, data.Offset())
		}
		return nil
	}
	bufs, views, validity, err := viewBuffersAndHeaders(data)
	if err != nil {
		return err
	}
	offset := int64(data.Offset())
	return validateUTF8SequenceErr(validity, offset, int64(n),
		func(pos int64) ([]byte, error) {
			return viewHeaderBytes(bufs, &views[offset+pos])
		})
}

func unsafeStringBytes(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

func binaryLikeValueAccessor(arr arrow.Array) (func(int) []byte, error) {
	switch a := arr.(type) {
	case *array.Binary:
		return a.Value, nil
	case *array.LargeBinary:
		return a.Value, nil
	case *array.String:
		return func(i int) []byte { return unsafeStringBytes(a.Value(i)) }, nil
	case *array.LargeString:
		return func(i int) []byte { return unsafeStringBytes(a.Value(i)) }, nil
	case *array.FixedSizeBinary:
		return a.Value, nil
	default:
		return nil, fmt.Errorf("%w: unsupported binary-like type: %s",
			arrow.ErrNotImplemented, arr.DataType())
	}
}

func copyValidityBitmap(mem memory.Allocator, validity []byte, offset, n int) *memory.Buffer {
	out := memory.NewResizableBuffer(mem)
	out.Resize(int(bitutil.BytesForBits(int64(n))))
	// Resize doesn't zero memory and CopyBitmap leaves the bits past n in
	// the last byte untouched, so clear that byte to keep the padding zero.
	bitmap := out.Bytes()
	bitmap[len(bitmap)-1] = 0
	bitutil.CopyBitmap(validity, offset, n, bitmap, 0)
	return out
}

// castValidity copies the logical validity bits into a zero-offset bitmap.
// A null-free result needs no bitmap, even when the source has one.
func castValidity(input *exec.ArraySpan, mem memory.Allocator) (*memory.Buffer, int) {
	nulls := int(input.UpdateNullCount())
	if nulls == 0 {
		return nil, 0
	}
	return copyValidityBitmap(mem, input.Buffers[0].Buf, int(input.Offset), int(input.Len)), nulls
}

// makeBinaryViewCastData writes headers and out-of-line data in two contiguous
// buffers. Keeping all overflow bytes together is required by ArraySpan's
// fixed three-buffer representation.
func makeBinaryViewCastData(input *exec.ArraySpan, dt arrow.DataType, arr arrow.Array,
	value func(int) []byte, outOfLineBytes int, mem memory.Allocator) arrow.ArrayData {
	nullBitmap, nulls := castValidity(input, mem)
	if nullBitmap != nil {
		defer nullBitmap.Release()
	}

	n := int(input.Len)
	headersBuf := memory.NewResizableBuffer(mem)
	defer headersBuf.Release()
	headersBuf.Resize(arrow.ViewHeaderTraits.BytesRequired(n))
	// Null slots and unused inline bytes must not retain stale data.
	clear(headersBuf.Bytes())
	headers := arrow.ViewHeaderTraits.CastFromBytes(headersBuf.Bytes())

	var dataBuf *memory.Buffer
	var data []byte
	if outOfLineBytes != 0 {
		dataBuf = memory.NewResizableBuffer(mem)
		defer dataBuf.Release()
		dataBuf.Resize(outOfLineBytes)
		data = dataBuf.Bytes()
	}

	pos := 0
	for i := range headers {
		if nulls != 0 && arr.IsNull(i) {
			continue
		}
		v := value(i)
		headers[i].SetBytes(v)
		if !headers[i].IsInline() {
			headers[i].SetIndexOffset(0, int32(pos))
			pos += copy(data[pos:], v)
		}
	}

	buffers := []*memory.Buffer{nullBitmap, headersBuf}
	if dataBuf != nil {
		buffers = append(buffers, dataBuf)
	}
	return array.NewData(dt, n, buffers, nil, nulls, 0)
}

// CastViewToBinaryData materializes a BinaryView or StringView ArrayData
// (including multi-buffer views) into a Binary, LargeBinary, String, or
// LargeString ArrayData without coalescing the input view buffers.
func CastViewToBinaryData[OffsetT int32 | int64](mem memory.Allocator, data arrow.ArrayData, toType arrow.DataType, validateUTF8 bool) (arrow.ArrayData, error) {
	n := data.Len()
	if n < 0 || data.Offset() < 0 {
		return nil, fmt.Errorf("%w: negative view offset %d or length %d", arrow.ErrInvalid, data.Offset(), n)
	}
	if n == 0 {
		offsetsBuf := memory.NewResizableBuffer(mem)
		defer offsetsBuf.Release()
		offsetsBuf.Resize(int(unsafe.Sizeof(OffsetT(0))))
		arrow.GetData[OffsetT](offsetsBuf.Bytes())[0] = 0

		valuesBuf := memory.NewResizableBuffer(mem)
		defer valuesBuf.Release()
		valuesBuf.Resize(0)

		return array.NewData(toType, 0, []*memory.Buffer{nil, offsetsBuf, valuesBuf}, nil, 0, 0), nil
	}

	bufs, views, validity, err := viewBuffersAndHeaders(data)
	if err != nil {
		return nil, err
	}
	offset := data.Offset()

	var nulls int
	if validity != nil {
		if data.NullN() >= 0 {
			nulls = data.NullN()
		} else {
			nulls = n - bitutil.CountSetBits(validity, offset, n)
		}
		if nulls > n {
			return nil, fmt.Errorf("%w: null count %d exceeds array length %d", arrow.ErrInvalid, nulls, n)
		}
	}

	var totalBytes int64
	checkElem := func(pos int64) error {
		v, err := viewHeaderBytes(bufs, &views[offset+int(pos)])
		if err != nil {
			return err
		}
		if validateUTF8 && !utf8.Valid(v) {
			return fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
		}
		vlen := int64(len(v))
		if totalBytes > math.MaxInt64-vlen {
			return fmt.Errorf("%w: failed casting from %s to %s: input array too large",
				arrow.ErrInvalid, data.DataType(), toType)
		}
		totalBytes += vlen
		return nil
	}

	if nulls == 0 {
		for i := 0; i < n; i++ {
			if err := checkElem(int64(i)); err != nil {
				return nil, err
			}
		}
	} else if nulls < n {
		if err := bitutils.VisitBitBlocksShort(validity, int64(offset), int64(n),
			checkElem, func() error { return nil }); err != nil {
			return nil, err
		}
	}

	if totalBytes > int64(MaxOf[OffsetT]()) {
		return nil, fmt.Errorf("%w: failed casting from %s to %s: input array too large",
			arrow.ErrInvalid, data.DataType(), toType)
	}
	maxInt := int64(^uint(0) >> 1)
	if totalBytes > maxInt {
		return nil, fmt.Errorf("%w: failed casting from %s to %s: output data buffer too large for this platform",
			arrow.ErrInvalid, data.DataType(), toType)
	}

	var nullBitmap *memory.Buffer
	if nulls > 0 {
		nullBitmap = copyValidityBitmap(mem, validity, offset, n)
		defer nullBitmap.Release()
	}

	offsetsBuf := memory.NewResizableBuffer(mem)
	defer offsetsBuf.Release()
	offsetsBuf.Resize((n + 1) * int(unsafe.Sizeof(OffsetT(0))))
	offsets := arrow.GetData[OffsetT](offsetsBuf.Bytes())
	offsets[0] = 0

	valuesBuf := memory.NewResizableBuffer(mem)
	defer valuesBuf.Release()
	valuesBuf.Resize(int(totalBytes))
	dst := valuesBuf.Bytes()

	pos := 0
	if nulls == 0 {
		for i := 0; i < n; i++ {
			pos += copy(dst[pos:], viewHeaderBytesUnchecked(bufs, &views[offset+i]))
			offsets[i+1] = OffsetT(pos)
		}
	} else if nulls < n {
		for i := 0; i < n; i++ {
			if bitutil.BitIsSet(validity, offset+i) {
				pos += copy(dst[pos:], viewHeaderBytesUnchecked(bufs, &views[offset+i]))
			}
			offsets[i+1] = OffsetT(pos)
		}
	} else {
		clear(offsets[1:])
	}

	return array.NewData(toType, n, []*memory.Buffer{nullBitmap, offsetsBuf, valuesBuf}, nil, nulls, 0), nil
}

// SumOutOfLineBytes returns the total non-inline payload (in bytes) that
// would be written to a view array's overflow buffer when iterating n
// positions with the given predicates, and arrow.ErrInvalid if the total
// exceeds the single-overflow-buffer limit (math.MaxInt32). Used both by
// the binary-to-view cast kernel here and by the cast meta function's
// view-coalescing helpers (where the closures translate dictionary or
// chunk positions into value-level lookups).
func SumOutOfLineBytes(n int, isNull func(int) bool, valueLen func(int) int) (int64, error) {
	var total int64
	for i := 0; i < n; i++ {
		if isNull(i) {
			continue
		}
		vlen := valueLen(i)
		if !arrow.IsViewInline(vlen) {
			total += int64(vlen)
			if total > math.MaxInt32 {
				return 0, fmt.Errorf("%w: view out-of-line payload (%d bytes) exceeds single-buffer limit (%d bytes)",
					arrow.ErrInvalid, total, math.MaxInt32)
			}
		}
	}
	return total, nil
}

// CastBinaryToBinaryView casts a Binary, LargeBinary, String, LargeString,
// or FixedSizeBinary array into a BinaryView or StringView array. When the
// source is a non-utf8 binary type and the destination is a utf8 view type,
// every non-null element is validated as UTF-8 unless
// CastOptions.AllowInvalidUtf8 is set.
func CastBinaryToBinaryView(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	opts := ctx.State.(CastState)
	input := &batch.Values[0].Array
	outputType := out.Type.(arrow.BinaryDataType)

	if ShouldValidateUTF8(input.Type, outputType, opts.AllowInvalidUtf8) {
		switch input.Type.ID() {
		case arrow.BINARY:
			if err := validateUtf8[int32](input); err != nil {
				return err
			}
		case arrow.LARGE_BINARY:
			if err := validateUtf8[int64](input); err != nil {
				return err
			}
		case arrow.FIXED_SIZE_BINARY:
			if err := validateUtf8Fsb(input); err != nil {
				return err
			}
		}
	}

	arr := input.MakeArray()
	defer arr.Release()

	getVal, err := binaryLikeValueAccessor(arr)
	if err != nil {
		return fmt.Errorf("%w: unsupported input type for cast to %s: %s",
			arrow.ErrNotImplemented, out.Type, input.Type)
	}

	// ArraySpan has only one overflow data buffer, so reject casts that
	// cannot fit the complete out-of-line payload into that buffer.
	outOfLineTotal, err := SumOutOfLineBytes(arr.Len(), arr.IsNull,
		func(i int) int { return len(getVal(i)) })
	if err != nil {
		return fmt.Errorf("cast from %s to %s: %w", input.Type, out.Type, err)
	}

	result := makeBinaryViewCastData(input, out.Type, arr, getVal,
		int(outOfLineTotal), exec.GetAllocator(ctx.Ctx))
	defer result.Release()
	out.TakeOwnership(result)
	return nil
}

// CastBinaryViewToBinary casts a BinaryView or StringView array into a
// Binary, LargeBinary, String, or LargeString array, materializing the
// referenced byte ranges into a single contiguous data buffer. UTF-8
// validation is performed when casting from a non-utf8 view into a utf8
// destination unless CastOptions.AllowInvalidUtf8 is set.
func CastBinaryViewToBinary[OutOffsetT int32 | int64](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	opts := ctx.State.(CastState)
	input := &batch.Values[0].Array
	outputType := out.Type.(arrow.BinaryDataType)

	data := input.MakeData()
	defer data.Release()

	result, err := CastViewToBinaryData[OutOffsetT](exec.GetAllocator(ctx.Ctx), data, out.Type,
		ShouldValidateUTF8(input.Type, outputType, opts.AllowInvalidUtf8))
	if err != nil {
		return err
	}
	defer result.Release()
	out.TakeOwnership(result)
	return nil
}

// CastBinaryViewToBinaryView handles casts between BinaryView and StringView
// (and same-type view casts). The cast is zero-copy; UTF-8 validation is
// performed when casting from a binary_view into a string_view unless
// CastOptions.AllowInvalidUtf8 is set.
func CastBinaryViewToBinaryView(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	opts := ctx.State.(CastState)
	input := &batch.Values[0].Array
	outputType := out.Type.(arrow.BinaryDataType)

	if ShouldValidateUTF8(input.Type, outputType, opts.AllowInvalidUtf8) {
		data := input.MakeData()
		defer data.Release()
		if err := ValidateUTF8ViewData(data); err != nil {
			return err
		}
	}

	return ZeroCopyCastExec(ctx, batch, out)
}
