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
	"errors"
	"fmt"
	"math"
	"math/bits"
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

// ViewHeaderBytes validates h against variadic dataBufs (buffers[2:]) and
// returns the referenced byte slice.
func ViewHeaderBytes(dataBufs []*memory.Buffer, h *arrow.ViewHeader) ([]byte, error) {
	length := h.Len()
	if length < 0 {
		return nil, fmt.Errorf("%w: negative view header length %d", arrow.ErrInvalid, length)
	}
	if h.IsInline() {
		raw := (*[arrow.ViewHeaderSizeBytes]byte)(unsafe.Pointer(h))
		for _, b := range raw[4+length:] {
			if b != 0 {
				return nil, fmt.Errorf("%w: inline view header has non-zero padding byte", arrow.ErrInvalid)
			}
		}
		return h.InlineBytes(), nil
	}
	bufIdx := int(h.BufferIndex())
	if bufIdx < 0 || bufIdx >= len(dataBufs) || dataBufs[bufIdx] == nil {
		return nil, fmt.Errorf("%w: view header buffer index %d out of range", arrow.ErrInvalid, bufIdx)
	}
	dataBuf := dataBufs[bufIdx].Bytes()
	boff := int(h.BufferOffset())
	if boff < 0 || boff > len(dataBuf) || length > len(dataBuf)-boff {
		return nil, fmt.Errorf("%w: view header slice [%d:%d] out of range for buffer of length %d",
			arrow.ErrInvalid, boff, int64(boff)+int64(length), len(dataBuf))
	}
	v := dataBuf[boff : boff+length]
	if [arrow.ViewPrefixLen]byte(v[:arrow.ViewPrefixLen]) != h.Prefix() {
		return nil, fmt.Errorf("%w: view header prefix %x does not match data %x",
			arrow.ErrInvalid, h.Prefix(), v[:arrow.ViewPrefixLen])
	}
	return v, nil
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
	dataBufs := bufs[2:]
	return validateUTF8SequenceErr(validity, offset, int64(n),
		func(pos int64) ([]byte, error) {
			return ViewHeaderBytes(dataBufs, &views[offset+pos])
		})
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

// ValidateValidityBitmap checks offset/length bounds, bitmap length, and null
// count consistency. When nulls == 0 or buf is empty, it returns a nil slice.
func ValidateValidityBitmap(buf []byte, off, length, cachedNulls int) ([]byte, int, error) {
	if off < 0 || length < 0 || off > math.MaxInt-length {
		return nil, 0, fmt.Errorf("%w: invalid validity offset %d or length %d", arrow.ErrInvalid, off, length)
	}
	if len(buf) == 0 {
		if cachedNulls > 0 || cachedNulls < array.UnknownNullCount {
			return nil, 0, fmt.Errorf("%w: null count %d invalid without validity bitmap", arrow.ErrInvalid, cachedNulls)
		}
		return nil, 0, nil
	}
	needBytes := (uint64(off) + uint64(length) + 7) >> 3
	if uint64(len(buf)) < needBytes {
		return nil, 0, fmt.Errorf("%w: validity bitmap too small for offset %d and length %d", arrow.ErrInvalid, off, length)
	}
	if cachedNulls < array.UnknownNullCount || cachedNulls > length {
		return nil, 0, fmt.Errorf("%w: null count %d out of range for length %d", arrow.ErrInvalid, cachedNulls, length)
	}
	actualNulls := length - bitutil.CountSetBits(buf, off, length)
	if cachedNulls != array.UnknownNullCount && cachedNulls != actualNulls {
		return nil, 0, fmt.Errorf("%w: null count %d does not match validity bitmap null count %d", arrow.ErrInvalid, cachedNulls, actualNulls)
	}
	if actualNulls == 0 {
		return nil, 0, nil
	}
	return buf, actualNulls, nil
}

// sliceOrReuseBuffer returns a zero-copy view of [minOff, maxEnd) in buf.
// When owned is true, the caller must release the returned buffer after use.
func sliceOrReuseBuffer(buf *memory.Buffer, values []byte, minOff, maxEnd int64) (dataBuf *memory.Buffer, owned bool) {
	if buf == nil {
		return memory.NewBufferBytes(values[minOff:maxEnd]), false
	}
	if minOff == 0 && int(maxEnd) == buf.Len() {
		return buf, false
	}
	return memory.SliceBuffer(buf, int(minOff), int(maxEnd-minOff)), true
}

// MaxViewHeaderCount leaves headroom for Buffer.Reserve's 64-byte rounding and
// GoAllocator's 64-byte alignment padding so 32-bit int allocations cannot overflow.
const MaxViewHeaderCount = (math.MaxInt - 127) / arrow.ViewHeaderSizeBytes

// AllocViewHeaders allocates a zeroed buffer sized for n ViewHeaders.
func AllocViewHeaders(n int, mem memory.Allocator) (*memory.Buffer, []arrow.ViewHeader, error) {
	if n < 0 || n > MaxViewHeaderCount {
		return nil, nil, fmt.Errorf("%w: view header count %d overflows buffer size", arrow.ErrInvalid, n)
	}
	headersBuf := memory.NewResizableBuffer(mem)
	headersBuf.Resize(arrow.ViewHeaderTraits.BytesRequired(n))
	// Null slots and unused inline bytes must not retain stale data.
	clear(headersBuf.Bytes())
	return headersBuf, arrow.ViewHeaderTraits.CastFromBytes(headersBuf.Bytes()), nil
}

func errOffsetRangeOutOfBounds(off, end, valuesLen int64) error {
	return fmt.Errorf("%w: offset range [%d, %d) out of bounds for values buffer of length %d",
		arrow.ErrInvalid, off, end, valuesLen)
}

// ErrViewOutOfLineLimit is returned when out-of-line bytes exceed the
// single overflow buffer limit (math.MaxInt32) of exec.ArraySpan.
var ErrViewOutOfLineLimit = fmt.Errorf("%w: view out-of-line payload exceeds single-buffer limit", arrow.ErrInvalid)

// ErrViewNeedsCopy is returned by CastBinaryToViewDataNoCopy when out-of-line
// bytes span more than math.MaxInt32 and cannot be windowed zero-copy.
var ErrViewNeedsCopy = errors.New("view out-of-line payload requires copy")

func errOutOfLineLimit(inType, outType arrow.DataType, bytes int64) error {
	return fmt.Errorf("cast from %s to %s: %w (%d bytes > %d bytes)",
		inType, outType, ErrViewOutOfLineLimit, bytes, math.MaxInt32)
}

func checkedSpanOffsets[OffsetT int32 | int64](input *exec.ArraySpan) ([]OffsetT, error) {
	if input.Offset < 0 || input.Len < 0 {
		return nil, fmt.Errorf("%w: negative span offset (%d) or length (%d)", arrow.ErrInvalid, input.Offset, input.Len)
	}
	hi, needBytes := bits.Mul64(uint64(input.Offset)+uint64(input.Len)+1, uint64(unsafe.Sizeof(OffsetT(0))))
	if hi != 0 || needBytes > uint64(len(input.Buffers[1].Buf)) {
		return nil, fmt.Errorf("%w: offset buffer too short: need %d bytes, have %d",
			arrow.ErrInvalid, needBytes, len(input.Buffers[1].Buf))
	}
	return exec.GetSpanOffsets[OffsetT](input, 1), nil
}

// copyOutOfLineFallback materializes out-of-line values into a single newly
// allocated buffer when their source span exceeds math.MaxInt32.
func copyOutOfLineFallback(mem memory.Allocator, inType, outType arrow.DataType,
	outOfLineBytes int64, headers []arrow.ViewHeader, validity []byte,
	start, end int, valueAt func(int) []byte) (*memory.Buffer, bool, error) {
	if outOfLineBytes > math.MaxInt32 {
		return nil, false, errOutOfLineLimit(inType, outType, outOfLineBytes)
	}
	dataBuf := memory.NewResizableBuffer(mem)
	dataBuf.Resize(int(outOfLineBytes))
	dst := dataBuf.Bytes()
	pos := 0
	for i := start; i < end; i++ {
		if validity != nil && bitutil.BitIsNotSet(validity, i) {
			continue
		}
		v := valueAt(i)
		headers[i].SetBytes(v)
		if !headers[i].IsInline() {
			headers[i].SetIndexOffset(0, int32(pos))
			pos += copy(dst[pos:], v)
		}
	}
	return dataBuf, true, nil
}

// castBinaryOffsetsToView handles single-pass zero-copy conversion when every
// valid offset fits in int32 (all 32-bit binary/string inputs, and 64-bit
// inputs whose values buffer is <= math.MaxInt32 bytes).
func castBinaryOffsetsToView[OffsetT int32 | int64](input *exec.ArraySpan, offsets []OffsetT, headers []arrow.ViewHeader, validity []byte, validateUTF8 bool) (*memory.Buffer, bool, error) {
	values := input.Buffers[2].Buf
	valuesLen := int64(len(values))
	hasOutOfLine := false
	for i := 0; i < len(headers); i++ {
		if validity != nil && bitutil.BitIsNotSet(validity, i) {
			continue
		}
		off, end := int64(offsets[i]), int64(offsets[i+1])
		if off < 0 || end < off || end > valuesLen {
			return nil, false, errOffsetRangeOutOfBounds(off, end, valuesLen)
		}
		v := values[off:end]
		if validateUTF8 && !utf8.Valid(v) {
			return nil, false, fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
		}
		headers[i].SetBytes(v)
		if !headers[i].IsInline() {
			headers[i].SetIndexOffset(0, int32(off))
			hasOutOfLine = true
		}
	}
	if !hasOutOfLine {
		return nil, false, nil
	}
	valuesBuf := input.Buffers[2].Owner
	if valuesBuf == nil {
		valuesBuf = memory.NewBufferBytes(values)
	}
	return valuesBuf, false, nil
}

func castBinary64LargeToView(input *exec.ArraySpan, offsets []int64, outType arrow.DataType, mem memory.Allocator,
	headers []arrow.ViewHeader, validity []byte, validateUTF8, allowCopy bool) (*memory.Buffer, bool, error) {
	values := input.Buffers[2].Buf
	valuesLen := int64(len(values))

	var (
		minOff         int64 = math.MaxInt64
		maxEnd         int64
		outOfLineBytes int64
		hasOutOfLine   bool
	)
	for i := 0; i < len(headers); i++ {
		if validity != nil && bitutil.BitIsNotSet(validity, i) {
			continue
		}
		off, end := offsets[i], offsets[i+1]
		if off < 0 || end < off || end > valuesLen {
			return nil, false, errOffsetRangeOutOfBounds(off, end, valuesLen)
		}
		vlen := end - off
		if vlen > math.MaxInt32 {
			return nil, false, errOutOfLineLimit(input.Type, outType, vlen)
		}
		if validateUTF8 && !utf8.Valid(values[off:end]) {
			return nil, false, fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, values[off:end])
		}
		if !arrow.IsViewInline(int(vlen)) {
			if off < minOff {
				minOff = off
			}
			if end > maxEnd {
				maxEnd = end
			}
			hasOutOfLine = true
			// Saturate past MaxInt32 so crafted overlapping offsets cannot wrap int64.
			if outOfLineBytes <= math.MaxInt32 {
				outOfLineBytes += vlen
			}
		}
	}

	if !hasOutOfLine || maxEnd-minOff <= math.MaxInt32 {
		var (
			dataBuf *memory.Buffer
			owned   bool
		)
		if hasOutOfLine {
			dataBuf, owned = sliceOrReuseBuffer(input.Buffers[2].Owner, values, minOff, maxEnd)
		}
		for i := 0; i < len(headers); i++ {
			if validity != nil && bitutil.BitIsNotSet(validity, i) {
				continue
			}
			off, end := offsets[i], offsets[i+1]
			headers[i].SetBytes(values[off:end])
			if !headers[i].IsInline() {
				headers[i].SetIndexOffset(0, int32(off-minOff))
			}
		}
		return dataBuf, owned, nil
	}

	if !allowCopy {
		return nil, false, ErrViewNeedsCopy
	}
	return copyOutOfLineFallback(mem, input.Type, outType, outOfLineBytes, headers, validity, 0, len(headers),
		func(i int) []byte { return values[offsets[i]:offsets[i+1]] })
}

type fixedSizeBinaryBounds struct {
	byteWidth  int
	firstValid int
	lastValid  int
	minOff     int64
	maxEnd     int64
}

func validateFixedSizeBinaryBounds(input *exec.ArraySpan, outType arrow.DataType, srcValidity []byte, off, n int) (fixedSizeBinaryBounds, error) {
	byteWidth := input.Type.(*arrow.FixedSizeBinaryType).ByteWidth
	if byteWidth < 0 {
		return fixedSizeBinaryBounds{}, fmt.Errorf("%w: negative byte width (%d)", arrow.ErrInvalid, byteWidth)
	}
	if int64(byteWidth) > math.MaxInt32 {
		return fixedSizeBinaryBounds{}, errOutOfLineLimit(input.Type, outType, int64(byteWidth))
	}

	firstValid, lastValid := 0, n-1
	if srcValidity != nil {
		for firstValid < n && bitutil.BitIsNotSet(srcValidity, off+firstValid) {
			firstValid++
		}
		for lastValid >= firstValid && bitutil.BitIsNotSet(srcValidity, off+lastValid) {
			lastValid--
		}
	}

	widthU := uint64(byteWidth)
	hi1, minOffU := bits.Mul64(uint64(input.Offset)+uint64(firstValid), widthU)
	hi2, maxEndU := bits.Mul64(uint64(input.Offset)+uint64(lastValid)+1, widthU)
	if hi1 != 0 || hi2 != 0 || minOffU > math.MaxInt64 || maxEndU > math.MaxInt64 {
		return fixedSizeBinaryBounds{}, fmt.Errorf("%w: fixed-size binary byte range overflows int64", arrow.ErrInvalid)
	}
	valuesLen := len(input.Buffers[1].Buf)
	if maxEndU > uint64(valuesLen) {
		return fixedSizeBinaryBounds{}, errOffsetRangeOutOfBounds(int64(minOffU), int64(maxEndU), int64(valuesLen))
	}

	return fixedSizeBinaryBounds{
		byteWidth:  byteWidth,
		firstValid: firstValid,
		lastValid:  lastValid,
		minOff:     int64(minOffU),
		maxEnd:     int64(maxEndU),
	}, nil
}

func castFixedSizeBinaryToView(input *exec.ArraySpan, outType arrow.DataType, mem memory.Allocator,
	headers []arrow.ViewHeader, validity []byte, bounds fixedSizeBinaryBounds, validateUTF8, allowCopy bool) (*memory.Buffer, bool, error) {
	byteWidth := bounds.byteWidth
	firstValid, lastValid := bounds.firstValid, bounds.lastValid
	minOff, maxEnd := bounds.minOff, bounds.maxEnd
	width := int64(byteWidth)
	widthU := uint64(byteWidth)
	values := input.Buffers[1].Buf

	if validateUTF8 {
		for i := firstValid; i <= lastValid; i++ {
			if validity != nil && bitutil.BitIsNotSet(validity, i) {
				continue
			}
			off := (input.Offset + int64(i)) * width
			v := values[off : off+width]
			if !utf8.Valid(v) {
				return nil, false, fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
			}
		}
	}

	isOutOfLine := !arrow.IsViewInline(byteWidth)
	if !isOutOfLine || maxEnd-minOff <= math.MaxInt32 {
		var (
			dataBuf *memory.Buffer
			owned   bool
		)
		if isOutOfLine {
			dataBuf, owned = sliceOrReuseBuffer(input.Buffers[1].Owner, values, minOff, maxEnd)
		}
		for i := firstValid; i <= lastValid; i++ {
			if validity != nil && bitutil.BitIsNotSet(validity, i) {
				continue
			}
			off := (input.Offset + int64(i)) * width
			headers[i].SetBytes(values[off : off+width])
			if isOutOfLine {
				headers[i].SetIndexOffset(0, int32(off-minOff))
			}
		}
		return dataBuf, owned, nil
	}

	if !allowCopy {
		return nil, false, ErrViewNeedsCopy
	}
	validCount := len(headers)
	if validity != nil {
		validCount = bitutil.CountSetBits(validity, firstValid, lastValid-firstValid+1)
	}
	hi, totalU := bits.Mul64(uint64(validCount), widthU)
	var outOfLineBytes int64
	if hi != 0 || totalU > math.MaxInt64 {
		outOfLineBytes = math.MaxInt64
	} else {
		outOfLineBytes = int64(totalU)
	}
	return copyOutOfLineFallback(mem, input.Type, outType, outOfLineBytes, headers, validity, firstValid, lastValid+1,
		func(i int) []byte {
			off := (input.Offset + int64(i)) * width
			return values[off : off+width]
		})
}

// CastBinaryToViewData converts a Binary, LargeBinary, String, LargeString, or
// FixedSizeBinary span into a BinaryView or StringView ArrayData, referencing
// the input's values buffer zero-copy whenever out-of-line data fits within a
// single math.MaxInt32 span.
func CastBinaryToViewData(mem memory.Allocator, input *exec.ArraySpan, outType arrow.DataType, allowInvalidUTF8 bool) (arrow.ArrayData, error) {
	return castBinaryToViewData(mem, input, outType, allowInvalidUTF8, true)
}

// CastBinaryToViewDataNoCopy is like CastBinaryToViewData, except it returns
// ErrViewNeedsCopy instead of copying payload bytes when out-of-line data
// spans more than math.MaxInt32 bytes.
func CastBinaryToViewDataNoCopy(mem memory.Allocator, input *exec.ArraySpan, outType arrow.DataType, allowInvalidUTF8 bool) (arrow.ArrayData, error) {
	return castBinaryToViewData(mem, input, outType, allowInvalidUTF8, false)
}

func castBinaryToViewData(mem memory.Allocator, input *exec.ArraySpan, outType arrow.DataType, allowInvalidUTF8, allowCopy bool) (arrow.ArrayData, error) {
	if input.Offset < 0 || input.Len < 0 ||
		input.Offset > int64(math.MaxInt) || input.Len > int64(math.MaxInt) ||
		input.Len > int64(MaxViewHeaderCount) {
		return nil, fmt.Errorf("%w: invalid span offset (%d) or length (%d)", arrow.ErrInvalid, input.Offset, input.Len)
	}
	if input.Nulls < int64(array.UnknownNullCount) || input.Nulls > input.Len {
		return nil, fmt.Errorf("%w: null count %d out of range for length %d", arrow.ErrInvalid, input.Nulls, input.Len)
	}

	off, n := int(input.Offset), int(input.Len)
	srcValidity, nulls, err := ValidateValidityBitmap(input.Buffers[0].Buf, off, n, int(input.Nulls))
	if err != nil {
		return nil, err
	}

	var (
		offsets32 []int32
		offsets64 []int64
		fsbBounds fixedSizeBinaryBounds
	)
	if n > 0 && nulls < n {
		switch input.Type.ID() {
		case arrow.BINARY, arrow.STRING:
			offsets32, err = checkedSpanOffsets[int32](input)
		case arrow.LARGE_BINARY, arrow.LARGE_STRING:
			offsets64, err = checkedSpanOffsets[int64](input)
		case arrow.FIXED_SIZE_BINARY:
			fsbBounds, err = validateFixedSizeBinaryBounds(input, outType, srcValidity, off, n)
		default:
			return nil, fmt.Errorf("%w: unsupported input type for cast to %s: %s",
				arrow.ErrNotImplemented, outType, input.Type)
		}
		if err != nil {
			return nil, err
		}
	}

	var nullBitmap *memory.Buffer
	if nulls > 0 {
		nullBitmap = copyValidityBitmap(mem, srcValidity, off, n)
		defer nullBitmap.Release()
	}

	headersBuf, headers, err := AllocViewHeaders(n, mem)
	if err != nil {
		return nil, err
	}
	defer headersBuf.Release()

	if n == 0 || nulls == n {
		return array.NewData(outType, n, []*memory.Buffer{nullBitmap, headersBuf}, nil, nulls, 0), nil
	}

	var validity []byte
	if nulls != 0 {
		validity = nullBitmap.Bytes()
	}
	validateUTF8 := ShouldValidateUTF8(input.Type, outType.(arrow.BinaryDataType), allowInvalidUTF8)

	var (
		dataBuf *memory.Buffer
		owned   bool
	)
	switch input.Type.ID() {
	case arrow.BINARY, arrow.STRING:
		dataBuf, owned, err = castBinaryOffsetsToView(input, offsets32, headers, validity, validateUTF8)
	case arrow.LARGE_BINARY, arrow.LARGE_STRING:
		if len(input.Buffers[2].Buf) <= math.MaxInt32 {
			dataBuf, owned, err = castBinaryOffsetsToView(input, offsets64, headers, validity, validateUTF8)
		} else {
			dataBuf, owned, err = castBinary64LargeToView(input, offsets64, outType, mem, headers, validity, validateUTF8, allowCopy)
		}
	case arrow.FIXED_SIZE_BINARY:
		dataBuf, owned, err = castFixedSizeBinaryToView(input, outType, mem, headers, validity, fsbBounds, validateUTF8, allowCopy)
	}
	if err != nil {
		return nil, err
	}
	if owned {
		defer dataBuf.Release()
	}

	buffers := []*memory.Buffer{nullBitmap, headersBuf}
	if dataBuf != nil {
		buffers = append(buffers, dataBuf)
	}
	return array.NewData(outType, n, buffers, nil, nulls, 0), nil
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
	dataBufs := bufs[2:]
	checkElem := func(pos int64) error {
		v, err := ViewHeaderBytes(dataBufs, &views[offset+int(pos)])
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
// exceeds the single-overflow-buffer limit (math.MaxInt32). Used by the
// cast meta function's view-coalescing helper.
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
	result, err := CastBinaryToViewData(exec.GetAllocator(ctx.Ctx), &batch.Values[0].Array, out.Type, opts.AllowInvalidUtf8)
	if err != nil {
		return err
	}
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
