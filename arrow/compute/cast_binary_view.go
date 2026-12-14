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

package compute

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
	"github.com/apache/arrow-go/v18/arrow/compute/internal/kernels"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func isViewCastableDictValues(id arrow.Type) bool {
	switch id {
	case arrow.BINARY_VIEW, arrow.STRING_VIEW,
		arrow.BINARY, arrow.STRING,
		arrow.LARGE_BINARY, arrow.LARGE_STRING,
		arrow.FIXED_SIZE_BINARY:
		return true
	}
	return false
}

func validatedDictOffsets[OffsetT int32 | int64](dictData arrow.ArrayData) ([]OffsetT, *memory.Buffer, []byte, error) {
	if len(dictData.Buffers()) != 3 || dictData.Buffers()[1] == nil {
		return nil, nil, nil, fmt.Errorf("%w: invalid dictionary buffer layout for %s", arrow.ErrInvalid, dictData.DataType())
	}
	dictLen := dictData.Len()
	dictOff := dictData.Offset()
	offBytes := dictData.Buffers()[1].Bytes()
	if dictOff > math.MaxInt-dictLen-1 {
		return nil, nil, nil, fmt.Errorf("%w: dictionary offset range (%d+%d) overflows", arrow.ErrInvalid, dictOff, dictLen)
	}
	hi, need := bits.Mul64(uint64(dictOff)+uint64(dictLen)+1, uint64(unsafe.Sizeof(OffsetT(0))))
	if hi != 0 || need > uint64(len(offBytes)) {
		return nil, nil, nil, fmt.Errorf("%w: offset buffer too short", arrow.ErrInvalid)
	}
	offsets := arrow.GetData[OffsetT](offBytes)[dictOff : dictOff+dictLen+1]
	valuesBuf := dictData.Buffers()[2]
	var values []byte
	if valuesBuf != nil {
		values = valuesBuf.Bytes()
	}
	if int64(offsets[dictLen]) < 0 || int64(offsets[dictLen]) > int64(len(values)) {
		return nil, nil, nil, fmt.Errorf("%w: terminal offset %d out of bounds for values buffer of length %d",
			arrow.ErrInvalid, offsets[dictLen], len(values))
	}
	return offsets, valuesBuf, values, nil
}

func validatedDictFSB(dictData arrow.ArrayData) (int, *memory.Buffer, []byte, error) {
	if len(dictData.Buffers()) != 2 {
		return 0, nil, nil, fmt.Errorf("%w: invalid dictionary buffer layout for %s", arrow.ErrInvalid, dictData.DataType())
	}
	bw := dictData.DataType().(*arrow.FixedSizeBinaryType).ByteWidth
	if bw < 0 {
		return 0, nil, nil, fmt.Errorf("%w: negative byte width %d", arrow.ErrInvalid, bw)
	}
	valuesBuf := dictData.Buffers()[1]
	var values []byte
	if valuesBuf != nil {
		values = valuesBuf.Bytes()
	}
	hi, total := bits.Mul64(uint64(dictData.Offset())+uint64(dictData.Len()), uint64(bw))
	if hi != 0 || total > uint64(len(values)) {
		return 0, nil, nil, fmt.Errorf("%w: fixed-size binary values buffer too short", arrow.ErrInvalid)
	}
	return bw, valuesBuf, values, nil
}

type dictViewGatherer struct {
	idxValidity  []byte
	idxOff       int
	dictLen      int
	dictValidity []byte
	dictOff      int
	srcHeaders   []arrow.ViewHeader
	srcDataBufs  []*memory.Buffer
	outHeaders   []arrow.ViewHeader
	outValidity  []byte
	validated    []bool
}

func gatherDictView[T arrow.IntType | arrow.UintType](g *dictViewGatherer, idxBytes []byte, n int) (validCount int, hasOutOfLine bool, err error) {
	hi, needBytes := bits.Mul64(uint64(g.idxOff)+uint64(n), uint64(unsafe.Sizeof(T(0))))
	if hi != 0 || needBytes > uint64(len(idxBytes)) {
		return 0, false, fmt.Errorf("%w: dictionary index buffer too short: need %d bytes, have %d",
			arrow.ErrInvalid, needBytes, len(idxBytes))
	}
	indices := arrow.GetData[T](idxBytes)[g.idxOff : g.idxOff+n]
	upper := uint64(g.dictLen)
	var firstUTF8Err error

	for i, raw := range indices {
		if g.idxValidity != nil && bitutil.BitIsNotSet(g.idxValidity, g.idxOff+i) {
			continue
		}
		// Negative signed values wrap to >= 2^63 in uint64, which is always >= upper.
		if uint64(raw) >= upper {
			return 0, false, fmt.Errorf("%w: %d out of bounds", arrow.ErrIndex, raw)
		}
		if firstUTF8Err != nil {
			continue
		}
		idx := int(raw)
		if g.dictValidity != nil && bitutil.BitIsNotSet(g.dictValidity, g.dictOff+idx) {
			continue
		}
		h := &g.srcHeaders[idx]
		if h.Len() < 0 {
			return 0, false, fmt.Errorf("%w: negative view header length %d", arrow.ErrInvalid, h.Len())
		}
		var outOfLineSlice []byte
		if !h.IsInline() {
			bufIdx := int(h.BufferIndex())
			if bufIdx < 0 || bufIdx >= len(g.srcDataBufs) || g.srcDataBufs[bufIdx] == nil {
				return 0, false, fmt.Errorf("%w: invalid view header reference (buf=%d, off=%d, len=%d)",
					arrow.ErrInvalid, h.BufferIndex(), h.BufferOffset(), h.Len())
			}
			buf := g.srcDataBufs[bufIdx].Bytes()
			boff := int(h.BufferOffset())
			if boff < 0 || boff > len(buf) || h.Len() > len(buf)-boff {
				return 0, false, fmt.Errorf("%w: invalid view header reference (buf=%d, off=%d, len=%d)",
					arrow.ErrInvalid, h.BufferIndex(), h.BufferOffset(), h.Len())
			}
			outOfLineSlice = buf[boff : boff+h.Len()]
			hasOutOfLine = true
		}
		if g.validated != nil && !g.validated[idx] {
			var v []byte
			if h.IsInline() {
				v = h.InlineBytes()
			} else {
				v = outOfLineSlice
			}
			if !utf8.Valid(v) {
				firstUTF8Err = fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
				continue
			}
			g.validated[idx] = true
		}
		if g.outValidity != nil {
			bitutil.SetBit(g.outValidity, i)
		}
		g.outHeaders[i] = *h
		validCount++
	}
	if firstUTF8Err != nil {
		return 0, false, firstUTF8Err
	}
	return validCount, hasOutOfLine, nil
}

func (g *dictViewGatherer) gather(data arrow.ArrayData, idxType arrow.DataType) (int, bool, error) {
	if len(data.Buffers()) < 2 || data.Buffers()[1] == nil {
		return 0, false, fmt.Errorf("%w: missing dictionary index buffer", arrow.ErrInvalid)
	}
	idxBytes := data.Buffers()[1].Bytes()
	n := data.Len()
	switch idxType.ID() {
	case arrow.INT8:
		return gatherDictView[int8](g, idxBytes, n)
	case arrow.UINT8:
		return gatherDictView[uint8](g, idxBytes, n)
	case arrow.INT16:
		return gatherDictView[int16](g, idxBytes, n)
	case arrow.UINT16:
		return gatherDictView[uint16](g, idxBytes, n)
	case arrow.INT32:
		return gatherDictView[int32](g, idxBytes, n)
	case arrow.UINT32:
		return gatherDictView[uint32](g, idxBytes, n)
	case arrow.INT64:
		return gatherDictView[int64](g, idxBytes, n)
	case arrow.UINT64:
		return gatherDictView[uint64](g, idxBytes, n)
	default:
		return 0, false, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, idxType)
	}
}

func dictIndexReader(idxType arrow.DataType, idxBytes []byte, idxOff, n int) (func(int) uint64, error) {
	var elemSize uint64
	switch idxType.ID() {
	case arrow.INT8, arrow.UINT8:
		elemSize = 1
	case arrow.INT16, arrow.UINT16:
		elemSize = 2
	case arrow.INT32, arrow.UINT32:
		elemSize = 4
	case arrow.INT64, arrow.UINT64:
		elemSize = 8
	default:
		return nil, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, idxType)
	}
	hi, needBytes := bits.Mul64(uint64(idxOff)+uint64(n), elemSize)
	if hi != 0 || needBytes > uint64(len(idxBytes)) {
		return nil, fmt.Errorf("%w: dictionary index buffer too short: need %d bytes, have %d",
			arrow.ErrInvalid, needBytes, len(idxBytes))
	}
	switch idxType.ID() {
	case arrow.INT8:
		s := arrow.GetData[int8](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return uint64(s[i]) }, nil
	case arrow.UINT8:
		s := arrow.GetData[uint8](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return uint64(s[i]) }, nil
	case arrow.INT16:
		s := arrow.GetData[int16](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return uint64(s[i]) }, nil
	case arrow.UINT16:
		s := arrow.GetData[uint16](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return uint64(s[i]) }, nil
	case arrow.INT32:
		s := arrow.GetData[int32](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return uint64(s[i]) }, nil
	case arrow.UINT32:
		s := arrow.GetData[uint32](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return uint64(s[i]) }, nil
	case arrow.INT64:
		s := arrow.GetData[int64](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return uint64(s[i]) }, nil
	default:
		s := arrow.GetData[uint64](idxBytes)[idxOff : idxOff+n]
		return func(i int) uint64 { return s[i] }, nil
	}
}

func allocAllNullViewData(mem memory.Allocator, toType arrow.BinaryDataType, n int) (arrow.ArrayData, error) {
	headersBuf, _, err := kernels.AllocViewHeaders(n, mem)
	if err != nil {
		return nil, err
	}
	defer headersBuf.Release()
	nullBitmap := memory.NewResizableBuffer(mem)
	defer nullBitmap.Release()
	nullBitmap.Resize(int(bitutil.BytesForBits(int64(n))))
	clear(nullBitmap.Bytes())
	return array.NewData(toType, n, []*memory.Buffer{nullBitmap, headersBuf}, nil, n, 0), nil
}

type preparedDictView struct {
	mem              memory.Allocator
	toType           arrow.BinaryDataType
	allowInvalidUtf8 bool
	inputLen         int

	initialized   bool
	needsFallback bool
	sparseDirect  bool
	dictData      arrow.ArrayData
	dictValidity  []byte
	ownedViewData arrow.ArrayData
	dictLen       int
	dictOff       int
	srcHeaders    []arrow.ViewHeader
	srcDataBufs   []*memory.Buffer
	viewValidity  []byte
	validated     []bool

	sparseKind      arrow.Type
	sparseDataBufs  [1]*memory.Buffer
	sparseValues    []byte
	sparseOffsets32 []int32
	sparseOffsets64 []int64
	sparseByteWidth int
	sparseNeedUTF8  bool
}

func (p *preparedDictView) release() {
	if p.ownedViewData != nil {
		p.ownedViewData.Release()
		p.ownedViewData = nil
	}
}

func (p *preparedDictView) tryPrepareSparseDict(dictData arrow.ArrayData) (bool, error) {
	id := dictData.DataType().ID()
	var (
		valuesBuf *memory.Buffer
		values    []byte
	)
	switch id {
	case arrow.BINARY, arrow.STRING:
		offsets, vb, vals, err := validatedDictOffsets[int32](dictData)
		if err != nil {
			return false, err
		}
		if uint64(len(vals)) > math.MaxInt32 {
			return false, nil
		}
		p.sparseOffsets32 = offsets
		valuesBuf, values = vb, vals

	case arrow.LARGE_BINARY, arrow.LARGE_STRING:
		offsets, vb, vals, err := validatedDictOffsets[int64](dictData)
		if err != nil {
			return false, err
		}
		if uint64(len(vals)) > math.MaxInt32 {
			return false, nil
		}
		p.sparseOffsets64 = offsets
		valuesBuf, values = vb, vals

	case arrow.FIXED_SIZE_BINARY:
		bw, vb, vals, err := validatedDictFSB(dictData)
		if err != nil {
			return false, err
		}
		if uint64(len(vals)) > math.MaxInt32 {
			return false, nil
		}
		p.sparseByteWidth = bw
		valuesBuf, values = vb, vals

	default:
		return false, nil
	}

	p.sparseDirect = true
	p.sparseKind = id
	p.dictLen = dictData.Len()
	p.dictOff = dictData.Offset()
	p.sparseDataBufs[0] = valuesBuf
	p.sparseValues = values
	p.sparseNeedUTF8 = kernels.ShouldValidateUTF8(dictData.DataType(), p.toType, p.allowInvalidUtf8)
	p.initialized = true
	return true, nil
}

func (p *preparedDictView) prepare(data arrow.ArrayData) error {
	if p.initialized {
		return nil
	}
	dictData := data.Dictionary()
	if dictData == nil || dictData == (*array.Data)(nil) {
		return fmt.Errorf("%w: missing dictionary values", arrow.ErrInvalid)
	}
	if err := validateNonViewBufferCount(dictData); err != nil {
		return err
	}

	var rawDictBuf []byte
	if len(dictData.Buffers()) > 0 && dictData.Buffers()[0] != nil {
		rawDictBuf = dictData.Buffers()[0].Bytes()
	}
	rawDictValidity, dictNulls, err := kernels.ValidateValidityBitmap(rawDictBuf, dictData.Offset(), dictData.Len(), dictData.NullN())
	if err != nil {
		return err
	}

	p.dictData = dictData
	p.dictValidity = rawDictValidity

	dictViewData := dictData
	if id := dictData.DataType().ID(); id != arrow.BINARY_VIEW && id != arrow.STRING_VIEW {
		if p.inputLen < dictData.Len() {
			handled, err := p.tryPrepareSparseDict(dictData)
			if err != nil {
				return err
			}
			if handled {
				return nil
			}
		}
		var dictSpan exec.ArraySpan
		dictSpan.SetMembers(dictData)
		dictSpan.Nulls = int64(dictNulls)
		converted, err := kernels.CastBinaryToViewDataNoCopy(p.mem, &dictSpan, arrow.BinaryTypes.BinaryView, true)
		if err != nil {
			if errors.Is(err, kernels.ErrViewOutOfLineLimit) || errors.Is(err, kernels.ErrViewNeedsCopy) {
				p.needsFallback = true
				p.initialized = true
				return nil
			}
			return err
		}
		p.ownedViewData = converted
		dictViewData = converted
	}

	dictLen := dictViewData.Len()
	dictOff := dictViewData.Offset()
	var srcHeaders []arrow.ViewHeader
	if dictLen > 0 {
		if dictOff < 0 || dictLen < 0 || dictOff > math.MaxInt-dictLen || dictOff+dictLen > kernels.MaxViewHeaderCount {
			return fmt.Errorf("%w: dictionary view header range (%d+%d) overflows buffer size", arrow.ErrInvalid, dictOff, dictLen)
		}
		if len(dictViewData.Buffers()) < 2 || dictViewData.Buffers()[1] == nil {
			return fmt.Errorf("%w: missing dictionary view headers buffer", arrow.ErrInvalid)
		}
		hdrBytes := dictViewData.Buffers()[1].Bytes()
		if len(hdrBytes) < arrow.ViewHeaderTraits.BytesRequired(dictOff+dictLen) {
			return fmt.Errorf("%w: dictionary view headers buffer too short", arrow.ErrInvalid)
		}
		srcHeaders = arrow.ViewHeaderTraits.CastFromBytes(hdrBytes)[dictOff : dictOff+dictLen]
	}

	var srcDataBufs []*memory.Buffer
	if len(dictViewData.Buffers()) > 2 {
		srcDataBufs = dictViewData.Buffers()[2:]
	}

	var viewValidity []byte
	if dictNulls > 0 && len(dictViewData.Buffers()) > 0 && dictViewData.Buffers()[0] != nil {
		viewValidity = dictViewData.Buffers()[0].Bytes()
	}

	if kernels.ShouldValidateUTF8(dictData.DataType(), p.toType, p.allowInvalidUtf8) {
		p.validated = make([]bool, dictLen)
	}

	p.dictLen = dictLen
	p.dictOff = dictOff
	p.srcHeaders = srcHeaders
	p.srcDataBufs = srcDataBufs
	p.viewValidity = viewValidity
	p.initialized = true
	return nil
}

// materializeDictChunkToView unpacks a single dictionary chunk into an
// exact-sized view array when the full dictionary's out-of-line span exceeds
// math.MaxInt32 and cannot be windowed zero-copy.
func (p *preparedDictView) materializeDictChunkToView(data arrow.ArrayData, idxType arrow.DataType, idxValidity []byte) (arrow.ArrayData, error) {
	if len(data.Buffers()) != 2 || data.Buffers()[1] == nil {
		return nil, fmt.Errorf("%w: missing dictionary index buffer", arrow.ErrInvalid)
	}
	n := data.Len()
	idxOff := data.Offset()
	indexAt, err := dictIndexReader(idxType, data.Buffers()[1].Bytes(), idxOff, n)
	if err != nil {
		return nil, err
	}

	dictData := p.dictData
	dictLen := dictData.Len()
	dictOff := dictData.Offset()

	var entryBytes func(int) ([]byte, error)
	switch dictData.DataType().ID() {
	case arrow.LARGE_BINARY, arrow.LARGE_STRING:
		offsets, _, values, err := validatedDictOffsets[int64](dictData)
		if err != nil {
			return nil, err
		}
		valuesLen := int64(len(values))
		entryBytes = func(idx int) ([]byte, error) {
			off, end := offsets[idx], offsets[idx+1]
			if off < 0 || end < off || end > valuesLen {
				return nil, fmt.Errorf("%w: offset range [%d, %d) out of bounds", arrow.ErrInvalid, off, end)
			}
			return values[off:end], nil
		}
	case arrow.FIXED_SIZE_BINARY:
		bw, _, values, err := validatedDictFSB(dictData)
		if err != nil {
			return nil, err
		}
		bw64 := int64(bw)
		entryBytes = func(idx int) ([]byte, error) {
			off := (int64(dictOff) + int64(idx)) * bw64
			return values[off : off+bw64], nil
		}
	default:
		return nil, fmt.Errorf("%w: unsupported dictionary value type %s", arrow.ErrInvalid, dictData.DataType())
	}

	upper := uint64(dictLen)
	var (
		validCount        int
		totalOutOfLine    int64
		outOfLineOverflow bool
	)
	for i := 0; i < n; i++ {
		if idxValidity != nil && bitutil.BitIsNotSet(idxValidity, idxOff+i) {
			continue
		}
		raw := indexAt(i)
		if raw >= upper {
			return nil, fmt.Errorf("%w: %d out of bounds", arrow.ErrIndex, raw)
		}
		if outOfLineOverflow {
			continue
		}
		idx := int(raw)
		if p.dictValidity != nil && bitutil.BitIsNotSet(p.dictValidity, dictOff+idx) {
			continue
		}
		v, err := entryBytes(idx)
		if err != nil {
			return nil, err
		}
		validCount++
		vlen := int64(len(v))
		if vlen > math.MaxInt32 {
			outOfLineOverflow = true
			continue
		}
		if !arrow.IsViewInline(int(vlen)) {
			totalOutOfLine += vlen
			if totalOutOfLine > math.MaxInt32 {
				outOfLineOverflow = true
			}
		}
	}

	if outOfLineOverflow {
		return nil, fmt.Errorf("cast from %s to %s: %w", dictData.DataType(), p.toType, kernels.ErrViewOutOfLineLimit)
	}
	if validCount == 0 {
		return allocAllNullViewData(p.mem, p.toType, n)
	}

	headersBuf, headers, err := kernels.AllocViewHeaders(n, p.mem)
	if err != nil {
		return nil, err
	}
	defer headersBuf.Release()

	var (
		nullBitmap  *memory.Buffer
		outValidity []byte
	)
	if validCount < n {
		nullBitmap = memory.NewResizableBuffer(p.mem)
		defer nullBitmap.Release()
		nullBitmap.Resize(int(bitutil.BytesForBits(int64(n))))
		clear(nullBitmap.Bytes())
		outValidity = nullBitmap.Bytes()
	}

	var (
		dataBuf *memory.Buffer
		dst     []byte
	)
	if totalOutOfLine > 0 {
		dataBuf = memory.NewResizableBuffer(p.mem)
		defer dataBuf.Release()
		dataBuf.Resize(int(totalOutOfLine))
		dst = dataBuf.Bytes()
	}

	needUTF8 := kernels.ShouldValidateUTF8(dictData.DataType(), p.toType, p.allowInvalidUtf8)
	if needUTF8 && p.validated == nil {
		p.validated = make([]bool, dictLen)
	}

	pos := 0
	for i := 0; i < n; i++ {
		if idxValidity != nil && bitutil.BitIsNotSet(idxValidity, idxOff+i) {
			continue
		}
		idx := int(indexAt(i))
		if p.dictValidity != nil && bitutil.BitIsNotSet(p.dictValidity, dictOff+idx) {
			continue
		}
		v, err := entryBytes(idx)
		if err != nil {
			return nil, err
		}
		if needUTF8 && !p.validated[idx] {
			if !utf8.Valid(v) {
				return nil, fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
			}
			p.validated[idx] = true
		}
		if outValidity != nil {
			bitutil.SetBit(outValidity, i)
		}
		headers[i].SetBytes(v)
		if !headers[i].IsInline() {
			headers[i].SetIndexOffset(0, int32(pos))
			pos += copy(dst[pos:], v)
		}
	}

	buffers := []*memory.Buffer{nullBitmap, headersBuf}
	if dataBuf != nil {
		buffers = append(buffers, dataBuf)
	}
	return array.NewData(p.toType, n, buffers, nil, n-validCount, 0), nil
}

func (p *preparedDictView) buildGatheredViewData(
	n int,
	mayHaveNulls bool,
	dataBufs []*memory.Buffer,
	gather func(outHeaders []arrow.ViewHeader, outValidity []byte) (validCount int, hasOutOfLine bool, err error),
) (arrow.ArrayData, error) {
	var (
		nullBitmap  *memory.Buffer
		outValidity []byte
	)
	if mayHaveNulls {
		nullBitmap = memory.NewResizableBuffer(p.mem)
		defer nullBitmap.Release()
		nullBitmap.Resize(int(bitutil.BytesForBits(int64(n))))
		clear(nullBitmap.Bytes())
		outValidity = nullBitmap.Bytes()
	}

	headersBuf, outHeaders, err := kernels.AllocViewHeaders(n, p.mem)
	if err != nil {
		return nil, err
	}
	defer headersBuf.Release()

	validCount, hasOutOfLine, err := gather(outHeaders, outValidity)
	if err != nil {
		return nil, err
	}

	nulls := n - validCount
	if nulls == 0 {
		nullBitmap = nil
	}

	buffers := []*memory.Buffer{nullBitmap, headersBuf}
	if hasOutOfLine {
		buffers = append(buffers, dataBufs...)
		for len(buffers) > 2 && buffers[len(buffers)-1] == nil {
			buffers = buffers[:len(buffers)-1]
		}
		// Replace any unreferenced interior nil variadic buffers with an empty
		// buffer so buffer numbering stays intact for array.Concatenate and IPC.
		for i := 2; i < len(buffers); i++ {
			if buffers[i] == nil {
				buffers[i] = memory.NewBufferBytes(nil)
			}
		}
	}

	return array.NewData(p.toType, n, buffers, nil, nulls, 0), nil
}

func (p *preparedDictView) unpackChunk(data arrow.ArrayData) (arrow.ArrayData, error) {
	if err := validateNonViewBufferCount(data); err != nil {
		return nil, err
	}
	n := data.Len()
	idxOff := data.Offset()
	if n < 0 || idxOff < 0 || idxOff > math.MaxInt-n || n > kernels.MaxViewHeaderCount {
		return nil, fmt.Errorf("%w: invalid dictionary offset %d or length %d", arrow.ErrInvalid, idxOff, n)
	}

	var rawIdxBuf []byte
	if len(data.Buffers()) > 0 && data.Buffers()[0] != nil {
		rawIdxBuf = data.Buffers()[0].Bytes()
	}
	idxValidity, idxNulls, err := kernels.ValidateValidityBitmap(rawIdxBuf, idxOff, n, data.NullN())
	if err != nil {
		return nil, err
	}

	if n == 0 {
		headersBuf, _, err := kernels.AllocViewHeaders(0, p.mem)
		if err != nil {
			return nil, err
		}
		defer headersBuf.Release()
		return array.NewData(p.toType, 0, []*memory.Buffer{nil, headersBuf}, nil, 0, 0), nil
	}

	if idxNulls == n {
		return allocAllNullViewData(p.mem, p.toType, n)
	}

	if err := p.prepare(data); err != nil {
		return nil, err
	}

	idxType := data.DataType().(*arrow.DictionaryType).IndexType
	if p.sparseDirect {
		return p.gatherSparseDictChunkToView(data, idxType, idxValidity)
	}
	if p.needsFallback {
		return p.materializeDictChunkToView(data, idxType, idxValidity)
	}

	return p.buildGatheredViewData(n, idxValidity != nil || p.viewValidity != nil, p.srcDataBufs,
		func(outHeaders []arrow.ViewHeader, outValidity []byte) (int, bool, error) {
			g := dictViewGatherer{
				idxValidity:  idxValidity,
				idxOff:       idxOff,
				dictLen:      p.dictLen,
				dictValidity: p.viewValidity,
				dictOff:      p.dictOff,
				srcHeaders:   p.srcHeaders,
				srcDataBufs:  p.srcDataBufs,
				outHeaders:   outHeaders,
				outValidity:  outValidity,
				validated:    p.validated,
			}
			return g.gather(data, idxType)
		})
}

func gatherSparseDict[T arrow.IntType | arrow.UintType](
	p *preparedDictView,
	idxBytes []byte,
	idxValidity []byte,
	idxOff, n int,
	outHeaders []arrow.ViewHeader,
	outValidity []byte,
) (validCount int, hasOutOfLine bool, err error) {
	hi, needBytes := bits.Mul64(uint64(idxOff)+uint64(n), uint64(unsafe.Sizeof(T(0))))
	if hi != 0 || needBytes > uint64(len(idxBytes)) {
		return 0, false, fmt.Errorf("%w: dictionary index buffer too short: need %d bytes, have %d",
			arrow.ErrInvalid, needBytes, len(idxBytes))
	}
	indices := arrow.GetData[T](idxBytes)[idxOff : idxOff+n]
	upper := uint64(p.dictLen)
	values := p.sparseValues
	valuesLen := len(values)
	valuesLen64 := int64(valuesLen)
	dictValidity := p.dictValidity
	dictOff := p.dictOff
	needUTF8 := p.sparseNeedUTF8
	kind := p.sparseKind
	offsets32 := p.sparseOffsets32
	offsets64 := p.sparseOffsets64
	bw := p.sparseByteWidth

	var firstUTF8Err error
	for i, raw := range indices {
		if idxValidity != nil && bitutil.BitIsNotSet(idxValidity, idxOff+i) {
			continue
		}
		if uint64(raw) >= upper {
			return 0, false, fmt.Errorf("%w: %d out of bounds", arrow.ErrIndex, raw)
		}
		if firstUTF8Err != nil {
			continue
		}
		idx := int(raw)
		if dictValidity != nil && bitutil.BitIsNotSet(dictValidity, dictOff+idx) {
			continue
		}

		var off, end int
		switch kind {
		case arrow.BINARY, arrow.STRING:
			off, end = int(offsets32[idx]), int(offsets32[idx+1])
			if off < 0 || end < off || end > valuesLen {
				return 0, false, fmt.Errorf("%w: offset range [%d, %d) out of bounds", arrow.ErrInvalid, off, end)
			}
		case arrow.LARGE_BINARY, arrow.LARGE_STRING:
			off64, end64 := offsets64[idx], offsets64[idx+1]
			if off64 < 0 || end64 < off64 || end64 > valuesLen64 {
				return 0, false, fmt.Errorf("%w: offset range [%d, %d) out of bounds", arrow.ErrInvalid, off64, end64)
			}
			off, end = int(off64), int(end64)
		default:
			off = (dictOff + idx) * bw
			end = off + bw
		}

		v := values[off:end]
		if needUTF8 && !utf8.Valid(v) {
			firstUTF8Err = fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
			continue
		}
		if outValidity != nil {
			bitutil.SetBit(outValidity, i)
		}
		h := &outHeaders[i]
		h.SetBytes(v)
		if !h.IsInline() {
			h.SetIndexOffset(0, int32(off))
			hasOutOfLine = true
		}
		validCount++
	}
	if firstUTF8Err != nil {
		return 0, false, firstUTF8Err
	}
	return validCount, hasOutOfLine, nil
}

func (p *preparedDictView) gatherSparseDictChunkToView(data arrow.ArrayData, idxType arrow.DataType, idxValidity []byte) (arrow.ArrayData, error) {
	if len(data.Buffers()) < 2 || data.Buffers()[1] == nil {
		return nil, fmt.Errorf("%w: missing dictionary index buffer", arrow.ErrInvalid)
	}
	n := data.Len()
	idxOff := data.Offset()
	idxBytes := data.Buffers()[1].Bytes()

	return p.buildGatheredViewData(n, idxValidity != nil || p.dictValidity != nil, p.sparseDataBufs[:],
		func(outHeaders []arrow.ViewHeader, outValidity []byte) (int, bool, error) {
			switch idxType.ID() {
			case arrow.INT8:
				return gatherSparseDict[int8](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			case arrow.UINT8:
				return gatherSparseDict[uint8](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			case arrow.INT16:
				return gatherSparseDict[int16](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			case arrow.UINT16:
				return gatherSparseDict[uint16](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			case arrow.INT32:
				return gatherSparseDict[int32](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			case arrow.UINT32:
				return gatherSparseDict[uint32](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			case arrow.INT64:
				return gatherSparseDict[int64](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			case arrow.UINT64:
				return gatherSparseDict[uint64](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
			default:
				return 0, false, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, idxType)
			}
		})
}

func unpackBinaryLikeDictionaryToViewData(mem memory.Allocator, data arrow.ArrayData,
	toType arrow.BinaryDataType, allowInvalidUtf8 bool) (arrow.ArrayData, error) {
	p := preparedDictView{
		mem:              mem,
		toType:           toType,
		allowInvalidUtf8: allowInvalidUtf8,
		inputLen:         data.Len(),
	}
	defer p.release()
	return p.unpackChunk(data)
}
