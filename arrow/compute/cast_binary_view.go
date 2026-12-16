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

func makeDictIndexAccessor[T arrow.IntType | arrow.UintType](idxBytes []byte, idxOff, n int, upper uint64) func(int) (int, error) {
	s := arrow.GetData[T](idxBytes)[idxOff : idxOff+n]
	return func(i int) (int, error) {
		raw := s[i]
		// Negative signed values wrap to >= 2^63 in uint64, which is always >= upper.
		if uint64(raw) >= upper {
			return 0, fmt.Errorf("%w: %d out of bounds", arrow.ErrIndex, raw)
		}
		return int(raw), nil
	}
}

func dictIndexReader(idxType arrow.DataType, idxBytes []byte, idxOff, n, dictLen int) (func(int) (int, error), error) {
	upper := uint64(dictLen)
	switch idxType.ID() {
	case arrow.INT8:
		return makeDictIndexAccessor[int8](idxBytes, idxOff, n, upper), nil
	case arrow.UINT8:
		return makeDictIndexAccessor[uint8](idxBytes, idxOff, n, upper), nil
	case arrow.INT16:
		return makeDictIndexAccessor[int16](idxBytes, idxOff, n, upper), nil
	case arrow.UINT16:
		return makeDictIndexAccessor[uint16](idxBytes, idxOff, n, upper), nil
	case arrow.INT32:
		return makeDictIndexAccessor[int32](idxBytes, idxOff, n, upper), nil
	case arrow.UINT32:
		return makeDictIndexAccessor[uint32](idxBytes, idxOff, n, upper), nil
	case arrow.INT64:
		return makeDictIndexAccessor[int64](idxBytes, idxOff, n, upper), nil
	case arrow.UINT64:
		return makeDictIndexAccessor[uint64](idxBytes, idxOff, n, upper), nil
	default:
		return nil, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, idxType)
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

	idxFW     arrow.FixedWidthDataType
	dictNulls int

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
	needViewCheck bool
	needUTF8      bool
	validated     []bool

	sparseKind      arrow.Type
	sparseDataBufs  [1]*memory.Buffer
	sparseValues    []byte
	sparseOffsets32 []int32
	sparseOffsets64 []int64
	sparseByteWidth int
}

func (p *preparedDictView) release() {
	if p.ownedViewData != nil {
		p.ownedViewData.Release()
		p.ownedViewData = nil
	}
}

func (p *preparedDictView) tryPrepareSparseDict(dictData arrow.ArrayData) error {
	id := dictData.DataType().ID()
	var (
		valuesBuf *memory.Buffer
		values    []byte
	)
	switch id {
	case arrow.BINARY, arrow.STRING:
		offsets, vb, vals, err := validatedDictOffsets[int32](dictData)
		if err != nil {
			return err
		}
		p.sparseOffsets32 = offsets
		valuesBuf, values = vb, vals

	case arrow.LARGE_BINARY, arrow.LARGE_STRING:
		offsets, vb, vals, err := validatedDictOffsets[int64](dictData)
		if err != nil {
			return err
		}
		p.sparseOffsets64 = offsets
		valuesBuf, values = vb, vals

	case arrow.FIXED_SIZE_BINARY:
		bw, vb, vals, err := validatedDictFSB(dictData)
		if err != nil {
			return err
		}
		p.sparseByteWidth = bw
		valuesBuf, values = vb, vals

	default:
		return fmt.Errorf("%w: unsupported dictionary value type %s", arrow.ErrInvalid, dictData.DataType())
	}

	if uint64(len(values)) > math.MaxInt32 {
		// Direct zero-copy view offsets are 32-bit; materialize only referenced
		// entries per chunk rather than allocating headers for the full dictionary.
		p.needsFallback = true
		p.initialized = true
		return nil
	}

	p.sparseDirect = true
	p.sparseKind = id
	p.dictLen = dictData.Len()
	p.dictOff = dictData.Offset()
	p.sparseDataBufs[0] = valuesBuf
	p.srcDataBufs = p.sparseDataBufs[:]
	p.sparseValues = values
	p.initialized = true
	return nil
}

func (p *preparedDictView) validateMetadata(data arrow.ArrayData) error {
	if p.dictData != nil {
		return nil
	}
	dictType := data.DataType().(*arrow.DictionaryType)
	idxFW, ok := dictType.IndexType.(arrow.FixedWidthDataType)
	if !ok || !arrow.IsInteger(dictType.IndexType.ID()) {
		return fmt.Errorf("%w: unsupported dictionary index type %v", arrow.ErrInvalid, dictType.IndexType)
	}
	if fsb, ok := dictType.ValueType.(*arrow.FixedSizeBinaryType); ok {
		if fsb.ByteWidth < 0 || int64(fsb.ByteWidth) > math.MaxInt32 {
			return fmt.Errorf("%w: invalid fixed-size binary byte width %d", arrow.ErrInvalid, fsb.ByteWidth)
		}
	}
	dictData := data.Dictionary()
	if dictData == nil || dictData == (*array.Data)(nil) {
		if data.Len() == 0 {
			return nil
		}
		return fmt.Errorf("%w: missing dictionary values", arrow.ErrInvalid)
	}
	if !arrow.TypeEqual(dictData.DataType(), dictType.ValueType) {
		return fmt.Errorf("%w: dictionary values type %v does not match declared value type %v",
			arrow.ErrInvalid, dictData.DataType(), dictType.ValueType)
	}
	if id := dictData.DataType().ID(); id == arrow.BINARY_VIEW || id == arrow.STRING_VIEW {
		if len(dictData.Buffers()) < 2 {
			return fmt.Errorf("%w: expected at least 2 buffers for %s, got %d",
				arrow.ErrInvalid, dictData.DataType(), len(dictData.Buffers()))
		}
	} else if err := validateNonViewBufferCount(dictData); err != nil {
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
	p.dictNulls = dictNulls
	p.idxFW = idxFW
	return nil
}

func (p *preparedDictView) prepare() error {
	if p.initialized {
		return nil
	}
	dictData := p.dictData
	dictNulls := p.dictNulls
	p.needUTF8 = kernels.ShouldValidateUTF8(dictData.DataType(), p.toType, p.allowInvalidUtf8)

	dictViewData := dictData
	if id := dictData.DataType().ID(); id != arrow.BINARY_VIEW && id != arrow.STRING_VIEW {
		if p.inputLen < dictData.Len() || dictData.Len() > kernels.MaxViewHeaderCount {
			return p.tryPrepareSparseDict(dictData)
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

	var dictValidity []byte
	if dictNulls > 0 && len(dictViewData.Buffers()) > 0 && dictViewData.Buffers()[0] != nil {
		dictValidity = dictViewData.Buffers()[0].Bytes()
	}

	p.needViewCheck = p.ownedViewData == nil
	if (p.needViewCheck || p.needUTF8) && p.inputLen >= dictLen {
		p.validated = make([]bool, dictLen)
	}

	p.dictLen = dictLen
	p.dictOff = dictOff
	p.srcHeaders = srcHeaders
	p.srcDataBufs = srcDataBufs
	p.dictValidity = dictValidity
	p.initialized = true
	return nil
}

func dictOffsetEntryBytes[OffsetT int32 | int64](dictData arrow.ArrayData) (func(int) ([]byte, error), error) {
	offsets, _, values, err := validatedDictOffsets[OffsetT](dictData)
	if err != nil {
		return nil, err
	}
	valuesLen := int64(len(values))
	return func(idx int) ([]byte, error) {
		off, end := int64(offsets[idx]), int64(offsets[idx+1])
		if off < 0 || end < off || end > valuesLen {
			return nil, fmt.Errorf("%w: offset range [%d, %d) out of bounds", arrow.ErrInvalid, off, end)
		}
		return values[off:end], nil
	}, nil
}

// materializeDictChunkToView unpacks a single dictionary chunk into an
// exact-sized view array when the full dictionary's out-of-line span exceeds
// math.MaxInt32 and cannot be windowed zero-copy.
func (p *preparedDictView) materializeDictChunkToView(data arrow.ArrayData, idxType arrow.DataType, idxValidity []byte) (arrow.ArrayData, error) {
	dictData := p.dictData
	dictLen := dictData.Len()
	dictOff := dictData.Offset()

	n := data.Len()
	idxOff := data.Offset()
	indexAt, err := dictIndexReader(idxType, data.Buffers()[1].Bytes(), idxOff, n, dictLen)
	if err != nil {
		return nil, err
	}

	var entryBytes func(int) ([]byte, error)
	switch dictData.DataType().ID() {
	case arrow.BINARY, arrow.STRING:
		entryBytes, err = dictOffsetEntryBytes[int32](dictData)
	case arrow.LARGE_BINARY, arrow.LARGE_STRING:
		entryBytes, err = dictOffsetEntryBytes[int64](dictData)
	case arrow.FIXED_SIZE_BINARY:
		bw, _, values, ferr := validatedDictFSB(dictData)
		if ferr != nil {
			return nil, ferr
		}
		bw64 := int64(bw)
		entryBytes = func(idx int) ([]byte, error) {
			off := (int64(dictOff) + int64(idx)) * bw64
			return values[off : off+bw64], nil
		}
	default:
		return nil, fmt.Errorf("%w: unsupported dictionary value type %s", arrow.ErrInvalid, dictData.DataType())
	}
	if err != nil {
		return nil, err
	}

	var (
		validCount     int
		totalOutOfLine int64
		firstDataErr   error
	)
	for i := 0; i < n; i++ {
		if idxValidity != nil && bitutil.BitIsNotSet(idxValidity, idxOff+i) {
			continue
		}
		idx, err := indexAt(i)
		if err != nil {
			return nil, err
		}
		if firstDataErr != nil {
			continue
		}
		if p.dictValidity != nil && bitutil.BitIsNotSet(p.dictValidity, dictOff+idx) {
			continue
		}
		v, err := entryBytes(idx)
		if err != nil {
			firstDataErr = err
			continue
		}
		validCount++
		if !arrow.IsViewInline(len(v)) {
			vlen := int64(len(v))
			if vlen > min(int64(math.MaxInt32), int64(kernels.MaxAllocBytes))-totalOutOfLine {
				firstDataErr = fmt.Errorf("cast from %s to %s: %w", dictData.DataType(), p.toType, kernels.ErrViewOutOfLineLimit)
			} else {
				totalOutOfLine += vlen
			}
		}
	}

	if firstDataErr != nil {
		return nil, firstDataErr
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

	if p.needUTF8 && p.inputLen >= dictLen && dictLen <= kernels.MaxViewHeaderCount && p.validated == nil {
		p.validated = make([]bool, dictLen)
	}

	pos := 0
	for i := 0; i < n; i++ {
		if idxValidity != nil && bitutil.BitIsNotSet(idxValidity, idxOff+i) {
			continue
		}
		idx, _ := indexAt(i)
		if p.dictValidity != nil && bitutil.BitIsNotSet(p.dictValidity, dictOff+idx) {
			continue
		}
		v, err := entryBytes(idx)
		if err != nil {
			return nil, err
		}
		if p.needUTF8 && (p.validated == nil || !p.validated[idx]) {
			if !utf8.Valid(v) {
				return nil, fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
			}
			if p.validated != nil {
				p.validated[idx] = true
			}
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

func gatherDict[T arrow.IntType | arrow.UintType](
	p *preparedDictView,
	idxBytes, idxValidity []byte,
	idxOff, n int,
	outHeaders []arrow.ViewHeader,
	outValidity []byte,
) (validCount int, hasOutOfLine bool, err error) {
	indices := arrow.GetData[T](idxBytes)[idxOff : idxOff+n]
	upper := uint64(p.dictLen)
	dictOff := p.dictOff
	dictValidity := p.dictValidity
	needUTF8 := p.needUTF8
	var firstDataErr error

	if p.sparseDirect {
		values := p.sparseValues
		valuesLen := len(values)
		valuesLen64 := int64(valuesLen)
		kind := p.sparseKind
		offsets32 := p.sparseOffsets32
		offsets64 := p.sparseOffsets64
		bw := p.sparseByteWidth

		for i, raw := range indices {
			if idxValidity != nil && bitutil.BitIsNotSet(idxValidity, idxOff+i) {
				continue
			}
			// Negative signed values wrap to >= 2^63 in uint64, which is always >= upper.
			if uint64(raw) >= upper {
				return 0, false, fmt.Errorf("%w: %d out of bounds", arrow.ErrIndex, raw)
			}
			if firstDataErr != nil {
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
					firstDataErr = fmt.Errorf("%w: offset range [%d, %d) out of bounds", arrow.ErrInvalid, off, end)
					continue
				}
			case arrow.LARGE_BINARY, arrow.LARGE_STRING:
				off64, end64 := offsets64[idx], offsets64[idx+1]
				if off64 < 0 || end64 < off64 || end64 > valuesLen64 {
					firstDataErr = fmt.Errorf("%w: offset range [%d, %d) out of bounds", arrow.ErrInvalid, off64, end64)
					continue
				}
				off, end = int(off64), int(end64)
			default:
				off = (dictOff + idx) * bw
				end = off + bw
			}

			v := values[off:end]
			if needUTF8 && !utf8.Valid(v) {
				firstDataErr = fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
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
	} else {
		srcHeaders := p.srcHeaders
		srcDataBufs := p.srcDataBufs
		needValidate := p.needViewCheck || needUTF8
		validated := p.validated

		for i, raw := range indices {
			if idxValidity != nil && bitutil.BitIsNotSet(idxValidity, idxOff+i) {
				continue
			}
			if uint64(raw) >= upper {
				return 0, false, fmt.Errorf("%w: %d out of bounds", arrow.ErrIndex, raw)
			}
			if firstDataErr != nil {
				continue
			}
			idx := int(raw)
			if dictValidity != nil && bitutil.BitIsNotSet(dictValidity, dictOff+idx) {
				continue
			}
			h := &srcHeaders[idx]
			if needValidate && (validated == nil || !validated[idx]) {
				v, err := kernels.ViewHeaderBytes(srcDataBufs, h)
				if err != nil {
					firstDataErr = err
					continue
				}
				if needUTF8 && !utf8.Valid(v) {
					firstDataErr = fmt.Errorf("%w: invalid UTF8 bytes: %x", arrow.ErrInvalid, v)
					continue
				}
				if validated != nil {
					validated[idx] = true
				}
			}
			if !h.IsInline() {
				hasOutOfLine = true
			}
			if outValidity != nil {
				bitutil.SetBit(outValidity, i)
			}
			outHeaders[i] = *h
			validCount++
		}
	}

	// Within a chunk, index-bounds errors take precedence over data errors.
	if firstDataErr != nil {
		return 0, false, firstDataErr
	}
	return validCount, hasOutOfLine, nil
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

	if err := p.validateMetadata(data); err != nil {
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

	if data.Buffers()[1] == nil {
		return nil, fmt.Errorf("%w: missing dictionary index buffer", arrow.ErrInvalid)
	}
	idxType := p.idxFW
	idxBytes := data.Buffers()[1].Bytes()
	hi, needBytes := bits.Mul64(uint64(idxOff)+uint64(n), uint64(idxType.Bytes()))
	if hi != 0 || needBytes > uint64(len(idxBytes)) {
		return nil, fmt.Errorf("%w: dictionary index buffer too short: need %d bytes, have %d",
			arrow.ErrInvalid, needBytes, len(idxBytes))
	}

	if err := p.prepare(); err != nil {
		return nil, err
	}

	if p.needsFallback {
		return p.materializeDictChunkToView(data, idxType, idxValidity)
	}

	var (
		nullBitmap  *memory.Buffer
		outValidity []byte
	)
	if idxValidity != nil || p.dictValidity != nil {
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

	var (
		validCount   int
		hasOutOfLine bool
	)
	switch idxType.ID() {
	case arrow.INT8:
		validCount, hasOutOfLine, err = gatherDict[int8](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	case arrow.UINT8:
		validCount, hasOutOfLine, err = gatherDict[uint8](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	case arrow.INT16:
		validCount, hasOutOfLine, err = gatherDict[int16](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	case arrow.UINT16:
		validCount, hasOutOfLine, err = gatherDict[uint16](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	case arrow.INT32:
		validCount, hasOutOfLine, err = gatherDict[int32](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	case arrow.UINT32:
		validCount, hasOutOfLine, err = gatherDict[uint32](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	case arrow.INT64:
		validCount, hasOutOfLine, err = gatherDict[int64](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	case arrow.UINT64:
		validCount, hasOutOfLine, err = gatherDict[uint64](p, idxBytes, idxValidity, idxOff, n, outHeaders, outValidity)
	default:
		return nil, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, idxType)
	}
	if err != nil {
		return nil, err
	}

	nulls := n - validCount
	if nulls == 0 {
		nullBitmap = nil
	}

	buffers := []*memory.Buffer{nullBitmap, headersBuf}
	if hasOutOfLine {
		buffers = append(buffers, p.srcDataBufs...)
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
