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

package encoding

// PFOR pages hold INT32 or INT64 values in vectors of 2^log_vector_size values,
// 1,024 by default. A page starts with a 7-byte header: packing mode (uint8),
// log2 of the vector size (uint8), value byte width (uint8) and the value count
// (int32). One uint32 offset per vector follows, each counted from the start of
// the offset array. A vector holds:
//
//	frame of reference (int32 or int64), bit width (1 byte), exception count (uint16)
//	the start value (int32 or int64), only in a delta vector
//	the values minus the frame, bit-packed least significant bit first
//	the exception positions (uint16 each), then the exception values
//
// A residual that needs more bits than the vector's width is an exception: its
// value is stored verbatim and patched in after unpacking.
//
// Bits 0 to 6 of the bit width byte hold the width and bit 7 marks a delta
// vector, which stores the differences between neighbors with a zero in slot 0.
// Its exceptions are differences too, patched in before the sum from the start
// value.
//
// In packing mode 1, a delta vector of one full block of INT32 values stores its
// differences in FL_ORDER, packed in the FastLanes container (see package
// fastlanes). The 31 bases of lanes 1 to 31 follow the start value, which is
// lane 0's base, and an exception position is a position in FL_ORDER. Plain
// vectors and the short tail use the sequential layout. The packing mode, the
// vector's delta flag and its element count say which vectors are in FL_ORDER.
// Packing mode 1 is for INT32 pages only; an INT64 page in mode 1 is rejected.
//
// Every integer in a page is little-endian. The decoder reads integers with
// encoding/binary loads, which need no alignment, and moves packed words into a
// []uint32 by byte copy on little-endian hosts and by word loads on big-endian
// hosts, so pages decode the same on both. It reads only the bytes it is given
// and needs no padding after the page.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/internal/utils/fastlanes"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

const (
	pforPackingModeForBitPack     = 0
	pforPackingModeFastLanesDelta = 1

	// pforStoredLaneBases is the number of lane bases stored after the start
	// value: lanes 1 to 31.
	pforStoredLaneBases = fastlanes.Lanes - 1

	pforHeaderSize   = 7
	pforOffsetSize   = 4
	pforPositionSize = 2

	pforDefaultLogVectorSize = 10
	pforDefaultVectorSize    = 1 << pforDefaultLogVectorSize
	pforMinLogVectorSize     = 3
	pforMaxLogVectorSize     = 15

	pforBitWidthMask = 0x7F
	pforDeltaFlag    = 0x80
)

func pforIsSupportedPackingMode(mode byte) bool {
	return mode == pforPackingModeForBitPack || mode == pforPackingModeFastLanesDelta
}

type pforInt interface {
	int32 | int64
}

func pforByteWidth[T pforInt]() int {
	var zero T
	return int(unsafe.Sizeof(zero))
}

func pforMaxBitWidth[T pforInt]() int { return 8 * pforByteWidth[T]() }

func pforInfoSize[T pforInt]() int { return pforByteWidth[T]() + 1 + 2 }

func pforExceptionBits[T pforInt]() int64 {
	return int64(8 * (pforPositionSize + pforByteWidth[T]()))
}

func pforLowMask(width int) uint64 {
	if width >= 64 {
		return math.MaxUint64
	}
	return 1<<width - 1
}

// pforResidual is v minus frame, taken modulo the column's own width so that a
// value below the frame wraps to a large residual rather than to a small one.
func pforResidual[T pforInt](v, frame T) uint64 {
	return uint64(v-frame) & pforLowMask(pforMaxBitWidth[T]())
}

func pforPageCanUseFastLanes[T pforInt](vectorSize int) bool {
	return pforByteWidth[T]() == 4 && vectorSize == fastlanes.BlockSize
}

// pforFastLanesApplies reports whether a vector is stored in FL_ORDER: it is a
// delta vector of one full INT32 block in a page of packing mode 1.
func pforFastLanesApplies[T pforInt](mode uint8, isDelta bool, n int) bool {
	return mode == pforPackingModeFastLanesDelta && isDelta && pforByteWidth[T]() == 4 &&
		n == fastlanes.BlockSize
}

func pforParquetType[T pforInt]() parquet.Type {
	if pforByteWidth[T]() == 4 {
		return parquet.Types.Int32
	}
	return parquet.Types.Int64
}

func pforAppendInt[T pforInt](dst []byte, v T) []byte {
	if pforByteWidth[T]() == 4 {
		return binary.LittleEndian.AppendUint32(dst, uint32(v))
	}
	return binary.LittleEndian.AppendUint64(dst, uint64(v))
}

func pforReadInt[T pforInt](src []byte) T {
	if pforByteWidth[T]() == 4 {
		return T(int32(binary.LittleEndian.Uint32(src)))
	}
	return T(int64(binary.LittleEndian.Uint64(src)))
}

// pforBestWidth returns the cheapest bit width for a vector whose residual
// widths are counted in histogram, and its cost in bits.
func pforBestWidth[T pforInt](histogram *[65]int32, n int) (width int, cost int64) {
	maxBits := pforMaxBitWidth[T]()
	excCost := pforExceptionBits[T]()
	cost = math.MaxInt64
	width = maxBits
	above := int64(n)
	for b := 0; b <= maxBits; b++ {
		above -= int64(histogram[b])
		if c := int64(n)*int64(b) + above*excCost; c < cost {
			cost, width = c, b
		}
	}
	return width, cost
}

// pforMergeCounters adds the four counter rows of a histogram. Four rows avoid a
// dependency between consecutive updates of the same bin.
func pforMergeCounters(h *[4][65]int32, out *[65]int32) {
	for b := range out {
		out[b] = h[0][b] + h[1][b] + h[2][b] + h[3][b]
	}
}

func pforWidthHistogram[T pforInt](values []T, frame T, out *[65]int32) {
	var h [4][65]int32
	for i, v := range values {
		h[i&3][bits.Len64(pforResidual(v, frame))]++
	}
	pforMergeCounters(&h, out)
}

// pforPack appends values, each below 2^width, padding the last byte with zeros.
func pforPack(dst []byte, values []uint64, width int) []byte {
	var acc uint64
	nbits := 0
	for _, v := range values {
		acc |= v << nbits
		if nbits+width >= 64 {
			dst = binary.LittleEndian.AppendUint64(dst, acc)
			// The bits of v that did not fit; a shift of 64 yields zero.
			acc = v >> (64 - nbits)
			nbits = nbits + width - 64
		} else {
			nbits += width
		}
	}
	for ; nbits > 0; nbits -= 8 {
		dst = append(dst, byte(acc))
		acc >>= 8
	}
	return dst
}

// pforUnpackScalar requires src to hold len(out) values of width bits.
func pforUnpackScalar(src []byte, out []uint64, width int) {
	mask := pforLowMask(width)
	for i := range out {
		bit := i * width
		at, shift := bit/8, bit%8
		var word uint64
		if at+8 <= len(src) {
			word = binary.LittleEndian.Uint64(src[at:])
		} else {
			var tail [8]byte
			copy(tail[:], src[at:])
			word = binary.LittleEndian.Uint64(tail[:])
		}
		v := word >> shift
		if shift+width > 64 {
			v |= uint64(src[at+8]) << (64 - shift)
		}
		out[i] = v & mask
	}
}

// pforEncoder encodes each vector as soon as it is complete and writes the page
// header and offsets on flush. The page layout is described at the top of this
// file.
type pforEncoder[T pforInt] struct {
	encoder

	vectorSize int
	vectorBuf  []T
	bufCount   int
	totalCount int
	plan       pforPlanOptions
	// fastLanesDeltaEnabled has no effect on INT64 pages.
	fastLanesDeltaEnabled bool
	// pagePackingMode is fixed for the page by its header, so a setting changed
	// after the page has values applies from the next page.
	pagePackingMode uint8

	encodedBuf  []byte
	vectorSizes []int

	// Scratch reused across vectors and pages.
	residuals          []uint64
	deltas             []T
	fastLanesGrid      []T
	laneBases          []T
	fastLanesResiduals []uint32
	packedWords        []uint32
	excPositions       []uint16
	excValues          []T
	spacedScratch      []T
	pageHeader         []byte
}

func newPFOREncoder[T pforInt](e format.Encoding, descr *schema.Column, mem memory.Allocator) *pforEncoder[T] {
	const size = pforDefaultVectorSize
	return &pforEncoder[T]{
		encoder:    newEncoderBase(e, descr, mem),
		vectorSize: size,
		vectorBuf:  make([]T, size),
		plan:       pforPlanOptions{delta: true},
		residuals:  make([]uint64, size),
		deltas:     make([]T, size),
	}
}

// SetDeltaMode configures how PFOR vectors handle sequential differences. It
// defaults to parquet.PFORDeltaSequential, must be called before values are
// buffered, and is preserved across Reset.
func (enc *pforEncoder[T]) SetDeltaMode(mode parquet.PFORDeltaMode) error {
	if enc.bufCount > 0 || len(enc.vectorSizes) > 0 {
		return errors.New("parquet: PFOR delta mode cannot change once values are buffered")
	}
	switch mode {
	case parquet.PFORDeltaDisabled:
		enc.plan.delta = false
		enc.fastLanesDeltaEnabled = false
	case parquet.PFORDeltaSequential:
		enc.plan.delta = true
		enc.fastLanesDeltaEnabled = false
	case parquet.PFORDeltaFastLanes:
		enc.plan.delta = true
		enc.fastLanesDeltaEnabled = true
	default:
		return fmt.Errorf("parquet: invalid PFOR delta mode: %d", mode)
	}
	enc.startPageSettings()
	return nil
}

// SetFastLanesDeltaEnabled selects packing mode 1. It is off by default because
// a reader that predates the mode rejects the page, and it has no effect on
// INT64.
func (enc *pforEncoder[T]) SetFastLanesDeltaEnabled(enabled bool) {
	enc.fastLanesDeltaEnabled = enabled
	enc.startPageSettings()
}

func (enc *pforEncoder[T]) startPageSettings() {
	if enc.bufCount == 0 && len(enc.vectorSizes) == 0 {
		enc.pagePackingMode = enc.packingMode()
	}
}

// packingMode returns mode 0 for a page that cannot hold a delta vector in
// FL_ORDER, so that a reader without mode 1 can still read it.
func (enc *pforEncoder[T]) packingMode() uint8 {
	if enc.fastLanesDeltaEnabled && enc.plan.delta && pforPageCanUseFastLanes[T](enc.vectorSize) {
		return pforPackingModeFastLanesDelta
	}
	return pforPackingModeForBitPack
}

func (enc *pforEncoder[T]) Type() parquet.Type { return pforParquetType[T]() }

// Put encodes each complete vector; FlushValues encodes the final partial one.
func (enc *pforEncoder[T]) Put(in []T) {
	for len(in) > 0 {
		if enc.bufCount == 0 && len(in) >= enc.vectorSize {
			enc.encodeVector(in[:enc.vectorSize])
			enc.totalCount += enc.vectorSize
			in = in[enc.vectorSize:]
			continue
		}
		n := copy(enc.vectorBuf[enc.bufCount:], in)
		enc.bufCount += n
		enc.totalCount += n
		in = in[n:]
		if enc.bufCount == enc.vectorSize {
			enc.encodeVector(enc.vectorBuf)
			enc.bufCount = 0
		}
	}
}

func (enc *pforEncoder[T]) PutSpaced(in []T, validBits []byte, validBitsOffset int64) {
	enc.spacedScratch = slices.Grow(enc.spacedScratch[:0], len(in))[:len(in)]
	nvalid := spacedCompress(in, enc.spacedScratch, validBits, validBitsOffset)
	enc.Put(enc.spacedScratch[:nvalid])
}

// planOptions are the planner settings for a vector of n values. A delta vector
// in FL_ORDER also stores the lane bases, so the delta form pays for them.
func (enc *pforEncoder[T]) planOptions(n int) pforPlanOptions {
	opts := enc.plan
	if pforFastLanesApplies[T](enc.pagePackingMode, true, n) {
		opts.extraDeltaBits = pforStoredLaneBases * int64(pforMaxBitWidth[T]())
	}
	return opts
}

func (enc *pforEncoder[T]) encodeVector(values []T) {
	plan := pforChooseVectorPlan(values, enc.deltas, enc.planOptions(len(values)))
	useFLOrder := pforFastLanesApplies[T](enc.pagePackingMode, plan.delta, len(values))
	switch {
	case useFLOrder:
		enc.appendFastLanesVector(values, plan)
	case plan.delta:
		enc.appendVector(enc.deltas[:len(values)], plan, false)
	default:
		enc.appendVector(values, plan, false)
	}
}

// appendFastLanesVector expects the differences in enc.deltas. Lane l above 0
// starts its sum from the value before its run.
func (enc *pforEncoder[T]) appendFastLanesVector(values []T, plan pforVectorPlan[T]) {
	enc.fastLanesGrid = slices.Grow(enc.fastLanesGrid[:0], fastlanes.BlockSize)[:fastlanes.BlockSize]
	diffs := pforAsUint32(enc.deltas[:fastlanes.BlockSize])
	fastlanes.Transpose(diffs, pforAsUint32(enc.fastLanesGrid))
	enc.laneBases = enc.laneBases[:0]
	for lane := 1; lane <= pforStoredLaneBases; lane++ {
		enc.laneBases = append(enc.laneBases, values[fastlanes.RunStart(lane)-1])
	}
	enc.appendVector(enc.fastLanesGrid, plan, true)
}

// pforAsUint32 views INT32 values as unsigned and panics for any other type.
func pforAsUint32[T pforInt](s []T) []uint32 {
	if pforByteWidth[T]() != 4 {
		panic("parquet: PFOR FastLanes delta used on a column that is not INT32")
	}
	return unsafe.Slice((*uint32)(unsafe.Pointer(unsafe.SliceData(s))), len(s))
}

// appendVector writes values, or their differences in a delta plan. With
// useFLOrder, values are the differences in FL_ORDER and enc.laneBases follow
// the start value.
func (enc *pforEncoder[T]) appendVector(values []T, plan pforVectorPlan[T], useFLOrder bool) {
	frame, width := plan.frame, plan.width
	start := len(enc.encodedBuf)
	mask := pforLowMask(width)
	residuals := enc.residuals[:len(values)]
	enc.excPositions = enc.excPositions[:0]
	enc.excValues = enc.excValues[:0]
	for i, v := range values {
		r := pforResidual(v, frame)
		if r > mask {
			enc.excPositions = append(enc.excPositions, uint16(i))
			enc.excValues = append(enc.excValues, v)
			r = 0
		}
		residuals[i] = r
	}

	widthByte := byte(width & pforBitWidthMask)
	if plan.delta {
		widthByte |= pforDeltaFlag
	}
	buf := pforAppendInt(enc.encodedBuf, frame)
	buf = append(buf, widthByte)
	buf = binary.LittleEndian.AppendUint16(buf, uint16(len(enc.excPositions)))
	if plan.delta {
		buf = pforAppendInt(buf, plan.start)
	}
	if useFLOrder {
		for _, b := range enc.laneBases {
			buf = pforAppendInt(buf, b)
		}
	}
	switch {
	case width == 0:
	case useFLOrder:
		buf = enc.packFastLanes(buf, residuals, width)
	default:
		buf = pforPack(buf, residuals, width)
	}
	for _, p := range enc.excPositions {
		buf = binary.LittleEndian.AppendUint16(buf, p)
	}
	for _, v := range enc.excValues {
		buf = pforAppendInt(buf, v)
	}
	enc.encodedBuf = buf
	enc.vectorSizes = append(enc.vectorSizes, len(buf)-start)
}

func (enc *pforEncoder[T]) packFastLanes(dst []byte, residuals []uint64, width int) []byte {
	enc.fastLanesResiduals = slices.Grow(enc.fastLanesResiduals[:0], len(residuals))[:len(residuals)]
	for i, r := range residuals {
		enc.fastLanesResiduals[i] = uint32(r)
	}
	enc.packedWords = slices.Grow(enc.packedWords[:0], width*fastlanes.Lanes)[:width*fastlanes.Lanes]
	fastlanes.PackBlock(width, enc.fastLanesResiduals, enc.packedWords)
	for _, w := range enc.packedWords {
		dst = binary.LittleEndian.AppendUint32(dst, w)
	}
	return dst
}

// EstimatedDataEncodedSize is an upper bound on the vectors and the offset
// array, without the 7-byte page header: for buffered values it counts the
// vector's offset, info, delta start value, full packed width, and one
// exception per buffered value.
func (enc *pforEncoder[T]) EstimatedDataEncodedSize() int64 {
	size := len(enc.encodedBuf) + pforOffsetSize*len(enc.vectorSizes)
	if enc.bufCount > 0 {
		size += pforOffsetSize + pforInfoSize[T]() + pforByteWidth[T]() +
			enc.bufCount*(2*pforByteWidth[T]()+pforPositionSize)
	}
	return int64(size)
}

// FlushValues writes a header even for a page without values, because a page
// whose rows are all null still needs a readable PFOR body.
func (enc *pforEncoder[T]) FlushValues() (Buffer, error) {
	if enc.bufCount > 0 {
		enc.encodeVector(enc.vectorBuf[:enc.bufCount])
		enc.bufCount = 0
	}
	defer enc.resetPage()
	// The header stores the count as an int32, which its reader enforces.
	if enc.totalCount > math.MaxInt32 {
		return nil, fmt.Errorf("parquet: a PFOR page holds at most %d values, not %d", math.MaxInt32, enc.totalCount)
	}

	offsetArraySize := len(enc.vectorSizes) * pforOffsetSize
	// Offsets in the PFOR offset array are uint32 measured from the start of the
	// offset array itself, so offsetArraySize + len(encodedBuf) must fit in uint32.
	if uint64(offsetArraySize)+uint64(len(enc.encodedBuf)) > math.MaxUint32 {
		return nil, fmt.Errorf("parquet: PFOR page body size %d exceeds uint32 offset limit %d",
			uint64(offsetArraySize)+uint64(len(enc.encodedBuf)), uint64(math.MaxUint32))
	}
	enc.sink.Reserve(pforHeaderSize + offsetArraySize + len(enc.encodedBuf))

	header := append(enc.pageHeader[:0], enc.pagePackingMode,
		byte(bits.TrailingZeros(uint(enc.vectorSize))), byte(pforByteWidth[T]()))
	header = binary.LittleEndian.AppendUint32(header, uint32(enc.totalCount))
	offset := uint32(offsetArraySize)
	for _, size := range enc.vectorSizes {
		header = binary.LittleEndian.AppendUint32(header, offset)
		offset += uint32(size)
	}
	enc.pageHeader = header

	enc.sink.Write(header)
	enc.sink.Write(enc.encodedBuf)
	return enc.sink.Finish(), nil
}

func (enc *pforEncoder[T]) resetPage() {
	enc.totalCount = 0
	enc.encodedBuf = enc.encodedBuf[:0]
	enc.vectorSizes = enc.vectorSizes[:0]
	enc.pagePackingMode = enc.packingMode()
}

func (enc *pforEncoder[T]) Reset() {
	enc.encoder.Reset()
	enc.resetPage()
	enc.bufCount = 0
}

// pforDecoder keeps the current vector across partial reads.
type pforDecoder[T pforInt] struct {
	decoder

	vectorSize  int
	totalCount  int
	numVectors  int
	packingMode uint8

	vectorOffsets []uint32
	body          []byte

	currentVectorIndex int
	currentIndex       int
	decodedValues      []T
	unpacked           []uint64
	laneBases          []T
	fastLanesGrid      []T
	packedWords        []uint32
}

func newPFORDecoder[T pforInt](e format.Encoding, descr *schema.Column) *pforDecoder[T] {
	return &pforDecoder[T]{decoder: newDecoderBase(e, descr)}
}

func (dec *pforDecoder[T]) Type() parquet.Type { return pforParquetType[T]() }

func (dec *pforDecoder[T]) SetData(nvals int, data []byte) error {
	// A page that fails validation leaves the decoder with no values, so a
	// later Decode returns nothing instead of reading a half-set page.
	dec.nvals, dec.totalCount, dec.currentIndex = 0, 0, 0
	if len(data) < pforHeaderSize {
		return fmt.Errorf("parquet: PFOR data too short for header: %d bytes", len(data))
	}
	packingMode, logVectorSize, byteWidth := data[0], data[1], data[2]
	numElements := int32(binary.LittleEndian.Uint32(data[3:7]))

	if !pforIsSupportedPackingMode(packingMode) {
		return fmt.Errorf("parquet: unsupported PFOR packing mode: %d", packingMode)
	}
	if int(byteWidth) != pforByteWidth[T]() {
		return fmt.Errorf("parquet: PFOR value byte width %d, want %d", byteWidth, pforByteWidth[T]())
	}
	if logVectorSize < pforMinLogVectorSize || logVectorSize > pforMaxLogVectorSize {
		return fmt.Errorf("parquet: invalid PFOR log vector size: %d, must be between %d and %d",
			logVectorSize, pforMinLogVectorSize, pforMaxLogVectorSize)
	}
	// A writer puts a page in packing mode 1 only if it can hold a vector in
	// FL_ORDER, so a page that names the mode for another type or vector size
	// was not written by one.
	if packingMode == pforPackingModeFastLanesDelta && !pforPageCanUseFastLanes[T](1<<logVectorSize) {
		return fmt.Errorf("parquet: PFOR FastLanes packing mode needs 4-byte values in vectors of %d",
			fastlanes.BlockSize)
	}
	if numElements < 0 {
		return fmt.Errorf("parquet: invalid PFOR element count: %d", numElements)
	}
	// nvals counts the page's nulls too, so a smaller element count is valid.
	if int64(numElements) > int64(nvals) {
		return fmt.Errorf("parquet: PFOR page claims %d values, but the page holds at most %d",
			numElements, nvals)
	}

	vectorSize := 1 << logVectorSize
	totalCount := int(numElements)
	numVectors := totalCount/vectorSize + min(totalCount%vectorSize, 1)
	offsetArraySize := numVectors * pforOffsetSize
	if len(data) < pforHeaderSize+offsetArraySize {
		return fmt.Errorf("parquet: PFOR data too short for offset array: need %d, have %d",
			pforHeaderSize+offsetArraySize, len(data))
	}
	body := data[pforHeaderSize:]
	offsets := slices.Grow(dec.vectorOffsets[:0], numVectors)[:numVectors]
	for i := range offsets {
		off := binary.LittleEndian.Uint32(body[i*pforOffsetSize:])
		switch {
		case i == 0 && int64(off) != int64(offsetArraySize):
			return fmt.Errorf("parquet: PFOR vector 0 offset %d, want %d (the offset array size)",
				off, offsetArraySize)
		case i > 0 && off <= offsets[i-1]:
			return fmt.Errorf("parquet: PFOR vector %d offset %d does not follow vector %d offset %d",
				i, off, i-1, offsets[i-1])
		case int64(off) >= int64(len(body)):
			return fmt.Errorf("parquet: PFOR vector %d offset %d is past the end of the %d-byte page body",
				i, off, len(body))
		}
		offsets[i] = off
	}

	dec.packingMode = packingMode
	dec.vectorSize = vectorSize
	dec.totalCount = totalCount
	dec.numVectors = numVectors
	dec.currentVectorIndex = -1
	dec.nvals = nvals
	dec.vectorOffsets = offsets
	dec.body = body
	dec.decodedValues = slices.Grow(dec.decodedValues[:0], vectorSize)[:vectorSize]
	return nil
}

func (dec *pforDecoder[T]) vectorLength(vectorIdx int) int {
	if vectorIdx < dec.numVectors-1 {
		return dec.vectorSize
	}
	if last := dec.totalCount % dec.vectorSize; last != 0 {
		return last
	}
	return dec.vectorSize
}

// decodeVector checks every size and position it reads, since the page may be
// corrupt.
func (dec *pforDecoder[T]) decodeVector(vectorIdx int, out []T) error {
	src := dec.body[dec.vectorOffsets[vectorIdx]:]
	if vectorIdx+1 < dec.numVectors {
		src = dec.body[dec.vectorOffsets[vectorIdx]:dec.vectorOffsets[vectorIdx+1]]
	}
	n := len(out)
	byteWidth := pforByteWidth[T]()
	if len(src) < pforInfoSize[T]() {
		return fmt.Errorf("parquet: PFOR vector %d info needs %d bytes, have %d",
			vectorIdx, pforInfoSize[T](), len(src))
	}
	frame := pforReadInt[T](src)
	width := int(src[byteWidth] & pforBitWidthMask)
	delta := src[byteWidth]&pforDeltaFlag != 0
	numExc := int(binary.LittleEndian.Uint16(src[byteWidth+1:]))
	if width > pforMaxBitWidth[T]() {
		return fmt.Errorf("parquet: PFOR bit width %d exceeds %d", width, pforMaxBitWidth[T]())
	}
	if numExc > n {
		return fmt.Errorf("parquet: PFOR vector %d has %d exceptions but only %d values",
			vectorIdx, numExc, n)
	}
	packedAt := pforInfoSize[T]()
	var start T
	if delta {
		if len(src) < packedAt+byteWidth {
			return fmt.Errorf("parquet: PFOR delta vector %d needs %d bytes of metadata, have %d",
				vectorIdx, packedAt+byteWidth, len(src))
		}
		start = pforReadInt[T](src[packedAt:])
		packedAt += byteWidth
	}
	useFLOrder := pforFastLanesApplies[T](dec.packingMode, delta, n)
	if useFLOrder {
		basesEnd := packedAt + pforStoredLaneBases*byteWidth
		if len(src) < basesEnd {
			return fmt.Errorf("parquet: PFOR FastLanes vector %d needs %d bytes of metadata, have %d",
				vectorIdx, basesEnd, len(src))
		}
		dec.laneBases = append(dec.laneBases[:0], start)
		for i := 0; i < pforStoredLaneBases; i++ {
			dec.laneBases = append(dec.laneBases, pforReadInt[T](src[packedAt+i*byteWidth:]))
		}
		packedAt = basesEnd
	}
	packedBytes := (n*width + 7) / 8
	positionsAt := packedAt + packedBytes
	valuesAt := positionsAt + numExc*pforPositionSize
	end := valuesAt + numExc*byteWidth
	if end > len(src) {
		return fmt.Errorf("parquet: PFOR vector %d needs %d bytes, have %d", vectorIdx, end, len(src))
	}

	if useFLOrder {
		return dec.decodeFastLanes(src[packedAt:positionsAt], src[positionsAt:valuesAt], src[valuesAt:end],
			out, width, frame)
	}
	if width == 0 {
		for i := range out {
			out[i] = frame
		}
	} else {
		dec.unpack(src[packedAt:positionsAt], out, width, frame)
	}

	positions := src[positionsAt:valuesAt]
	for i := 0; i < numExc; i++ {
		pos := int(binary.LittleEndian.Uint16(positions[i*pforPositionSize:]))
		if pos >= n {
			return fmt.Errorf("parquet: PFOR exception position %d is outside a vector of %d values", pos, n)
		}
		out[pos] = pforReadInt[T](src[valuesAt+i*byteWidth:])
	}

	// The sum comes after the patch, because an exception of a delta vector
	// is a difference: summing first would carry the placeholder zero into
	// every value after it.
	if delta {
		acc := start
		for i, d := range out {
			acc += d
			out[i] = acc
		}
	}
	return nil
}

// decodeFastLanes takes the fused path for a vector without exceptions. With
// exceptions it unpacks into a grid first, because they are patched between the
// unpack and the sums. A width-0 vector has nothing to unpack: every difference
// is the frame.
func (dec *pforDecoder[T]) decodeFastLanes(packed, positions, values []byte, out []T, width int, frame T) error {
	bases, result := pforAsUint32(dec.laneBases), pforAsUint32(out)
	if width > 0 {
		dec.packedWords = slices.Grow(dec.packedWords[:0], width*fastlanes.Lanes)[:width*fastlanes.Lanes]
		pforBytesToWords(dec.packedWords, packed)
		if len(positions) == 0 {
			fastlanes.FusedDecode(width, dec.packedWords, uint32(frame), bases, result)
			return nil
		}
	}
	dec.fastLanesGrid = slices.Grow(dec.fastLanesGrid[:0], fastlanes.BlockSize)[:fastlanes.BlockSize]
	grid := pforAsUint32(dec.fastLanesGrid)
	if width == 0 {
		for i := range grid {
			grid[i] = uint32(frame)
		}
	} else {
		fastlanes.UnpackBlock(width, dec.packedWords, grid, uint32(frame))
	}
	for i := 0; i < len(positions)/pforPositionSize; i++ {
		pos := int(binary.LittleEndian.Uint16(positions[i*pforPositionSize:]))
		if pos >= fastlanes.BlockSize {
			return fmt.Errorf("parquet: PFOR exception position %d is outside a vector of %d values",
				pos, fastlanes.BlockSize)
		}
		grid[pos] = binary.LittleEndian.Uint32(values[i*4:])
	}
	fastlanes.PrefixSumAndUntranspose(grid, bases, result)
	return nil
}

// pforBytesToWords requires len(src) >= 4*len(dst); the byte view of dst is
// exactly its words.
func pforBytesToWords(dst []uint32, src []byte) {
	if !endian.IsBigEndian {
		copy(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(dst))), len(dst)*4), src)
		return
	}
	for i := range dst {
		dst[i] = binary.LittleEndian.Uint32(src[i*4:])
	}
}

// unpack uses the platform's vectorized unpacker for INT32 columns, for every
// whole group of 32 values.
func (dec *pforDecoder[T]) unpack(packed []byte, out []T, width int, frame T) {
	done := 0
	if pforByteWidth[T]() == 4 {
		out32 := unsafe.Slice((*uint32)(unsafe.Pointer(unsafe.SliceData(out))), len(out))
		done = utils.Unpack32Vectorized(packed, out32, width)
		if frame != 0 {
			f := uint32(frame)
			for i := range out32[:done] {
				out32[i] += f
			}
		}
	}
	if done == len(out) {
		return
	}
	rest := len(out) - done
	dec.unpacked = slices.Grow(dec.unpacked[:0], rest)[:rest]
	// done is a multiple of 32 values, so the rest begins on a byte boundary.
	pforUnpackScalar(packed[done*width/8:], dec.unpacked, width)
	for i, r := range dec.unpacked {
		out[done+i] = T(r) + frame
	}
}

func (dec *pforDecoder[T]) Decode(out []T) (int, error) {
	toRead := min(len(out), dec.nvals)
	read := 0
	for read < toRead && dec.currentIndex < dec.totalCount {
		vectorIdx := dec.currentIndex / dec.vectorSize
		vectorLen := dec.vectorLength(vectorIdx)
		if dec.currentIndex%dec.vectorSize == 0 && toRead-read >= vectorLen {
			if err := dec.decodeVector(vectorIdx, out[read:read+vectorLen]); err != nil {
				dec.nvals -= read
				return read, err
			}
			read += vectorLen
			dec.currentIndex += vectorLen
			continue
		}
		if vectorIdx != dec.currentVectorIndex {
			if err := dec.decodeVector(vectorIdx, dec.decodedValues[:vectorLen]); err != nil {
				dec.nvals -= read
				return read, err
			}
			dec.currentVectorIndex = vectorIdx
		}
		n := copy(out[read:toRead], dec.decodedValues[dec.currentIndex%dec.vectorSize:vectorLen])
		read += n
		dec.currentIndex += n
	}

	dec.nvals -= read
	if read < toRead {
		// The page header and the PFOR header disagree about how many values
		// the page holds. Report it rather than return a short batch silently.
		return read, fmt.Errorf("parquet: PFOR page holds %d values, %d more were requested",
			dec.totalCount, toRead-read)
	}
	return read, nil
}

func (dec *pforDecoder[T]) DecodeSpaced(out []T, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	toRead := len(out) - nullCount
	valuesRead, err := dec.Decode(out[:toRead])
	if err != nil {
		return valuesRead, err
	}
	if valuesRead != toRead {
		return valuesRead, errors.New("parquet: number of values / definition levels read did not match")
	}
	return spacedExpand(out, nullCount, validBits, validBitsOffset), nil
}

func (dec *pforDecoder[T]) Discard(n int) (int, error) {
	if n < 0 {
		return 0, fmt.Errorf("parquet: cannot discard %d PFOR values", n)
	}
	n = min(n, dec.nvals)
	skipped := min(n, max(dec.totalCount-dec.currentIndex, 0))
	dec.nvals -= skipped
	dec.currentIndex += skipped
	if skipped < n {
		return skipped, fmt.Errorf("parquet: PFOR page holds %d values, %d more were requested",
			dec.totalCount, n-skipped)
	}
	return skipped, nil
}

type (
	PFORInt32Encoder = pforEncoder[int32]
	PFORInt64Encoder = pforEncoder[int64]
	PFORInt32Decoder = pforDecoder[int32]
	PFORInt64Decoder = pforDecoder[int64]
)

// PFOREncoder lets a column writer configure either PFOR encoder.
type PFOREncoder interface {
	SetDeltaMode(mode parquet.PFORDeltaMode) error
}

var (
	_ PFOREncoder = (*PFORInt32Encoder)(nil)
	_ PFOREncoder = (*PFORInt64Encoder)(nil)
)
