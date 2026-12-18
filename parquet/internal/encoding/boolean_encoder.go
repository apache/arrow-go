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

import (
	"encoding/binary"
	"math/bits"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
)

const (
	boolBufSize = 1024
	boolsInBuf  = boolBufSize * 8
)

// PlainBooleanEncoder encodes bools as a bitmap as per the Plain Encoding
type PlainBooleanEncoder struct {
	encoder
	bitsBuffer    []byte
	bitPos        int
	spacedScratch []bool
}

// Type for the PlainBooleanEncoder is parquet.Types.Boolean
func (PlainBooleanEncoder) Type() parquet.Type {
	return parquet.Types.Boolean
}

// Put encodes the contents of in into the underlying data buffer.
func (enc *PlainBooleanEncoder) Put(in []bool) {
	enc.initBitsBuffer()
	for len(in) > 0 {
		enc.flushFullBuffer()
		bw := bitutil.NewBitmapWriter(enc.bitsBuffer, enc.bitPos, boolsInBuf-enc.bitPos)
		n := bw.AppendBools(in)
		bw.Finish()
		enc.bitPos += n
		in = in[n:]
	}
}

func (enc *PlainBooleanEncoder) initBitsBuffer() {
	if enc.bitsBuffer == nil {
		enc.bitsBuffer = make([]byte, boolBufSize)
	}
}

func (enc *PlainBooleanEncoder) flushFullBuffer() {
	if enc.bitPos == boolsInBuf {
		enc.append(enc.bitsBuffer)
		enc.bitPos = 0
	}
}

// PutBitmap encodes boolean values directly from a bitmap without converting to []bool.
// This avoids the 8x memory overhead of bool slices.
func (enc *PlainBooleanEncoder) PutBitmap(bitmap []byte, offset int64, length int64) {
	enc.initBitsBuffer()
	for length > 0 {
		enc.flushFullBuffer()
		n := min(int64(boolsInBuf-enc.bitPos), length)
		bitutil.CopyBitmap(bitmap[offset>>3:], int(offset&7), int(n), enc.bitsBuffer, enc.bitPos)
		enc.bitPos += int(n)
		offset += n
		length -= n
	}
}

func loadWord64(buf []byte, byteOff int, bitShift uint) uint64 {
	w := binary.LittleEndian.Uint64(buf[byteOff:])
	if bitShift == 0 {
		return w
	}
	return (w >> bitShift) | (uint64(buf[byteOff+8]) << (64 - bitShift))
}

func loadBits64Tail(buf []byte, byteOff int, bitShift, n uint) uint64 {
	var tmp [9]byte
	nBytes := int((bitShift + n + 7) / 8)
	_ = buf[byteOff+nBytes-1]
	copy(tmp[:nBytes], buf[byteOff:])
	return loadWord64(tmp[:], 0, bitShift) & ((uint64(1) << n) - 1)
}

// PutSpaced will use the validBits bitmap to determine which values are nulls
// and can be left out from the slice, and the encoded without those nulls.
func (enc *PlainBooleanEncoder) PutSpaced(in []bool, validBits []byte, validBitsOffset int64) {
	if cap(enc.spacedScratch) < len(in) {
		enc.spacedScratch = make([]bool, len(in))
	} else {
		enc.spacedScratch = enc.spacedScratch[:len(in)]
	}
	nvalid := spacedCompress(in, enc.spacedScratch, validBits, validBitsOffset)
	enc.Put(enc.spacedScratch[:nvalid])
}

// PutSpacedBitmap encodes boolean values directly from a bitmap with validity information,
// without converting to []bool. This avoids the 8x memory overhead of bool slices.
func (enc *PlainBooleanEncoder) PutSpacedBitmap(bitmap []byte, bitmapOffset int64, numValues int64, validBits []byte, validBitsOffset int64) int64 {
	if numValues <= 0 {
		return 0
	}
	enc.initBitsBuffer()
	enc.flushFullBuffer()

	dstByte := (enc.bitPos / 64) * 8
	accBits := uint(enc.bitPos % 64)
	var acc uint64
	if accBits > 0 {
		acc = binary.LittleEndian.Uint64(enc.bitsBuffer[dstByte:]) & ((uint64(1) << accBits) - 1)
	}

	vByte := int(validBitsOffset >> 3)
	vShift := uint(validBitsOffset & 7)
	bByte := int(bitmapOffset >> 3)
	bShift := uint(bitmapOffset & 7)

	var numValid int64
	remaining := numValues

	for remaining > 0 {
		var m, d uint64
		if remaining >= 64 {
			m = loadWord64(validBits, vByte, vShift)
			if m != 0 {
				d = loadWord64(bitmap, bByte, bShift)
			}
			vByte += 8
			bByte += 8
			remaining -= 64
		} else {
			n := uint(remaining)
			m = loadBits64Tail(validBits, vByte, vShift, n)
			if m != 0 {
				d = loadBits64Tail(bitmap, bByte, bShift, n)
			}
			remaining = 0
		}
		if m == 0 {
			continue
		}
		if m == ^uint64(0) {
			numValid += 64
			acc |= d << accBits
			binary.LittleEndian.PutUint64(enc.bitsBuffer[dstByte:], acc)
			dstByte += 8
			if dstByte == boolBufSize {
				enc.append(enc.bitsBuffer)
				dstByte = 0
			}
			if accBits > 0 {
				acc = d >> (64 - accBits)
			} else {
				acc = 0
			}
			continue
		}

		numValid += int64(bits.OnesCount64(m))
		for m != 0 {
			tz := uint(bits.TrailingZeros64(m))
			m >>= tz
			d >>= tz
			run := uint(bits.TrailingZeros64(^m))
			val := d & ((uint64(1) << run) - 1)
			acc |= val << accBits
			accBits += run
			if accBits >= 64 {
				binary.LittleEndian.PutUint64(enc.bitsBuffer[dstByte:], acc)
				dstByte += 8
				if dstByte == boolBufSize {
					enc.append(enc.bitsBuffer)
					dstByte = 0
				}
				accBits -= 64
				acc = val >> (run - accBits)
			}
			m >>= run
			d >>= run
		}
	}

	if accBits > 0 {
		binary.LittleEndian.PutUint64(enc.bitsBuffer[dstByte:], acc)
	}
	enc.bitPos = dstByte*8 + int(accBits)
	return numValid
}

// EstimatedDataEncodedSize returns the current number of bytes that have
// been buffered so far
func (enc *PlainBooleanEncoder) EstimatedDataEncodedSize() int64 {
	return int64(enc.sink.Len()) + bitutil.BytesForBits(int64(enc.bitPos))
}

// FlushValues returns the buffered data, the responsibility is on the caller
// to release the buffer memory
func (enc *PlainBooleanEncoder) FlushValues() (Buffer, error) {
	if enc.bitPos > 0 {
		nbits := int64(enc.bitPos)
		nbytes := bitutil.BytesForBits(nbits)
		// Clear the bits after the last value: the buffer is reused across pages,
		// so stale bits would make identical values encode to different bytes.
		bitutil.SetBitsTo(enc.bitsBuffer, nbits, nbytes*8-nbits, false)
		enc.append(enc.bitsBuffer[:nbytes])
		enc.bitPos = 0
	}

	return enc.sink.Finish(), nil
}

func (enc *PlainBooleanEncoder) Reset() {
	enc.encoder.Reset()
	enc.bitPos = 0
}

const rleLengthInBytes = 4

type RleBooleanEncoder struct {
	encoder

	bufferedValues []bool
	spacedScratch  []bool
}

func (RleBooleanEncoder) Type() parquet.Type {
	return parquet.Types.Boolean
}

func (enc *RleBooleanEncoder) Put(in []bool) {
	enc.bufferedValues = append(enc.bufferedValues, in...)
}

func (enc *RleBooleanEncoder) PutSpaced(in []bool, validBits []byte, validBitsOffset int64) {
	if cap(enc.spacedScratch) < len(in) {
		enc.spacedScratch = make([]bool, len(in))
	} else {
		enc.spacedScratch = enc.spacedScratch[:len(in)]
	}
	nvalid := spacedCompress(in, enc.spacedScratch, validBits, validBitsOffset)
	enc.Put(enc.spacedScratch[:nvalid])
}

// PutSpacedBitmap encodes boolean values from a bitmap with validity information.
// Note: RleBooleanEncoder buffers values as []bool for RLE encoding at flush time,
// so we extract valid bits to []bool. This is still better than the caller doing
// the full bitmap-to-[]bool conversion for all values.
func (enc *RleBooleanEncoder) PutSpacedBitmap(bitmap []byte, bitmapOffset int64, numValues int64, validBits []byte, validBitsOffset int64) int64 {
	if numValues == 0 {
		return 0
	}

	// Count valid values
	numValid := int64(bitutil.CountSetBits(validBits, int(validBitsOffset), int(numValues)))
	if numValid == 0 {
		return 0
	}

	// Extract valid bits to []bool for buffering
	// Use SetBitRunReader to efficiently iterate over valid values
	nvalid := int(numValid)
	if cap(enc.spacedScratch) < nvalid {
		enc.spacedScratch = make([]bool, nvalid)
	} else {
		enc.spacedScratch = enc.spacedScratch[:nvalid]
	}
	idx := 0

	reader := bitutils.NewSetBitRunReader(validBits, validBitsOffset, numValues)
	for {
		run := reader.NextRun()
		if run.Length == 0 {
			break
		}

		// Convert this run of bits to bools
		for i := int64(0); i < run.Length; i++ {
			enc.spacedScratch[idx] = bitutil.BitIsSet(bitmap, int(bitmapOffset+run.Pos+i))
			idx++
		}
	}

	enc.Put(enc.spacedScratch[:idx])
	return numValid
}

func (enc *RleBooleanEncoder) EstimatedDataEncodedSize() int64 {
	return rleLengthInBytes + int64(enc.maxRleBufferSize())
}

func (enc *RleBooleanEncoder) maxRleBufferSize() int {
	return utils.MaxRLEBufferSize(1, len(enc.bufferedValues)) +
		utils.MinRLEBufferSize(1)
}

func (enc *RleBooleanEncoder) FlushValues() (Buffer, error) {
	rleBufferSizeMax := enc.maxRleBufferSize()
	enc.sink.SetOffset(rleLengthInBytes)
	enc.sink.Reserve(rleBufferSizeMax)

	rleEncoder := utils.NewRleEncoder(enc.sink, 1)
	for _, v := range enc.bufferedValues {
		if v {
			rleEncoder.Put(1)
		} else {
			rleEncoder.Put(0)
		}
	}
	n := rleEncoder.Flush()
	debug.Assert(n <= rleBufferSizeMax, "num encoded bytes larger than expected max")
	buf := enc.sink.Finish()
	binary.LittleEndian.PutUint32(buf.Bytes(), uint32(n))
	enc.bufferedValues = enc.bufferedValues[:0]

	return buf, nil
}

func (enc *RleBooleanEncoder) Reset() {
	enc.encoder.Reset()
	enc.bufferedValues = enc.bufferedValues[:0]
}
