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
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding/streaming"
)

// PlainFixedLenByteArrayDecoder is a plain encoding decoder for Fixed Length Byte Arrays
type PlainFixedLenByteArrayDecoder struct {
	decoder

	// src drives the streaming path (PageStreamingEnabled) when non-nil.
	src streaming.ValueBuffer
}

// Type returns the physical type this decoder operates on, FixedLength Byte Arrays
func (PlainFixedLenByteArrayDecoder) Type() parquet.Type {
	return parquet.Types.FixedLenByteArray
}

func (pflba *PlainFixedLenByteArrayDecoder) SetSource(nvals int, src streaming.ValueBuffer) {
	pflba.src, pflba.nvals = src, nvals
}

func (pflba *PlainFixedLenByteArrayDecoder) SetData(nvals int, data []byte) error {
	pflba.src = nil
	return pflba.decoder.SetData(nvals, data)
}

// decodeStreaming aliases each value in the buffer; see the byte-array decoder for the
// Recycle/alias lifetime.
func (pflba *PlainFixedLenByteArrayDecoder) decodeStreaming(out []parquet.FixedLenByteArray) (int, error) {
	pflba.src.Recycle()
	max := utils.Min(len(out), pflba.nvals)
	w := pflba.typeLen
	for i := 0; i < max; i++ {
		val, err := pflba.src.Fill(w)
		if err != nil {
			return i, errors.New("parquet: eof exception")
		}
		out[i] = val[:w:w]
		pflba.src.Advance(w)
	}
	pflba.nvals -= max
	return max, nil
}

func (pflba *PlainFixedLenByteArrayDecoder) discardStreaming(n int) (int, error) {
	n = min(n, pflba.nvals)
	pflba.src.Recycle()
	if err := pflba.src.Skip(n * pflba.typeLen); err != nil {
		return 0, errors.New("parquet: eof exception")
	}
	pflba.nvals -= n
	return n, nil
}

func (pflba *PlainFixedLenByteArrayDecoder) Discard(n int) (int, error) {
	if pflba.src != nil {
		return pflba.discardStreaming(n)
	}
	n = min(n, pflba.nvals)
	numBytesNeeded := n * pflba.typeLen
	if numBytesNeeded > len(pflba.data) || numBytesNeeded > math.MaxInt32 {
		return 0, errors.New("parquet: eof exception")
	}

	pflba.data = pflba.data[numBytesNeeded:]
	pflba.nvals -= n
	return n, nil
}

// Decode populates out with fixed length byte array values until either there are no more
// values to decode or the length of out has been filled. Then returns the total number of values
// that were decoded.
func (pflba *PlainFixedLenByteArrayDecoder) Decode(out []parquet.FixedLenByteArray) (int, error) {
	if pflba.src != nil {
		return pflba.decodeStreaming(out)
	}

	max := utils.Min(len(out), pflba.nvals)
	numBytesNeeded := max * pflba.typeLen
	if numBytesNeeded > len(pflba.data) || numBytesNeeded > math.MaxInt32 {
		return 0, errors.New("parquet: eof exception")
	}

	for idx := range out[:max] {
		out[idx] = pflba.data[:pflba.typeLen]
		pflba.data = pflba.data[pflba.typeLen:]
	}

	pflba.nvals -= max
	return max, nil
}

// DecodeSpaced does the same as Decode but spaces out the resulting slice according to the bitmap leaving space for null values
func (pflba *PlainFixedLenByteArrayDecoder) DecodeSpaced(out []parquet.FixedLenByteArray, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	toRead := len(out) - nullCount
	valuesRead, err := pflba.Decode(out[:toRead])
	if err != nil {
		return valuesRead, err
	}
	if valuesRead != toRead {
		return valuesRead, errors.New("parquet: number of values / definitions levels read did not match")
	}

	// Keep every output slot independent because a later decoder may write through
	// these slices when this buffer is reused across pages.
	return spacedExpandSwap(out, nullCount, validBits, validBitsOffset), nil
}

func validateFLBABytesOut(out []byte, length, width int) error {
	if length < 0 {
		return errors.New("parquet: negative decode length")
	}
	if width <= 0 {
		return errors.New("parquet: invalid fixed length byte array width")
	}
	if length > 0 && length > len(out)/width {
		return errors.New("parquet: output buffer too small")
	}
	return nil
}

func (d *decoder) prepareFLBABytes(out []byte, length int) (n, w int, err error) {
	w = d.typeLen
	n = min(length, d.nvals)
	if err = validateFLBABytesOut(out, n, w); err != nil {
		return 0, 0, err
	}
	return n, w, nil
}

func validateSpacedBitmap(validBits []byte, validBitsOffset int64, length int) error {
	if validBitsOffset < 0 {
		return errors.New("parquet: negative validBitsOffset")
	}
	if length == 0 {
		return nil
	}
	if validBitsOffset > int64(math.MaxInt)-7 || int64(length) > int64(math.MaxInt)-7-validBitsOffset {
		return errors.New("parquet: validBitsOffset overflow")
	}
	if int64(len(validBits)) < bitutil.BytesForBits(validBitsOffset+int64(length)) {
		return errors.New("parquet: validBits buffer too small")
	}
	return nil
}

func validateSpacedFLBA(out []byte, length, nullCount, width int, validBits []byte, validBitsOffset int64) (nonNull int, err error) {
	if length < 0 || nullCount < 0 || nullCount > length {
		return 0, errors.New("parquet: invalid null count for spaced decode")
	}
	if err = validateFLBABytesOut(out, length, width); err != nil {
		return 0, err
	}
	if err = validateSpacedBitmap(validBits, validBitsOffset, length); err != nil {
		return 0, err
	}
	nonNull = length - nullCount
	if length > 0 && bitutil.CountSetBits(validBits, int(validBitsOffset), length) != nonNull {
		return 0, errors.New("parquet: number of values / definition levels read did not match")
	}
	return nonNull, nil
}

func copySpacedFLBARuns(dst, src []byte, width, length int, validBits []byte, validBitsOffset int64) {
	srcOff, dstOff := 0, 0
	rdr := bitutils.NewBitRunReader(validBits, validBitsOffset, int64(length))
	for {
		run := rdr.NextRun()
		if run.Len == 0 {
			break
		}
		runBytes := int(run.Len) * width
		if !run.Set {
			clear(dst[dstOff : dstOff+runBytes])
			dstOff += runBytes
			continue
		}
		copy(dst[dstOff:dstOff+runBytes], src[srcOff:srcOff+runBytes])
		srcOff += runBytes
		dstOff += runBytes
	}
}

func decodeSpacedFLBABytes(dec FixedLenByteArrayBytesDecoder, width int, out []byte, length, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	nonNull, err := validateSpacedFLBA(out, length, nullCount, width, validBits, validBitsOffset)
	if err != nil || length == 0 {
		return 0, err
	}
	if nonNull == 0 {
		clear(out[:length*width])
		return length, nil
	}

	src := out[nullCount*width : length*width]
	valuesRead, err := dec.DecodeBytes(src, nonNull)
	if err != nil {
		return valuesRead, err
	}
	if valuesRead != nonNull {
		return valuesRead, errors.New("parquet: number of values / definition levels read did not match")
	}
	if nullCount > 0 {
		copySpacedFLBARuns(out, src, width, length, validBits, validBitsOffset)
	}
	return length, nil
}

func (pflba *PlainFixedLenByteArrayDecoder) decodeBytesStreaming(out []byte, n, w int) (int, error) {
	pflba.src.Recycle()
	if n == 0 {
		return 0, nil
	}

	written := 0
	for written < n {
		if written > 0 {
			pflba.src.Recycle()
		}
		avail, err := pflba.src.Fill(w)
		if err != nil {
			pflba.nvals -= written
			return written, errors.New("parquet: eof exception")
		}
		take := min(n-written, len(avail)/w)
		numBytes := take * w
		copy(out[written*w:written*w+numBytes], avail[:numBytes])
		pflba.src.Advance(numBytes)
		written += take
	}
	pflba.nvals -= written
	return written, nil
}

func (pflba *PlainFixedLenByteArrayDecoder) DecodeBytes(out []byte, length int) (int, error) {
	n, w, err := pflba.prepareFLBABytes(out, length)
	if err != nil {
		return 0, err
	}
	if pflba.src != nil {
		return pflba.decodeBytesStreaming(out, n, w)
	}
	if n == 0 {
		return 0, nil
	}

	numBytes := n * w
	if numBytes > len(pflba.data) || numBytes > math.MaxInt32 {
		return 0, errors.New("parquet: eof exception")
	}
	copy(out[:numBytes], pflba.data[:numBytes])
	pflba.data = pflba.data[numBytes:]
	pflba.nvals -= n
	return n, nil
}

func (pflba *PlainFixedLenByteArrayDecoder) DecodeSpacedBytes(out []byte, length, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	if pflba.src != nil || length <= 0 || nullCount <= 0 || nullCount >= length {
		return decodeSpacedFLBABytes(pflba, pflba.typeLen, out, length, nullCount, validBits, validBitsOffset)
	}

	w := pflba.typeLen
	nonNull, err := validateSpacedFLBA(out, length, nullCount, w, validBits, validBitsOffset)
	if err != nil {
		return 0, err
	}
	if nonNull > pflba.nvals {
		return 0, errors.New("parquet: number of values / definition levels read did not match")
	}
	numBytesNeeded := nonNull * w
	if numBytesNeeded > len(pflba.data) || numBytesNeeded > math.MaxInt32 {
		return 0, errors.New("parquet: eof exception")
	}

	copySpacedFLBARuns(out, pflba.data[:numBytesNeeded], w, length, validBits, validBitsOffset)
	pflba.data = pflba.data[numBytesNeeded:]
	pflba.nvals -= nonNull
	return length, nil
}

func (d *DictFixedLenByteArrayDecoder) decodeDictIndexBatch(dict *dictConverter[parquet.FixedLenByteArray], batch int, indices []uint64) (int, error) {
	n, err := d.decodeValidatedIndexBatch(dict, indices[:batch], errDictEOF)
	if err != nil {
		d.err = err
		return 0, err
	}
	if d.dictValidatedLen < len(dict.dict) {
		for _, entry := range dict.dict[d.dictValidatedLen:] {
			if len(entry) != d.typeLen {
				d.err = fmt.Errorf("parquet: dictionary entry length %d does not match FLBA width %d", len(entry), d.typeLen)
				return 0, d.err
			}
		}
		d.dictValidatedLen = len(dict.dict)
	}
	return n, nil
}

func copyFLBADictBatch(dst []byte, dict []parquet.FixedLenByteArray, indices []uint64, width int) {
	switch width {
	case 16:
		off := 0
		for _, index := range indices {
			copy(dst[off:off+16], dict[index][:16])
			off += 16
		}
	case 8:
		off := 0
		for _, index := range indices {
			copy(dst[off:off+8], dict[index][:8])
			off += 8
		}
	case 4:
		off := 0
		for _, index := range indices {
			copy(dst[off:off+4], dict[index][:4])
			off += 4
		}
	case 2:
		off := 0
		for _, index := range indices {
			copy(dst[off:off+2], dict[index][:2])
			off += 2
		}
	default:
		off := 0
		for _, index := range indices {
			copy(dst[off:off+width], dict[index])
			off += width
		}
	}
}

func (d *DictFixedLenByteArrayDecoder) DecodeBytes(out []byte, length int) (int, error) {
	if d.err != nil {
		return 0, d.err
	}
	n, w, err := d.prepareFLBABytes(out, length)
	if err != nil || n == 0 {
		return 0, err
	}

	dict := d.dictValueDecoder.(*dictConverter[parquet.FixedLenByteArray])
	indices := d.ensureIdxScratch(dictBatchSize)
	written := 0
	for written < n {
		batch := min(n-written, len(indices))
		got, err := d.decodeDictIndexBatch(dict, batch, indices)
		if err != nil {
			return written, err
		}
		copyFLBADictBatch(out[written*w:(written+got)*w], dict.dict, indices[:got], w)
		written += got
	}
	return written, nil
}

func (d *DictFixedLenByteArrayDecoder) DecodeSpacedBytes(out []byte, length, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	if d.err != nil {
		return 0, d.err
	}
	if length <= 0 || nullCount <= 0 || nullCount >= length {
		if length > 0 && nullCount == 0 && length > d.nvals {
			return 0, errDictEOF
		}
		return decodeSpacedFLBABytes(d, d.typeLen, out, length, nullCount, validBits, validBitsOffset)
	}

	w := d.typeLen
	nonNull, err := validateSpacedFLBA(out, length, nullCount, w, validBits, validBitsOffset)
	if err != nil {
		return 0, err
	}
	if nonNull > d.nvals {
		return 0, errDictEOF
	}

	dict := d.dictValueDecoder.(*dictConverter[parquet.FixedLenByteArray])
	indices := d.ensureIdxScratch(dictBatchSize)
	remNonNull, bufPos, bufLen, dstOff := nonNull, 0, 0, 0
	rdr := bitutils.NewBitRunReader(validBits, validBitsOffset, int64(length))
	for {
		run := rdr.NextRun()
		if run.Len == 0 {
			break
		}
		if !run.Set {
			runBytes := int(run.Len) * w
			clear(out[dstOff : dstOff+runBytes])
			dstOff += runBytes
			continue
		}
		for rem := int(run.Len); rem > 0; {
			if bufPos == bufLen {
				got, err := d.decodeDictIndexBatch(dict, min(remNonNull, len(indices)), indices)
				if err != nil {
					return 0, err
				}
				bufPos, bufLen = 0, got
				remNonNull -= got
			}
			take := min(rem, bufLen-bufPos)
			copyFLBADictBatch(out[dstOff:dstOff+take*w], dict.dict, indices[bufPos:bufPos+take], w)
			bufPos += take
			dstOff += take * w
			rem -= take
		}
	}
	return length, nil
}

// ByteStreamSplitFixedLenByteArrayDecoder is a decoder for BYTE_STREAM_SPLIT-encoded
// bytes representing FixedLenByteArray values
type ByteStreamSplitFixedLenByteArrayDecoder struct {
	decoder
	stride int

	// storage is the most recent block this decoder allocated for output values.
	// Decode may only write through an output slice backed by this block; see owns.
	storage []byte
}

func (dec *ByteStreamSplitFixedLenByteArrayDecoder) Type() parquet.Type {
	return parquet.Types.FixedLenByteArray
}

func (dec *ByteStreamSplitFixedLenByteArrayDecoder) SetData(nvals int, data []byte) error {
	encodedNvals, err := validateByteStreamSplitPageData(dec.typeLen, nvals, data)
	if err != nil {
		return err
	}
	if dec.descr != nil && dec.descr.MaxDefinitionLevel() == 0 && encodedNvals != nvals {
		return fmt.Errorf("BYTE_STREAM_SPLIT data contains %d values, expected %d", encodedNvals, nvals)
	}

	dec.stride = encodedNvals
	return dec.decoder.SetData(encodedNvals, data)
}

func (dec *ByteStreamSplitFixedLenByteArrayDecoder) Discard(n int) (int, error) {
	n = min(n, dec.nvals)
	numBytesNeeded := n * dec.typeLen
	if numBytesNeeded > len(dec.data) || numBytesNeeded > math.MaxInt32 {
		return 0, errors.New("parquet: eof exception")
	}

	dec.nvals -= n
	dec.data = dec.data[n:]
	return n, nil
}

func (dec *ByteStreamSplitFixedLenByteArrayDecoder) Decode(out []parquet.FixedLenByteArray) (int, error) {
	toRead := min(len(out), dec.nvals)
	numBytesNeeded := toRead * dec.typeLen
	if numBytesNeeded > len(dec.data) || numBytesNeeded > math.MaxInt32 {
		return 0, errors.New("parquet: eof exception")
	}

	out = out[:toRead]
	if storage := dec.prepareOutput(out); storage != nil {
		decodeByteStreamSplitBytes(dec.data, toRead, dec.stride, dec.typeLen, storage)
	} else {
		switch dec.typeLen {
		case 2:
			decodeByteStreamSplitBatchFLBAWidth2(dec.data, toRead, dec.stride, out)
		case 4:
			decodeByteStreamSplitBatchFLBAWidth4(dec.data, toRead, dec.stride, out)
		case 8:
			decodeByteStreamSplitBatchFLBAWidth8(dec.data, toRead, dec.stride, out)
		default:
			decodeByteStreamSplitBatchFLBA(dec.data, toRead, dec.stride, dec.typeLen, out)
		}
	}

	dec.nvals -= toRead
	dec.data = dec.data[toRead:]
	return toRead, nil
}

// owns reports whether every entry of out is backed by the block this decoder most
// recently allocated, and so may be written through.
//
// The check matters because this decoder decodes in place: it writes bytes through the
// slice headers the caller hands it. Reusing a header whose memory belongs to something
// else corrupts that memory. Two earlier decoders leave such headers in a shared value
// buffer, neither of which requires nulls to do so:
//
//   - RLE_DICTIONARY assigns dict[idx] into every slot holding that index, so repeated
//     indices leave several slots aliasing one dictionary-backed slice. Writing through
//     them clobbers a decoded value and corrupts the dictionary itself.
//   - PLAIN slices the page buffer directly, so every slot points into that page's data.
//
// Capacity alone cannot distinguish these from our own storage, so we compare against
// the bounds of the block we allocated.
func (dec *ByteStreamSplitFixedLenByteArrayDecoder) owns(out []parquet.FixedLenByteArray) bool {
	if len(dec.storage) == 0 {
		return false
	}

	base := uintptr(unsafe.Pointer(unsafe.SliceData(dec.storage)))
	end := base + uintptr(len(dec.storage))
	for idx := range out {
		if cap(out[idx]) < dec.typeLen {
			return false
		}
		p := uintptr(unsafe.Pointer(unsafe.SliceData(out[idx])))
		if p < base || p+uintptr(dec.typeLen) > end {
			return false
		}
	}
	return true
}

// prepareOutput points every entry of out at storage this decoder owns, so that decoding
// in place cannot write through into memory belonging to a previous page's decoder.
//
// When out already sits entirely within our own block the headers are reused as-is and
// nothing is allocated, which keeps repeated decodes into the same buffer allocation
// free. Otherwise a single block is allocated for the whole window. Earlier windows keep
// pointing at the blocks they were given, so callers that decode into successive windows
// of one buffer (as the record reader does) keep their previously decoded values.
func (dec *ByteStreamSplitFixedLenByteArrayDecoder) prepareOutput(out []parquet.FixedLenByteArray) []byte {
	if dec.owns(out) {
		for idx := range out {
			out[idx] = out[idx][:dec.typeLen]
		}
		return nil
	}

	storage := make([]byte, len(out)*dec.typeLen)
	dec.storage = storage
	rem := storage
	for idx := range out {
		out[idx] = rem[:dec.typeLen:dec.typeLen]
		rem = rem[dec.typeLen:]
	}
	return storage
}

func (dec *ByteStreamSplitFixedLenByteArrayDecoder) DecodeSpaced(out []parquet.FixedLenByteArray, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	toRead := len(out) - nullCount

	// Back every slot, the null slots included, before decoding. The expansion below
	// permutes headers across the whole window, so preparing only the decoded prefix
	// would let headers we do not own migrate into it and force the next page to
	// reallocate. Preparing the window once keeps repeated decodes allocation free.
	dec.prepareOutput(out)

	valuesRead, err := dec.Decode(out[:toRead])
	if err != nil {
		return valuesRead, err
	}
	if valuesRead != toRead {
		return valuesRead, errors.New("parquet: number of values / definitions levels read did not match")
	}

	// This decoder writes through the caller's slices, so it must not leave aliased
	// headers behind for the next page; see spacedExpandSwap.
	return spacedExpandSwap(out, nullCount, validBits, validBitsOffset), nil
}

func (dec *ByteStreamSplitFixedLenByteArrayDecoder) DecodeBytes(out []byte, length int) (int, error) {
	toRead, w, err := dec.prepareFLBABytes(out, length)
	if err != nil || toRead == 0 {
		return 0, err
	}
	numBytesNeeded := toRead * w
	if numBytesNeeded > len(dec.data) || numBytesNeeded > math.MaxInt32 || (w-1)*dec.stride+toRead > len(dec.data) {
		return 0, errors.New("parquet: eof exception")
	}

	decodeByteStreamSplitBytes(dec.data, toRead, dec.stride, w, out[:numBytesNeeded])
	dec.nvals -= toRead
	dec.data = dec.data[toRead:]
	return toRead, nil
}

func (dec *ByteStreamSplitFixedLenByteArrayDecoder) DecodeSpacedBytes(out []byte, length, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	return decodeSpacedFLBABytes(dec, dec.typeLen, out, length, nullCount, validBits, validBitsOffset)
}
