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

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
)

// DeltaLengthByteArrayEncoder encodes data using by taking all of the byte array lengths
// and encoding them in front using delta encoding, followed by all of the binary data
// concatenated back to back. The expected savings is from the cost of encoding the lengths
// and possibly better compression in the data which will no longer be interleaved with the lengths.
//
// This encoding is always preferred over PLAIN for byte array columns where possible.
//
// For example, if the data was "Hello", "World", "Foobar", "ABCDEF" the encoded data would be:
// DeltaEncoding(5, 5, 6, 6) "HelloWorldFoobarABCDEF"
type DeltaLengthByteArrayEncoder struct {
	encoder

	lengthEncoder *DeltaBitPackInt32Encoder
	lengths       [deltaByteArrayBatchSize]int32
	spacedScratch []parquet.ByteArray
}

// Put writes the provided slice of byte arrays to the encoder
func (enc *DeltaLengthByteArrayEncoder) Put(in []parquet.ByteArray) {
	totalLen := 0
	for i := 0; i < len(in); i += deltaByteArrayBatchSize {
		batchSize := min(deltaByteArrayBatchSize, len(in)-i)
		for j, val := range in[i : i+batchSize] {
			enc.lengths[j] = int32(val.Len())
			totalLen += val.Len()
		}
		enc.lengthEncoder.Put(enc.lengths[:batchSize])
	}
	enc.sink.Reserve(totalLen)
	for _, val := range in {
		enc.sink.UnsafeWrite(val)
	}
}

// PutSpaced is like Put, but the data is spaced out according to the bitmap provided and is compressed
// accordingly before it is written to drop the null data from the write.
func (enc *DeltaLengthByteArrayEncoder) PutSpaced(in []parquet.ByteArray, validBits []byte, validBitsOffset int64) {
	if validBits != nil {
		if cap(enc.spacedScratch) < len(in) {
			enc.spacedScratch = make([]parquet.ByteArray, len(in))
		} else {
			enc.spacedScratch = enc.spacedScratch[:len(in)]
		}
		nvalid := spacedCompress(in, enc.spacedScratch, validBits, validBitsOffset)
		enc.Put(enc.spacedScratch[:nvalid])
		clear(enc.spacedScratch)
	} else {
		enc.Put(in)
	}
}

// Type returns the underlying type which is handled by this encoder, ByteArrays only.
func (*DeltaLengthByteArrayEncoder) Type() parquet.Type {
	return parquet.Types.ByteArray
}

// FlushValues flushes any remaining data and returns the final encoded buffer of data
// or returns nil and any error encountered.
func (enc *DeltaLengthByteArrayEncoder) FlushValues() (Buffer, error) {
	ret, err := enc.lengthEncoder.FlushValues()
	if err != nil {
		return nil, err
	}
	defer ret.Release()

	data := enc.sink.Finish()
	defer data.Release()

	output := bufferPool.Get().(*memory.Buffer)
	output.ResizeNoShrink(ret.Len() + data.Len())
	copy(output.Bytes(), ret.Bytes())
	copy(output.Bytes()[ret.Len():], data.Bytes())
	return poolBuffer{output}, nil
}

func (enc *DeltaLengthByteArrayEncoder) EstimatedDataEncodedSize() int64 {
	lengthEstimatedSize := int64(0)
	if enc.lengthEncoder != nil {
		lengthEstimatedSize = enc.lengthEncoder.EstimatedDataEncodedSize()
	}
	return enc.encoder.EstimatedDataEncodedSize() + lengthEstimatedSize
}

func (enc *DeltaLengthByteArrayEncoder) Reset() {
	enc.encoder.Reset()
	enc.lengthEncoder.Reset()
}

// DeltaLengthByteArrayDecoder is a decoder for handling data produced by the corresponding
// encoder which expects delta packed lengths followed by the bytes of data.
type DeltaLengthByteArrayDecoder struct {
	decoder

	mem           memory.Allocator
	lengths       []int32
	lengthScratch []int32
	packedLengths *DeltaBitPackInt32Decoder
}

// Type returns the underlying type which is handled by this encoder, ByteArrays only.
func (DeltaLengthByteArrayDecoder) Type() parquet.Type {
	return parquet.Types.ByteArray
}

func (d *DeltaLengthByteArrayDecoder) Allocator() memory.Allocator { return d.mem }

// DeltaByteArray finishes reading prefix lengths before reading suffix
// lengths, so both streams can reuse the same bit reader and scratch buffers.
func (d *DeltaLengthByteArrayDecoder) lengthDecoder() *DeltaBitPackInt32Decoder {
	if d.packedLengths == nil {
		d.packedLengths = &DeltaBitPackInt32Decoder{
			decoder: newDecoderBase(d.encoding, d.descr),
			mem:     d.mem,
		}
	}
	return d.packedLengths
}

// SetData sets in the expected data to the decoder which should be nvalues delta packed lengths
// followed by the rest of the byte array data immediately after.
func (d *DeltaLengthByteArrayDecoder) SetData(nvalues int, data []byte) error {
	dec := d.lengthDecoder()

	if err := dec.SetData(nvalues, data); err != nil {
		return err
	}
	if dec.totalValues > uint64(nvalues) {
		return fmt.Errorf("parquet: delta length count %d exceeds value count %d", dec.totalValues, nvalues)
	}
	lengthCount := int(dec.totalValues)
	if cap(d.lengthScratch) < lengthCount {
		d.lengthScratch = make([]int32, lengthCount)
	} else {
		d.lengthScratch = d.lengthScratch[:lengthCount]
	}
	d.lengths = d.lengthScratch
	decoded, err := dec.Decode(d.lengths)
	if err != nil {
		return err
	}
	if decoded != len(d.lengths) {
		return errors.New("parquet: not enough delta lengths")
	}

	offset := dec.bytesRead()
	if offset < 0 || offset > int64(len(data)) {
		return errors.New("parquet: invalid delta length payload offset")
	}
	payload := data[offset:]
	totalLength := 0
	for _, length := range d.lengths {
		if length < 0 {
			return fmt.Errorf("parquet: negative delta byte array length %d", length)
		}
		if int(length) > len(payload)-totalLength {
			return errors.New("parquet: delta byte array lengths exceed payload size")
		}
		totalLength += int(length)
	}

	return d.decoder.SetData(len(d.lengths), payload)
}

// decodeOne decodes one value. The caller must ensure d.nvals > 0.
func (d *DeltaLengthByteArrayDecoder) decodeOne() parquet.ByteArray {
	length := d.lengths[0]
	value := d.data[:length:length]
	d.data = d.data[length:]
	d.nvals--
	d.lengths = d.lengths[1:]
	return value
}

func (d *DeltaLengthByteArrayDecoder) Discard(n int) (int, error) {
	n = min(n, d.nvals)
	var skip int
	for _, length := range d.lengths[:n] {
		skip += int(length)
	}
	// SetData already verified that the lengths fit within the payload.
	d.data = d.data[skip:]
	d.nvals -= n
	d.lengths = d.lengths[n:]
	return n, nil
}

// Decode populates the passed in slice with data decoded until it hits the length of out
// or runs out of values in the column to decode, then returns the number of values actually decoded.
func (d *DeltaLengthByteArrayDecoder) Decode(out []parquet.ByteArray) (int, error) {
	max := utils.Min(len(out), d.nvals)
	data := d.data
	for i, length := range d.lengths[:max] {
		out[i] = data[:length:length]
		data = data[length:]
	}
	// Commit decoder state once per batch instead of once per value.
	d.data = data
	d.lengths = d.lengths[max:]
	d.nvals -= max
	return max, nil
}

// DecodeSpaced is like Decode, but for spaced data using the provided bitmap to determine where the nulls should be inserted.
func (d *DeltaLengthByteArrayDecoder) DecodeSpaced(out []parquet.ByteArray, nullCount int, validBits []byte, validBitsOffset int64) (int, error) {
	toread := len(out) - nullCount
	values, err := d.Decode(out[:toread])
	if err != nil {
		return values, err
	}
	if values != toread {
		return values, errors.New("parquet: number of values / definition levels read did not match")
	}

	return spacedExpand(out, nullCount, validBits, validBitsOffset), nil
}
