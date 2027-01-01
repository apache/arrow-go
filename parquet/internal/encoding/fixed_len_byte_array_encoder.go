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
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	"github.com/apache/arrow-go/v18/internal/hashing"
	"github.com/apache/arrow-go/v18/parquet"
)

// PlainFixedLenByteArrayEncoder writes the raw bytes of the byte array
// always writing typeLength bytes for each value.
type PlainFixedLenByteArrayEncoder struct {
	encoder

	bitSetReader bitutils.SetBitRunReader
	zeroValue    []byte
}

// Put writes the provided values to the encoder
func (enc *PlainFixedLenByteArrayEncoder) Put(in []parquet.FixedLenByteArray) {
	typeLen := enc.descr.TypeLength()
	if typeLen == 0 {
		return
	}

	bytesNeeded := len(in) * typeLen
	enc.sink.Reserve(bytesNeeded)

	for _, val := range in {
		if val == nil {
			if len(enc.zeroValue) != typeLen {
				enc.zeroValue = make([]byte, typeLen)
			}
			enc.sink.UnsafeWrite(enc.zeroValue)
		} else {
			enc.sink.UnsafeWrite(val[:typeLen])
		}
	}
}

// PutArrow writes fixed-width values already laid out in an Arrow value buffer.
// The buffer contains typeLen bytes for each value.
func (enc *PlainFixedLenByteArrayEncoder) PutArrow(values []byte) {
	if len(values) == 0 {
		return
	}
	if enc.typeLen <= 0 || len(values)%enc.typeLen != 0 {
		panic("parquet: Arrow fixed-length values are not aligned to the type length")
	}

	enc.sink.Reserve(len(values))
	enc.sink.UnsafeWrite(values)
}

func (enc *PlainFixedLenByteArrayEncoder) Release() {
	enc.encoder.Release()
	enc.zeroValue = nil
}

// PutSpaced is like Put but works with data that is spaced out according to the passed in bitmap
func (enc *PlainFixedLenByteArrayEncoder) PutSpaced(in []parquet.FixedLenByteArray, validBits []byte, validBitsOffset int64) {
	if validBits != nil {
		if enc.bitSetReader == nil {
			enc.bitSetReader = bitutils.NewSetBitRunReader(validBits, validBitsOffset, int64(len(in)))
		} else {
			enc.bitSetReader.Reset(validBits, validBitsOffset, int64(len(in)))
		}

		for {
			run := enc.bitSetReader.NextRun()
			if run.Length == 0 {
				break
			}
			enc.Put(in[int(run.Pos):int(run.Pos+run.Length)])
		}
	} else {
		enc.Put(in)
	}
}

// PutArrowSpaced writes fixed-width values from an Arrow value buffer while
// skipping values whose corresponding validity bits are unset.
func (enc *PlainFixedLenByteArrayEncoder) PutArrowSpaced(values []byte, validBits []byte, validBitsOffset int64) {
	if validBits == nil {
		enc.PutArrow(values)
		return
	}
	if enc.typeLen <= 0 || len(values)%enc.typeLen != 0 {
		panic("parquet: Arrow fixed-length values are not aligned to the type length")
	}

	nvalues := int64(len(values) / enc.typeLen)
	if enc.bitSetReader == nil {
		enc.bitSetReader = bitutils.NewSetBitRunReader(validBits, validBitsOffset, nvalues)
	} else {
		enc.bitSetReader.Reset(validBits, validBitsOffset, nvalues)
	}

	for {
		run := enc.bitSetReader.NextRun()
		if run.Length == 0 {
			break
		}
		start := int(run.Pos) * enc.typeLen
		end := int(run.Pos+run.Length) * enc.typeLen
		enc.PutArrow(values[start:end])
	}
}

// Type returns the underlying physical type this encoder works with, Fixed Length byte arrays.
func (PlainFixedLenByteArrayEncoder) Type() parquet.Type {
	return parquet.Types.FixedLenByteArray
}

// ByteStreamSplitFixedLenByteArrayEncoder writes the underlying bytes of the FixedLenByteArray
// into interlaced streams as defined by the BYTE_STREAM_SPLIT encoding
type ByteStreamSplitFixedLenByteArrayEncoder struct {
	PlainFixedLenByteArrayEncoder
	flushBuffer *PooledBufferWriter
}

func (enc *ByteStreamSplitFixedLenByteArrayEncoder) FlushValues() (Buffer, error) {
	in, err := enc.PlainFixedLenByteArrayEncoder.FlushValues()
	if err != nil {
		return nil, err
	}

	if enc.flushBuffer == nil {
		enc.flushBuffer = NewPooledBufferWriter(in.Len())
	} else {
		enc.flushBuffer.Reserve(in.Len())
	}
	if in.Len() == 0 {
		return enc.flushBuffer.Finish(), nil
	}

	enc.flushBuffer.buf.ResizeNoShrink(in.Len())

	switch enc.typeLen {
	case 2:
		encodeByteStreamSplitWidth2(enc.flushBuffer.Bytes(), in.Bytes())
	case 4:
		encodeByteStreamSplitWidth4Impl(enc.flushBuffer.Bytes(), in.Bytes())
	case 8:
		encodeByteStreamSplitWidth8Impl(enc.flushBuffer.Bytes(), in.Bytes())
	default:
		encodeByteStreamSplit(enc.flushBuffer.Bytes(), in.Bytes(), enc.typeLen)
	}

	return enc.flushBuffer.Finish(), nil
}

func (enc *ByteStreamSplitFixedLenByteArrayEncoder) Release() {
	enc.PlainFixedLenByteArrayEncoder.Release()
	enc.flushBuffer.Release()
	enc.flushBuffer = nil
}

// WriteDict overrides the embedded WriteDict function to call a specialized function
// for copying out the Fixed length values from the dictionary more efficiently.
func (enc *DictFixedLenByteArrayEncoder) WriteDict(out []byte) {
	enc.memo.(BinaryMemoTable).CopyFixedWidthValues(0, enc.typeLen, out)
}

// Put writes fixed length values to a dictionary encoded column
func (enc *DictFixedLenByteArrayEncoder) Put(in []parquet.FixedLenByteArray) {
	if len(in) == 0 {
		return
	}

	memo := enc.memo.(BinaryMemoTable)
	for _, v := range in {
		memoIdx, found, err := memo.InsertOrGet(v)
		if err != nil {
			panic(err)
		}
		if !found {
			enc.dictEncodedSize += enc.typeLen
		}
		enc.addIndex(memoIdx)
	}
	enc.AddRawSize(int64(len(in)) * int64(enc.typeLen))
}

// PutSpaced is like Put but leaves space for nulls
func (enc *DictFixedLenByteArrayEncoder) PutSpaced(in []parquet.FixedLenByteArray, validBits []byte, validBitsOffset int64) {
	bitutils.VisitSetBitRuns(validBits, validBitsOffset, int64(len(in)), func(pos, length int64) error {
		enc.Put(in[pos : pos+length])
		return nil
	})
}

// PutArrow writes fixed-width values already laid out in an Arrow value buffer
// to a dictionary encoded column.
func (enc *DictFixedLenByteArrayEncoder) PutArrow(values []byte) {
	if len(values) == 0 {
		return
	}
	if enc.typeLen <= 0 || len(values)%enc.typeLen != 0 {
		panic("parquet: Arrow fixed-length values are not aligned to the type length")
	}

	memo := enc.memo.(BinaryMemoTable)
	for off := 0; off < len(values); off += enc.typeLen {
		memoIdx, found, err := memo.InsertOrGet(values[off : off+enc.typeLen])
		if err != nil {
			panic(err)
		}
		if !found {
			enc.dictEncodedSize += enc.typeLen
		}
		enc.addIndex(memoIdx)
	}
	enc.AddRawSize(int64(len(values)))
}

// PutArrowSpaced writes fixed-width values from an Arrow value buffer to a
// dictionary encoded column while skipping values whose validity bits are unset.
func (enc *DictFixedLenByteArrayEncoder) PutArrowSpaced(values []byte, validBits []byte, validBitsOffset int64) {
	if validBits == nil {
		enc.PutArrow(values)
		return
	}
	if enc.typeLen <= 0 || len(values)%enc.typeLen != 0 {
		panic("parquet: Arrow fixed-length values are not aligned to the type length")
	}

	bitutils.VisitSetBitRunsNoErr(validBits, validBitsOffset, int64(len(values)/enc.typeLen), func(pos, length int64) {
		enc.PutArrow(values[int(pos)*enc.typeLen : int(pos+length)*enc.typeLen])
	})
}

func (enc *DictFixedLenByteArrayEncoder) NormalizeDict(values arrow.Array) (arrow.Array, error) {
	values.Retain()
	return values, nil
}

// FallBackTo drains buffered indices through the dictionary into the
// fallback plain encoder and clears the index buffer.
func (enc *DictFixedLenByteArrayEncoder) FallBackTo(fallback TypedEncoder) error {
	target, ok := fallback.(FixedLenByteArrayEncoder)
	if !ok {
		return fmt.Errorf("parquet: dict fallback target encoder has wrong element type")
	}
	bm := enc.memo.(*hashing.BinaryMemoTable)
	vals := make([]parquet.FixedLenByteArray, len(enc.idxValues))
	for i, idx := range enc.idxValues {
		vals[i] = parquet.FixedLenByteArray(bm.Value(int(idx)))
	}
	target.Put(vals)
	enc.idxValues = enc.idxValues[:0]
	return nil
}

// PutDictionary allows pre-seeding a dictionary encoder with
// a dictionary from an Arrow Array.
//
// The passed in array must not have any nulls and this can only
// be called on an empty encoder.
func (enc *DictFixedLenByteArrayEncoder) PutDictionary(values arrow.Array) error {
	if values.DataType().ID() != arrow.FIXED_SIZE_BINARY {
		return fmt.Errorf("%w: only fixed size binary arrays are supported", arrow.ErrInvalid)
	}

	if values.DataType().(arrow.FixedWidthDataType).Bytes() != enc.typeLen {
		return fmt.Errorf("%w: size mismatch: %s should have been %d wide",
			arrow.ErrInvalid, values.DataType(), enc.typeLen)
	}

	if err := enc.canPutDictionary(values); err != nil {
		return err
	}

	if values.Len() > 0 {
		bufs := values.Data().Buffers()
		if len(bufs) < 2 || bufs[1] == nil {
			return fmt.Errorf("%w: fixed size binary value buffer is missing", arrow.ErrInvalid)
		}
		raw := bufs[1].Bytes()
		offset := values.Data().Offset()
		maxValues := 0
		if enc.typeLen > 0 {
			maxValues = len(raw) / enc.typeLen
		}
		if enc.typeLen <= 0 || offset < 0 || values.Len() > maxValues || offset > maxValues-values.Len() {
			return fmt.Errorf("%w: fixed size binary value buffer is truncated", arrow.ErrInvalid)
		}

		enc.dictEncodedSize += enc.typeLen * values.Len()
		start := offset * enc.typeLen
		data := raw[start : start+values.Len()*enc.typeLen]
		memo := enc.memo.(BinaryMemoTable)
		for i := 0; i < values.Len(); i++ {
			_, _, err := memo.InsertOrGet(data[i*enc.typeLen : (i+1)*enc.typeLen])
			if err != nil {
				return err
			}
		}
	}

	values.Retain()
	enc.preservedDict = values
	return nil
}
