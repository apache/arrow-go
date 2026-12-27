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
	"fmt"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	"github.com/apache/arrow-go/v18/internal/hashing"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
)

// PlainByteArrayEncoder encodes byte arrays according to the spec for Plain encoding
// by encoding the length as a int32 followed by the bytes of the value.
type PlainByteArrayEncoder struct {
	encoder

	bitSetReader bitutils.SetBitRunReader
}

// PutByteArray writes out the 4 bytes for the length followed by the data
func (enc *PlainByteArrayEncoder) PutByteArray(val parquet.ByteArray) {
	inc := val.Len() + arrow.Uint32SizeBytes
	enc.sink.Reserve(inc)
	vlen := utils.ToLEUint32(uint32(val.Len()))
	enc.sink.UnsafeWrite((*(*[4]byte)(unsafe.Pointer(&vlen)))[:])
	enc.sink.UnsafeWrite(val)
}

// Put writes out all of the values in this slice to the encoding sink
func (enc *PlainByteArrayEncoder) Put(in []parquet.ByteArray) {
	encodedSize := 0
	for _, val := range in {
		encodedSize += val.Len() + arrow.Uint32SizeBytes
	}
	enc.sink.Reserve(encodedSize)

	out := enc.sink.buf.Buf()[enc.sink.pos : enc.sink.pos+encodedSize]
	for _, val := range in {
		binary.LittleEndian.PutUint32(out, uint32(val.Len()))
		copy(out[arrow.Uint32SizeBytes:], val)
		out = out[arrow.Uint32SizeBytes+val.Len():]
	}
	enc.sink.pos += encodedSize
}

// PutSpaced uses the bitmap of validBits to leave out anything that is null according
// to the bitmap.
//
// If validBits is nil, this is equivalent to calling Put
func (enc *PlainByteArrayEncoder) PutSpaced(in []parquet.ByteArray, validBits []byte, validBitsOffset int64) {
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

// Type returns parquet.Types.ByteArray for the bytearray encoder
func (PlainByteArrayEncoder) Type() parquet.Type {
	return parquet.Types.ByteArray
}

// WriteDict writes the dictionary out to the provided slice, out should be
// at least DictEncodedSize() bytes
func (enc *DictByteArrayEncoder) WriteDict(out []byte) {
	enc.memo.(BinaryMemoTable).VisitValues(0, func(v []byte) {
		binary.LittleEndian.PutUint32(out, uint32(len(v)))
		out = out[arrow.Uint32SizeBytes:]
		copy(out, v)
		out = out[len(v):]
	})
}

// PutByteArray adds a single byte array to buffer, updating the dictionary
// and encoded size if it's a new value
func (enc *DictByteArrayEncoder) PutByteArray(in parquet.ByteArray) {
	enc.expandBuffer(len(enc.idxValues) + 1)
	enc.putByteArray(enc.memo.(BinaryMemoTable), in)
}

func (enc *DictByteArrayEncoder) putByteArray(memo BinaryMemoTable, in parquet.ByteArray) {
	memoIdx, found, err := memo.InsertOrGet(in)
	if err != nil {
		panic(err)
	}
	encodedSize := in.Len() + arrow.Uint32SizeBytes
	if !found {
		enc.dictEncodedSize += encodedSize
	}
	index := int32(memoIdx)
	enc.idxValues = append(enc.idxValues, index)
	enc.recordDictionaryReference(index)
	enc.AddRawSize(int64(encodedSize))
}

// Put takes a slice of ByteArrays to add and encode.
func (enc *DictByteArrayEncoder) Put(in []parquet.ByteArray) {
	if len(in) == 0 {
		return
	}

	startIdx := len(enc.idxValues)
	enc.expandBuffer(startIdx + len(in))
	idxOut := enc.idxValues[startIdx : startIdx+len(in)]

	memo := enc.memo.(*hashing.BinaryMemoTable)
	dictSize := enc.dictEncodedSize
	var rawSize int64
	for i, val := range in {
		memoIdx, found, err := memo.InsertOrGet(val)
		if err != nil {
			panic(err)
		}
		encodedSize := len(val) + arrow.Uint32SizeBytes
		if !found {
			dictSize += encodedSize
		}
		idxOut[i] = int32(memoIdx)
		rawSize += int64(encodedSize)
	}
	if enc.trackReferences {
		enc.recordDictionaryReferences(idxOut)
	}
	enc.dictEncodedSize = dictSize
	enc.idxValues = enc.idxValues[:startIdx+len(in)]
	enc.AddRawSize(rawSize)
}

// PutSpaced like with the non-dict encoder leaves out the values where the validBits bitmap is 0
func (enc *DictByteArrayEncoder) PutSpaced(in []parquet.ByteArray, validBits []byte, validBitsOffset int64) {
	bitutils.VisitSetBitRunsNoErr(validBits, validBitsOffset, int64(len(in)), func(pos, length int64) {
		enc.Put(in[pos : pos+length])
	})
}

func (enc *DictByteArrayEncoder) NormalizeDict(values arrow.Array) (arrow.Array, error) {
	values.Retain()
	return values, nil
}

// FallBackTo drains buffered indices through the dictionary into the
// fallback plain encoder and clears the index buffer.
func (enc *DictByteArrayEncoder) FallBackTo(fallback TypedEncoder) error {
	target, ok := fallback.(ByteArrayEncoder)
	if !ok {
		return fmt.Errorf("parquet: dict fallback target encoder has wrong element type")
	}
	bm := enc.memo.(*hashing.BinaryMemoTable)
	vals := make([]parquet.ByteArray, len(enc.idxValues))
	for i, idx := range enc.idxValues {
		vals[i] = parquet.ByteArray(bm.Value(int(idx)))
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
func (enc *DictByteArrayEncoder) PutDictionary(values arrow.Array) error {
	if err := enc.canPutDictionary(values); err != nil {
		return err
	}

	if !arrow.IsBaseBinary(values.DataType().ID()) {
		return fmt.Errorf("%w: only binary and string arrays are supported", arrow.ErrInvalid)
	}

	arr := values.(array.BinaryLike)
	// ValueBytes starts at the first value of a sliced array, while
	// ValueOffset64 is relative to the start of the whole value buffer.
	data := arr.ValueBytes()
	var base int64
	if arr.Len() > 0 {
		base = arr.ValueOffset64(0)
	}
	for i := 0; i < arr.Len(); i++ {
		start := arr.ValueOffset64(i) - base
		v := data[start : start+int64(arr.ValueLen(i))]
		enc.dictEncodedSize += len(v) + arrow.Uint32SizeBytes
		if _, _, err := enc.memo.GetOrInsert(v); err != nil {
			return err
		}
	}

	values.Retain()
	enc.preservedDict = values
	return nil
}

// BufferedIndices returns the dictionary indices currently buffered for the
// unflushed data page. The returned slice is owned by the encoder and must
// not be modified.
func (enc *DictByteArrayEncoder) BufferedIndices() []int32 {
	return enc.idxValues
}

// DictValue returns the byte slice stored at dictionary index i.
// The returned slice aliases the memo table's storage and is valid until
// the encoder is modified, reset, or released.
func (enc *DictByteArrayEncoder) DictValue(i int) []byte {
	v := enc.memo.(*hashing.BinaryMemoTable).Value(i)
	if v == nil {
		return []byte{}
	}
	return v
}
