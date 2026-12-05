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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

func buildPlainByteArrayDict(values []string) []byte {
	var total int
	for _, v := range values {
		total += 4 + len(v)
	}
	buf := make([]byte, 0, total)
	var hdr [4]byte
	for _, v := range values {
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(v)))
		buf = append(buf, hdr[:]...)
		buf = append(buf, v...)
	}
	return buf
}

func encodeDictIndexData(t testing.TB, count, bitWidth int) []byte {
	t.Helper()
	buf := make([]byte, 1+utils.MaxRLEBufferSize(bitWidth, count)+utils.MinRLEBufferSize(bitWidth)+32)
	buf[0] = byte(bitWidth)
	enc := utils.NewRleEncoder(utils.NewWriterAtBuffer(buf[1:]), bitWidth)
	mask := uint64((1 << bitWidth) - 1)
	for i := range count {
		if err := enc.Put(uint64(i) & mask); err != nil {
			t.Fatal(err)
		}
	}
	n := enc.Flush()
	return buf[:1+n]
}

func TestDictByteArrayDecoderValScratchClearedAfterDecode(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const (
		count    = 1500
		bitWidth = 2
	)
	dictBuf := buildPlainByteArrayDict([]string{"alpha", "beta", "gamma", "delta"})
	idxBuf := encodeDictIndexData(t, count, bitWidth)

	col := schema.NewColumn(schema.NewByteArrayNode("v", parquet.Repetitions.Required, -1), 0, 0)
	dictDec := NewDecoder(parquet.Types.ByteArray, parquet.Encodings.Plain, col, mem)
	if err := dictDec.SetData(4, dictBuf); err != nil {
		t.Fatal(err)
	}
	dec := NewDictDecoder(parquet.Types.ByteArray, col, mem).(*DictByteArrayDecoder)
	dec.SetDict(dictDec)

	bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
	defer bldr.Release()

	if err := dec.SetData(count, idxBuf); err != nil {
		t.Fatal(err)
	}
	if n, err := dec.DecodeToBinaryBuilder(bldr, count); err != nil || n != count {
		t.Fatalf("DecodeToBinaryBuilder = (%d, %v), want (%d, nil)", n, err, count)
	}
	for i, v := range dec.valScratch {
		if v != nil {
			t.Fatalf("valScratch[%d] was not cleared after DecodeToBinaryBuilder (retains dictionary memory)", i)
		}
	}
}

func BenchmarkDictByteArrayDecoderDecodeSpaced(b *testing.B) {
	const (
		total    = 4096
		bitWidth = 4
	)
	dictValues := make([]string, 1<<bitWidth)
	for i := range dictValues {
		dictValues[i] = "benchmark-dict-val"
	}
	dictBuf := buildPlainByteArrayDict(dictValues)
	idxBuf := encodeDictIndexData(b, total/2, bitWidth)

	validBits := make([]byte, total/8)
	for i := range validBits {
		validBits[i] = 0xAA
	}
	nullCount := total / 2

	col := schema.NewColumn(schema.NewByteArrayNode("v", parquet.Repetitions.Optional, -1), 1, 0)
	dictDec := NewDecoder(parquet.Types.ByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator)
	if err := dictDec.SetData(len(dictValues), dictBuf); err != nil {
		b.Fatal(err)
	}
	dec := NewDictDecoder(parquet.Types.ByteArray, col, memory.DefaultAllocator).(*DictByteArrayDecoder)
	dec.SetDict(dictDec)

	out := make([]parquet.ByteArray, total)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := dec.SetData(total, idxBuf); err != nil {
			b.Fatal(err)
		}
		n, err := dec.DecodeSpaced(out, nullCount, validBits, 0)
		if err != nil || n != total {
			b.Fatalf("DecodeSpaced = (%d, %v), want (%d, nil)", n, err, total)
		}
	}
}

func BenchmarkDictByteArrayDecoderDecodeToBinaryBuilder(b *testing.B) {
	const (
		total    = 4096
		bitWidth = 4
	)
	dictValues := make([]string, 1<<bitWidth)
	for i := range dictValues {
		dictValues[i] = "benchmark-dict-val"
	}
	dictBuf := buildPlainByteArrayDict(dictValues)
	idxBuf := encodeDictIndexData(b, total, bitWidth)

	col := schema.NewColumn(schema.NewByteArrayNode("v", parquet.Repetitions.Required, -1), 0, 0)
	dictDec := NewDecoder(parquet.Types.ByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator)
	if err := dictDec.SetData(len(dictValues), dictBuf); err != nil {
		b.Fatal(err)
	}
	dec := NewDictDecoder(parquet.Types.ByteArray, col, memory.DefaultAllocator).(*DictByteArrayDecoder)
	dec.SetDict(dictDec)

	bldr := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer bldr.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		bldr.Resize(0)
		if err := dec.SetData(total, idxBuf); err != nil {
			b.Fatal(err)
		}
		n, err := dec.DecodeToBinaryBuilder(bldr, total)
		if err != nil || n != total {
			b.Fatalf("DecodeToBinaryBuilder = (%d, %v), want (%d, nil)", n, err, total)
		}
	}
}
