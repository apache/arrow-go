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

package utils

import (
	"bytes"
	"testing"
)

type sliceDictConverter[T ~int32] struct {
	dict []T
}

func (c sliceDictConverter[T]) Fill(out []T, val IndexType) error {
	v := c.dict[val]
	for i := range out {
		out[i] = v
	}
	return nil
}

func (c sliceDictConverter[T]) FillZero(out []T) {
	clear(out)
}

func (c sliceDictConverter[T]) Copy(out []T, vals []IndexType) error {
	for i, idx := range vals {
		out[i] = c.dict[idx]
	}
	return nil
}

func (c sliceDictConverter[T]) IsValidSingle(val IndexType) bool {
	return int(val) >= 0 && int(val) < len(c.dict)
}

func (c sliceDictConverter[T]) IsValid(vals ...IndexType) bool {
	for _, v := range vals {
		if !c.IsValidSingle(v) {
			return false
		}
	}
	return true
}

func encodeLiteralIndices(t testing.TB, count, bitWidth int) []byte {
	t.Helper()
	buf := make([]byte, MaxRLEBufferSize(bitWidth, count)+MinRLEBufferSize(bitWidth)+32)
	enc := NewRleEncoder(NewWriterAtBuffer(buf), bitWidth)
	mask := uint64((1 << bitWidth) - 1)
	for i := range count {
		if err := enc.Put(uint64(i) & mask); err != nil {
			t.Fatal(err)
		}
	}
	n := enc.Flush()
	return buf[:n]
}

func TestRleDecoderScratchLazyInitAndReuse(t *testing.T) {
	const (
		total    = 1024
		bitWidth = 4
		mask     = (1 << bitWidth) - 1
	)
	encoded := encodeLiteralIndices(t, total, bitWidth)

	// Non-dictionary RleDecoder must not allocate idxScratch.
	plainRdr := bytes.NewReader(encoded)
	plainDec := NewRleDecoder(plainRdr, bitWidth)
	plainOut := make([]uint64, total)
	n, err := plainDec.GetBatch(plainOut)
	if err != nil || n != total {
		t.Fatalf("GetBatch = (%d, %v), want (%d, nil)", n, err, total)
	}
	if plainDec.idxScratch != nil {
		t.Fatalf("non-dictionary RleDecoder allocated idxScratch")
	}

	dict := make([]int32, 1<<bitWidth)
	for i := range dict {
		dict[i] = int32(100 + i)
	}
	var dc DictionaryConverter[int32] = &sliceDictConverter[int32]{dict: dict}

	rdr := bytes.NewReader(encoded)
	dec := NewTypedRleDecoder[int32](rdr, bitWidth)
	out := make([]int32, total)

	n, err = dec.GetBatchWithDict(dc, out)
	if err != nil || n != total {
		t.Fatalf("GetBatchWithDict warmup = (%d, %v), want (%d, nil)", n, err, total)
	}
	if len(dec.idxScratch) == 0 {
		t.Fatalf("GetBatchWithDict did not initialize idxScratch")
	}
	firstPtr := &dec.idxScratch[0]
	for i, got := range out {
		if want := dict[i&mask]; got != want {
			t.Fatalf("warmup out[%d] = %d, want %d", i, got, want)
		}
	}

	// Subsequent Reset + GetBatchWithDict must reuse the same idxScratch backing array.
	clear(out)
	rdr.Reset(encoded)
	dec.Reset(rdr, bitWidth)
	n, err = dec.GetBatchWithDict(dc, out)
	if err != nil || n != total {
		t.Fatalf("GetBatchWithDict reuse = (%d, %v), want (%d, nil)", n, err, total)
	}
	if &dec.idxScratch[0] != firstPtr {
		t.Fatalf("GetBatchWithDict reallocated idxScratch backing array after Reset")
	}
	for i, got := range out {
		if want := dict[i&mask]; got != want {
			t.Fatalf("reuse out[%d] = %d, want %d", i, got, want)
		}
	}

	// Mixed-null validity bitmap across 4 x 256-bit blocks (every other bit set).
	validBits := make([]byte, total/8)
	for i := range validBits {
		validBits[i] = 0xAA
	}
	nullCount := total / 2

	for i := range out {
		out[i] = -1
	}
	rdr.Reset(encoded)
	dec.Reset(rdr, bitWidth)
	n, err = dec.GetBatchWithDictSpaced(dc, out, nullCount, validBits, 0)
	if err != nil || n != total {
		t.Fatalf("GetBatchWithDictSpaced = (%d, %v), want (%d, nil)", n, err, total)
	}
	if &dec.idxScratch[0] != firstPtr {
		t.Fatalf("GetBatchWithDictSpaced reallocated idxScratch backing array after Reset")
	}
	valIdx := 0
	for i, got := range out {
		valid := (validBits[i/8] & (1 << (uint(i) % 8))) != 0
		if !valid {
			if got != 0 {
				t.Fatalf("spaced null out[%d] = %d, want 0", i, got)
			}
			continue
		}
		if want := dict[valIdx&mask]; got != want {
			t.Fatalf("spaced valid out[%d] = %d, want %d", i, got, want)
		}
		valIdx++
	}
}
