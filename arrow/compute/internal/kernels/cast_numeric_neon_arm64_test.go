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

//go:build go1.18 && arm64 && !noasm && !appengine

package kernels

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"golang.org/x/sys/cpu"
)

func neon16ToFloat64Input(typ arrow.Type, n int) []byte {
	in := make([]byte, n*2)
	// Deterministic pseudo-random 16-bit values.
	var s uint64 = 0x243f6a8885a308d3
	if typ == arrow.INT16 {
		s = 0x13198a2e03707344
	}
	for i := 0; i < n; i++ {
		s ^= s << 13
		s ^= s >> 7
		s ^= s << 17
		binary.LittleEndian.PutUint16(in[i*2:], uint16(s>>32))
	}
	var extremes []uint16
	if typ == arrow.INT16 {
		extremes = []uint16{0x8000, 0x8001, 0xffff, 0, 1, 0x7fff, 0x7ffe, 0x00ff, 0xff00, 0x5555, 0xaaaa}
	} else {
		extremes = []uint16{0, 1, 0x7fff, 0x8000, 0xfffe, 0xffff, 0x00ff, 0xff00, 0x5555, 0xaaaa}
	}
	for i, v := range extremes {
		if i >= n {
			break
		}
		binary.LittleEndian.PutUint16(in[i*2:], v)
	}
	return in
}

func checkCastNumericNeon16ToFloat64(t *testing.T, typ arrow.Type) {
	t.Helper()
	if !cpu.ARM64.HasASIMD {
		t.Skip("ARM64 SIMD is not available")
	}

	var lengths []int
	for l := 1; l <= 65; l++ {
		lengths = append(lengths, l)
	}
	for l := 127; l <= 129; l++ {
		lengths = append(lengths, l)
	}
	for l := 1023; l <= 1025; l++ {
		lengths = append(lengths, l)
	}
	lengths = append(lengths, 2047, 2048, 2049)

	const maxLen = 2049
	in := neon16ToFloat64Input(typ, maxLen)
	for _, l := range lengths {
		outNeon := make([]byte, l*8)
		outGo := make([]byte, l*8)
		for i := range outNeon {
			outNeon[i] = 0xa5
		}
		castNumericNeon(typ, arrow.FLOAT64, in[:l*2], outNeon, l)
		castNumericGo(typ, arrow.FLOAT64, in[:l*2], outGo, l)
		if !bytes.Equal(outNeon, outGo) {
			for i := 0; i < l; i++ {
				got := binary.LittleEndian.Uint64(outNeon[i*8:])
				want := binary.LittleEndian.Uint64(outGo[i*8:])
				if got != want {
					t.Fatalf("type %v len %d: index %d mismatch: got 0x%016x want 0x%016x", typ, l, i, got, want)
				}
			}
			t.Fatalf("type %v len %d: output mismatch", typ, l)
		}
	}

	// Exhaustive coverage of all 16-bit values through the vector loop and tail.
	const full = 65536
	inFull := make([]byte, full*2)
	for i := 0; i < full; i++ {
		v := uint16(i)
		if typ == arrow.INT16 {
			v = uint16(int16(i - 32768))
		}
		binary.LittleEndian.PutUint16(inFull[i*2:], v)
	}
	outNeon := make([]byte, full*8)
	outGo := make([]byte, full*8)
	castNumericNeon(typ, arrow.FLOAT64, inFull, outNeon, full)
	castNumericGo(typ, arrow.FLOAT64, inFull, outGo, full)
	if !bytes.Equal(outNeon, outGo) {
		t.Fatalf("type %v exhaustive: output mismatch", typ)
	}
}

func TestCastNumericNeonInt16ToFloat64(t *testing.T) {
	checkCastNumericNeon16ToFloat64(t, arrow.INT16)
}

func TestCastNumericNeonUint16ToFloat64(t *testing.T) {
	checkCastNumericNeon16ToFloat64(t, arrow.UINT16)
}
