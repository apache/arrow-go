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

package encoding_test

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
)

// pforBenchColumns are the shapes PFOR is compared with DELTA_BINARY_PACKED on,
// one page of 64K values each.
func pforBenchColumns[T int32 | int64]() []struct {
	name   string
	values []T
} {
	const n = 64 * 1024
	rng := rand.New(rand.NewPCG(11, 12))
	gen := func(f func(i int) T) []T {
		v := make([]T, n)
		for i := range v {
			v[i] = f(i)
		}
		return v
	}
	var ts T
	return []struct {
		name   string
		values []T
	}{
		{"small_ints", gen(func(int) T { return T(rng.IntN(256)) })},
		{"small_with_outliers", gen(func(i int) T {
			if i%500 == 0 {
				return T(rng.Int64())
			}
			return T(rng.IntN(1024))
		})},
		{"sorted_ids", gen(func(i int) T { return T(i) })},
		{"timestamps", gen(func(int) T { ts += T(900 + rng.IntN(200)); return ts })},
		{"random", gen(func(int) T { return T(rng.Int64()) })},
	}
}

func BenchmarkPFORDecodeInt32(b *testing.B) {
	benchmarkPFORDecode[int32](b, parquet.Types.Int32)
}

func BenchmarkPFORDecodeInt64(b *testing.B) {
	benchmarkPFORDecode[int64](b, parquet.Types.Int64)
}

func BenchmarkPFOREncodeInt32(b *testing.B) {
	benchmarkPFOREncode[int32](b, parquet.Types.Int32)
}

func BenchmarkPFOREncodeInt64(b *testing.B) {
	benchmarkPFOREncode[int64](b, parquet.Types.Int64)
}

var pforBenchEncodings = []struct {
	name string
	enc  parquet.Encoding
}{
	{"pfor", parquet.Encodings.PFOR},
	{"delta_binary_packed", parquet.Encodings.DeltaBinaryPacked},
}

func pforBenchPage[T int32 | int64](b *testing.B, typ parquet.Type, e parquet.Encoding, values []T,
	configure ...func(encoding.Encoder[T])) []byte {
	enc := encoding.NewEncoder(typ, e, false, nil, memory.DefaultAllocator).(encoding.Encoder[T])
	defer enc.Release()
	for _, c := range configure {
		c(enc)
	}
	enc.Put(values)
	buf, err := enc.FlushValues()
	if err != nil {
		b.Fatal(err)
	}
	defer buf.Release()
	return append([]byte(nil), buf.Bytes()...)
}

func benchmarkPFORDecode[T int32 | int64](b *testing.B, typ parquet.Type) {
	var zero T
	for _, col := range pforBenchColumns[T]() {
		b.Run(col.name, func(b *testing.B) {
			for _, e := range pforBenchEncodings {
				b.Run(e.name, func(b *testing.B) {
					page := pforBenchPage(b, typ, e.enc, col.values)
					dec := encoding.NewDecoder(typ, e.enc, nil, memory.DefaultAllocator).(encoding.Decoder[T])
					out := make([]T, len(col.values))
					decode := func() {
						if err := pforDecodeAll(dec, page, out); err != nil {
							b.Fatal(err)
						}
					}
					decode()
					if !slices.Equal(out, col.values) {
						b.Fatal("the page does not round-trip")
					}
					b.ReportAllocs()
					b.SetBytes(int64(len(col.values)) * int64(unsafe.Sizeof(zero)))
					for b.Loop() {
						decode()
					}
					b.ReportMetric(float64(len(page))*8/float64(len(col.values)), "bits/value")
				})
			}
		})
	}
}

func benchmarkPFOREncode[T int32 | int64](b *testing.B, typ parquet.Type) {
	var zero T
	for _, col := range pforBenchColumns[T]() {
		b.Run(col.name, func(b *testing.B) {
			for _, e := range pforBenchEncodings {
				b.Run(e.name, func(b *testing.B) {
					enc := encoding.NewEncoder(typ, e.enc, false, nil, memory.DefaultAllocator).(encoding.Encoder[T])
					defer enc.Release()
					b.ReportAllocs()
					b.SetBytes(int64(len(col.values)) * int64(unsafe.Sizeof(zero)))
					for b.Loop() {
						enc.Put(col.values)
						buf, err := enc.FlushValues()
						if err != nil {
							b.Fatal(err)
						}
						buf.Release()
					}
				})
			}
		})
	}
}

// pforDecodeAll decodes the len(out) values of a page into out.
func pforDecodeAll[T int32 | int64](dec encoding.Decoder[T], page []byte, out []T) error {
	if err := dec.SetData(len(out), page); err != nil {
		return err
	}
	n, err := dec.Decode(out)
	if err == nil && n != len(out) {
		err = fmt.Errorf("decoded %d values, want %d", n, len(out))
	}
	return err
}

// pforRequireDeltaFlags fails unless every vector of a PFOR page of 1024-value
// vectors has its delta flag equal to want.
func pforRequireDeltaFlags(b *testing.B, page []byte, numValues int, want bool) {
	const header, offset, frame = 7, 4, 4
	for v := 0; v < numValues/1024; v++ {
		at := header + int(binary.LittleEndian.Uint32(page[header+v*offset:]))
		if isDelta := page[at+frame]&0x80 != 0; isDelta != want {
			b.Fatalf("vector %d has delta flag %t, want %t", v, isDelta, want)
		}
	}
}

// pforDeltaBenchPage encodes values in one INT32 page and fails unless the page
// is in the requested packing mode and the planner made every vector a delta
// vector.
func pforDeltaBenchPage(b *testing.B, values []int32, fastLanes bool) []byte {
	mode := parquet.PFORDeltaSequential
	if fastLanes {
		mode = parquet.PFORDeltaFastLanes
	}
	page := pforBenchPage(b, parquet.Types.Int32, parquet.Encodings.PFOR, values, func(enc encoding.Encoder[int32]) {
		if err := enc.(encoding.PFOREncoder).SetDeltaMode(mode); err != nil {
			b.Fatal(err)
		}
	})
	wantMode := byte(0)
	if fastLanes {
		wantMode = 1
	}
	if page[0] != wantMode {
		b.Fatalf("packing mode %d, want %d", page[0], wantMode)
	}
	pforRequireDeltaFlags(b, page, len(values), true)
	return page
}

// mt19937 is std::mt19937. Its output for a given seed is fixed by the C++
// standard, so the values of pforRunningSumValues can be reproduced elsewhere.
type mt19937 struct {
	mt  [624]uint32
	idx int
}

func newMT19937(seed uint32) *mt19937 {
	m := &mt19937{idx: 624}
	m.mt[0] = seed
	for i := 1; i < 624; i++ {
		m.mt[i] = 1812433253*(m.mt[i-1]^(m.mt[i-1]>>30)) + uint32(i)
	}
	return m
}

func (m *mt19937) next() uint32 {
	if m.idx >= 624 {
		for i := 0; i < 624; i++ {
			y := m.mt[i]&0x80000000 | m.mt[(i+1)%624]&0x7fffffff
			v := m.mt[(i+397)%624] ^ y>>1
			if y&1 != 0 {
				v ^= 0x9908b0df
			}
			m.mt[i] = v
		}
		m.idx = 0
	}
	y := m.mt[m.idx]
	m.idx++
	y ^= y >> 11
	y ^= y << 7 & 0x9d2c5680
	y ^= y << 15 & 0xefc60000
	return y ^ y>>18
}

// pforRunningSumValues is 2^20 INT32 values: the wrapping running sum from 0 of
// mt19937(42) outputs masked to width bits.
func pforRunningSumValues(width int) []int32 {
	rng := newMT19937(42)
	mask := uint32(1)<<width - 1
	values := make([]int32, 1<<20)
	level := uint32(0)
	for i := range values {
		level += rng.next() & mask
		values[i] = int32(level)
	}
	return values
}

// The expected values come from std::mt19937(42).
func TestPFORRunningSumValuesMatchStdMT19937(t *testing.T) {
	for _, tc := range []struct {
		width     int
		first     [8]uint32
		sum       uint64
		xor, last uint32
	}{
		{3, [8]uint32{6, 9, 13, 19, 21, 28, 32, 36},
			1924693097742, 3651050, 3670737},
		{7, [8]uint32{102, 153, 245, 259, 365, 436, 496, 516},
			34881911508502, 64728386, 66541881},
		{11, [8]uint32{1126, 2585, 3445, 4739, 5869, 6964, 8688, 9732},
			563046832066198, 2127361218, 1073893945},
		{16, [8]uint32{56422, 72217, 73077, 111235, 173805, 228148, 272880, 284164},
			2250218019659414, 2566886594, 25317945},
		{24, [8]uint32{14802022, 30153241, 36576629, 52671107, 59221741, 69303092, 73607664, 86922756},
			2251125051596438, 1468830914, 2675200569},
	} {
		values := pforRunningSumValues(tc.width)
		var first [8]uint32
		var sum uint64
		var xor uint32
		for i, v := range values {
			if i < len(first) {
				first[i] = uint32(v)
			}
			sum += uint64(uint32(v))
			xor ^= uint32(v)
		}
		if first != tc.first || sum != tc.sum || xor != tc.xor || uint32(values[len(values)-1]) != tc.last {
			t.Errorf("width %d: first %v sum %d xor %d last %d", tc.width, first, sum, xor, uint32(values[len(values)-1]))
		}
	}
}

// pforRunningSumSchemes are the schemes BenchmarkPFORRunningSumDecode compares.
// The PLAIN schemes compress the whole page as one block, ZSTD at level 1, and
// their decode is the codec's decompress call followed by the PLAIN decoder.
var pforRunningSumSchemes = []struct {
	name  string
	enc   parquet.Encoding
	codec compress.Compression
	page  func(b *testing.B, values []int32) []byte
}{
	{"plain_lz4", parquet.Encodings.Plain, compress.Codecs.Lz4Raw, nil},
	{"plain_zstd", parquet.Encodings.Plain, compress.Codecs.Zstd, nil},
	{"delta_binary_packed", parquet.Encodings.DeltaBinaryPacked, compress.Codecs.Uncompressed, nil},
	{"pfor_frame", parquet.Encodings.PFOR, compress.Codecs.Uncompressed, func(b *testing.B, values []int32) []byte {
		page := pforBenchPage(b, parquet.Types.Int32, parquet.Encodings.PFOR, values, func(enc encoding.Encoder[int32]) {
			if err := enc.(encoding.PFOREncoder).SetDeltaMode(parquet.PFORDeltaDisabled); err != nil {
				b.Fatal(err)
			}
		})
		if page[0] != 0 {
			b.Fatalf("packing mode %d, want 0", page[0])
		}
		pforRequireDeltaFlags(b, page, len(values), false)
		return page
	}},
	{"pfor_delta", parquet.Encodings.PFOR, compress.Codecs.Uncompressed, func(b *testing.B, values []int32) []byte {
		return pforDeltaBenchPage(b, values, false)
	}},
	{"pfor_fastlanes", parquet.Encodings.PFOR, compress.Codecs.Uncompressed, func(b *testing.B, values []int32) []byte {
		return pforDeltaBenchPage(b, values, true)
	}},
}

// BenchmarkPFORRunningSumDecode decodes one page of 2^20 INT32 values, a running
// sum of random steps below 2^width, in each scheme of pforRunningSumSchemes.
// Only the decoder and, for the PLAIN schemes, the decompressor are timed. Each
// scheme's output is checked against the values first, and page_bytes is the
// size of the encoded and compressed page.
func BenchmarkPFORRunningSumDecode(b *testing.B) {
	for _, width := range []int{3, 7, 11, 16, 24} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			values := pforRunningSumValues(width)
			for _, scheme := range pforRunningSumSchemes {
				b.Run(scheme.name, func(b *testing.B) {
					var page, plain []byte
					if scheme.page != nil {
						page = scheme.page(b, values)
					} else {
						page = pforBenchPage(b, parquet.Types.Int32, scheme.enc, values)
					}
					codec, err := compress.GetCodec(scheme.codec)
					if err != nil {
						b.Fatal(err)
					}
					switch scheme.codec {
					case compress.Codecs.Uncompressed:
					case compress.Codecs.Zstd:
						page = codec.EncodeLevel(nil, page, 1)
						plain = make([]byte, 4*len(values))
					default:
						page = codec.Encode(nil, page)
						plain = make([]byte, 4*len(values))
					}
					dec := encoding.NewDecoder(parquet.Types.Int32, scheme.enc, nil,
						memory.DefaultAllocator).(encoding.Decoder[int32])
					out := make([]int32, len(values))
					decode := func() error {
						data := page
						if plain != nil {
							var err error
							if data, err = compress.Decode(codec, plain, page); err != nil {
								return err
							}
						}
						return pforDecodeAll(dec, data, out)
					}
					if err := decode(); err != nil {
						b.Fatal(err)
					}
					if !slices.Equal(out, values) {
						b.Fatalf("width %d: %s does not round-trip", width, scheme.name)
					}
					b.ReportAllocs()
					b.SetBytes(int64(4 * len(values)))
					for b.Loop() {
						if err := decode(); err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(len(page)), "page_bytes")
				})
			}
		})
	}
}
