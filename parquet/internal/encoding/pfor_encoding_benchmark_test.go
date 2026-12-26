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
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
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

func pforBenchPage[T int32 | int64](b *testing.B, typ parquet.Type, e parquet.Encoding, values []T) []byte {
	enc := encoding.NewEncoder(typ, e, false, nil, memory.DefaultAllocator).(encoding.Encoder[T])
	defer enc.Release()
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
