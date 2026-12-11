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
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/hashing"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/internal/testutils"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

const (
	MINSIZE = 1024
	MAXSIZE = 65536
)

func BenchmarkPlainEncodingBoolean(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]bool, sz)
			for idx := range values {
				values[idx] = true
			}
			encoder := encoding.NewEncoder(parquet.Types.Boolean, parquet.Encodings.Plain,
				false, nil, memory.DefaultAllocator).(encoding.BooleanEncoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values)))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkPlainEncodingInt32(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]int32, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int32, parquet.Encodings.Plain,
				false, nil, memory.DefaultAllocator).(encoding.Int32Encoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int32SizeBytes))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkPlainEncodingInt64(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]int64, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int64, parquet.Encodings.Plain,
				false, nil, memory.DefaultAllocator).(encoding.Int64Encoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkPlainEncodingFloat32(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]float32, sz)
			for idx := range values {
				values[idx] = 64.0
			}
			encoder := encoding.NewEncoder(parquet.Types.Float, parquet.Encodings.Plain,
				false, nil, memory.DefaultAllocator).(encoding.Float32Encoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Float32SizeBytes))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkPlainEncodingFloat64(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]float64, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Double, parquet.Encodings.Plain,
				false, nil, memory.DefaultAllocator).(encoding.Float64Encoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Float64SizeBytes))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkPlainDecodingBoolean(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			output := make([]bool, sz)
			values := make([]bool, sz)
			for idx := range values {
				values[idx] = true
			}
			encoder := encoding.NewEncoder(parquet.Types.Boolean, parquet.Encodings.Plain,
				false, nil, memory.DefaultAllocator).(encoding.BooleanEncoder)
			encoder.Put(values)
			buf, _ := encoder.FlushValues()
			defer buf.Release()

			decoder := encoding.NewDecoder(parquet.Types.Boolean, parquet.Encodings.Plain, nil, memory.DefaultAllocator)
			b.ResetTimer()
			b.SetBytes(int64(len(values)))
			for n := 0; n < b.N; n++ {
				decoder.SetData(sz, buf.Bytes())
				decoder.(encoding.BooleanDecoder).Decode(output)
			}
		})
	}
}

func BenchmarkPlainDecodingInt32(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			output := make([]int32, sz)
			values := make([]int32, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int32, parquet.Encodings.Plain,
				false, nil, memory.DefaultAllocator).(encoding.Int32Encoder)
			encoder.Put(values)
			buf, _ := encoder.FlushValues()
			defer buf.Release()

			decoder := encoding.NewDecoder(parquet.Types.Int32, parquet.Encodings.Plain, nil, memory.DefaultAllocator)
			b.ResetTimer()
			b.SetBytes(int64(len(values)))
			for n := 0; n < b.N; n++ {
				decoder.SetData(sz, buf.Bytes())
				decoder.(encoding.Int32Decoder).Decode(output)
			}
		})
	}
}

func BenchmarkMemoTableFloat64(b *testing.B) {
	tests := []struct {
		nunique int32
		nvalues int64
	}{
		{100, 65535},
		{1000, 65535},
		{5000, 65535},
	}

	for _, tt := range tests {
		b.Run(fmt.Sprintf("%d unique n %d", tt.nunique, tt.nvalues), func(b *testing.B) {
			rag := testutils.NewRandomArrayGenerator(0)
			dict := rag.Float64(int64(tt.nunique), 0)
			indices := rag.Int32(tt.nvalues, 0, int32(tt.nunique)-1, 0)

			values := make([]float64, tt.nvalues)
			for idx := range values {
				values[idx] = dict.Value(int(indices.Value(idx)))
			}

			b.ResetTimer()
			b.Run("go map", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := encoding.NewFloat64MemoTable(memory.DefaultAllocator)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})
			b.ResetTimer()
			b.Run("xxh3", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := hashing.NewMemoTable[float64](0)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})
		})
	}
}

func BenchmarkMemoTableInt32(b *testing.B) {
	tests := []struct {
		nunique int32
		nvalues int64
	}{
		{100, 65535},
		{1000, 65535},
		{5000, 65535},
	}

	for _, tt := range tests {
		b.Run(fmt.Sprintf("%d unique n %d", tt.nunique, tt.nvalues), func(b *testing.B) {
			rag := testutils.NewRandomArrayGenerator(0)
			dict := rag.Int32(int64(tt.nunique), 0, math.MaxInt32-1, 0)
			indices := rag.Int32(tt.nvalues, 0, int32(tt.nunique)-1, 0)

			values := make([]int32, tt.nvalues)
			for idx := range values {
				values[idx] = dict.Value(int(indices.Value(idx)))
			}
			b.ResetTimer()
			b.Run("xxh3", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := hashing.NewMemoTable[int32](0)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})

			b.Run("go map", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := encoding.NewInt32MemoTable(memory.DefaultAllocator)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})
		})
	}
}

func BenchmarkMemoTable(b *testing.B) {
	tests := []struct {
		nunique int32
		minLen  int32
		maxLen  int32
		nvalues int64
	}{
		{100, 32, 32, 65535},
		{100, 8, 32, 65535},
		{1000, 32, 32, 65535},
		{1000, 8, 32, 65535},
		{5000, 32, 32, 65535},
		{5000, 8, 32, 65535},
	}

	for _, tt := range tests {
		b.Run(fmt.Sprintf("%d unique len %d-%d n %d", tt.nunique, tt.minLen, tt.maxLen, tt.nvalues), func(b *testing.B) {

			rag := testutils.NewRandomArrayGenerator(0)
			dict := rag.ByteArray(int64(tt.nunique), tt.minLen, tt.maxLen, 0).(*array.String)
			indices := rag.Int32(tt.nvalues, 0, int32(tt.nunique)-1, 0)

			values := make([]parquet.ByteArray, tt.nvalues)
			for idx := range values {
				values[idx] = []byte(dict.Value(int(indices.Value(idx))))
			}

			b.ResetTimer()

			b.Run("xxh3", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := hashing.NewBinaryMemoTable(memory.DefaultAllocator, 0, -1)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
					tbl.Release()
				}
			})
			b.ResetTimer()
			b.Run("go map", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := encoding.NewBinaryMemoTable(memory.DefaultAllocator)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
					tbl.Release()
				}
			})
		})
	}
}

func BenchmarkMemoTableAllUnique(b *testing.B) {
	tests := []struct {
		minLen  int32
		maxLen  int32
		nvalues int64
	}{
		{32, 32, 1024},
		{8, 32, 1024},
		{32, 32, 32767},
		{8, 32, 32767},
		{32, 32, 65535},
		{8, 32, 65535},
	}
	for _, tt := range tests {
		b.Run(fmt.Sprintf("values %d len %d-%d", tt.nvalues, tt.minLen, tt.maxLen), func(b *testing.B) {

			rag := testutils.NewRandomArrayGenerator(0)
			dict := rag.ByteArray(tt.nvalues, tt.minLen, tt.maxLen, 0).(*array.String)

			values := make([]parquet.ByteArray, tt.nvalues)
			for idx := range values {
				values[idx] = []byte(dict.Value(idx))
			}

			b.ResetTimer()
			b.Run("go map", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := encoding.NewBinaryMemoTable(memory.DefaultAllocator)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nvalues) {
						b.Fatal(tbl.Size(), tt.nvalues)
					}
					tbl.Release()
				}
			})

			b.Run("xxh3", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := hashing.NewBinaryMemoTable(memory.DefaultAllocator, 0, -1)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nvalues) {
						b.Fatal(tbl.Size(), tt.nvalues)
					}
					tbl.Release()
				}
			})
		})
	}

}

func BenchmarkEncodeDictByteArray(b *testing.B) {
	const (
		nunique = 100
		minLen  = 8
		maxLen  = 32
		nvalues = 65535
	)

	rag := testutils.NewRandomArrayGenerator(0)
	dict := rag.ByteArray(nunique, minLen, maxLen, 0).(*array.String)
	indices := rag.Int32(nvalues, 0, nunique-1, 0)

	values := make([]parquet.ByteArray, nvalues)
	for idx := range values {
		values[idx] = []byte(dict.Value(int(indices.Value(idx))))
	}
	col := schema.NewColumn(schema.NewByteArrayNode("bytearray", parquet.Repetitions.Required, -1), 0, 0)

	out := make([]byte, nunique*(maxLen+arrow.Uint32SizeBytes))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc := encoding.NewEncoder(parquet.Types.ByteArray, parquet.Encodings.PlainDict, true, col, memory.DefaultAllocator).(*encoding.DictByteArrayEncoder)
		enc.Put(values)
		enc.WriteDict(out)
	}
}

func BenchmarkEncodeDictByteArrayPutArrow(b *testing.B) {
	const (
		nunique = 100
		minLen  = 8
		maxLen  = 32
		nvalues = 65535
	)

	rng := rand.New(rand.NewPCG(0, 0))
	dict := make([][]byte, nunique)
	for i := range dict {
		n := minLen + rng.IntN(maxLen-minLen+1)
		buf := make([]byte, n)
		for j := range buf {
			buf[j] = byte('a' + rng.IntN(26))
		}
		dict[i] = buf
	}

	offsets := make([]int32, nvalues+1)
	data := make([]byte, 0, nvalues*maxLen)
	for i := range nvalues {
		data = append(data, dict[rng.IntN(nunique)]...)
		offsets[i+1] = int32(len(data))
	}
	col := schema.NewColumn(schema.NewByteArrayNode("bytearray", parquet.Repetitions.Required, -1), 0, 0)

	out := make([]byte, nunique*(maxLen+arrow.Uint32SizeBytes))
	b.SetBytes(int64(len(data)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc := encoding.NewEncoder(parquet.Types.ByteArray, parquet.Encodings.PlainDict, true, col, memory.DefaultAllocator).(*encoding.DictByteArrayEncoder)
		enc.PutArrow(data, offsets)
		enc.WriteDict(out)
		enc.Release()
	}
}

func BenchmarkEncodeDictFixedLenByteArray(b *testing.B) {
	const (
		nunique = 100
		nvalues = 65535
	)

	for _, width := range []int{8, 16, 32} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			values := make([]parquet.FixedLenByteArray, nvalues)
			for i := range values {
				value := make([]byte, width)
				unique := uint32(i % nunique)
				for j := 0; j < 4; j++ {
					value[j] = byte(unique >> uint(8*j))
				}
				for j := 4; j < width; j++ {
					value[j] = byte(j)
				}
				values[i] = value
			}

			col := schema.NewColumn(schema.NewFixedLenByteArrayNode(
				"fixedlenbytearray", parquet.Repetitions.Required, int32(width), -1), 0, 0)
			b.SetBytes(int64(nvalues * width))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				enc := encoding.NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.PlainDict,
					true, col, memory.DefaultAllocator).(*encoding.DictFixedLenByteArrayEncoder)
				enc.Put(values)
				buf, err := enc.FlushValues()
				if err != nil {
					b.Fatal(err)
				}
				buf.Release()
				enc.Release()
			}
		})
	}
}

func BenchmarkEncodeDictInt96(b *testing.B) {
	const (
		nunique = 100
		nvalues = 65535
	)

	values := make([]parquet.Int96, nvalues)
	for i := range values {
		values[i] = parquet.NewInt96([3]uint32{uint32(i % nunique), 0, 0})
	}
	col := schema.NewColumn(schema.NewInt96Node("int96", parquet.Repetitions.Required, -1), 0, 0)

	b.SetBytes(int64(nvalues * parquet.Int96SizeBytes))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc := encoding.NewEncoder(parquet.Types.Int96, parquet.Encodings.PlainDict,
			true, col, memory.DefaultAllocator).(*encoding.DictInt96Encoder)
		enc.Put(values)
		buf, err := enc.FlushValues()
		if err != nil {
			b.Fatal(err)
		}
		buf.Release()
		enc.Release()
	}
}

func benchmarkEncodeDictNumeric[T int32 | int64 | float32 | float64](b *testing.B, typ parquet.Type, col *schema.Column, valueSize int64) {
	const (
		nunique = 100
		nvalues = 65535
	)

	values := make([]T, nvalues)
	for idx := range values {
		values[idx] = T(idx % nunique)
	}

	b.SetBytes(int64(len(values)) * valueSize)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		enc := encoding.NewEncoder(typ, parquet.Encodings.PlainDict, true, col, memory.DefaultAllocator).(encoding.Encoder[T])
		enc.Put(values)
		buf, err := enc.FlushValues()
		if err != nil {
			b.Fatal(err)
		}
		buf.Release()
		enc.Release()
	}
}

func BenchmarkEncodeDictNumeric(b *testing.B) {
	b.Run("int32", func(b *testing.B) {
		col := schema.NewColumn(schema.NewInt32Node("int32", parquet.Repetitions.Required, -1), 0, 0)
		benchmarkEncodeDictNumeric[int32](b, parquet.Types.Int32, col, int64(arrow.Int32SizeBytes))
	})
	b.Run("int64", func(b *testing.B) {
		col := schema.NewColumn(schema.NewInt64Node("int64", parquet.Repetitions.Required, -1), 0, 0)
		benchmarkEncodeDictNumeric[int64](b, parquet.Types.Int64, col, int64(arrow.Int64SizeBytes))
	})
	b.Run("float32", func(b *testing.B) {
		col := schema.NewColumn(schema.NewFloat32Node("float32", parquet.Repetitions.Required, -1), 0, 0)
		benchmarkEncodeDictNumeric[float32](b, parquet.Types.Float, col, int64(arrow.Float32SizeBytes))
	})
	b.Run("float64", func(b *testing.B) {
		col := schema.NewColumn(schema.NewFloat64Node("float64", parquet.Repetitions.Required, -1), 0, 0)
		benchmarkEncodeDictNumeric[float64](b, parquet.Types.Double, col, int64(arrow.Float64SizeBytes))
	})
}

func BenchmarkEncodePlainByteArray(b *testing.B) {
	const nvalues = 1 << 20
	validBits := bytes.Repeat([]byte{0xff}, nvalues/8)

	for _, width := range []int{4, 16, 64} {
		value := bytes.Repeat([]byte{'a'}, width)
		values := make([]parquet.ByteArray, nvalues)
		for i := range values {
			values[i] = value
		}

		for _, tc := range []struct {
			name string
			put  func(encoding.ByteArrayEncoder)
		}{
			{name: "Put", put: func(enc encoding.ByteArrayEncoder) { enc.Put(values) }},
			{name: "PutSpaced", put: func(enc encoding.ByteArrayEncoder) { enc.PutSpaced(values, validBits, 0) }},
		} {
			b.Run(fmt.Sprintf("width=%d/%s", width, tc.name), func(b *testing.B) {
				b.SetBytes(int64(nvalues * (width + arrow.Uint32SizeBytes)))
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					enc := encoding.NewEncoder(parquet.Types.ByteArray, parquet.Encodings.Plain, false, nil, memory.DefaultAllocator).(encoding.ByteArrayEncoder)
					tc.put(enc)
					if got, want := enc.EstimatedDataEncodedSize(), int64(nvalues*(width+arrow.Uint32SizeBytes)); got != want {
						b.Fatalf("encoded size = %d, want %d", got, want)
					}
					enc.Release()
				}
			})
		}
	}
}

func BenchmarkDecodeDictByteArray(b *testing.B) {
	const (
		nunique = 100
		minLen  = 32
		maxLen  = 32
		nvalues = 65535
	)

	rag := testutils.NewRandomArrayGenerator(0)
	dict := rag.ByteArray(nunique, minLen, maxLen, 0).(*array.String)
	indices := rag.Int32(nvalues, 0, nunique-1, 0)

	values := make([]parquet.ByteArray, nvalues)
	for idx := range values {
		values[idx] = []byte(dict.Value(int(indices.Value(idx))))
	}

	col := schema.NewColumn(schema.NewByteArrayNode("bytearray", parquet.Repetitions.Required, -1), 0, 0)
	enc := encoding.NewEncoder(parquet.Types.ByteArray, parquet.Encodings.PlainDict, true, col, memory.DefaultAllocator).(*encoding.DictByteArrayEncoder)
	enc.Put(values)

	dictBuf := make([]byte, enc.DictEncodedSize())
	enc.WriteDict(dictBuf)

	idxBuf := make([]byte, enc.EstimatedDataEncodedSize())
	enc.WriteIndices(idxBuf)

	out := make([]parquet.ByteArray, nvalues)

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		dec := encoding.NewDecoder(parquet.Types.ByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator)
		dec.SetData(nunique, dictBuf)
		dictDec := encoding.NewDictDecoder(parquet.Types.ByteArray, col, memory.DefaultAllocator).(*encoding.DictByteArrayDecoder)
		dictDec.SetDict(dec)
		dictDec.SetData(nvalues, idxBuf)

		dictDec.Decode(out)
	}
}

func BenchmarkDecodeDictByteArrayReuse(b *testing.B) {
	const nunique = 100

	for _, nvalues := range []int{64, 1024, 8192} {
		b.Run(fmt.Sprintf("values=%d", nvalues), func(b *testing.B) {
			rag := testutils.NewRandomArrayGenerator(0)
			dict := rag.ByteArray(nunique, 32, 32, 0).(*array.String)
			indices := rag.Int32(int64(nvalues), 0, nunique-1, 0)

			values := make([]parquet.ByteArray, nvalues)
			for idx := range values {
				values[idx] = []byte(dict.Value(int(indices.Value(idx))))
			}

			col := schema.NewColumn(schema.NewByteArrayNode("bytearray", parquet.Repetitions.Required, -1), 0, 0)
			enc := encoding.NewEncoder(parquet.Types.ByteArray, parquet.Encodings.PlainDict, true, col, memory.DefaultAllocator).(*encoding.DictByteArrayEncoder)
			enc.Put(values)

			dictBuf := make([]byte, enc.DictEncodedSize())
			enc.WriteDict(dictBuf)
			idxBuf := make([]byte, enc.EstimatedDataEncodedSize())
			n, err := enc.WriteIndices(idxBuf)
			if err != nil {
				b.Fatal(err)
			}
			idxBuf = idxBuf[:n]

			dec := encoding.NewDecoder(parquet.Types.ByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator)
			if err := dec.SetData(nunique, dictBuf); err != nil {
				b.Fatal(err)
			}
			dictDec := encoding.NewDictDecoder(parquet.Types.ByteArray, col, memory.DefaultAllocator).(*encoding.DictByteArrayDecoder)
			dictDec.SetDict(dec)
			out := make([]parquet.ByteArray, nvalues)

			b.SetBytes(int64(nvalues))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := dictDec.SetData(nvalues, idxBuf); err != nil {
					b.Fatal(err)
				}
				decoded, err := dictDec.Decode(out)
				if err != nil {
					b.Fatal(err)
				}
				if decoded != nvalues {
					b.Fatalf("decoded %d values, want %d", decoded, nvalues)
				}
			}
		})
	}
}

func BenchmarkDictDecoderSetDataReuse(b *testing.B) {
	column := schema.NewColumn(schema.NewInt32Node("int32", parquet.Repetitions.Required, -1), 0, 0)
	decoder := encoding.NewDictDecoder(parquet.Types.Int32, column, memory.DefaultAllocator)
	data := []byte{1}
	if err := decoder.SetData(1024, data); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := decoder.SetData(1024, data); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkByteStreamSplitEncodingInt32(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]int32, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int32, parquet.Encodings.ByteStreamSplit,
				false, nil, memory.DefaultAllocator).(encoding.Int32Encoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int32SizeBytes))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkByteStreamSplitDecodingInt32(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			output := make([]int32, sz)
			values := make([]int32, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int32, parquet.Encodings.ByteStreamSplit,
				false, nil, memory.DefaultAllocator).(encoding.Int32Encoder)
			encoder.Put(values)
			buf, _ := encoder.FlushValues()
			defer buf.Release()

			decoder := encoding.NewDecoder(parquet.Types.Int32, parquet.Encodings.ByteStreamSplit, nil, memory.DefaultAllocator)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int32SizeBytes))
			for n := 0; n < b.N; n++ {
				decoder.SetData(sz, buf.Bytes())
				decoder.(encoding.Int32Decoder).Decode(output)
			}
		})
	}
}

func BenchmarkByteStreamSplitDecodingInt32Batched(b *testing.B) {
	const batchSize = 512
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			output := make([]int32, sz)
			values := make([]int32, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int32, parquet.Encodings.ByteStreamSplit,
				false, nil, memory.DefaultAllocator).(encoding.Int32Encoder)
			encoder.Put(values)
			buf, _ := encoder.FlushValues()
			defer buf.Release()

			decoder := encoding.NewDecoder(parquet.Types.Int32, parquet.Encodings.ByteStreamSplit, nil, memory.DefaultAllocator)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int32SizeBytes))
			for n := 0; n < b.N; n++ {
				decoder.SetData(sz, buf.Bytes())
				for batch := 0; batch*batchSize < sz; batch++ {
					offset := batch * batchSize
					decoder.(encoding.Int32Decoder).Decode(output[offset : offset+batchSize])
				}
			}
		})
	}
}

func BenchmarkByteStreamSplitEncodingInt64(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]int64, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int64, parquet.Encodings.ByteStreamSplit,
				false, nil, memory.DefaultAllocator).(encoding.Int64Encoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkByteStreamSplitDecodingInt64(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			output := make([]int64, sz)
			values := make([]int64, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int64, parquet.Encodings.ByteStreamSplit,
				false, nil, memory.DefaultAllocator).(encoding.Int64Encoder)
			encoder.Put(values)
			buf, _ := encoder.FlushValues()
			defer buf.Release()

			decoder := encoding.NewDecoder(parquet.Types.Int64, parquet.Encodings.ByteStreamSplit, nil, memory.DefaultAllocator)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
			for n := 0; n < b.N; n++ {
				decoder.SetData(sz, buf.Bytes())
				decoder.(encoding.Int64Decoder).Decode(output)
			}
		})
	}
}

func BenchmarkByteStreamSplitEncodingFixedLenByteArray(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]parquet.FixedLenByteArray, sz)
			for idx := range values {
				values[idx] = []byte{0x12, 0x34, 0x56, 0x78}
			}

			arraySize := len(values[0])
			col := schema.NewColumn(schema.NewFixedLenByteArrayNode("fixedlenbytearray", parquet.Repetitions.Required, int32(arraySize), -1), 0, 0)
			encoder := encoding.NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.ByteStreamSplit,
				false, col, memory.DefaultAllocator).(encoding.FixedLenByteArrayEncoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arraySize))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkByteStreamSplitDecodingFixedLenByteArray(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			output := make([]parquet.FixedLenByteArray, sz)
			values := make([]parquet.FixedLenByteArray, sz)
			for idx := range values {
				values[idx] = []byte{0x12, 0x34, 0x56, 0x78}
			}

			arraySize := len(values[0])
			col := schema.NewColumn(schema.NewFixedLenByteArrayNode("fixedlenbytearray", parquet.Repetitions.Required, int32(arraySize), -1), 0, 0)
			encoder := encoding.NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.ByteStreamSplit,
				false, col, memory.DefaultAllocator).(encoding.FixedLenByteArrayEncoder)
			encoder.Put(values)
			buf, _ := encoder.FlushValues()
			defer buf.Release()

			decoder := encoding.NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.ByteStreamSplit, col, memory.DefaultAllocator)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arraySize))
			for n := 0; n < b.N; n++ {
				decoder.SetData(sz, buf.Bytes())
				decoder.(encoding.FixedLenByteArrayDecoder).Decode(output)
			}
		})
	}
}

func BenchmarkByteStreamSplitDecodingFixedLenByteArrayColdOutput(b *testing.B) {
	for _, width := range []int{2, 4, 8, 16, 32} {
		for _, size := range []int{MINSIZE, MAXSIZE} {
			b.Run(fmt.Sprintf("width %d/len %d", width, size), func(b *testing.B) {
				values := make([]parquet.FixedLenByteArray, size)
				for idx := range values {
					values[idx] = make(parquet.FixedLenByteArray, width)
					for byteIdx := range values[idx] {
						values[idx][byteIdx] = byte(idx + byteIdx)
					}
				}

				col := schema.NewColumn(schema.NewFixedLenByteArrayNode("fixedlenbytearray", parquet.Repetitions.Required, int32(width), -1), 0, 0)
				encoder := encoding.NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.ByteStreamSplit,
					false, col, memory.DefaultAllocator).(encoding.FixedLenByteArrayEncoder)
				encoder.Put(values)
				buf, err := encoder.FlushValues()
				if err != nil {
					b.Fatal(err)
				}
				defer buf.Release()

				decoder := encoding.NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.ByteStreamSplit, col, memory.DefaultAllocator).(encoding.FixedLenByteArrayDecoder)
				b.ReportAllocs()
				b.SetBytes(int64(size * width))
				b.ResetTimer()
				for b.Loop() {
					output := make([]parquet.FixedLenByteArray, size)
					if err := decoder.SetData(size, buf.Bytes()); err != nil {
						b.Fatal(err)
					}
					decoded, err := decoder.Decode(output)
					if err != nil {
						b.Fatal(err)
					}
					if decoded != size {
						b.Fatalf("decoded %d values, want %d", decoded, size)
					}
				}
			})
		}
	}
}

func BenchmarkDeltaBinaryPackedEncodingInt32(b *testing.B) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len %d", sz), func(b *testing.B) {
			values := make([]int32, sz)
			for idx := range values {
				values[idx] = 64
			}
			encoder := encoding.NewEncoder(parquet.Types.Int32, parquet.Encodings.DeltaBinaryPacked,
				false, nil, memory.DefaultAllocator).(encoding.Int32Encoder)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int32SizeBytes))
			for n := 0; n < b.N; n++ {
				encoder.Put(values)
				buf, _ := encoder.FlushValues()
				buf.Release()
			}
		})
	}
}

func BenchmarkDeltaBinaryPackedDecodingInt32(b *testing.B) {
	patterns := []struct {
		name   string
		values func(int) []int32
	}{
		{"constant", func(size int) []int32 {
			values := make([]int32, size)
			for idx := range values {
				values[idx] = 64
			}
			return values
		}},
		{"varying-small-deltas", func(size int) []int32 {
			values := make([]int32, size)
			for idx := 1; idx < size; idx++ {
				values[idx] = values[idx-1] + int32(idx%8)
			}
			return values
		}},
		{"alternating-wide-deltas", func(size int) []int32 {
			values := make([]int32, size)
			for idx := 1; idx < size; idx++ {
				if idx%2 == 0 {
					values[idx] = values[idx-1] + 1_000_000
				} else {
					values[idx] = values[idx-1] - 1_000_000
				}
			}
			return values
		}},
	}

	for _, pattern := range patterns {
		b.Run(pattern.name, func(b *testing.B) {
			benchmarkDeltaBinaryPackedDecodingInt32(b, pattern.values)
		})
	}
}

func benchmarkDeltaBinaryPackedDecodingInt32(b *testing.B, makeValues func(int) []int32) {
	for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
		b.Run(fmt.Sprintf("len-%d", sz), func(b *testing.B) {
			output := make([]int32, sz)
			values := makeValues(sz)
			encoder := encoding.NewEncoder(parquet.Types.Int32, parquet.Encodings.DeltaBinaryPacked,
				false, nil, memory.DefaultAllocator).(encoding.Int32Encoder)
			encoder.Put(values)
			buf, _ := encoder.FlushValues()
			defer buf.Release()

			decoder := encoding.NewDecoder(parquet.Types.Int32, parquet.Encodings.DeltaBinaryPacked, nil, memory.DefaultAllocator)
			b.ResetTimer()
			b.SetBytes(int64(len(values) * arrow.Int32SizeBytes))
			b.ReportAllocs()
			for n := 0; n < b.N; n++ {
				decoder.SetData(sz, buf.Bytes())
				decoder.(encoding.Int32Decoder).Decode(output)
			}
		})
	}
}

func BenchmarkDeltaBinaryPackedDecodingInt64(b *testing.B) {
	patterns := []struct {
		name   string
		values func(int) []int64
	}{
		{"varying-timestamp-deltas", func(size int) []int64 {
			values := make([]int64, size)
			for idx := 1; idx < size; idx++ {
				values[idx] = values[idx-1] + 1_000_000 + int64(idx%1024)
			}
			return values
		}},
		{"alternating-wide-deltas", func(size int) []int64 {
			values := make([]int64, size)
			for idx := 1; idx < size; idx++ {
				if idx%2 == 0 {
					values[idx] = values[idx-1] + 1_000_000_000_000
				} else {
					values[idx] = values[idx-1] - 1_000_000_000_000
				}
			}
			return values
		}},
	}

	for _, pattern := range patterns {
		b.Run(pattern.name, func(b *testing.B) {
			for sz := MINSIZE; sz < MAXSIZE+1; sz *= 2 {
				b.Run(fmt.Sprintf("len-%d", sz), func(b *testing.B) {
					output := make([]int64, sz)
					values := pattern.values(sz)
					encoder := encoding.NewEncoder(parquet.Types.Int64, parquet.Encodings.DeltaBinaryPacked,
						false, nil, memory.DefaultAllocator).(encoding.Int64Encoder)
					encoder.Put(values)
					buf, _ := encoder.FlushValues()
					defer buf.Release()

					decoder := encoding.NewDecoder(parquet.Types.Int64, parquet.Encodings.DeltaBinaryPacked, nil, memory.DefaultAllocator)
					b.ResetTimer()
					b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
					b.ReportAllocs()
					for n := 0; n < b.N; n++ {
						decoder.SetData(sz, buf.Bytes())
						decoder.(encoding.Int64Decoder).Decode(output)
					}
				})
			}
		})
	}
}

// Extended MemoTable benchmarks for int64
func BenchmarkMemoTableInt64(b *testing.B) {
	tests := []struct {
		nunique int32
		nvalues int64
	}{
		{100, 65535},
		{1000, 65535},
		{5000, 65535},
	}

	for _, tt := range tests {
		b.Run(fmt.Sprintf("%d unique n %d", tt.nunique, tt.nvalues), func(b *testing.B) {
			rag := testutils.NewRandomArrayGenerator(0)
			dict := rag.Int64(int64(tt.nunique), 0, math.MaxInt64-1, 0)
			indices := rag.Int32(tt.nvalues, 0, int32(tt.nunique)-1, 0)

			values := make([]int64, tt.nvalues)
			for idx := range values {
				values[idx] = dict.Value(int(indices.Value(idx)))
			}
			b.ResetTimer()
			b.Run("xxh3", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := hashing.NewMemoTable[int64](0)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})

			b.Run("go map", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := encoding.NewInt64MemoTable(memory.DefaultAllocator)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})
		})
	}
}

// Extended MemoTable benchmarks for float32
func BenchmarkMemoTableFloat32(b *testing.B) {
	tests := []struct {
		nunique int32
		nvalues int64
	}{
		{100, 65535},
		{1000, 65535},
		{5000, 65535},
	}

	for _, tt := range tests {
		b.Run(fmt.Sprintf("%d unique n %d", tt.nunique, tt.nvalues), func(b *testing.B) {
			rag := testutils.NewRandomArrayGenerator(0)
			// Generate float32 by converting float64 to float32
			dict64 := rag.Float64(int64(tt.nunique), 0)
			dict := make([]float32, tt.nunique)
			for i := range dict {
				dict[i] = float32(dict64.Value(i))
			}
			indices := rag.Int32(tt.nvalues, 0, int32(tt.nunique)-1, 0)

			values := make([]float32, tt.nvalues)
			for idx := range values {
				values[idx] = dict[indices.Value(idx)]
			}

			b.ResetTimer()
			b.Run("xxh3", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := hashing.NewMemoTable[float32](0)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})
			b.ResetTimer()
			b.Run("go map", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					tbl := encoding.NewFloat32MemoTable(memory.DefaultAllocator)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})
		})
	}
}

// High cardinality benchmark
func BenchmarkMemoTableHighCardinality(b *testing.B) {
	tests := []struct {
		nunique int32
		nvalues int64
	}{
		{100000, 1000000},
		{500000, 1000000},
		{1000000, 1000000},
	}

	for _, tt := range tests {
		b.Run(fmt.Sprintf("%d unique n %d", tt.nunique, tt.nvalues), func(b *testing.B) {
			// Random generation does not guarantee uniqueness, so seed the first
			// nunique slots with distinct values (satisfying the exact
			// tbl.Size() == nunique assertion) and back-fill the rest randomly.
			values := make([]int32, tt.nvalues)
			for i := int32(0); i < tt.nunique; i++ {
				values[i] = i
			}
			if extra := tt.nvalues - int64(tt.nunique); extra > 0 {
				rag := testutils.NewRandomArrayGenerator(0)
				indices := rag.Int32(extra, 0, tt.nunique-1, 0)
				for i := int64(0); i < extra; i++ {
					values[int64(tt.nunique)+i] = indices.Value(int(i))
				}
			}
			b.ResetTimer()
			b.Run("xxh3", func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					tbl := hashing.NewMemoTable[int32](0)
					for _, v := range values {
						tbl.GetOrInsert(v)
					}
					if tbl.Size() != int(tt.nunique) {
						b.Fatal(tbl.Size(), tt.nunique)
					}
				}
			})
		})
	}
}

// NaN handling benchmark for float types
func BenchmarkMemoTableNaN(b *testing.B) {
	b.Run("float64", func(b *testing.B) {
		values := make([]float64, 10000)
		for idx := range values {
			if idx%10 == 0 {
				values[idx] = math.NaN()
			} else {
				values[idx] = float64(idx % 100)
			}
		}

		b.Run("xxh3", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := hashing.NewMemoTable[float64](0)
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})

		b.Run("go map", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := encoding.NewFloat64MemoTable(memory.DefaultAllocator)
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})
	})

	b.Run("float32", func(b *testing.B) {
		values := make([]float32, 10000)
		for idx := range values {
			if idx%10 == 0 {
				values[idx] = float32(math.NaN())
			} else {
				values[idx] = float32(idx % 100)
			}
		}

		b.Run("xxh3", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := hashing.NewMemoTable[float32](0)
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})

		b.Run("go map", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := encoding.NewFloat32MemoTable(memory.DefaultAllocator)
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})
	})
}

// Infinity handling benchmark for float types
func BenchmarkMemoTableInfinity(b *testing.B) {
	b.Run("float64", func(b *testing.B) {
		values := make([]float64, 10000)
		for idx := range values {
			switch idx % 10 {
			case 0:
				values[idx] = math.Inf(1)
			case 1:
				values[idx] = math.Inf(-1)
			default:
				values[idx] = float64(idx % 100)
			}
		}

		b.Run("xxh3", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := hashing.NewMemoTable[float64](0)
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})

		b.Run("go map", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := encoding.NewFloat64MemoTable(memory.DefaultAllocator)
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})
	})
}

// Null handling benchmark
func BenchmarkMemoTableNullHandling(b *testing.B) {
	b.Run("int32 with nulls", func(b *testing.B) {
		rag := testutils.NewRandomArrayGenerator(0)
		dict := rag.Int32(1000, 0, math.MaxInt32-1, 0)
		indices := rag.Int32(65535, 0, 999, 0)

		values := make([]int32, 65535)
		for idx := range values {
			values[idx] = dict.Value(int(indices.Value(idx)))
		}

		b.Run("xxh3", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := hashing.NewMemoTable[int32](0)
				tbl.GetOrInsertNull()
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})

		b.Run("go map", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := encoding.NewInt32MemoTable(memory.DefaultAllocator)
				tbl.GetOrInsertNull()
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
			}
		})
	})

	b.Run("binary with nulls", func(b *testing.B) {
		rag := testutils.NewRandomArrayGenerator(0)
		dict := rag.ByteArray(1000, 8, 32, 0).(*array.String)
		indices := rag.Int32(65535, 0, 999, 0)

		values := make([]parquet.ByteArray, 65535)
		for idx := range values {
			values[idx] = []byte(dict.Value(int(indices.Value(idx))))
		}

		b.Run("xxh3", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := hashing.NewBinaryMemoTable(memory.DefaultAllocator, 0, -1)
				tbl.GetOrInsertNull()
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
				tbl.Release()
			}
		})

		b.Run("go map", func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				tbl := encoding.NewBinaryMemoTable(memory.DefaultAllocator)
				tbl.GetOrInsertNull()
				for _, v := range values {
					tbl.GetOrInsert(v)
				}
				tbl.Release()
			}
		})
	})
}
