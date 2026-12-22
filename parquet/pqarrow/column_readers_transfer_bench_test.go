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

package pqarrow

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
)

func BenchmarkTransferInteger(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"1K", 1_000}, {"64K", 64_000}, {"1M", 1_000_000}} {
		b.Run("Int32ToInt8/"+tc.name, func(b *testing.B) {
			size := tc.size
			values := make([]int32, size)
			for i := range values {
				values[i] = int32(i*31 - 1_000_000)
			}
			rdr := &integerTransferRecordReader{
				physicalType: parquet.Types.Int32,
				values:       arrow.Int32Traits.CastToBytes(values),
				length:       len(values),
			}

			b.ReportAllocs()
			b.SetBytes(int64(len(values) * arrow.Int32SizeBytes))
			b.ResetTimer()
			for range b.N {
				data := transferInt(rdr, arrow.PrimitiveTypes.Int8)
				data.Release()
			}
		})

		b.Run("Int64ToUint64/"+tc.name, func(b *testing.B) {
			size := tc.size
			values := make([]int64, size)
			for i := range values {
				values[i] = int64(i)*6364136223846793005 - 1
			}
			rdr := &integerTransferRecordReader{
				physicalType: parquet.Types.Int64,
				values:       arrow.Int64Traits.CastToBytes(values),
				length:       len(values),
			}

			b.ReportAllocs()
			b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
			b.ResetTimer()
			for range b.N {
				data := transferInt(rdr, arrow.PrimitiveTypes.Uint64)
				data.Release()
			}
		})
	}
}

func BenchmarkTransferDecimalInteger(b *testing.B) {
	for _, tc := range []struct {
		name string
		size int
	}{{"1K", 1_000}, {"64K", 64_000}, {"1M", 1_000_000}} {
		size := tc.size
		values := make([]int64, size)
		for i := range values {
			values[i] = int64(i%1_000_000) - 500_000
		}
		rdr := &integerTransferRecordReader{
			physicalType: parquet.Types.Int64,
			values:       arrow.Int64Traits.CastToBytes(values),
			length:       len(values),
		}

		b.Run("Int64ToDecimal128/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
			b.ResetTimer()
			for range b.N {
				data, err := transferDecimalInteger(rdr, &arrow.Decimal128Type{Precision: 18})
				if err != nil {
					b.Fatal(err)
				}
				data.Release()
			}
		})

		b.Run("Int64ToDecimal256/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
			b.ResetTimer()
			for range b.N {
				data, err := transferDecimalInteger(rdr, &arrow.Decimal256Type{Precision: 18})
				if err != nil {
					b.Fatal(err)
				}
				data.Release()
			}
		})
	}
}

func makeBenchFixedSizeBinary(b *testing.B, size, byteWidth int, nullable bool) arrow.Array {
	b.Helper()
	bldr := array.NewFixedSizeBinaryBuilder(memory.DefaultAllocator, &arrow.FixedSizeBinaryType{ByteWidth: byteWidth})
	defer bldr.Release()
	bldr.Reserve(size)

	var scratch [32]byte
	for i := range size {
		if nullable && i%4 == 0 {
			bldr.AppendNull()
			continue
		}
		v := uint64(i)*6364136223846793005 + 1
		if i&1 == 1 {
			v = ^v
		}
		binary.BigEndian.PutUint64(scratch[0:8], v)
		binary.BigEndian.PutUint64(scratch[8:16], v^0x5555555555555555)
		binary.BigEndian.PutUint64(scratch[16:24], v+0x123456789abcdef0)
		binary.BigEndian.PutUint64(scratch[24:32], ^v)
		bldr.Append(scratch[32-byteWidth:])
	}
	return bldr.NewArray()
}

func makeBenchByteArrayDecimal(b *testing.B, size int, nullable bool) arrow.Array {
	b.Helper()
	bldr := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer bldr.Release()
	bldr.Reserve(size)
	bldr.ReserveData(size * 12)

	var scratch [16]byte
	for i := range size {
		if nullable && i%4 == 0 {
			bldr.AppendNull()
			continue
		}
		w := 4 + (i % 13)
		v := uint64(i)*6364136223846793005 + 1
		if i&1 == 1 {
			v = ^v
		}
		binary.BigEndian.PutUint64(scratch[0:8], v)
		binary.BigEndian.PutUint64(scratch[8:16], ^v)
		bldr.Append(scratch[16-w:])
	}
	return bldr.NewArray()
}

func runDecimalTransferBench(b *testing.B, arr arrow.Array, dt arrow.DataType, bytesPerOp int64) {
	b.Helper()
	rdr := &binaryTransferRecordReader{chunks: []arrow.Array{arr}}
	b.ReportAllocs()
	b.SetBytes(bytesPerOp)
	b.ResetTimer()
	for range b.N {
		chunked, err := transferDecimalBytes(rdr, dt)
		if err != nil {
			b.Fatal(err)
		}
		chunked.Release()
	}
}

func BenchmarkTransferDecimalBytes(b *testing.B) {
	const size = 64_000

	flbaCases := []struct {
		name      string
		byteWidth int
		dt        arrow.DataType
	}{
		{"Decimal128_FLBA8", 8, &arrow.Decimal128Type{Precision: 18, Scale: 2}},
		{"Decimal128_FLBA12", 12, &arrow.Decimal128Type{Precision: 28, Scale: 2}},
		{"Decimal128_FLBA16", 16, &arrow.Decimal128Type{Precision: 38, Scale: 2}},
		{"Decimal256_FLBA20", 20, &arrow.Decimal256Type{Precision: 47, Scale: 2}},
		{"Decimal256_FLBA32", 32, &arrow.Decimal256Type{Precision: 76, Scale: 2}},
	}

	for _, tc := range flbaCases {
		for _, nullable := range []bool{false, true} {
			mode := "Dense"
			if nullable {
				mode = "Nullable"
			}
			b.Run(fmt.Sprintf("%s/%s", tc.name, mode), func(b *testing.B) {
				arr := makeBenchFixedSizeBinary(b, size, tc.byteWidth, nullable)
				defer arr.Release()
				runDecimalTransferBench(b, arr, tc.dt, int64(size*tc.byteWidth))
			})
		}
	}

	dec128 := &arrow.Decimal128Type{Precision: 38, Scale: 2}
	for _, nullable := range []bool{false, true} {
		mode := "Dense"
		if nullable {
			mode = "Nullable"
		}
		b.Run("Decimal128_ByteArray/"+mode, func(b *testing.B) {
			arr := makeBenchByteArrayDecimal(b, size, nullable)
			defer arr.Release()
			runDecimalTransferBench(b, arr, dec128, int64(len(arr.(*array.Binary).ValueBytes())))
		})
	}
}

func BenchmarkReadParquetDecimalBytes(b *testing.B) {
	const numRows = 64_000

	buildParquet := func(b *testing.B, dt arrow.DataType) []byte {
		b.Helper()
		bldr := array.NewBuilder(memory.DefaultAllocator, dt)
		defer bldr.Release()
		for i := range numRows {
			v := int64(i)*1_000_003 - 32_000_000_000
			switch dec := bldr.(type) {
			case *array.Decimal128Builder:
				dec.Append(decimal128.New(v>>32, uint64(v)))
			case *array.Decimal256Builder:
				dec.Append(decimal256.New(uint64(v>>63), uint64(v>>32), uint64(v), uint64(^v)))
			}
		}
		col := bldr.NewArray()
		defer col.Release()
		sc := arrow.NewSchema([]arrow.Field{{Name: "d", Type: dt, Nullable: false}}, nil)
		tbl := array.NewTableFromSlice(sc, [][]arrow.Array{{col}})
		defer tbl.Release()

		var buf bytes.Buffer
		if err := WriteTable(tbl, &buf, numRows, nil, DefaultWriterProps()); err != nil {
			b.Fatal(err)
		}
		return buf.Bytes()
	}

	for _, tc := range []struct {
		name string
		dt   arrow.DataType
		size int64
	}{
		{"Decimal128", &arrow.Decimal128Type{Precision: 38, Scale: 4}, numRows * 16},
		{"Decimal256", &arrow.Decimal256Type{Precision: 76, Scale: 4}, numRows * 32},
	} {
		raw := buildParquet(b, tc.dt)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(tc.size)
			b.ResetTimer()
			for range b.N {
				tbl, err := ReadTable(context.Background(), bytes.NewReader(raw), nil, ArrowReadProperties{BatchSize: numRows}, memory.DefaultAllocator)
				if err != nil {
					b.Fatal(err)
				}
				tbl.Release()
			}
		})
	}
}
