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

package metadata_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

func benchUpdateFromArrow(b *testing.B, stats metadata.TypedStatistics, arr arrow.Array) {
	b.Helper()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		stats.Reset()
		if err := stats.UpdateFromArrow(arr, true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStatisticsUpdateSpaced(b *testing.B) {
	const numValues = 8192
	mem := memory.DefaultAllocator

	makeBitmap := func(isValid func(int) bool) ([]byte, int64) {
		bm := make([]byte, bitutil.BytesForBits(numValues))
		var numNull int64
		for i := 0; i < numValues; i++ {
			if isValid(i) {
				bitutil.SetBit(bm, i)
			} else {
				numNull++
			}
		}
		return bm, numNull
	}

	i64Vals := make([]int64, numValues)
	for i := range i64Vals {
		i64Vals[i] = int64(i*17 - numValues*8)
	}
	i64Descr := schema.NewColumn(schema.NewInt64Node("i64", parquet.Repetitions.Optional, -1), 1, 0)
	i64Cases := []struct {
		name    string
		isValid func(int) bool
	}{
		{"AllValid", func(int) bool { return true }},
		{"Spaced1pct", func(i int) bool { return i%100 != 0 }},
		{"Runs512", func(i int) bool { return (i/512)%2 == 0 }},
		{"Spaced10pct", func(i int) bool { return i%10 != 0 }},
		{"Spaced90pct", func(i int) bool { return i%10 == 0 }},
	}
	for _, tc := range i64Cases {
		b.Run("Int64/"+tc.name, func(b *testing.B) {
			bm, numNull := makeBitmap(tc.isValid)
			stats := metadata.NewStatistics(i64Descr, mem).(*metadata.Int64Statistics)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				stats.Reset()
				stats.UpdateSpaced(i64Vals, bm, 0, numNull)
			}
		})
	}

	i32Vals := make([]int32, numValues)
	for i := range i32Vals {
		i32Vals[i] = int32(i*13 - numValues*6)
	}
	i32Descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
	i32Cases := []struct {
		name    string
		isValid func(int) bool
	}{
		{"AllValid", func(int) bool { return true }},
		{"Spaced1pct", func(i int) bool { return i%100 != 0 }},
		{"Spaced50pct", func(i int) bool { return i%2 != 0 }},
	}
	for _, tc := range i32Cases {
		b.Run("Int32/"+tc.name, func(b *testing.B) {
			bm, numNull := makeBitmap(tc.isValid)
			stats := metadata.NewStatistics(i32Descr, mem).(*metadata.Int32Statistics)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				stats.Reset()
				stats.UpdateSpaced(i32Vals, bm, 0, numNull)
			}
		})
	}

	b.Run("Float64/Spaced10pct", func(b *testing.B) {
		vals := make([]float64, numValues)
		for i := range vals {
			vals[i] = float64(i)*0.25 - 1000.0
		}
		bm, numNull := makeBitmap(func(i int) bool { return i%10 != 0 })
		descr := schema.NewColumn(schema.NewFloat64Node("f64", parquet.Repetitions.Optional, -1), 1, 0)
		stats := metadata.NewStatistics(descr, mem).(*metadata.Float64Statistics)
		stats.UpdateSpaced(vals, bm, 0, numNull)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			stats.Reset()
			stats.UpdateSpaced(vals, bm, 0, numNull)
		}
	})
}

func BenchmarkStatisticsUpdateFromArrow(b *testing.B) {
	const numValues = 8192
	mem := memory.DefaultAllocator

	b.Run("Int64/Dense", func(b *testing.B) {
		bldr := array.NewInt64Builder(mem)
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			bldr.Append(int64(i*17 - numValues*8))
		}
		arr := bldr.NewArray()
		defer arr.Release()

		descr := schema.NewColumn(schema.NewInt64Node("i64", parquet.Repetitions.Required, -1), 0, 0)
		benchUpdateFromArrow(b, metadata.NewStatistics(descr, mem), arr)
	})

	b.Run("Int64/Spaced10pct", func(b *testing.B) {
		bldr := array.NewInt64Builder(mem)
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			if i%10 == 0 {
				bldr.AppendNull()
			} else {
				bldr.Append(int64(i*17 - numValues*8))
			}
		}
		arr := bldr.NewArray()
		defer arr.Release()

		descr := schema.NewColumn(schema.NewInt64Node("i64", parquet.Repetitions.Optional, -1), 1, 0)
		benchUpdateFromArrow(b, metadata.NewStatistics(descr, mem), arr)
	})

	b.Run("Int32/Spaced50pct", func(b *testing.B) {
		bldr := array.NewInt32Builder(mem)
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			if i%2 == 0 {
				bldr.AppendNull()
			} else {
				bldr.Append(int32(i*13 - numValues*6))
			}
		}
		arr := bldr.NewArray()
		defer arr.Release()

		descr := schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0)
		benchUpdateFromArrow(b, metadata.NewStatistics(descr, mem), arr)
	})

	b.Run("Float64/Dense", func(b *testing.B) {
		bldr := array.NewFloat64Builder(mem)
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			bldr.Append(float64(i)*0.25 - 1000.0)
		}
		arr := bldr.NewArray()
		defer arr.Release()

		descr := schema.NewColumn(schema.NewFloat64Node("f64", parquet.Repetitions.Required, -1), 0, 0)
		benchUpdateFromArrow(b, metadata.NewStatistics(descr, mem), arr)
	})

	b.Run("Decimal32/Dense", func(b *testing.B) {
		bldr := array.NewDecimal32Builder(mem, &arrow.Decimal32Type{Precision: 9, Scale: 2})
		defer bldr.Release()
		for i := range numValues {
			bldr.Append(decimal.Decimal32(i*17 - numValues*8))
		}
		arr := bldr.NewArray()
		defer arr.Release()

		node := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d32", parquet.Repetitions.Required, schema.NewDecimalLogicalType(9, 2), parquet.Types.FixedLenByteArray, 4, -1))
		benchUpdateFromArrow(b, metadata.NewStatistics(schema.NewColumn(node, 0, 0), mem), arr)
	})

	b.Run("Decimal64/Dense", func(b *testing.B) {
		bldr := array.NewDecimal64Builder(mem, &arrow.Decimal64Type{Precision: 18, Scale: 2})
		defer bldr.Release()
		for i := range numValues {
			bldr.Append(decimal.Decimal64(i*17 - numValues*8))
		}
		arr := bldr.NewArray()
		defer arr.Release()

		node := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d64", parquet.Repetitions.Required, schema.NewDecimalLogicalType(18, 2), parquet.Types.FixedLenByteArray, 8, -1))
		benchUpdateFromArrow(b, metadata.NewStatistics(schema.NewColumn(node, 0, 0), mem), arr)
	})

	b.Run("Decimal128/Dense", func(b *testing.B) {
		bldr := array.NewDecimal128Builder(mem, &arrow.Decimal128Type{Precision: 38, Scale: 2})
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			bldr.Append(decimal.Decimal128FromI64(int64(i*17 - numValues*8)))
		}
		arr := bldr.NewArray()
		defer arr.Release()

		node := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d128", parquet.Repetitions.Required, schema.NewDecimalLogicalType(38, 2), parquet.Types.FixedLenByteArray, 16, -1))
		benchUpdateFromArrow(b, metadata.NewStatistics(schema.NewColumn(node, 0, 0), mem), arr)
	})

	b.Run("Decimal128/Spaced10pct", func(b *testing.B) {
		bldr := array.NewDecimal128Builder(mem, &arrow.Decimal128Type{Precision: 38, Scale: 2})
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			if i%10 == 0 {
				bldr.AppendNull()
			} else {
				bldr.Append(decimal.Decimal128FromI64(int64(i*17 - numValues*8)))
			}
		}
		arr := bldr.NewArray()
		defer arr.Release()

		node := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d128", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(38, 2), parquet.Types.FixedLenByteArray, 16, -1))
		benchUpdateFromArrow(b, metadata.NewStatistics(schema.NewColumn(node, 1, 0), mem), arr)
	})

	b.Run("Decimal256/Dense", func(b *testing.B) {
		bldr := array.NewDecimal256Builder(mem, &arrow.Decimal256Type{Precision: 76, Scale: 2})
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			bldr.Append(decimal.Decimal256FromI64(int64(i*17 - numValues*8)))
		}
		arr := bldr.NewArray()
		defer arr.Release()

		node := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d256", parquet.Repetitions.Required, schema.NewDecimalLogicalType(76, 2), parquet.Types.FixedLenByteArray, 32, -1))
		benchUpdateFromArrow(b, metadata.NewStatistics(schema.NewColumn(node, 0, 0), mem), arr)
	})

	b.Run("Decimal256/Spaced10pct", func(b *testing.B) {
		bldr := array.NewDecimal256Builder(mem, &arrow.Decimal256Type{Precision: 76, Scale: 2})
		defer bldr.Release()
		for i := 0; i < numValues; i++ {
			if i%10 == 0 {
				bldr.AppendNull()
			} else {
				bldr.Append(decimal.Decimal256FromI64(int64(i*17 - numValues*8)))
			}
		}
		arr := bldr.NewArray()
		defer arr.Release()

		node := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d256", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(76, 2), parquet.Types.FixedLenByteArray, 32, -1))
		benchUpdateFromArrow(b, metadata.NewStatistics(schema.NewColumn(node, 1, 0), mem), arr)
	})
}
