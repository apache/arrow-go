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

//go:build !race && !asan && !msan

package metadata_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStatisticsUpdateFromArrowZeroAllocs(t *testing.T) {
	mem := memory.DefaultAllocator
	const n = 256

	i32Bldr := array.NewInt32Builder(mem)
	defer i32Bldr.Release()
	i64Bldr := array.NewInt64Builder(mem)
	defer i64Bldr.Release()
	i64LowNullBldr := array.NewInt64Builder(mem)
	defer i64LowNullBldr.Release()
	f64DenseBldr := array.NewFloat64Builder(mem)
	defer f64DenseBldr.Release()
	f64SpacedBldr := array.NewFloat64Builder(mem)
	defer f64SpacedBldr.Release()
	for i := 0; i < n; i++ {
		f64DenseBldr.Append(float64(i) * 0.5)
		if i%64 == 0 {
			i64LowNullBldr.AppendNull()
		} else {
			i64LowNullBldr.Append(int64(i - 128))
		}
		if i%5 == 0 {
			i32Bldr.AppendNull()
			i64Bldr.AppendNull()
			f64SpacedBldr.AppendNull()
		} else {
			i32Bldr.Append(int32(i - 128))
			i64Bldr.Append(int64(i - 128))
			f64SpacedBldr.Append(float64(i) * 0.5)
		}
	}
	i32Arr := i32Bldr.NewArray()
	defer i32Arr.Release()
	i64Arr := i64Bldr.NewArray()
	defer i64Arr.Release()
	i64LowNullArr := i64LowNullBldr.NewArray()
	defer i64LowNullArr.Release()
	f64DenseArr := f64DenseBldr.NewArray()
	defer f64DenseArr.Release()
	f64SpacedArr := f64SpacedBldr.NewArray()
	defer f64SpacedArr.Release()

	dec128Type := &arrow.Decimal128Type{Precision: 38, Scale: 2}
	dec128DenseBldr := array.NewDecimal128Builder(mem, dec128Type)
	defer dec128DenseBldr.Release()
	dec128SpacedBldr := array.NewDecimal128Builder(mem, dec128Type)
	defer dec128SpacedBldr.Release()
	dec256Type := &arrow.Decimal256Type{Precision: 76, Scale: 2}
	dec256DenseBldr := array.NewDecimal256Builder(mem, dec256Type)
	defer dec256DenseBldr.Release()
	dec256SpacedBldr := array.NewDecimal256Builder(mem, dec256Type)
	defer dec256SpacedBldr.Release()
	for i := 0; i < n; i++ {
		d128 := decimal.Decimal128FromI64(int64(i*17 - 2000))
		d256 := decimal.Decimal256FromI64(int64(i*17 - 2000))
		dec128DenseBldr.Append(d128)
		dec256DenseBldr.Append(d256)
		if i%5 == 0 {
			dec128SpacedBldr.AppendNull()
			dec256SpacedBldr.AppendNull()
		} else {
			dec128SpacedBldr.Append(d128)
			dec256SpacedBldr.Append(d256)
		}
	}
	dec128DenseArr := dec128DenseBldr.NewArray()
	defer dec128DenseArr.Release()
	dec128SpacedArr := dec128SpacedBldr.NewArray()
	defer dec128SpacedArr.Release()
	dec256DenseArr := dec256DenseBldr.NewArray()
	defer dec256DenseArr.Release()
	dec256SpacedArr := dec256SpacedBldr.NewArray()
	defer dec256SpacedArr.Release()

	dec128DenseNode := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d128", parquet.Repetitions.Required, schema.NewDecimalLogicalType(38, 2), parquet.Types.FixedLenByteArray, 16, -1))
	dec128SpacedNode := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d128", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(38, 2), parquet.Types.FixedLenByteArray, 16, -1))
	dec128UnsignedNarrowNode, err := schema.NewPrimitiveNode("d128u", parquet.Repetitions.Optional, parquet.Types.FixedLenByteArray, -1, 5)
	require.NoError(t, err)
	dec256DenseNode := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d256", parquet.Repetitions.Required, schema.NewDecimalLogicalType(76, 2), parquet.Types.FixedLenByteArray, 32, -1))
	dec256SpacedNode := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("d256", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(76, 2), parquet.Types.FixedLenByteArray, 32, -1))
	dec256UnsignedNarrowNode, err := schema.NewPrimitiveNode("d256u", parquet.Repetitions.Optional, parquet.Types.FixedLenByteArray, -1, 20)
	require.NoError(t, err)

	cases := []struct {
		name  string
		stats metadata.TypedStatistics
		arr   arrow.Array
	}{
		{
			name:  "Int32 spaced",
			stats: metadata.NewStatistics(schema.NewColumn(schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1), 1, 0), mem),
			arr:   i32Arr,
		},
		{
			name:  "Int64 spaced",
			stats: metadata.NewStatistics(schema.NewColumn(schema.NewInt64Node("i64", parquet.Repetitions.Optional, -1), 1, 0), mem),
			arr:   i64Arr,
		},
		{
			name:  "Int64 low-null SIMD",
			stats: metadata.NewStatistics(schema.NewColumn(schema.NewInt64Node("i64", parquet.Repetitions.Optional, -1), 1, 0), mem),
			arr:   i64LowNullArr,
		},
		{
			name:  "Float64 dense",
			stats: metadata.NewStatistics(schema.NewColumn(schema.NewFloat64Node("f64", parquet.Repetitions.Required, -1), 0, 0), mem),
			arr:   f64DenseArr,
		},
		{
			name:  "Float64 spaced",
			stats: metadata.NewStatistics(schema.NewColumn(schema.NewFloat64Node("f64", parquet.Repetitions.Optional, -1), 1, 0), mem),
			arr:   f64SpacedArr,
		},
		{
			name:  "Decimal128 dense",
			stats: metadata.NewStatistics(schema.NewColumn(dec128DenseNode, 0, 0), mem),
			arr:   dec128DenseArr,
		},
		{
			name:  "Decimal128 spaced",
			stats: metadata.NewStatistics(schema.NewColumn(dec128SpacedNode, 1, 0), mem),
			arr:   dec128SpacedArr,
		},
		{
			name:  "Decimal128 unsigned narrow spaced",
			stats: metadata.NewStatistics(schema.NewColumn(dec128UnsignedNarrowNode, 1, 0), mem),
			arr:   dec128SpacedArr,
		},
		{
			name:  "Decimal256 dense",
			stats: metadata.NewStatistics(schema.NewColumn(dec256DenseNode, 0, 0), mem),
			arr:   dec256DenseArr,
		},
		{
			name:  "Decimal256 spaced",
			stats: metadata.NewStatistics(schema.NewColumn(dec256SpacedNode, 1, 0), mem),
			arr:   dec256SpacedArr,
		},
		{
			name:  "Decimal256 unsigned narrow spaced",
			stats: metadata.NewStatistics(schema.NewColumn(dec256UnsignedNarrowNode, 1, 0), mem),
			arr:   dec256SpacedArr,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, tc.stats.UpdateFromArrow(tc.arr, true))
			allocs := testing.AllocsPerRun(50, func() {
				tc.stats.Reset()
				if err := tc.stats.UpdateFromArrow(tc.arr, true); err != nil {
					t.Fatal(err)
				}
			})
			assert.Zero(t, allocs)
		})
	}
}
