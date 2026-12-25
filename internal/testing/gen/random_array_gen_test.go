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

package gen_test

import (
	"math"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/testing/gen"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArrayOf(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for _, dt := range []arrow.DataType{
		arrow.FixedWidthTypes.Boolean,
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Uint64,
		arrow.FixedWidthTypes.Float16, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64,
		&arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal64Type{Precision: 18, Scale: 6},
		&arrow.Decimal128Type{Precision: 18, Scale: 6}, &arrow.Decimal256Type{Precision: 40, Scale: 6},
		arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Time32ms, arrow.FixedWidthTypes.Time64ns,
		arrow.FixedWidthTypes.Timestamp_ns,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary,
		&arrow.FixedSizeBinaryType{ByteWidth: 16},
		arrow.ListOf(arrow.PrimitiveTypes.Int32), arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32),
		&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String},
		extensions.NewUUIDType(),
	} {
		t.Run(dt.String(), func(t *testing.T) {
			arr := newArray(mem, 0, dt, 0.1)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))
			assert.True(t, arrow.TypeEqual(dt, arr.DataType()))
			assert.Equal(t, 1000, arr.Len())
			assert.InDelta(t, 100, arr.NullN(), 50)

			same, other := newArray(mem, 0, dt, 0.1), newArray(mem, 1, dt, 0.1)
			defer same.Release()
			defer other.Release()
			assert.True(t, array.Equal(arr, same), "the same seed generates the same values")
			assert.False(t, array.Equal(arr, other), "another seed generates other values")
		})
	}

	t.Run("Ranges", func(t *testing.T) {
		r := gen.NewRandomArrayGenerator(0, mem)
		ints := r.Int32(1000, 0, 4, 0).(*array.Int32)
		defer ints.Release()
		assert.Equal(t, int32(0), slices.Min(ints.Int32Values()))
		assert.Equal(t, int32(4), slices.Max(ints.Int32Values()))

		floats := r.ArrayOf(arrow.PrimitiveTypes.Float64, 1000, 0).(*array.Float64)
		defer floats.Release()
		for _, v := range floats.Float64Values() {
			assert.False(t, math.IsInf(v, 0))
		}
		assert.Greater(t, slices.Max(floats.Float64Values()), slices.Min(floats.Float64Values()))

		dec32 := r.ArrayOf(&arrow.Decimal32Type{Precision: 1}, 1000, 0).(*array.Decimal32)
		defer dec32.Release()
		assert.Equal(t, decimal.Decimal32(-9), slices.Min(dec32.Values()))
		assert.Equal(t, decimal.Decimal32(9), slices.Max(dec32.Values()))

		dec64 := r.ArrayOf(&arrow.Decimal64Type{Precision: 1}, 1000, 0).(*array.Decimal64)
		defer dec64.Release()
		assert.Equal(t, decimal.Decimal64(-9), slices.Min(dec64.Values()))
		assert.Equal(t, decimal.Decimal64(9), slices.Max(dec64.Values()))

		decimals := r.ArrayOf(&arrow.Decimal128Type{Precision: 5, Scale: 2}, 1000, 0).(*array.Decimal128)
		defer decimals.Release()
		for i := range decimals.Len() {
			assert.True(t, decimals.Value(i).FitsInPrecision(5))
		}

		times := r.ArrayOf(arrow.FixedWidthTypes.Time32ms, 1000, 0).(*array.Time32)
		defer times.Release()
		for _, v := range times.Time32Values() {
			assert.True(t, 0 <= v && v < 24*60*60*1000)
		}
	})

	t.Run("Struct", func(t *testing.T) {
		dt := arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int32},
		)
		st := newArray(mem, 0, dt, 0.5).(*array.Struct)
		defer st.Release()
		require.NoError(t, array.ValidateFull(st))
		assert.Zero(t, st.NullN())
		assert.Positive(t, st.Field(0).NullN())
		assert.Zero(t, st.Field(1).NullN())
	})

	t.Run("UniqueDictionary", func(t *testing.T) {
		dict := newArray(mem, 0, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Int8}, 0).(*array.Dictionary)
		defer dict.Release()
		values := dict.Dictionary().(*array.Int8).Int8Values()
		assert.Len(t, values, len(slices.Compact(slices.Sorted(slices.Values(values)))))
	})
}

func newArray(mem memory.Allocator, seed uint64, dt arrow.DataType, nullprob float64) arrow.Array {
	r := gen.NewRandomArrayGenerator(seed, mem)
	return r.ArrayOf(dt, 1000, nullprob)
}
