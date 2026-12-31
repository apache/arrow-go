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

package array_test

import (
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/internal/arrdata"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArrayEqual(t *testing.T) {
	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			rec := recs[0]
			schema := rec.Schema()
			for i, col := range rec.Columns() {
				t.Run(schema.Field(i).Name, func(t *testing.T) {
					arr := col
					if !array.Equal(arr, arr) {
						t.Fatalf("identical arrays should compare equal:\narray=%v", arr)
					}
					sub1 := array.NewSlice(arr, 1, int64(arr.Len()))
					defer sub1.Release()

					sub2 := array.NewSlice(arr, 0, int64(arr.Len()-1))
					defer sub2.Release()

					if array.Equal(sub1, sub2) && name != "nulls" {
						t.Fatalf("non-identical arrays should not compare equal:\nsub1=%v\nsub2=%v\narrf=%v\n", sub1, sub2, arr)
					}
				})
			}
		})
	}
}

func TestArraySliceEqual(t *testing.T) {
	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			rec := recs[0]
			schema := rec.Schema()
			for i, col := range rec.Columns() {
				t.Run(schema.Field(i).Name, func(t *testing.T) {
					arr := col
					if !array.SliceEqual(
						arr, 0, int64(arr.Len()),
						arr, 0, int64(arr.Len()),
					) {
						t.Fatalf("identical slices should compare equal:\narray=%v", arr)
					}
					sub1 := array.NewSlice(arr, 1, int64(arr.Len()))
					defer sub1.Release()

					sub2 := array.NewSlice(arr, 0, int64(arr.Len()-1))
					defer sub2.Release()

					if array.SliceEqual(sub1, 0, int64(sub1.Len()), sub2, 0, int64(sub2.Len())) && name != "nulls" {
						t.Fatalf("non-identical slices should not compare equal:\nsub1=%v\nsub2=%v\narrf=%v\n", sub1, sub2, arr)
					}
				})
			}
		})
	}
}

func TestArraySliceEqualFullRange(t *testing.T) {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues([]int64{1, 2, 3}, nil)
	arr := builder.NewInt64Array()
	builder.Release()
	defer arr.Release()

	short := array.NewSlice(arr, 0, 2)
	defer short.Release()
	shifted := array.NewSlice(arr, 1, 3)
	defer shifted.Release()

	assert.True(t, array.SliceEqual(arr, 0, int64(arr.Len()), arr, 0, int64(arr.Len())))
	assert.True(t, array.SliceEqual(shifted, 0, int64(shifted.Len()), shifted, 0, int64(shifted.Len())))
	assert.False(t, array.SliceEqual(arr, 0, int64(arr.Len()), short, 0, int64(short.Len())))
}

type arrayWrapper struct {
	arrow.Array
}

func TestArraySliceEqualFullRangeGenericArray(t *testing.T) {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues([]int64{1, 2, 3}, nil)
	arr := builder.NewInt64Array()
	builder.Release()
	defer arr.Release()

	wrapped := arrayWrapper{Array: arr}
	assert.True(t, array.SliceEqual(
		wrapped, 0, int64(wrapped.Len()),
		wrapped, 0, int64(wrapped.Len()),
	))
	assert.True(t, array.SliceEqual(
		arr, 0, int64(arr.Len()),
		wrapped, 0, int64(wrapped.Len()),
	))

	left := arrow.NewChunked(arrow.PrimitiveTypes.Int64, []arrow.Array{wrapped})
	right := arrow.NewChunked(arrow.PrimitiveTypes.Int64, []arrow.Array{wrapped})
	assert.True(t, array.ChunkedEqual(left, right))
	left.Release()
	right.Release()
}

func TestArraySliceEqualFullRangeMismatchedConcreteTypes(t *testing.T) {
	binaryBuilder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.String)
	binaryBuilder.Append([]byte("value"))
	binary := binaryBuilder.NewArray()
	binaryBuilder.Release()
	defer binary.Release()

	stringBuilder := array.NewStringBuilder(memory.DefaultAllocator)
	stringBuilder.Append("value")
	str := stringBuilder.NewArray()
	stringBuilder.Release()
	defer str.Release()

	assert.True(t, array.SliceEqual(
		binary, 0, int64(binary.Len()),
		str, 0, int64(str.Len()),
	))
}

func TestArraySliceApproxEqualFullRange(t *testing.T) {
	leftBuilder := array.NewFloat64Builder(memory.DefaultAllocator)
	leftBuilder.AppendValues([]float64{1, 2, 3}, nil)
	left := leftBuilder.NewFloat64Array()
	leftBuilder.Release()
	defer left.Release()

	rightBuilder := array.NewFloat64Builder(memory.DefaultAllocator)
	rightBuilder.AppendValues([]float64{1.000001, 2, 3}, nil)
	right := rightBuilder.NewFloat64Array()
	rightBuilder.Release()
	defer right.Release()

	assert.True(t, array.SliceApproxEqual(
		left, 0, int64(left.Len()),
		right, 0, int64(right.Len()),
		array.WithAbsTolerance(1e-5),
	))
	assert.False(t, array.SliceApproxEqual(
		left, 0, int64(left.Len()),
		right, 0, int64(right.Len()),
		array.WithAbsTolerance(1e-7),
	))
}

func TestArraySliceApproxEqualFullRangeGenericArray(t *testing.T) {
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues([]int64{1, 2, 3}, nil)
	arr := builder.NewInt64Array()
	builder.Release()
	defer arr.Release()

	wrapped := arrayWrapper{Array: arr}
	assert.True(t, array.SliceApproxEqual(
		wrapped, 0, int64(wrapped.Len()),
		wrapped, 0, int64(wrapped.Len()),
	))
	assert.True(t, array.SliceApproxEqual(
		arr, 0, int64(arr.Len()),
		wrapped, 0, int64(wrapped.Len()),
	))
}

func TestListEqualByValidRuns(t *testing.T) {
	for _, dt := range []arrow.DataType{
		arrow.ListOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListOf(arrow.PrimitiveTypes.Int32),
	} {
		t.Run(dt.ID().String(), func(t *testing.T) {
			tests := []struct {
				name        string
				left, right [][]int32
				valid       []bool
				want        bool
			}{
				{
					name:  "equal",
					left:  [][]int32{{1, 2}, {3}, {4, 5, 6}},
					right: [][]int32{{1, 2}, {3}, {4, 5, 6}},
					valid: []bool{true, true, true},
					want:  true,
				},
				{
					name:  "different list lengths with equal child values",
					left:  [][]int32{{1}, {2, 3}},
					right: [][]int32{{1, 2}, {3}},
					valid: []bool{true, true},
					want:  false,
				},
				{
					name:  "ignore null list payloads",
					left:  [][]int32{{1}, {99}, {3, 4}},
					right: [][]int32{{1}, {100, 101}, {3, 4}},
					valid: []bool{true, false, true},
					want:  true,
				},
				{
					name:  "different valid child values",
					left:  [][]int32{{1}, {99}, {3, 4}},
					right: [][]int32{{1}, {100}, {3, 5}},
					valid: []bool{true, false, true},
					want:  false,
				},
			}

			for _, tc := range tests {
				t.Run(tc.name, func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
					left := makeListEqualTestArray(mem, dt, tc.left, tc.valid)
					right := makeListEqualTestArray(mem, dt, tc.right, tc.valid)
					assert.Equal(t, tc.want, array.Equal(left, right))
					assert.Equal(t, tc.want, array.ApproxEqual(left, right))
					left.Release()
					right.Release()
					mem.AssertSize(t, 0)
				})
			}

			t.Run("sliced parents", func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
				left := makeListEqualTestArray(mem, dt,
					[][]int32{{9}, {1, 2}, {3}, {4, 5}}, []bool{true, true, false, true})
				right := makeListEqualTestArray(mem, dt,
					[][]int32{{7}, {8, 8}, {1, 2}, {99}, {4, 5}}, []bool{true, true, true, false, true})
				leftSlice := array.NewSlice(left, 1, 4)
				rightSlice := array.NewSlice(right, 2, 5)
				assert.True(t, array.Equal(leftSlice, rightSlice))
				assert.True(t, array.ApproxEqual(leftSlice, rightSlice))
				leftSlice.Release()
				rightSlice.Release()
				left.Release()
				right.Release()
				mem.AssertSize(t, 0)
			})
		})
	}
}

func TestFixedSizeListEqualByValidRuns(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	dt := arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Int32)

	left := makeListEqualTestArray(mem, dt,
		[][]int32{{1, 2}, {99, 98}, {3, 4}}, []bool{true, false, true})
	right := makeListEqualTestArray(mem, dt,
		[][]int32{{1, 2}, {100, 101}, {3, 4}}, []bool{true, false, true})
	assert.True(t, array.Equal(left, right))
	assert.True(t, array.ApproxEqual(left, right))

	different := makeListEqualTestArray(mem, dt,
		[][]int32{{1, 2}, {100, 101}, {3, 5}}, []bool{true, false, true})
	assert.False(t, array.Equal(left, different))
	assert.False(t, array.ApproxEqual(left, different))

	leftWithPrefix := makeListEqualTestArray(mem, dt,
		[][]int32{{9, 9}, {1, 2}, {99, 98}, {3, 4}}, []bool{true, true, false, true})
	rightWithPrefix := makeListEqualTestArray(mem, dt,
		[][]int32{{7, 7}, {8, 8}, {1, 2}, {100, 101}, {3, 4}}, []bool{true, true, true, false, true})
	leftSlice := array.NewSlice(leftWithPrefix, 1, 4)
	rightSlice := array.NewSlice(rightWithPrefix, 2, 5)
	assert.True(t, array.Equal(leftSlice, rightSlice))
	assert.True(t, array.ApproxEqual(leftSlice, rightSlice))

	left.Release()
	right.Release()
	different.Release()
	leftSlice.Release()
	rightSlice.Release()
	leftWithPrefix.Release()
	rightWithPrefix.Release()
	mem.AssertSize(t, 0)
}

func TestListEqualWithEmptyValidityBuffer(t *testing.T) {
	for _, dt := range []arrow.DataType{
		arrow.ListOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListOf(arrow.PrimitiveTypes.Int32),
		arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Int32),
	} {
		t.Run(dt.ID().String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			values := [][]int32{{1, 2}, {3, 4}}
			valid := makeListEqualTestArray(mem, dt, values, []bool{true, true})
			emptyValidity := makeListEqualTestArrayWithEmptyValidity(mem, dt, values)

			assert.NotNil(t, emptyValidity.NullBitmapBytes())
			assert.True(t, array.Equal(emptyValidity, valid))
			assert.True(t, array.ApproxEqual(emptyValidity, valid))
			assert.True(t, array.Equal(valid, emptyValidity))
			assert.True(t, array.ApproxEqual(valid, emptyValidity))

			emptyValidity.Release()
			valid.Release()
			mem.AssertSize(t, 0)
		})
	}
}

func makeListEqualTestArray(mem memory.Allocator, dt arrow.DataType, values [][]int32, valid []bool) arrow.Array {
	switch dt.ID() {
	case arrow.LIST, arrow.LARGE_LIST:
		bldr := array.NewBuilder(mem, dt).(array.VarLenListLikeBuilder)
		child := bldr.ValueBuilder().(*array.Int32Builder)
		for i, value := range values {
			bldr.AppendWithSize(valid[i], len(value))
			child.AppendValues(value, nil)
		}
		out := bldr.NewArray()
		bldr.Release()
		return out
	case arrow.FIXED_SIZE_LIST:
		listSize := dt.(*arrow.FixedSizeListType).Len()
		bldr := array.NewFixedSizeListBuilder(mem, listSize, arrow.PrimitiveTypes.Int32)
		child := bldr.ValueBuilder().(*array.Int32Builder)
		for i, value := range values {
			bldr.Append(valid[i])
			child.AppendValues(value, nil)
		}
		out := bldr.NewArray()
		bldr.Release()
		return out
	default:
		panic("unsupported list type")
	}
}

func makeListEqualTestArrayWithEmptyValidity(mem memory.Allocator, dt arrow.DataType, values [][]int32) arrow.Array {
	arr := makeListEqualTestArray(mem, dt, values, []bool{true, true})
	data := arr.Data()
	buffers := append([]*memory.Buffer(nil), data.Buffers()...)
	buffers[0] = memory.NewBufferBytes([]byte{})
	emptyValidityData := array.NewData(data.DataType(), data.Len(), buffers, data.Children(), data.NullN(), data.Offset())
	out := array.MakeFromData(emptyValidityData)
	emptyValidityData.Release()
	arr.Release()
	return out
}

func TestArrayApproxEqual(t *testing.T) {
	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			rec := recs[0]
			schema := rec.Schema()
			for i, col := range rec.Columns() {
				t.Run(schema.Field(i).Name, func(t *testing.T) {
					arr := col
					if !array.ApproxEqual(arr, arr) {
						t.Fatalf("identical arrays should compare equal:\narray=%v", arr)
					}
					sub1 := array.NewSlice(arr, 1, int64(arr.Len()))
					defer sub1.Release()

					sub2 := array.NewSlice(arr, 0, int64(arr.Len()-1))
					defer sub2.Release()

					if array.ApproxEqual(sub1, sub2) && name != "nulls" {
						t.Fatalf("non-identical arrays should not compare equal:\nsub1=%v\nsub2=%v\narrf=%v\n", sub1, sub2, arr)
					}
				})
			}
		})
	}
}

func TestArrayApproxEqualStrings(t *testing.T) {
	for _, tc := range []struct {
		name string
		a1   interface{}
		a2   interface{}
		want bool
	}{
		{
			name: "string",
			a1:   []string{"a", "b", "c", "d", "e", "f"},
			a2:   []string{"a", "b", "c", "d", "e", "f"},
			want: true,
		},
		{
			name: "string",
			a1:   []string{"a", "b\x00"},
			a2:   []string{"a", "b"},
			want: true,
		},
		{
			name: "string",
			a1:   []string{"a", "b\x00"},
			a2:   []string{"a\x00", "b"},
			want: true,
		},
		{
			name: "equal large strings",
			a1:   []string{"a", "b", "c", "d", "e", "f"},
			a2:   []string{"a", "b", "c", "d", "e", "f"},
			want: true,
		},
		{
			name: "equal large strings with nulls",
			a1:   []string{"a", "b\x00"},
			a2:   []string{"a", "b"},
			want: true,
		},
		{
			name: "equal large strings with nulls in both",
			a1:   []string{"Apache", "Arrow\x00"},
			a2:   []string{"Apache\x00", "Arrow"},
			want: true,
		},
		{
			name: "equal string views",
			a1:   []string{"a", "b", "c", "d", "e", "f"},
			a2:   []string{"a", "b", "c", "d", "e", "f"},
			want: true,
		},
		{
			name: "equal string views with nulls",
			a1:   []string{"Apache", "Arrow\x00"},
			a2:   []string{"Apache", "Arrow"},
			want: true,
		},
		{
			name: "equal string views with nulls in both",
			a1:   []string{"Apache", "Arrow\x00"},
			a2:   []string{"Apache\x00", "Arrow"},
			want: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			var a1, a2 arrow.Array
			switch tc.name {
			case "equal large strings", "equal large strings with nulls", "equal large strings with nulls in both":
				a1 = arrayOfLargeString(mem, tc.a1.([]string), nil)
				a2 = arrayOfLargeString(mem, tc.a2.([]string), nil)
			case "equal string views", "equal string views with nulls", "equal string views with nulls in both":
				a1 = arrayOfStringView(mem, tc.a1.([]string), nil)
				a2 = arrayOfStringView(mem, tc.a2.([]string), nil)
			default:
				a1 = arrayOf(mem, tc.a1, nil)
				a2 = arrayOf(mem, tc.a2, nil)
			}
			defer a1.Release()
			defer a2.Release()

			if got, want := array.ApproxEqual(a1, a2), tc.want; got != want {
				t.Fatalf("invalid comparison: got=%v, want=%v\na1: %v\na2: %v\n", got, want, a1, a2)
			}
		})
	}
}

func TestArrayApproxEqualFloats(t *testing.T) {
	f16sFrom := func(vs []float64) []float16.Num {
		o := make([]float16.Num, len(vs))
		for i, v := range vs {
			o[i] = float16.New(float32(v))
		}
		return o
	}

	for _, tc := range []struct {
		name string
		a1   interface{}
		a2   interface{}
		opts []array.EqualOption
		want bool
	}{
		{
			name: "f16",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, 6}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 5, 6}),
			want: true,
		},
		{
			name: "f16-no-tol",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, 6}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 5, 7}),
			want: false,
		},
		{
			name: "f16-tol-ok",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, 6}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 5, 7}),
			opts: []array.EqualOption{array.WithAbsTolerance(1)},
			want: true,
		},
		{
			name: "f16-nan",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, 6}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 5, math.NaN()}),
			want: false,
		},
		{
			name: "f16-nan-not",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, 6}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 5, math.NaN()}),
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: false,
		},
		{
			name: "f16-nan-ok",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, math.NaN()}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 5, math.NaN()}),
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: true,
		},
		{
			name: "f16-nan-no-tol",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, math.NaN()}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 6, math.NaN()}),
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: false,
		},
		{
			name: "f16-nan-tol",
			a1:   f16sFrom([]float64{1, 2, 3, 4, 5, math.NaN()}),
			a2:   f16sFrom([]float64{1, 2, 3, 4, 6, math.NaN()}),
			opts: []array.EqualOption{array.WithNaNsEqual(true), array.WithAbsTolerance(1)},
			want: true,
		},
		{
			name: "f16-inf",
			a1:   f16sFrom([]float64{1, math.Inf(1), math.Inf(-1)}),
			a2:   f16sFrom([]float64{1, math.Inf(1), math.Inf(-1)}),
			want: true,
		},
		{
			name: "f16-inf-nan-ok",
			a1:   f16sFrom([]float64{math.Inf(1), math.NaN()}),
			a2:   f16sFrom([]float64{math.Inf(1), math.NaN()}),
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: true,
		},
		{
			name: "f16-inf-sign",
			a1:   f16sFrom([]float64{math.Inf(1)}),
			a2:   f16sFrom([]float64{math.Inf(-1)}),
			want: false,
		},
		{
			name: "f16-inf-finite",
			a1:   f16sFrom([]float64{math.Inf(1)}),
			a2:   f16sFrom([]float64{65504}),
			opts: []array.EqualOption{array.WithAbsTolerance(1)},
			want: false,
		},
		{
			name: "f32",
			a1:   []float32{1, 2, 3, 4, 5, 6},
			a2:   []float32{1, 2, 3, 4, 5, 6},
			want: true,
		},
		{
			name: "f32-no-tol",
			a1:   []float32{1, 2, 3, 4, 5, 6},
			a2:   []float32{1, 2, 3, 4, 5, 7},
			want: false,
		},
		{
			name: "f32-tol-ok",
			a1:   []float32{1, 2, 3, 4, 5, 6},
			a2:   []float32{1, 2, 3, 4, 5, 7},
			opts: []array.EqualOption{array.WithAbsTolerance(1)},
			want: true,
		},
		{
			name: "f32-nan",
			a1:   []float32{1, 2, 3, 4, 5, 6},
			a2:   []float32{1, 2, 3, 4, 5, float32(math.NaN())},
			want: false,
		},
		{
			name: "f32-nan-not",
			a1:   []float32{1, 2, 3, 4, 5, 6},
			a2:   []float32{1, 2, 3, 4, 5, float32(math.NaN())},
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: false,
		},
		{
			name: "f32-nan-ok",
			a1:   []float32{1, 2, 3, 4, 5, float32(math.NaN())},
			a2:   []float32{1, 2, 3, 4, 5, float32(math.NaN())},
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: true,
		},
		{
			name: "f32-nan-no-tol",
			a1:   []float32{1, 2, 3, 4, 5, float32(math.NaN())},
			a2:   []float32{1, 2, 3, 4, 6, float32(math.NaN())},
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: false,
		},
		{
			name: "f32-nan-tol",
			a1:   []float32{1, 2, 3, 4, 5, float32(math.NaN())},
			a2:   []float32{1, 2, 3, 4, 6, float32(math.NaN())},
			opts: []array.EqualOption{array.WithNaNsEqual(true), array.WithAbsTolerance(1)},
			want: true,
		},
		{
			name: "f64",
			a1:   []float64{1, 2, 3, 4, 5, 6},
			a2:   []float64{1, 2, 3, 4, 5, 6},
			want: true,
		},
		{
			name: "f64-no-tol",
			a1:   []float64{1, 2, 3, 4, 5, 6},
			a2:   []float64{1, 2, 3, 4, 5, 7},
			want: false,
		},
		{
			name: "f64-tol-ok",
			a1:   []float64{1, 2, 3, 4, 5, 6},
			a2:   []float64{1, 2, 3, 4, 5, 7},
			opts: []array.EqualOption{array.WithAbsTolerance(1)},
			want: true,
		},
		{
			name: "f64-nan",
			a1:   []float64{1, 2, 3, 4, 5, 6},
			a2:   []float64{1, 2, 3, 4, 5, math.NaN()},
			want: false,
		},
		{
			name: "f64-nan-not",
			a1:   []float64{1, 2, 3, 4, 5, 6},
			a2:   []float64{1, 2, 3, 4, 5, math.NaN()},
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: false,
		},
		{
			name: "f64-nan-ok",
			a1:   []float64{1, 2, 3, 4, 5, math.NaN()},
			a2:   []float64{1, 2, 3, 4, 5, math.NaN()},
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: true,
		},
		{
			name: "f64-nan-no-tol",
			a1:   []float64{1, 2, 3, 4, 5, math.NaN()},
			a2:   []float64{1, 2, 3, 4, 6, math.NaN()},
			opts: []array.EqualOption{array.WithNaNsEqual(true)},
			want: false,
		},
		{
			name: "f64-nan-tol",
			a1:   []float64{1, 2, 3, 4, 5, math.NaN()},
			a2:   []float64{1, 2, 3, 4, 6, math.NaN()},
			opts: []array.EqualOption{array.WithNaNsEqual(true), array.WithAbsTolerance(1)},
			want: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			a1 := arrayOf(mem, tc.a1, nil)
			defer a1.Release()
			a2 := arrayOf(mem, tc.a2, nil)
			defer a2.Release()

			if got, want := array.ApproxEqual(a1, a2, tc.opts...), tc.want; got != want {
				t.Fatalf("invalid comparison: got=%v, want=%v\na1: %v\na2: %v\n", got, want, a1, a2)
			}
		})
	}
}

func testStringMap(mem memory.Allocator, m map[string]string, keys []string) *array.Map {
	dt := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
	builder := array.NewMapBuilderWithType(mem, dt)
	defer builder.Release()
	key, item := builder.KeyBuilder().(*array.StringBuilder), builder.ItemBuilder().(*array.StringBuilder)

	builder.AppendNull()
	builder.Append(true)

	for _, k := range keys {
		key.Append(k)

		v, ok := m[k]
		if !ok {
			item.AppendNull()
			continue
		}

		item.Append(v)
	}

	return builder.NewMapArray()
}

func TestArrayApproxEqualMaps(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	t.Run("different order", func(t *testing.T) {
		m := map[string]string{"x": "x", "y": "y", "z": "z"}

		keys := []string{"z", "y", "x", "null"}
		a := testStringMap(mem, m, keys)
		defer a.Release()

		asc := make([]string, len(keys))
		copy(asc, keys)
		sort.Strings(asc)
		assert.NotEqual(t, keys, asc)

		b := testStringMap(mem, m, asc)
		defer b.Release()

		assert.False(t, array.ApproxEqual(a, b))
		assert.True(t, array.ApproxEqual(a, b, array.WithUnorderedMapKeys(true)))
	})

	t.Run("extra left value", func(t *testing.T) {
		m := map[string]string{"x": "x", "y": "y", "z": "z", "extra": "extra"}

		aKeys := []string{"z", "y", "x", "extra"}
		a := testStringMap(mem, m, aKeys)
		defer a.Release()

		bKeys := []string{"z", "y", "x"}
		b := testStringMap(mem, m, bKeys)
		defer b.Release()

		assert.NotEqual(t, aKeys, bKeys)
		assert.Equal(t, a.NullN(), b.NullN())
		assert.False(t, array.ApproxEqual(a, b))
		assert.False(t, array.ApproxEqual(a, b, array.WithUnorderedMapKeys(true)))
	})

	t.Run("extra right value", func(t *testing.T) {
		m := map[string]string{"x": "x", "y": "y", "z": "z", "extra": "extra"}

		aKeys := []string{"z", "y", "x"}
		a := testStringMap(mem, m, aKeys)
		defer a.Release()

		bKeys := []string{"z", "y", "x", "extra"}
		b := testStringMap(mem, m, bKeys)
		defer b.Release()

		assert.NotEqual(t, aKeys, bKeys)
		assert.Equal(t, a.NullN(), b.NullN())
		assert.False(t, array.ApproxEqual(a, b))
		assert.False(t, array.ApproxEqual(a, b, array.WithUnorderedMapKeys(true)))
	})

	t.Run("unmatched value", func(t *testing.T) {
		m := map[string]string{"x": "x", "y": "y", "z": "z", "extra": "extra", "extra2": "extra"}

		aKeys := []string{"z", "y", "x", "extra"}
		a := testStringMap(mem, m, aKeys)
		defer a.Release()

		bKeys := []string{"z", "y", "x", "extra2"}
		b := testStringMap(mem, m, bKeys)
		defer b.Release()

		assert.NotEqual(t, aKeys, bKeys)
		assert.Equal(t, a.NullN(), b.NullN())
		assert.False(t, array.ApproxEqual(a, b))
		assert.False(t, array.ApproxEqual(a, b, array.WithUnorderedMapKeys(true)))
	})

	t.Run("different value", func(t *testing.T) {
		m := map[string]string{"x": "x", "y": "y", "z": "z", "extra": "extra"}

		keys := []string{"z", "y", "x", "extra"}
		a := testStringMap(mem, m, keys)
		defer a.Release()

		m["extra"] = "different"
		b := testStringMap(mem, m, keys)
		defer b.Release()

		assert.Equal(t, a.NullN(), b.NullN())
		assert.False(t, array.ApproxEqual(a, b))
		assert.False(t, array.ApproxEqual(a, b, array.WithUnorderedMapKeys(true)))
	})
}

func arrayOf(mem memory.Allocator, a interface{}, valids []bool) arrow.Array {
	if mem == nil {
		mem = memory.NewGoAllocator()
	}

	switch a := a.(type) {
	case []float16.Num:
		bldr := array.NewFloat16Builder(mem)
		defer bldr.Release()

		bldr.AppendValues(a, valids)
		return bldr.NewFloat16Array()

	case []float32:
		bldr := array.NewFloat32Builder(mem)
		defer bldr.Release()

		bldr.AppendValues(a, valids)
		return bldr.NewFloat32Array()

	case []float64:
		bldr := array.NewFloat64Builder(mem)
		defer bldr.Release()

		bldr.AppendValues(a, valids)
		return bldr.NewFloat64Array()

	case []string:
		bldr := array.NewStringBuilder(mem)
		defer bldr.Release()

		bldr.AppendValues(a, valids)
		return bldr.NewStringArray()

	default:
		panic(fmt.Errorf("arrdata: invalid data slice type %T", a))
	}
}

func arrayOfLargeString(mem memory.Allocator, a []string, valids []bool) arrow.Array {
	bldr := array.NewLargeStringBuilder(mem)
	defer bldr.Release()

	bldr.AppendValues(a, valids)
	return bldr.NewLargeStringArray()
}

func arrayOfStringView(mem memory.Allocator, a []string, valids []bool) arrow.Array {
	bldr := array.NewStringViewBuilder(mem)
	defer bldr.Release()

	bldr.AppendValues(a, valids)
	return bldr.NewStringViewArray()
}

func TestArrayEqualBaseArray(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	b1 := array.NewBooleanBuilder(mem)
	defer b1.Release()
	b1.Append(true)
	a1 := b1.NewBooleanArray()
	defer a1.Release()

	b2 := array.NewBooleanBuilder(mem)
	defer b2.Release()
	a2 := b2.NewBooleanArray()
	defer a2.Release()

	if array.Equal(a1, a2) {
		t.Errorf("two arrays with different lengths must not be equal")
	}

	b3 := array.NewBooleanBuilder(mem)
	defer b3.Release()
	b3.AppendNull()
	a3 := b3.NewBooleanArray()
	defer a3.Release()

	if array.Equal(a1, a3) {
		t.Errorf("two arrays with different number of null values must not be equal")
	}

	b4 := array.NewInt32Builder(mem)
	defer b4.Release()
	b4.Append(0)
	a4 := b4.NewInt32Array()
	defer a4.Release()

	if array.Equal(a1, a4) {
		t.Errorf("two arrays with different types must not be equal")
	}

	b5 := array.NewBooleanBuilder(mem)
	defer b5.Release()
	b5.AppendNull()
	b5.Append(true)
	a5 := b5.NewBooleanArray()
	defer a5.Release()
	b1.AppendNull()

	if array.Equal(a1, a5) {
		t.Errorf("two arrays with different validity bitmaps must not be equal")
	}
}

func TestArrayEqualFloatingPointSemantics(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	tests := []struct {
		name  string
		left  interface{}
		right interface{}
		want  bool
	}{
		{"float16 signed zero", []float16.Num{float16.New(0)}, []float16.Num{float16.New(float32(negativeZero))}, false},
		{"float16 NaN", []float16.Num{float16.New(float32(math.NaN()))}, []float16.Num{float16.New(float32(math.NaN()))}, true},
		{"float32 signed zero", []float32{0}, []float32{float32(negativeZero)}, true},
		{"float32 NaN", []float32{float32(math.NaN())}, []float32{float32(math.NaN())}, false},
		{"float64 signed zero", []float64{0}, []float64{negativeZero}, true},
		{"float64 NaN", []float64{math.NaN()}, []float64{math.NaN()}, false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			left := arrayOf(nil, test.left, nil)
			defer left.Release()
			right := arrayOf(nil, test.right, nil)
			defer right.Release()

			assert.Equal(t, test.want, array.Equal(left, right))
		})
	}
}

const fixedWidthEqualityTestLength = 72

func fixedWidthEqualityValidity() []bool {
	valid := make([]bool, fixedWidthEqualityTestLength)
	for i := range valid {
		valid[i] = true
	}
	for _, i := range []int{0, 11, 30, 60, 68} {
		valid[i] = false
	}
	return valid
}

func makeSlicedInt64EqualityArray(values []int64, valid []bool, offset int) *array.Int64 {
	baseValues := make([]int64, offset+len(values)+1)
	baseValid := make([]bool, len(baseValues))
	for i := range baseValid {
		baseValid[i] = true
	}
	copy(baseValues[offset:], values)
	copy(baseValid[offset:], valid)

	builder := array.NewInt64Builder(memory.DefaultAllocator)
	builder.AppendValues(baseValues, baseValid)
	base := builder.NewInt64Array()
	builder.Release()

	sliced := array.NewSlice(base, int64(offset), int64(offset+len(values))).(*array.Int64)
	base.Release()
	return sliced
}

func makeSlicedTimestampEqualityArray(values []arrow.Timestamp, valid []bool, offset int) *array.Timestamp {
	baseValues := make([]arrow.Timestamp, offset+len(values)+1)
	baseValid := make([]bool, len(baseValues))
	for i := range baseValid {
		baseValid[i] = true
	}
	copy(baseValues[offset:], values)
	copy(baseValid[offset:], valid)

	builder := array.NewTimestampBuilder(memory.DefaultAllocator, arrow.FixedWidthTypes.Timestamp_ms.(*arrow.TimestampType))
	builder.AppendValues(baseValues, baseValid)
	base := builder.NewTimestampArray()
	builder.Release()

	sliced := array.NewSlice(base, int64(offset), int64(offset+len(values))).(*array.Timestamp)
	base.Release()
	return sliced
}

func makeInt64EqualityArrayWithValidity(validity []byte, nulls int) *array.Int64 {
	validityBuffer := memory.NewBufferBytes(validity)
	valuesBuffer := memory.NewBufferBytes(make([]byte, 8*8))
	data := array.NewData(
		arrow.PrimitiveTypes.Int64,
		8,
		[]*memory.Buffer{validityBuffer, valuesBuffer},
		nil,
		nulls,
		0,
	)
	validityBuffer.Release()
	valuesBuffer.Release()

	result := array.NewInt64Data(data)
	data.Release()
	return result
}

func TestArrayEqualFixedWidthIgnoresNullValues(t *testing.T) {
	const sliceLength = fixedWidthEqualityTestLength
	valid := fixedWidthEqualityValidity()

	leftValues := make([]int64, sliceLength)
	rightValues := make([]int64, sliceLength)
	for i := range leftValues {
		leftValues[i] = int64(i + 1)
		rightValues[i] = leftValues[i]
		if !valid[i] {
			rightValues[i] = -rightValues[i]
		}
	}

	left := makeSlicedInt64EqualityArray(leftValues, valid, 3)
	defer left.Release()
	right := makeSlicedInt64EqualityArray(rightValues, valid, 5)
	defer right.Release()

	assert.Equal(t, 3, left.Data().Offset())
	assert.Equal(t, 5, right.Data().Offset())
	assert.True(t, array.Equal(left, right))

	rightValues[5]++
	different := makeSlicedInt64EqualityArray(rightValues, valid, 5)
	defer different.Release()
	assert.False(t, array.Equal(left, different))
}

func TestArrayEqualFixedWidthTimestamp(t *testing.T) {
	const length = fixedWidthEqualityTestLength
	valid := fixedWidthEqualityValidity()

	leftValues := make([]arrow.Timestamp, length)
	rightValues := make([]arrow.Timestamp, length)
	for i := range leftValues {
		leftValues[i] = arrow.Timestamp(i + 1)
		rightValues[i] = leftValues[i]
		if !valid[i] {
			rightValues[i] = -rightValues[i]
		}
	}

	left := makeSlicedTimestampEqualityArray(leftValues, valid, 3)
	defer left.Release()
	right := makeSlicedTimestampEqualityArray(rightValues, valid, 5)
	defer right.Release()

	assert.True(t, array.Equal(left, right))
}

func TestArrayEqualFixedWidthEmptyNullBitmap(t *testing.T) {
	left := makeInt64EqualityArrayWithValidity(nil, 1)
	defer left.Release()
	right := makeInt64EqualityArrayWithValidity(nil, 1)
	defer right.Release()

	assert.NotPanics(t, func() {
		assert.True(t, array.Equal(left, right))
		assert.True(t, array.Equal(right, left))
	})
}

func TestArrayEqualValidityBitmapWithZeroNullCount(t *testing.T) {
	left := makeInt64EqualityArrayWithValidity([]byte{0xff}, 0)
	defer left.Release()
	right := makeInt64EqualityArrayWithValidity([]byte{0xfe}, 0)
	defer right.Release()

	assert.False(t, array.Equal(left, right))
}

func TestArrayEqualOptionalValidityBitmap(t *testing.T) {
	for _, length := range []int{0, 1, 7, 8, 9, 63, 64, 65, 129} {
		for _, offset := range []int{0, 3, 8, 63, 65} {
			for _, empty := range []bool{false, true} {
				for _, nulls := range []int{0, array.UnknownNullCount} {
					t.Run(fmt.Sprintf("len=%d/offset=%d/empty=%t/nulls=%d", length, offset, empty, nulls), func(t *testing.T) {
						var missing *memory.Buffer
						if empty {
							missing = memory.NewBufferBytes([]byte{})
							defer missing.Release()
						}
						left := makeBooleanValidityEqualityArray(length, 5, missing, 0)
						defer left.Release()

						bitmap := make([]byte, bitutil.BytesForBits(int64(offset+length+1)))
						for i := range length {
							bitutil.SetBit(bitmap, offset+i)
						}
						validity := memory.NewBufferBytes(bitmap)
						defer validity.Release()
						right := makeBooleanValidityEqualityArray(length, offset, validity, nulls)
						defer right.Release()

						assert.True(t, array.Equal(left, right))
						assert.True(t, array.Equal(right, left))
						assert.True(t, array.ApproxEqual(left, right))
						assert.True(t, array.ApproxEqual(right, left))
					})
				}
			}
		}
	}
}

func TestArrayEqualOptionalValidityBitmapMismatch(t *testing.T) {
	const length = 129
	for _, offset := range []int{0, 3, 65} {
		for _, nullIndex := range []int{0, 7, 63, 64, length - 1} {
			for _, nulls := range []int{0, array.UnknownNullCount} {
				t.Run(fmt.Sprintf("offset=%d/null=%d/nulls=%d", offset, nullIndex, nulls), func(t *testing.T) {
					left := makeBooleanValidityEqualityArray(length, 0, nil, 0)
					defer left.Release()
					bitmap := make([]byte, bitutil.BytesForBits(int64(offset+length)))
					for i := range length {
						bitutil.SetBit(bitmap, offset+i)
					}
					bitutil.ClearBit(bitmap, offset+nullIndex)
					validity := memory.NewBufferBytes(bitmap)
					defer validity.Release()
					right := makeBooleanValidityEqualityArray(length, offset, validity, nulls)
					defer right.Release()

					assert.False(t, array.Equal(left, right))
					assert.False(t, array.Equal(right, left))
					assert.False(t, array.ApproxEqual(left, right))
					assert.False(t, array.ApproxEqual(right, left))
				})
			}
		}
	}
}

func TestArrayEqualEmptyValidityRangePastBuffer(t *testing.T) {
	left := makeBooleanValidityEqualityArray(0, 0, nil, 0)
	defer left.Release()
	validity := memory.NewBufferBytes([]byte{0xff})
	defer validity.Release()
	right := makeBooleanValidityEqualityArray(0, 64, validity, 0)
	defer right.Release()

	assert.True(t, array.Equal(left, right))
	assert.True(t, array.Equal(right, left))
	assert.True(t, array.ApproxEqual(left, right))
	assert.True(t, array.ApproxEqual(right, left))
}

func makeBooleanValidityEqualityArray(length, offset int, validity *memory.Buffer, nulls int) *array.Boolean {
	values := memory.NewBufferBytes(make([]byte, bitutil.BytesForBits(int64(offset+length))))
	defer values.Release()
	data := array.NewData(arrow.FixedWidthTypes.Boolean, length, []*memory.Buffer{validity, values}, nil, nulls, offset)
	defer data.Release()
	return array.NewBooleanData(data)
}

func TestArrayEqualNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	null := array.NewNull(0)
	defer null.Release()

	if !array.Equal(null, null) {
		t.Fatalf("identical arrays should compare equal")
	}

	n0 := array.NewNull(10)
	defer n0.Release()

	n1 := array.NewNull(10)
	defer n1.Release()

	if !array.Equal(n0, n0) {
		t.Fatalf("identical arrays should compare equal")
	}
	if !array.Equal(n1, n1) {
		t.Fatalf("identical arrays should compare equal")
	}
	if !array.Equal(n0, n1) || !array.Equal(n1, n0) {
		t.Fatalf("n0 and n1 should compare equal")
	}

	sub07 := array.NewSlice(n0, 0, 7)
	defer sub07.Release()
	sub08 := array.NewSlice(n0, 0, 8)
	defer sub08.Release()
	sub19 := array.NewSlice(n0, 1, 9)
	defer sub19.Release()

	if !array.Equal(sub08, sub19) {
		t.Fatalf("sub08 and sub19 should compare equal")
	}

	if array.Equal(sub08, sub07) {
		t.Fatalf("sub08 and sub07 should not compare equal")
	}
}

func TestArrayEqualMaskedArray(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	ab := array.NewInt32Builder(mem)
	defer ab.Release()

	valids := []bool{false, false, false, false}
	ab.AppendValues([]int32{1, 2, 0, 4}, valids)

	a1 := ab.NewInt32Array()
	defer a1.Release()

	ab.AppendValues([]int32{1, 2, 3, 4}, valids)
	a2 := ab.NewInt32Array()
	defer a2.Release()

	if !array.Equal(a1, a1) || !array.Equal(a2, a2) {
		t.Errorf("an array must be equal to itself")
	}

	if !array.Equal(a1, a2) {
		t.Errorf("%v must be equal to %v", a1, a2)
	}
}

func TestArrayEqualDifferentMaskedValues(t *testing.T) {
	// test 2 int32 arrays, with same nulls (but different masked values) compare equal.
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	ab := array.NewInt32Builder(mem)
	defer ab.Release()

	valids := []bool{true, true, false, true}
	ab.AppendValues([]int32{1, 2, 0, 4}, valids)

	a1 := ab.NewInt32Array()
	defer a1.Release()

	ab.AppendValues([]int32{1, 2, 3, 4}, valids)
	a2 := ab.NewInt32Array()
	defer a2.Release()

	if !array.Equal(a1, a1) || !array.Equal(a2, a2) {
		t.Errorf("an array must be equal to itself")
	}

	if !array.Equal(a1, a2) {
		t.Errorf("%v must be equal to %v", a1, a2)
	}
}

func TestRecordEqual(t *testing.T) {
	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			rec0 := recs[0]
			rec1 := recs[1]
			if !array.RecordEqual(rec0, rec0) {
				t.Fatalf("identical records should compare equal:\nrecord:\n%v", rec0)
			}

			if array.RecordEqual(rec0, rec1) && name != "nulls" {
				t.Fatalf("non-identical records should not compare equal:\nrec0:\n%v\nrec1:\n%v", rec0, rec1)
			}

			sub00 := rec0.NewSlice(0, recs[0].NumRows()-1)
			defer sub00.Release()
			sub01 := rec0.NewSlice(1, recs[0].NumRows())
			defer sub01.Release()

			if array.RecordEqual(sub00, sub01) && name != "nulls" {
				t.Fatalf("non-identical records should not compare equal:\nsub0:\n%v\nsub1:\n%v", sub00, sub01)
			}
		})
	}
}

func TestRecordApproxEqual(t *testing.T) {
	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			rec0 := recs[0]
			rec1 := recs[1]
			if !array.RecordApproxEqual(rec0, rec0) {
				t.Fatalf("identical records should compare equal:\nrecord:\n%v", rec0)
			}

			if array.RecordApproxEqual(rec0, rec1) && name != "nulls" {
				t.Fatalf("non-identical records should not compare equal:\nrec0:\n%v\nrec1:\n%v", rec0, rec1)
			}

			sub00 := rec0.NewSlice(0, recs[0].NumRows()-1)
			defer sub00.Release()
			sub01 := rec0.NewSlice(1, recs[0].NumRows())
			defer sub01.Release()

			if array.RecordApproxEqual(sub00, sub01) && name != "nulls" {
				t.Fatalf("non-identical records should not compare equal:\nsub0:\n%v\nsub1:\n%v", sub00, sub01)
			}
		})
	}
}

func TestRecordEqualUsesBatchRows(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "score", Type: arrow.PrimitiveTypes.Float64}}, nil)
	b := array.NewFloat64Builder(mem)
	defer b.Release()
	batch := func(values ...float64) arrow.RecordBatch {
		b.AppendValues(values, nil)
		col := b.NewArray()
		defer col.Release()
		return array.NewRecordBatch(schema, []arrow.Array{col}, 2)
	}

	rec := batch(10, 20, 99)
	defer rec.Release()
	rows := rec.NewSlice(0, rec.NumRows())
	defer rows.Release()
	other := batch(10, 20, 30)
	defer other.Release()

	assert.True(t, array.RecordEqual(rec, rows))
	assert.True(t, array.RecordApproxEqual(rows, rec))
	assert.True(t, array.RecordEqual(rec, other))
	assert.True(t, array.RecordApproxEqual(rec, other))

	changed := batch(10, 20.5, 99)
	defer changed.Release()
	assert.False(t, array.RecordEqual(rec, changed))
	assert.False(t, array.RecordApproxEqual(rec, changed))
	assert.True(t, array.RecordApproxEqual(rec, changed, array.WithAbsTolerance(1)))
}

func TestChunkedEqual(t *testing.T) {
	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			tbl := array.NewTableFromRecords(recs[0].Schema(), recs)
			defer tbl.Release()

			for i := 0; i < int(tbl.NumCols()); i++ {
				if !array.ChunkedEqual(tbl.Column(i).Data(), tbl.Column(i).Data()) && name != "nulls" {
					t.Fatalf("identical chunked arrays should compare as equal:\narr:%v\n", tbl.Column(i).Data())
				}
			}
		})
	}
}

func TestChunkedApproxEqual(t *testing.T) {
	fb := array.NewFloat64Builder(memory.DefaultAllocator)
	defer fb.Release()

	fb.AppendValues([]float64{1, 2, 3, 4, 5}, nil)
	f1 := fb.NewFloat64Array()
	defer f1.Release()

	fb.AppendValues([]float64{6, 7}, nil)
	f2 := fb.NewFloat64Array()
	defer f2.Release()

	fb.AppendValues([]float64{8, 9, 10}, nil)
	f3 := fb.NewFloat64Array()
	defer f3.Release()

	c1 := arrow.NewChunked(
		arrow.PrimitiveTypes.Float64,
		[]arrow.Array{f1, f2, f3},
	)
	defer c1.Release()

	fb.AppendValues([]float64{1, 2, 3}, nil)
	f4 := fb.NewFloat64Array()
	defer f4.Release()

	fb.AppendValues([]float64{4, 5}, nil)
	f5 := fb.NewFloat64Array()
	defer f5.Release()

	fb.AppendValues([]float64{6, 7, 8, 9}, nil)
	f6 := fb.NewFloat64Array()
	defer f6.Release()

	fb.AppendValues([]float64{10}, nil)
	f7 := fb.NewFloat64Array()
	defer f7.Release()

	c2 := arrow.NewChunked(
		arrow.PrimitiveTypes.Float64,
		[]arrow.Array{f4, f5, f6, f7},
	)
	defer c2.Release()

	assert.True(t, array.ChunkedEqual(c1, c2))
	assert.True(t, array.ChunkedApproxEqual(c1, c2))
}

func TestChunkedApproxEqualEmpty(t *testing.T) {
	c1 := arrow.NewChunked(arrow.PrimitiveTypes.Float64, nil)
	defer c1.Release()
	c2 := arrow.NewChunked(arrow.PrimitiveTypes.Float64, nil)
	defer c2.Release()

	assert.True(t, array.ChunkedEqual(c1, c2))
	assert.True(t, array.ChunkedApproxEqual(c1, c2))
}

func TestTableEqualUsesTableRows(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "score", Type: arrow.PrimitiveTypes.Float64, Nullable: true}}, nil)
	table := func(rows int64, parts ...string) arrow.Table {
		data, err := array.ChunkedFromJSON(mem, schema.Field(0).Type, parts)
		require.NoError(t, err)
		defer data.Release()
		col := arrow.NewColumn(schema.Field(0), data)
		defer col.Release()
		return array.NewTable(schema, []arrow.Column{*col}, rows)
	}

	left := table(2, "[10]", "[20, null]")
	defer left.Release()
	right := table(2, "[10, 20, 99]")
	defer right.Release()
	exact := table(2, "[10, 20]")
	defer exact.Release()

	assert.True(t, array.TableEqual(left, right))
	assert.True(t, array.TableApproxEqual(right, left))
	assert.True(t, array.TableEqual(exact, left))
	assert.True(t, array.TableApproxEqual(left, exact))
	assert.False(t, array.ChunkedEqual(left.Column(0).Data(), right.Column(0).Data()))

	changed := table(2, "[10, 20.5, 99]")
	defer changed.Release()
	assert.False(t, array.TableEqual(left, changed))
	assert.False(t, array.TableApproxEqual(left, changed))
	assert.True(t, array.TableApproxEqual(left, changed, array.WithAbsTolerance(1)))

	empty := table(0, "[10]")
	defer empty.Release()
	other := table(0, "[]")
	defer other.Release()
	assert.True(t, array.TableEqual(empty, other))
	assert.False(t, array.TableEqual(empty, left))

	// Comparing a column with itself should keep the ChunkedEqual fast path.
	self := table(1, `["NaN", 99]`)
	defer self.Release()
	assert.True(t, array.TableEqual(self, self))
	assert.True(t, array.TableApproxEqual(self, self))
}

func TestTableEqual(t *testing.T) {
	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			tbl := array.NewTableFromRecords(recs[0].Schema(), recs)
			defer tbl.Release()

			if !array.TableEqual(tbl, tbl) {
				t.Fatalf("identical tables should compare as equal:\tbl:%v\n", tbl)
			}
			if !array.TableApproxEqual(tbl, tbl) {
				t.Fatalf("identical tables should compare as approx equal:\tbl:%v\n", tbl)
			}
		})
	}
}

func TestListApproxEqualValidRunsOptions(t *testing.T) {
	for _, dt := range []arrow.DataType{arrow.ListOf(arrow.PrimitiveTypes.Float64), arrow.LargeListOf(arrow.PrimitiveTypes.Float64), arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Float64)} {
		t.Run(dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			makeInput := func(prefix int, delta float64, mismatch bool) arrow.Array {
				builder := array.NewBuilder(mem, dt)
				defer builder.Release()
				child := builder.(interface{ ValueBuilder() array.Builder }).ValueBuilder().(*array.Float64Builder)
				for i := -prefix; i < 128; i++ {
					valid := i < 32 || i >= 64
					builder.(interface{ Append(bool) }).Append(valid)
					if i >= 32 && i < 64 {
						child.AppendValues([]float64{float64(prefix) * 999, -float64(prefix) * 999}, nil)
					} else if i == 80 {
						child.Append(math.NaN())
						child.AppendNull()
					} else {
						value := float64(i) + delta
						if mismatch && i == 100 {
							value += 10
						}
						child.AppendValues([]float64{value, value}, nil)
					}
				}
				base := builder.NewArray()
				defer base.Release()
				return array.NewSlice(base, int64(prefix), int64(prefix+128))
			}
			left := makeInput(1, 0, false)
			defer left.Release()
			right := makeInput(3, 0.01, false)
			defer right.Release()
			mismatch := makeInput(2, 0.01, true)
			defer mismatch.Release()
			opts := []array.EqualOption{array.WithAbsTolerance(0.1), array.WithNaNsEqual(true)}
			assert.True(t, array.ApproxEqual(left, right, opts...))
			assert.True(t, array.ApproxEqual(right, left, opts...))
			assert.False(t, array.ApproxEqual(left, right, array.WithNaNsEqual(true)))
			assert.False(t, array.ApproxEqual(left, right, array.WithAbsTolerance(0.1)))
			assert.False(t, array.ApproxEqual(left, mismatch, opts...))
		})
	}
}

func BenchmarkUnorderedStringMap(b *testing.B) {
	for _, n := range []int{8, 64, 512} {
		keys := make([]string, n)
		reversed := make([]string, n)
		values := make(map[string]string, n)
		for i := range keys {
			k := fmt.Sprintf("key-%d", i)
			keys[i] = k
			reversed[n-1-i] = k
			values[k] = k
		}
		shuffled := append([]string(nil), keys...)
		rand.New(rand.NewPCG(1, 2)).Shuffle(n, func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		left := testStringMap(memory.DefaultAllocator, values, keys)
		defer left.Release()
		for _, order := range []struct {
			name string
			keys []string
		}{{"same", keys}, {"shuffle", shuffled}, {"reverse", reversed}} {
			right := testStringMap(memory.DefaultAllocator, values, order.keys)
			defer right.Release()
			b.Run(fmt.Sprintf("%s/%d", order.name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if !array.ApproxEqual(left, right, array.WithUnorderedMapKeys(true)) {
						b.Fatal("unequal")
					}
				}
			})
		}
	}
}

func TestUnorderedStringMapKeyMatching(t *testing.T) {
	for _, tc := range []struct {
		name        string
		left, right []string
		equal       bool
	}{
		{"trimmed", []string{"a", "b"}, []string{"b", "a\x00"}, true},
		{"reuse", []string{"a", "a"}, []string{"a", "b"}, false},
		{"duplicate", []string{"a", "b", "a"}, []string{"a", "a", "b"}, true},
		{"trimmed collision", []string{"a", "a\x00"}, []string{"a\x00", "a"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values := map[string]string{"a": "first", "a\x00": "first", "b": "second"}
			left := testStringMap(memory.DefaultAllocator, values, tc.left)
			defer left.Release()
			right := testStringMap(memory.DefaultAllocator, values, tc.right)
			defer right.Release()
			assert.Equal(t, tc.equal, array.ApproxEqual(left, right, array.WithUnorderedMapKeys(true)))
		})
	}
}

func TestUnorderedStringMapValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	// These keys compare equal after trimming, so matching in order fails
	// but swapping the two entries succeeds.
	keys := []string{"a", "a\x00"}
	left := testStringMap(mem, map[string]string{"a": "x", "a\x00": "y"}, keys)
	defer left.Release()
	swapped := testStringMap(mem, map[string]string{"a": "y", "a\x00": "x"}, keys)
	defer swapped.Release()
	assert.True(t, array.ApproxEqual(left, swapped, array.WithUnorderedMapKeys(true)))

	unique := testStringMap(mem, map[string]string{"a": "x", "b": "y"}, []string{"a", "b"})
	defer unique.Release()
	for _, order := range [][]string{{"a", "b"}, {"b", "a"}} {
		other := testStringMap(mem, map[string]string{"a": "x", "b": "z"}, order)
		assert.False(t, array.ApproxEqual(unique, other, array.WithUnorderedMapKeys(true)))
		other.Release()
	}
}
