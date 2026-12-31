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

package tensor_test

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/tensor"
)

func TestTensor(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	bld := array.NewFloat64Builder(mem)
	defer bld.Release()

	raw := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	bld.AppendValues(raw, nil)

	arr := bld.NewFloat64Array()
	defer arr.Release()

	var (
		shape = []int64{2, 5}
		names = []string{"x", "y"}
	)

	f64 := tensor.New(arr.Data(), shape, nil, names).(*tensor.Float64)
	defer f64.Release()

	f64.Retain()
	f64.Release()

	if got, want := f64.Len(), 10; got != want {
		t.Fatalf("invalid length: got=%d, want=%d", got, want)
	}

	if got, want := f64.Shape(), shape; !reflect.DeepEqual(got, want) {
		t.Fatalf("invalid shape: got=%v, want=%v", got, want)
	}

	if got, want := f64.Strides(), []int64{40, 8}; !reflect.DeepEqual(got, want) {
		t.Fatalf("invalid strides: got=%v, want=%v", got, want)
	}

	if got, want := f64.NumDims(), 2; got != want {
		t.Fatalf("invalid dims: got=%d, want=%d", got, want)
	}

	if got, want := f64.DimNames(), names; !reflect.DeepEqual(got, want) {
		t.Fatalf("invalid dim-names: got=%v, want=%v", got, want)
	}

	for i, name := range names {
		if got, want := f64.DimName(i), name; got != want {
			t.Fatalf("invalid dim-name[%d]: got=%q, want=%q", i, got, want)
		}
	}

	if got, want := f64.DataType(), arr.DataType(); got != want {
		t.Fatalf("invalid data-type: got=%q, want=%q", got.Name(), want.Name())
	}

	if got, want := f64.Data(), arr.Data(); got != want {
		t.Fatalf("invalid data: got=%v, want=%v", got, want)
	}

	if f64.IsMutable() {
		t.Fatalf("should not be mutable")
	}

	if !f64.IsContiguous() {
		t.Fatalf("should be contiguous")
	}

	if !f64.IsRowMajor() || f64.IsColMajor() {
		t.Fatalf("should be row-major")
	}

	if got, want := f64.Float64Values(), raw; !reflect.DeepEqual(got, want) {
		t.Fatalf("invalid backing array: got=%v, want=%v", got, want)
	}

	for _, tc := range []struct {
		i []int64
		v float64
	}{
		{i: []int64{0, 0}, v: 1},
		{i: []int64{0, 1}, v: 2},
		{i: []int64{0, 2}, v: 3},
		{i: []int64{0, 3}, v: 4},
		{i: []int64{0, 4}, v: 5},
		{i: []int64{1, 0}, v: 6},
		{i: []int64{1, 1}, v: 7},
		{i: []int64{1, 2}, v: 8},
		{i: []int64{1, 3}, v: 9},
		{i: []int64{1, 4}, v: 10},
	} {
		t.Run(fmt.Sprintf("%v", tc.i), func(t *testing.T) {
			got := f64.Value(tc.i)
			if got != tc.v {
				t.Fatalf("arr[%v]: got=%v, want=%v", tc.i, got, tc.v)
			}
		})
	}
}

func TestInvalidTensor(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	bld := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
	defer bld.Release()

	raw := [][]byte{{1}, {2, 2}, {3, 3}, {4}, {5}, {6}, {7}, {8}, {9}, {10}}
	bld.AppendValues(raw, nil)

	arr := bld.NewBinaryArray()
	defer arr.Release()

	var (
		shape = []int64{2, 5}
		names = []string{"x", "y"}
	)

	t.Run("invalid-binary", func(t *testing.T) {
		want := fmt.Errorf("arrow/tensor: invalid data type binary")
		defer func() {
			e := recover()
			if e == nil {
				t.Fatalf("expected an error: %v", want)
			}
			switch err := e.(type) {
			case error:
				if !reflect.DeepEqual(err, want) {
					t.Fatalf("invalid error: got=%v (%T), want=%v", err, err, want)
				}
			default:
				t.Fatalf("invalid error: got=%v (%T), want=%v", err, err, want)
			}
		}()
		tsr := tensor.New(arr.Data(), shape, nil, names)
		defer tsr.Release()
	})

}

func TestTypedTensorRejectsMismatchedDataType(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	bld := array.NewInt64Builder(mem)
	bld.Append(1)
	arr := bld.NewInt64Array()
	bld.Release()
	defer arr.Release()

	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected a panic")
		}
		if got := fmt.Sprint(r); got != "arrow/tensor: data type mismatch: got int64, want int8" {
			t.Fatalf("unexpected panic: %s", got)
		}
	}()

	tensor.NewInt8(arr.Data(), []int64{1}, nil, nil)
}

func TestTensorWithNilDimensionNames(t *testing.T) {
	bld := array.NewFloat64Builder(memory.DefaultAllocator)
	defer bld.Release()
	bld.AppendValues([]float64{1, 2}, nil)
	arr := bld.NewFloat64Array()
	defer arr.Release()

	tsr := tensor.New(arr.Data(), []int64{2}, nil, nil)
	defer tsr.Release()

	if got, want := tsr.DimNames(), []string{""}; !reflect.DeepEqual(got, want) {
		t.Fatalf("invalid dim-names: got=%v, want=%v", got, want)
	}
	if got := tsr.DimName(0); got != "" {
		t.Fatalf("invalid dim-name[0]: got=%q, want empty string", got)
	}
}

func TestTensorLayout(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	bld := array.NewInt32Builder(mem)
	defer bld.Release()
	bld.AppendValues(make([]int32, 24), nil)
	arr := bld.NewInt32Array()
	defer arr.Release()

	for _, tc := range []struct {
		name                 string
		shape, strides, want []int64
		row, col             bool
	}{
		{"scalar", nil, nil, nil, true, true},
		{"vector", []int64{24}, nil, []int64{4}, true, true},
		{"row", []int64{2, 3, 4}, nil, []int64{48, 16, 4}, true, false},
		{"column", []int64{2, 3, 4}, []int64{4, 8, 24}, nil, false, true},
		{"transposed", []int64{2, 3, 4}, []int64{48, 4, 12}, nil, false, false},
		{"zero dimension", []int64{3, 0, 4}, nil, []int64{4, 4, 4}, true, true},
		{"zero dimension noncanonical", []int64{3, 0, 4}, []int64{4, 4, 16}, nil, false, false},
		{"mismatched rank", []int64{2, 3, 4}, []int64{4, 8}, nil, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tsr := tensor.New(arr.Data(), tc.shape, tc.strides, nil)
			defer tsr.Release()
			if got := tsr.Strides(); tc.want != nil && !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("strides = %v, want %v", got, tc.want)
			}
			if tsr.IsRowMajor() != tc.row || tsr.IsColMajor() != tc.col || tsr.IsContiguous() != (tc.row || tc.col) {
				t.Fatalf("got row=%t col=%t contiguous=%t, want row=%t col=%t", tsr.IsRowMajor(), tsr.IsColMajor(), tsr.IsContiguous(), tc.row, tc.col)
			}
		})
	}
}

func BenchmarkTensorLayout(b *testing.B) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(b, 0)
	bld := array.NewFloat32Builder(mem)
	defer bld.Release()
	bld.AppendValues(make([]float32, 2*3*32*32), nil)
	arr := bld.NewFloat32Array()
	defer arr.Release()
	shape := []int64{2, 3, 32, 32}

	b.Run("New", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			tensor.NewFloat32(arr.Data(), shape, nil, nil).Release()
		}
	})

	for _, tc := range []struct {
		name    string
		strides []int64
	}{
		{"RowMajor", nil},
		{"ColMajor", []int64{4, 8, 24, 768}},
		{"Transposed", []int64{12288, 4096, 4, 128}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tsr := tensor.NewFloat32(arr.Data(), shape, tc.strides, nil)
			defer tsr.Release()
			b.ReportAllocs()
			for b.Loop() {
				tsr.IsContiguous()
			}
		})
	}
}
