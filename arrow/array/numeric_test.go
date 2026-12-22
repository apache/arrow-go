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
	stdjson "encoding/json"
	"math"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/json"
	"github.com/stretchr/testify/assert"
)

func TestNewFloat64Data(t *testing.T) {
	exp := []float64{1.0, 2.0, 4.0, 8.0, 16.0}

	ad := array.NewData(
		arrow.PrimitiveTypes.Float64, len(exp),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Float64Traits.CastToBytes(exp))},
		nil, 0, 0,
	)
	fa := array.NewFloat64Data(ad)

	assert.Equal(t, len(exp), fa.Len(), "unexpected Len()")
	assert.Equal(t, exp, fa.Float64Values(), "unexpected Float64Values()")
}

func TestFloat64SliceData(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 4
	)

	var (
		vs  = []float64{1, 2, 3, 4, 5}
		sub = vs[beg:end]
	)

	b := array.NewFloat64Builder(pool)
	defer b.Release()

	for _, v := range vs {
		b.Append(v)
	}

	arr := b.NewArray().(*array.Float64)
	defer arr.Release()

	if got, want := arr.Len(), len(vs); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Float64Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Float64)
	defer slice.Release()

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Float64Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestFloat64SliceDataWithNull(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 5
	)

	var (
		valids = []bool{true, true, true, false, true, true}
		vs     = []float64{1, 2, 3, 0, 4, 5}
		sub    = vs[beg:end]
	)

	b := array.NewFloat64Builder(pool)
	defer b.Release()

	b.AppendValues(vs, valids)

	arr := b.NewArray().(*array.Float64)
	defer arr.Release()

	if got, want := arr.Len(), len(valids); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.NullN(), 1; got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Float64Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Float64)
	defer slice.Release()

	if got, want := slice.NullN(), 1; got != want {
		t.Errorf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Float64Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestFloat16MarshalJSON(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	bldr := array.NewFloat16Builder(pool)
	defer bldr.Release()

	jsonstr := `[0, 1, 2, 3, "NaN", "NaN", 4, 5, "+Inf", "-Inf"]`

	bldr.Append(float16.New(0))
	bldr.Append(float16.New(1))
	bldr.Append(float16.New(2))
	bldr.Append(float16.New(3))
	bldr.Append(float16.NaN())
	bldr.Append(float16.NaN())
	bldr.Append(float16.New(4))
	bldr.Append(float16.New(5))
	bldr.Append(float16.Inf())
	bldr.Append(float16.Inf().Negate())

	expected := bldr.NewFloat16Array()
	defer expected.Release()
	expected_json, err := expected.MarshalJSON()
	assert.NoError(t, err)
	assert.JSONEq(t, jsonstr, string(expected_json))
}

func TestFloat16NestedMarshalJSON(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	bldr := array.NewFloat16Builder(pool)
	defer bldr.Release()

	bldr.Append(float16.New(1.5))
	bldr.Append(float16.NaN())
	bldr.Append(float16.Inf())
	bldr.Append(float16.Inf().Negate())
	bldr.AppendNull()

	arr := bldr.NewFloat16Array()
	defer arr.Release()

	assert.Equal(t, float32(1.5), arr.GetOneForMarshal(0))
	assert.Equal(t, "NaN", arr.GetOneForMarshal(1))
	assert.Equal(t, "+Inf", arr.GetOneForMarshal(2))
	assert.Equal(t, "-Inf", arr.GetOneForMarshal(3))
	assert.Nil(t, arr.GetOneForMarshal(4))

	// struct, list and record marshaling call GetOneForMarshal on the
	// child array rather than its MarshalJSON
	st, err := array.NewStructArray([]arrow.Array{arr}, []string{"f"})
	assert.NoError(t, err)
	defer st.Release()

	out, err := json.Marshal(st)
	assert.NoError(t, err)
	assert.JSONEq(t, `[{"f": 1.5}, {"f": "NaN"}, {"f": "+Inf"}, {"f": "-Inf"}, {"f": null}]`, string(out))
}

func TestFloat32MarshalJSON(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	bldr := array.NewFloat32Builder(pool)
	defer bldr.Release()

	jsonstr := `[0, 1, "+Inf", 2, 3, "NaN", "NaN", 4, 5, "-Inf"]`

	bldr.Append(0)
	bldr.Append(1)
	bldr.Append(float32(math.Inf(1)))
	bldr.Append(2)
	bldr.Append(3)
	bldr.Append(float32(math.NaN()))
	bldr.Append(float32(math.NaN()))
	bldr.Append(4)
	bldr.Append(5)
	bldr.Append(float32(math.Inf(-1)))

	expected := bldr.NewFloat32Array()
	defer expected.Release()

	expected_json, err := expected.MarshalJSON()
	assert.NoError(t, err)

	assert.JSONEq(t, jsonstr, string(expected_json))
}

func TestFloat64MarshalJSON(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	bldr := array.NewFloat64Builder(pool)
	defer bldr.Release()

	jsonstr := `[0, 1, "+Inf", 2, 3, "NaN", "NaN", 4, 5, "-Inf"]`

	bldr.Append(0)
	bldr.Append(1)
	bldr.Append(math.Inf(1))
	bldr.Append(2)
	bldr.Append(3)
	bldr.Append(math.NaN())
	bldr.Append(math.NaN())
	bldr.Append(4)
	bldr.Append(5)
	bldr.Append(math.Inf(-1))

	expected := bldr.NewFloat64Array()
	defer expected.Release()

	expected_json, err := expected.MarshalJSON()
	assert.NoError(t, err)

	assert.JSONEq(t, jsonstr, string(expected_json))

}

func TestUnmarshalSpecialFloat(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	bldr := array.NewFloat32Builder(pool)
	defer bldr.Release()

	assert.NoError(t, json.Unmarshal([]byte(`[3.4, "Inf", "-Inf"]`), bldr))
	arr := bldr.NewFloat32Array()
	defer arr.Release()

	assert.False(t, math.IsInf(float64(arr.Value(0)), 0), arr.Value(0))
	assert.True(t, math.IsInf(float64(arr.Value(1)), 1), arr.Value(1))
	assert.True(t, math.IsInf(float64(arr.Value(2)), -1), arr.Value(2))
}

func TestNewTime32Data(t *testing.T) {
	data := []arrow.Time32{
		arrow.Time32(1),
		arrow.Time32(2),
		arrow.Time32(4),
		arrow.Time32(8),
		arrow.Time32(16),
	}

	dtype := arrow.FixedWidthTypes.Time32s
	ad := array.NewData(dtype, len(data),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Time32Traits.CastToBytes(data))},
		nil, 0, 0,
	)
	t32a := array.NewTime32Data(ad)

	assert.Equal(t, len(data), t32a.Len(), "unexpected Len()")
	assert.Equal(t, data, t32a.Time32Values(), "unexpected Float64Values()")
}

func TestTime32SliceData(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 4
	)

	var (
		vs = []arrow.Time32{
			arrow.Time32(1),
			arrow.Time32(2),
			arrow.Time32(4),
			arrow.Time32(8),
			arrow.Time32(16),
		}
		sub = vs[beg:end]
	)

	dtype := arrow.FixedWidthTypes.Time32s
	b := array.NewTime32Builder(pool, dtype.(*arrow.Time32Type))
	defer b.Release()

	for _, v := range vs {
		b.Append(v)
	}

	arr := b.NewArray().(*array.Time32)
	defer arr.Release()

	if got, want := arr.Len(), len(vs); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Time32Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Time32)
	defer slice.Release()

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Time32Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestTime32SliceDataWithNull(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 5
	)

	var (
		valids = []bool{true, true, true, false, true, true}
		vs     = []arrow.Time32{
			arrow.Time32(1),
			arrow.Time32(2),
			arrow.Time32(3),
			arrow.Time32(0),
			arrow.Time32(4),
			arrow.Time32(5),
		}
		sub = vs[beg:end]
	)

	dtype := arrow.FixedWidthTypes.Time32s
	b := array.NewTime32Builder(pool, dtype.(*arrow.Time32Type))
	defer b.Release()

	b.AppendValues(vs, valids)

	arr := b.NewArray().(*array.Time32)
	defer arr.Release()

	if got, want := arr.Len(), len(valids); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.NullN(), 1; got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Time32Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Time32)
	defer slice.Release()

	if got, want := slice.NullN(), 1; got != want {
		t.Errorf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Time32Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestNewTime64Data(t *testing.T) {
	data := []arrow.Time64{
		arrow.Time64(1),
		arrow.Time64(2),
		arrow.Time64(4),
		arrow.Time64(8),
		arrow.Time64(16),
	}

	dtype := arrow.FixedWidthTypes.Time64us
	ad := array.NewData(dtype, len(data),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Time64Traits.CastToBytes(data))},
		nil, 0, 0,
	)
	t64a := array.NewTime64Data(ad)

	assert.Equal(t, len(data), t64a.Len(), "unexpected Len()")
	assert.Equal(t, data, t64a.Time64Values(), "unexpected Float64Values()")
}

func TestTime64SliceData(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 4
	)

	var (
		vs = []arrow.Time64{
			arrow.Time64(1),
			arrow.Time64(2),
			arrow.Time64(4),
			arrow.Time64(8),
			arrow.Time64(16),
		}
		sub = vs[beg:end]
	)

	dtype := arrow.FixedWidthTypes.Time64us
	b := array.NewTime64Builder(pool, dtype.(*arrow.Time64Type))
	defer b.Release()

	for _, v := range vs {
		b.Append(v)
	}

	arr := b.NewArray().(*array.Time64)
	defer arr.Release()

	if got, want := arr.Len(), len(vs); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Time64Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Time64)
	defer slice.Release()

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Time64Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestTime64SliceDataWithNull(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 5
	)

	var (
		valids = []bool{true, true, true, false, true, true}
		vs     = []arrow.Time64{
			arrow.Time64(1),
			arrow.Time64(2),
			arrow.Time64(3),
			arrow.Time64(0),
			arrow.Time64(4),
			arrow.Time64(5),
		}
		sub = vs[beg:end]
	)

	dtype := arrow.FixedWidthTypes.Time64us
	b := array.NewTime64Builder(pool, dtype.(*arrow.Time64Type))
	defer b.Release()

	b.AppendValues(vs, valids)

	arr := b.NewArray().(*array.Time64)
	defer arr.Release()

	if got, want := arr.Len(), len(valids); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.NullN(), 1; got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Time64Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Time64)
	defer slice.Release()

	if got, want := slice.NullN(), 1; got != want {
		t.Errorf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Time64Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestNewDate32Data(t *testing.T) {
	exp := []arrow.Date32{1, 2, 4, 8, 16}

	dtype := &arrow.Date32Type{}
	ad := array.NewData(
		dtype, len(exp),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Date32Traits.CastToBytes(exp))},
		nil, 0, 0,
	)
	fa := array.NewDate32Data(ad)

	assert.Equal(t, len(exp), fa.Len(), "unexpected Len()")
	assert.Equal(t, exp, fa.Date32Values(), "unexpected Date32Values()")
}

func TestDate32SliceData(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 4
	)

	var (
		vs  = []arrow.Date32{1, 2, 3, 4, 5}
		sub = vs[beg:end]
	)

	b := array.NewDate32Builder(pool)
	defer b.Release()

	for _, v := range vs {
		b.Append(v)
	}

	arr := b.NewArray().(*array.Date32)
	defer arr.Release()

	if got, want := arr.Len(), len(vs); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Date32Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Date32)
	defer slice.Release()

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Date32Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestDate32SliceDataWithNull(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 5
	)

	var (
		valids = []bool{true, true, true, false, true, true}
		vs     = []arrow.Date32{1, 2, 3, 0, 4, 5}
		sub    = vs[beg:end]
	)

	b := array.NewDate32Builder(pool)
	defer b.Release()

	b.AppendValues(vs, valids)

	arr := b.NewArray().(*array.Date32)
	defer arr.Release()

	if got, want := arr.Len(), len(valids); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.NullN(), 1; got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Date32Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Date32)
	defer slice.Release()

	if got, want := slice.NullN(), 1; got != want {
		t.Errorf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Date32Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestNewDate64Data(t *testing.T) {
	exp := []arrow.Date64{1, 2, 4, 8, 16}

	dtype := &arrow.Date64Type{}
	ad := array.NewData(
		dtype, len(exp),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Date64Traits.CastToBytes(exp))},
		nil, 0, 0,
	)
	fa := array.NewDate64Data(ad)

	assert.Equal(t, len(exp), fa.Len(), "unexpected Len()")
	assert.Equal(t, exp, fa.Date64Values(), "unexpected Date64Values()")
}

func TestDate64SliceData(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 4
	)

	var (
		vs  = []arrow.Date64{1, 2, 3, 4, 5}
		sub = vs[beg:end]
	)

	b := array.NewDate64Builder(pool)
	defer b.Release()

	for _, v := range vs {
		b.Append(v)
	}

	arr := b.NewArray().(*array.Date64)
	defer arr.Release()

	if got, want := arr.Len(), len(vs); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Date64Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Date64)
	defer slice.Release()

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Date64Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestDate64SliceDataWithNull(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	const (
		beg = 2
		end = 5
	)

	var (
		valids = []bool{true, true, true, false, true, true}
		vs     = []arrow.Date64{1, 2, 3, 0, 4, 5}
		sub    = vs[beg:end]
	)

	b := array.NewDate64Builder(pool)
	defer b.Release()

	b.AppendValues(vs, valids)

	arr := b.NewArray().(*array.Date64)
	defer arr.Release()

	if got, want := arr.Len(), len(valids); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.NullN(), 1; got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := arr.Date64Values(), vs; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}

	slice := array.NewSlice(arr, beg, end).(*array.Date64)
	defer slice.Release()

	if got, want := slice.NullN(), 1; got != want {
		t.Errorf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Len(), len(sub); got != want {
		t.Fatalf("got=%d, want=%d", got, want)
	}

	if got, want := slice.Date64Values(), sub; !reflect.DeepEqual(got, want) {
		t.Fatalf("got=%v, want=%v", got, want)
	}
}

func TestInt64MarshalJSON(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	var (
		vs = []int64{-5474557666971701248}
	)

	b := array.NewInt64Builder(pool)
	defer b.Release()

	for _, v := range vs {
		b.Append(v)
	}

	arr := b.NewArray().(*array.Int64)
	defer arr.Release()

	jsonBytes, err := json.Marshal(arr)
	if err != nil {
		t.Fatal(err)
	}
	got := string(jsonBytes)
	want := `[-5474557666971701248]`
	if got != want {
		t.Fatalf("got=%s, want=%s", got, want)
	}
}

func TestUInt64MarshalJSON(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	var (
		vs = []uint64{14697929703826477056}
	)

	b := array.NewUint64Builder(pool)
	defer b.Release()

	for _, v := range vs {
		b.Append(v)
	}

	arr := b.NewArray().(*array.Uint64)
	defer arr.Release()

	jsonBytes, err := json.Marshal(arr)
	if err != nil {
		t.Fatal(err)
	}
	got := string(jsonBytes)
	want := `[14697929703826477056]`
	if got != want {
		t.Fatalf("got=%s, want=%s", got, want)
	}
}

func TestNumericMarshalJSONNullsAndBoundaries(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	b8 := array.NewInt8Builder(pool)
	defer b8.Release()
	b8.Append(-128)
	b8.AppendNull()
	b8.Append(127)
	a8 := b8.NewArray()
	defer a8.Release()
	out, err := json.Marshal(a8)
	assert.NoError(t, err)
	assert.Equal(t, `[-128,null,127]`, string(out))

	bu8 := array.NewUint8Builder(pool)
	defer bu8.Release()
	bu8.Append(0)
	bu8.AppendNull()
	bu8.Append(255)
	au8 := bu8.NewArray()
	defer au8.Release()
	out, err = json.Marshal(au8)
	assert.NoError(t, err)
	assert.Equal(t, `[0,null,255]`, string(out))

	bf := array.NewFloat32Builder(pool)
	defer bf.Release()
	bf.Append(float32(1e-6))
	bf.AppendNull()
	bf.Append(float32(1e21))
	af := bf.NewArray()
	defer af.Release()
	out, err = json.Marshal(af)
	assert.NoError(t, err)
	assert.Equal(t, `[0.000001,null,1e+21]`, string(out))
}

func TestNumericMarshalJSONFloatParity(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	f32 := []float32{
		0, float32(math.Copysign(0, -1)), 1, -1, 1.5,
		float32(math.Nextafter32(float32(1e-6), 0)), float32(1e-6),
		float32(math.Nextafter32(float32(1e-6), float32(math.Inf(1)))),
		float32(math.Nextafter32(float32(1e21), 0)), float32(1e21),
		float32(math.Nextafter32(float32(1e21), float32(math.Inf(1)))),
		float32(-1e-6), float32(-1e21),
		1e-7, 1e-8, 1e-9, 1e-10, 1e-45,
		1e20, 1e22, 1e38,
		math.MaxFloat32, -math.MaxFloat32,
		float32(math.SmallestNonzeroFloat32),
		123456.789, 1e6, 1e7, 1e-5, 0.000001234,
	}
	f64 := []float64{
		0, math.Copysign(0, -1), 1, -1, 1.5,
		math.Nextafter(1e-6, 0), 1e-6, math.Nextafter(1e-6, math.Inf(1)),
		math.Nextafter(1e21, 0), 1e21, math.Nextafter(1e21, math.Inf(1)),
		-1e-6, -1e21,
		1e-7, 1e-8, 1e-9, 1e-10, 1e-100, 1e-300, 5e-324,
		1e20, 1e22, 1e100, 1e300,
		math.MaxFloat64, -math.MaxFloat64, math.SmallestNonzeroFloat64,
		123456.789, 1e6, 1e7, 1e-5, 0.000001234, 9007199254740992, 9007199254740993,
	}

	check := func(t *testing.T, arr arrow.Array, expected []any) {
		t.Helper()
		got, err := arr.MarshalJSON()
		assert.NoError(t, err)
		want, err := stdjson.Marshal(expected)
		assert.NoError(t, err)
		assert.Equal(t, string(want), string(got))
	}

	// Insert nulls at several positions, including the start and end.
	withNulls32 := make([]any, 0, len(f32)+4)
	withNulls32 = append(withNulls32, nil, float32(f32[0]))
	build32 := array.NewFloat32Builder(pool)
	defer build32.Release()
	build32.AppendNull()
	build32.Append(f32[0])
	for i, v := range f32[1:] {
		if i%5 == 0 {
			withNulls32 = append(withNulls32, nil)
			build32.AppendNull()
		}
		withNulls32 = append(withNulls32, v)
		build32.Append(v)
	}
	withNulls32 = append(withNulls32, nil)
	build32.AppendNull()
	arr32 := build32.NewArray()
	defer arr32.Release()
	check(t, arr32, withNulls32)
	for _, bounds := range [][2]int{{0, arr32.Len()}, {1, arr32.Len() - 1}, {2, 7}} {
		sub := array.NewSlice(arr32, int64(bounds[0]), int64(bounds[1]))
		check(t, sub, withNulls32[bounds[0]:bounds[1]])
		sub.Release()
	}

	withNulls64 := make([]any, 0, len(f64)+4)
	withNulls64 = append(withNulls64, nil, f64[0])
	build64 := array.NewFloat64Builder(pool)
	defer build64.Release()
	build64.AppendNull()
	build64.Append(f64[0])
	for i, v := range f64[1:] {
		if i%5 == 0 {
			withNulls64 = append(withNulls64, nil)
			build64.AppendNull()
		}
		withNulls64 = append(withNulls64, v)
		build64.Append(v)
	}
	withNulls64 = append(withNulls64, nil)
	build64.AppendNull()
	arr64 := build64.NewArray()
	defer arr64.Release()
	check(t, arr64, withNulls64)
	for _, bounds := range [][2]int{{0, arr64.Len()}, {1, arr64.Len() - 1}, {3, 11}} {
		sub := array.NewSlice(arr64, int64(bounds[0]), int64(bounds[1]))
		check(t, sub, withNulls64[bounds[0]:bounds[1]])
		sub.Release()
	}
}

func TestNumericMarshalJSONFloatSpecialValues(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	b32 := array.NewFloat32Builder(pool)
	defer b32.Release()
	vals32 := []any{nil, "NaN", "+Inf", "-Inf", float32(math.Copysign(0, -1)), "NaN"}
	b32.AppendNull()
	b32.Append(float32(math.NaN()))
	b32.Append(float32(math.Inf(1)))
	b32.Append(float32(math.Inf(-1)))
	b32.Append(float32(math.Copysign(0, -1)))
	b32.Append(float32(math.NaN()))
	arr32 := b32.NewArray()
	defer arr32.Release()
	got, err := arr32.MarshalJSON()
	assert.NoError(t, err)
	want, err := stdjson.Marshal(vals32)
	assert.NoError(t, err)
	assert.Equal(t, string(want), string(got))

	b64 := array.NewFloat64Builder(pool)
	defer b64.Release()
	vals64 := []any{nil, "NaN", "+Inf", "-Inf", math.Copysign(0, -1), "NaN"}
	b64.AppendNull()
	b64.Append(math.NaN())
	b64.Append(math.Inf(1))
	b64.Append(math.Inf(-1))
	b64.Append(math.Copysign(0, -1))
	b64.Append(math.NaN())
	arr64 := b64.NewArray()
	defer arr64.Release()
	got, err = arr64.MarshalJSON()
	assert.NoError(t, err)
	want, err = stdjson.Marshal(vals64)
	assert.NoError(t, err)
	assert.Equal(t, string(want), string(got))
}

func BenchmarkNumericMarshalJSONFloat32(b *testing.B) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(b, 0)
	builder := array.NewFloat32Builder(pool)
	defer builder.Release()
	for i := 0; i < 65536; i++ {
		if i%17 == 0 {
			builder.AppendNull()
			continue
		}
		builder.Append(float32(i) * 0.125)
	}
	arr := builder.NewArray()
	defer arr.Release()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := arr.MarshalJSON(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkNumericMarshalJSONFloat64(b *testing.B) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(b, 0)
	builder := array.NewFloat64Builder(pool)
	defer builder.Release()
	for i := 0; i < 65536; i++ {
		if i%17 == 0 {
			builder.AppendNull()
			continue
		}
		builder.Append(float64(i) * 0.125)
	}
	arr := builder.NewArray()
	defer arr.Release()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := arr.MarshalJSON(); err != nil {
			b.Fatal(err)
		}
	}
}
