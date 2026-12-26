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
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
)

func float32Values(a *array.Float16) []float32 {
	values := make([]float32, a.Len())
	for i, v := range a.Values() {
		values[i] = v.Float32()
	}
	return values
}

func TestNewFloat16Builder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	ab := array.NewFloat16Builder(mem)

	ab.Append(float16.New(1))
	ab.Append(float16.New(2))
	ab.Append(float16.New(3))
	ab.AppendNull()
	ab.Append(float16.New(5))
	ab.Append(float16.New(6))
	ab.AppendNull()
	ab.Append(float16.New(8))
	ab.Append(float16.New(9))
	ab.Append(float16.New(10))
	assert.NoError(t, ab.AppendValueFromString("11.0"))

	// check state of builder before NewFloat16Array
	assert.Equal(t, 11, ab.Len(), "unexpected Len()")
	assert.Equal(t, 2, ab.NullN(), "unexpected NullN()")

	a := ab.NewFloat16Array()
	assert.Equal(t, "1", a.ValueStr(0))
	// check state of builder after NewFloat16Array
	assert.Zero(t, ab.Len(), "unexpected ArrayBuilder.Len(), NewFloat16Array did not reset state")
	assert.Zero(t, ab.Cap(), "unexpected ArrayBuilder.Cap(), NewFloat16Array did not reset state")
	assert.Zero(t, ab.NullN(), "unexpected ArrayBuilder.NullN(), NewFloat16Array did not reset state")

	// check state of array
	assert.Equal(t, 2, a.NullN(), "unexpected null count")

	assert.Equal(t, []float32{1, 2, 3, 0, 5, 6, 0, 8, 9, 10, 11}, float32Values(a), "unexpected Float16Values")
	assert.Equal(t, []byte{0xb7}, a.NullBitmapBytes()[:1]) // 4 bytes due to minBuilderCapacity
	assert.Len(t, a.Values(), 11, "unexpected length of Float16Values")

	a.Release()
	ab.Append(float16.New(7))
	ab.Append(float16.New(8))

	a = ab.NewFloat16Array()

	assert.Equal(t, 0, a.NullN())
	assert.Equal(t, []float32{7, 8}, float32Values(a))
	assert.Len(t, a.Values(), 2)

	a.Release()
}

func TestFloat16Builder_Empty(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	ab := array.NewFloat16Builder(mem)
	defer ab.Release()

	want := []float16.Num{float16.New(3), float16.New(4)}

	ab.AppendValues([]float16.Num{}, nil)
	a := ab.NewFloat16Array()
	assert.Zero(t, a.Len())
	a.Release()

	ab.AppendValues(nil, nil)
	a = ab.NewFloat16Array()
	assert.Zero(t, a.Len())
	a.Release()

	ab.AppendValues(want, nil)
	a = ab.NewFloat16Array()
	assert.Equal(t, want, a.Values())
	a.Release()

	ab.AppendValues([]float16.Num{}, nil)
	ab.AppendValues(want, nil)
	a = ab.NewFloat16Array()
	assert.Equal(t, want, a.Values())
	a.Release()

	ab.AppendValues(want, nil)
	ab.AppendValues([]float16.Num{}, nil)
	a = ab.NewFloat16Array()
	assert.Equal(t, want, a.Values())
	a.Release()
}

func TestFloat16StringRoundTrip(t *testing.T) {
	// 1. create array
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	b := array.NewFloat16Builder(mem)
	defer b.Release()

	b.Append(float16.New(1))
	b.Append(float16.New(2))
	b.Append(float16.New(3))
	b.AppendNull()
	b.Append(float16.New(5))
	b.Append(float16.New(6))
	b.AppendNull()
	b.Append(float16.New(8))
	b.Append(float16.New(9))
	b.Append(float16.New(10))

	arr := b.NewArray().(*array.Float16)
	defer arr.Release()

	// 2. create array via AppendValueFromString
	b1 := array.NewFloat16Builder(mem)
	defer b1.Release()

	for i := 0; i < arr.Len(); i++ {
		assert.NoError(t, b1.AppendValueFromString(arr.ValueStr(i)))
	}

	arr1 := b1.NewArray().(*array.Float16)
	defer arr1.Release()

	assert.True(t, array.Equal(arr, arr1))
}

func TestFloat16BuilderRoundsFloat64Once(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	// 1 + 2^-11 + 2^-40 is just above halfway between 1 and 1 + 2^-10, so it rounds up.
	// Rounding to float32 first loses the 2^-40 and then rounds the tie down to 1.
	const s = "1.0004882812509095"
	want := float16.FromBits(0x3c01)

	b := array.NewFloat16Builder(mem)
	defer b.Release()
	assert.NoError(t, b.AppendValueFromString(s))
	arr := b.NewFloat16Array()
	defer arr.Release()
	assert.Equal(t, want, arr.Value(0))

	for _, js := range []string{"[" + s + "]", `["` + s + `"]`} {
		arr, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Float16, strings.NewReader(js))
		assert.NoError(t, err)
		assert.Equal(t, want, arr.(*array.Float16).Value(0), js)
		arr.Release()
	}
}

func TestFloat16BuilderOverflowIsInf(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for s, want := range map[string]float16.Num{
		"1e39": float16.Inf(), "1e400": float16.Inf(), "-1e400": float16.Inf().Negate(),
	} {
		b := array.NewFloat16Builder(mem)
		assert.NoError(t, b.AppendValueFromString(s))
		assert.NoError(t, b.UnmarshalJSON([]byte("["+s+`, "`+s+`"]`)))
		arr := b.NewFloat16Array()
		assert.Equal(t, 3, arr.Len())
		assert.Zero(t, arr.NullN())
		for i := 0; i < arr.Len(); i++ {
			assert.Equal(t, want, arr.Value(i), s)
		}
		arr.Release()
		b.Release()
	}
}
