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

package encoding

import (
	"encoding/binary"
	"math"
	"strings"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func assertTypedDictEncoderPut[T int32 | int64 | float32 | float64](t *testing.T, values, expectedDict []T, expectedIndices []int32) {
	t.Helper()
	enc := &typedDictEncoder[T]{newDictEncoderBase(nil, NewDictionary[T](), memory.DefaultAllocator)}
	defer enc.Release()

	split := len(values) / 2
	enc.Put(values[:split])
	enc.Put(values[split:])

	assert.Equal(t, expectedIndices, enc.idxValues)
	actualDict := make([]T, len(expectedDict))
	enc.memo.CopyValues(actualDict)
	assert.Equal(t, expectedDict, actualDict)
	assert.Equal(t, len(expectedDict)*int(unsafe.Sizeof(T(0))), enc.DictEncodedSize())
}

func TestTypedDictEncoderPut(t *testing.T) {
	t.Run("int32", func(t *testing.T) {
		assertTypedDictEncoderPut(t,
			[]int32{1, 2, 1, 4, 2},
			[]int32{1, 2, 4},
			[]int32{0, 1, 0, 2, 1})
	})
	t.Run("int64", func(t *testing.T) {
		assertTypedDictEncoderPut(t,
			[]int64{-1, 2, -1, 3, 2},
			[]int64{-1, 2, 3},
			[]int32{0, 1, 0, 2, 1})
	})
	t.Run("float32", func(t *testing.T) {
		assertTypedDictEncoderPut(t,
			[]float32{1.5, 2.5, 1.5, 3.5, 2.5},
			[]float32{1.5, 2.5, 3.5},
			[]int32{0, 1, 0, 2, 1})
	})
	t.Run("float64", func(t *testing.T) {
		assertTypedDictEncoderPut(t,
			[]float64{1.5, 2.5, 1.5, 3.5, 2.5},
			[]float64{1.5, 2.5, 3.5},
			[]int32{0, 1, 0, 2, 1})
	})
}

func TestPutDictionary(t *testing.T) {
	exp := []int32{1, 2, 4, 8, 16}
	ad := array.NewData(
		arrow.PrimitiveTypes.Int32, len(exp),
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(exp))},
		nil, 0, 0,
	)
	arr := array.NewInt32Data(ad)

	typ := schema.NewInt32Node("a", parquet.Repetitions.Required, -1)
	descr := schema.NewColumn(typ, 0, 0)
	enc := &typedDictEncoder[int32]{newDictEncoderBase(descr, NewDictionary[int32](), memory.DefaultAllocator)}

	err := enc.PutDictionary(arr)
	assert.NoError(t, err)
}

func TestDictionaryReferenceTracking(t *testing.T) {
	dictionary, _, err := array.FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32,
		strings.NewReader(`[10, 20, 30]`))
	require.NoError(t, err)
	defer dictionary.Release()

	indices, _, err := array.FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32,
		strings.NewReader(`[2, null, 2, 1]`))
	require.NoError(t, err)
	defer indices.Release()

	typ := schema.NewInt32Node("a", parquet.Repetitions.Required, -1)
	descr := schema.NewColumn(typ, 0, 0)
	enc := &typedDictEncoder[int32]{newDictEncoderBase(descr, NewDictionary[int32](), memory.DefaultAllocator)}
	defer enc.Release()
	enc.EnableDictionaryReferenceTracking()

	require.NoError(t, enc.PutDictionary(dictionary))
	require.NoError(t, enc.PutIndices(indices))
	assert.Equal(t, []int32{2, 1}, enc.ReferencedDictionaryIndices())
	assert.False(t, enc.DictionaryIndexReferenced(0))
	assert.True(t, enc.DictionaryIndexReferenced(1))
	assert.True(t, enc.DictionaryIndexReferenced(2))
}

func TestPutIndicesRejectsOutOfBoundsIndices(t *testing.T) {
	dictionary, _, err := array.FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32,
		strings.NewReader(`[10]`))
	require.NoError(t, err)
	defer dictionary.Release()

	tests := []struct {
		name       string
		newIndices func() arrow.Array
	}{
		{
			name: "negative signed index",
			newIndices: func() arrow.Array {
				builder := array.NewInt8Builder(memory.DefaultAllocator)
				defer builder.Release()
				builder.Append(-1)
				return builder.NewArray()
			},
		},
		{
			name: "index equal to dictionary length",
			newIndices: func() arrow.Array {
				builder := array.NewInt16Builder(memory.DefaultAllocator)
				defer builder.Release()
				builder.Append(0)
				builder.Append(1)
				return builder.NewArray()
			},
		},
		{
			name: "maximum int32 index",
			newIndices: func() arrow.Array {
				builder := array.NewInt32Builder(memory.DefaultAllocator)
				defer builder.Release()
				builder.Append(math.MaxInt32)
				return builder.NewArray()
			},
		},
		{
			name: "large unsigned index",
			newIndices: func() arrow.Array {
				builder := array.NewUint64Builder(memory.DefaultAllocator)
				defer builder.Release()
				builder.Append(math.MaxUint64)
				return builder.NewArray()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			indices := tt.newIndices()
			defer indices.Release()

			typ := schema.NewInt32Node("a", parquet.Repetitions.Required, -1)
			descr := schema.NewColumn(typ, 0, 0)
			enc := &typedDictEncoder[int32]{newDictEncoderBase(descr, NewDictionary[int32](), memory.DefaultAllocator)}
			defer enc.Release()
			enc.EnableDictionaryReferenceTracking()
			require.NoError(t, enc.PutDictionary(dictionary))

			err := enc.PutIndices(indices)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			assert.Empty(t, enc.idxValues)
			assert.Empty(t, enc.referencedBitmap)
			assert.Empty(t, enc.ReferencedDictionaryIndices())
		})
	}
}

func TestPutDictionarySignedZeroPreservesIndices(t *testing.T) {
	t.Run("float32", func(t *testing.T) {
		posZero := float32(0.0)
		negZero := float32(math.Copysign(0, -1))
		for _, order := range []struct {
			name string
			vals []float32
		}{
			{name: "pos-then-neg", vals: []float32{posZero, negZero, 7.0}},
			{name: "neg-then-pos", vals: []float32{negZero, posZero, 7.0}},
		} {
			t.Run(order.name, func(t *testing.T) {
				bldr := array.NewFloat32Builder(memory.DefaultAllocator)
				defer bldr.Release()
				bldr.AppendValues(order.vals, nil)
				dictArr := bldr.NewArray()
				defer dictArr.Release()

				idxBldr := array.NewInt32Builder(memory.DefaultAllocator)
				defer idxBldr.Release()
				idxBldr.AppendValues([]int32{0, 1, 2}, nil)
				indices := idxBldr.NewArray()
				defer indices.Release()

				typ := schema.NewFloat32Node("f32", parquet.Repetitions.Required, -1)
				descr := schema.NewColumn(typ, 0, 0)
				enc := &typedDictEncoder[float32]{newDictEncoderBase(descr, NewDictionary[float32](), memory.DefaultAllocator)}
				defer enc.Release()

				require.NoError(t, enc.PutDictionary(dictArr))
				require.Equal(t, len(order.vals), enc.NumEntries())
				require.NoError(t, enc.PutIndices(indices))
				assert.Equal(t, []int32{0, 1, 2}, enc.idxValues)

				out := make([]byte, enc.DictEncodedSize())
				enc.WriteDict(out)
				require.Len(t, out, len(order.vals)*4)
				for i, want := range order.vals {
					assert.Equal(t, math.Float32bits(want), binary.LittleEndian.Uint32(out[i*4:]))
				}
			})
		}
	})

	t.Run("float64", func(t *testing.T) {
		posZero := 0.0
		negZero := math.Copysign(0, -1)
		for _, order := range []struct {
			name string
			vals []float64
		}{
			{name: "pos-then-neg", vals: []float64{posZero, negZero, 7.0}},
			{name: "neg-then-pos", vals: []float64{negZero, posZero, 7.0}},
		} {
			t.Run(order.name, func(t *testing.T) {
				bldr := array.NewFloat64Builder(memory.DefaultAllocator)
				defer bldr.Release()
				bldr.AppendValues(order.vals, nil)
				dictArr := bldr.NewArray()
				defer dictArr.Release()

				idxBldr := array.NewInt32Builder(memory.DefaultAllocator)
				defer idxBldr.Release()
				idxBldr.AppendValues([]int32{0, 1, 2}, nil)
				indices := idxBldr.NewArray()
				defer indices.Release()

				typ := schema.NewFloat64Node("f64", parquet.Repetitions.Required, -1)
				descr := schema.NewColumn(typ, 0, 0)
				enc := &typedDictEncoder[float64]{newDictEncoderBase(descr, NewDictionary[float64](), memory.DefaultAllocator)}
				defer enc.Release()

				require.NoError(t, enc.PutDictionary(dictArr))
				require.Equal(t, len(order.vals), enc.NumEntries())
				require.NoError(t, enc.PutIndices(indices))
				assert.Equal(t, []int32{0, 1, 2}, enc.idxValues)

				out := make([]byte, enc.DictEncodedSize())
				enc.WriteDict(out)
				require.Len(t, out, len(order.vals)*8)
				for i, want := range order.vals {
					assert.Equal(t, math.Float64bits(want), binary.LittleEndian.Uint64(out[i*8:]))
				}
			})
		}
	})
}
