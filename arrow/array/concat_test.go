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
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/testing/gen"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

func TestConcatenateValueBuffersNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	inputs := make([]arrow.Array, 0)

	bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
	defer bldr.Release()

	arr := bldr.NewArray()
	defer arr.Release()
	inputs = append(inputs, arr)

	bldr.AppendNull()
	arr = bldr.NewArray()
	defer arr.Release()
	inputs = append(inputs, arr)

	actual, err := array.Concatenate(inputs, mem)
	assert.NoError(t, err)
	defer actual.Release()

	assert.True(t, array.Equal(actual, inputs[1]))
}

var concatUnionFields = []arrow.Field{
	{Name: "a", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
}

func TestConcatenate(t *testing.T) {
	tests := []struct {
		dt arrow.DataType
	}{
		{arrow.FixedWidthTypes.Boolean},
		{arrow.PrimitiveTypes.Int8},
		{arrow.PrimitiveTypes.Uint8},
		{arrow.PrimitiveTypes.Int16},
		{arrow.PrimitiveTypes.Uint16},
		{arrow.PrimitiveTypes.Int32},
		{arrow.PrimitiveTypes.Uint32},
		{arrow.PrimitiveTypes.Int64},
		{arrow.PrimitiveTypes.Uint64},
		{arrow.PrimitiveTypes.Float32},
		{arrow.PrimitiveTypes.Float64},
		{arrow.BinaryTypes.String},
		{arrow.BinaryTypes.LargeString},
		{arrow.ListOf(arrow.PrimitiveTypes.Int8)},
		{arrow.LargeListOf(arrow.PrimitiveTypes.Int8)},
		{arrow.ListViewOf(arrow.PrimitiveTypes.Int8)},
		{arrow.LargeListViewOf(arrow.PrimitiveTypes.Int8)},
		{arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Int8)},
		{arrow.StructOf()},
		{arrow.MapOf(arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Int8)},
		{&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Float64}},
		{arrow.BinaryTypes.StringView},
		{arrow.SparseUnionOf(concatUnionFields, []arrow.UnionTypeCode{7, 3})},
		{arrow.DenseUnionOf(concatUnionFields, []arrow.UnionTypeCode{7, 3})},
	}

	for _, tt := range tests {
		t.Run(tt.dt.Name(), func(t *testing.T) {
			suite.Run(t, &ConcatTestSuite{
				seed:      0xdeadbeef,
				dt:        tt.dt,
				nullProbs: []float64{0.0, 0.1, 0.5, 0.9, 1.0},
				sizes:     []int32{0, 1, 2, 4, 16, 31, 1234},
			})
		})
	}
}

func BenchmarkConcatenateFixedWidth(b *testing.B) {
	mem := memory.NewGoAllocator()

	const totalValues = 1 << 16
	values := make([]int64, totalValues)
	builder := array.NewInt64Builder(mem)
	builder.AppendValues(values, nil)
	backing := builder.NewInt64Array()
	builder.Release()
	defer backing.Release()

	for _, chunkCount := range []int{1, 8, 64, 1024, 8192} {
		b.Run(fmt.Sprintf("chunks=%d", chunkCount), func(b *testing.B) {
			chunkSize := totalValues / chunkCount
			inputs := make([]arrow.Array, chunkCount)
			for i := range inputs {
				begin := int64(i * chunkSize)
				inputs[i] = array.NewSlice(backing, begin, begin+int64(chunkSize))
			}
			defer func() {
				for _, input := range inputs {
					input.Release()
				}
			}()

			b.SetBytes(int64(totalValues * arrow.Int64SizeBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				result, err := array.Concatenate(inputs, mem)
				if err != nil {
					b.Fatal(err)
				}
				if result.Len() != totalValues {
					b.Fatalf("result length = %d, want %d", result.Len(), totalValues)
				}
				result.Release()
			}
		})
	}
}

func BenchmarkConcatenateViews(b *testing.B) {
	const totalValues = 1 << 16

	makeBinaryView := func(mem memory.Allocator) arrow.Array {
		builder := array.NewBinaryViewBuilder(mem)
		value := []byte("01234567890123456789012345678901")
		builder.Reserve(totalValues)
		for i := 0; i < totalValues; i++ {
			builder.Append(value)
		}
		result := builder.NewArray()
		builder.Release()
		return result
	}

	makeListView := func(mem memory.Allocator, large bool) arrow.Array {
		valid := make([]bool, totalValues)
		values := make([]int8, totalValues)
		for i := range valid {
			valid[i] = true
		}

		var builder array.VarLenListLikeBuilder
		if large {
			builder = array.NewLargeListViewBuilder(mem, arrow.PrimitiveTypes.Int8)
			offsets := make([]int64, totalValues)
			sizes := make([]int64, totalValues)
			for i := range offsets {
				offsets[i] = int64(i)
				sizes[i] = 1
			}
			builder.(*array.LargeListViewBuilder).AppendValuesWithSizes(offsets, sizes, valid)
		} else {
			builder = array.NewListViewBuilder(mem, arrow.PrimitiveTypes.Int8)
			offsets := make([]int32, totalValues)
			sizes := make([]int32, totalValues)
			for i := range offsets {
				offsets[i] = int32(i)
				sizes[i] = 1
			}
			builder.(*array.ListViewBuilder).AppendValuesWithSizes(offsets, sizes, valid)
		}
		builder.ValueBuilder().(*array.Int8Builder).AppendValues(values, nil)
		result := builder.NewArray()
		builder.Release()
		return result
	}

	tests := []struct {
		name string
		make func(memory.Allocator) arrow.Array
	}{
		{"binary_view", makeBinaryView},
		{"list_view", func(mem memory.Allocator) arrow.Array {
			return makeListView(mem, false)
		}},
		{"large_list_view", func(mem memory.Allocator) arrow.Array {
			return makeListView(mem, true)
		}},
	}

	for _, tt := range tests {
		tt := tt
		b.Run(tt.name, func(b *testing.B) {
			mem := memory.NewGoAllocator()
			backing := tt.make(mem)
			defer backing.Release()

			for _, chunkCount := range []int{64, 1024, 8192} {
				chunkCount := chunkCount
				b.Run(fmt.Sprintf("chunks=%d", chunkCount), func(b *testing.B) {
					chunkSize := totalValues / chunkCount
					inputs := make([]arrow.Array, chunkCount)
					for i := range inputs {
						begin := int64(i * chunkSize)
						inputs[i] = array.NewSlice(backing, begin, begin+int64(chunkSize))
					}
					defer func() {
						for _, input := range inputs {
							input.Release()
						}
					}()

					b.SetBytes(int64(totalValues))
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						result, err := array.Concatenate(inputs, mem)
						if err != nil {
							b.Fatal(err)
						}
						if result.Len() != totalValues {
							b.Fatalf("result length = %d, want %d", result.Len(), totalValues)
						}
						result.Release()
					}
				})
			}
		})
	}
}

func BenchmarkConcatenateList(b *testing.B) {
	const totalValues = 1 << 16

	makeList := func(mem memory.Allocator, dt arrow.DataType) arrow.Array {
		valid := make([]bool, totalValues)
		for i := range valid {
			valid[i] = true
		}
		values := make([]int8, totalValues)

		switch dt.ID() {
		case arrow.LIST:
			offsets := make([]int32, totalValues+1)
			for i := range offsets {
				offsets[i] = int32(i)
			}
			builder := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int8)
			builder.AppendValues(offsets, valid)
			builder.ValueBuilder().(*array.Int8Builder).AppendValues(values, nil)
			result := builder.NewArray()
			builder.Release()
			return result
		case arrow.LARGE_LIST:
			offsets := make([]int64, totalValues+1)
			for i := range offsets {
				offsets[i] = int64(i)
			}
			builder := array.NewLargeListBuilder(mem, arrow.PrimitiveTypes.Int8)
			builder.AppendValues(offsets, valid)
			builder.ValueBuilder().(*array.Int8Builder).AppendValues(values, nil)
			result := builder.NewArray()
			builder.Release()
			return result
		default:
			panic(fmt.Sprintf("unsupported list type %s", dt))
		}
	}

	for _, dt := range []arrow.DataType{arrow.ListOf(arrow.PrimitiveTypes.Int8), arrow.LargeListOf(arrow.PrimitiveTypes.Int8)} {
		backing := makeList(memory.DefaultAllocator, dt)
		defer backing.Release()

		for _, chunkCount := range []int{64, 1024, 8192} {
			b.Run(fmt.Sprintf("%s/chunks=%d", dt.Name(), chunkCount), func(b *testing.B) {
				chunkSize := totalValues / chunkCount
				inputs := make([]arrow.Array, chunkCount)
				for i := range inputs {
					begin := int64(i * chunkSize)
					inputs[i] = array.NewSlice(backing, begin, begin+int64(chunkSize))
				}
				defer func() {
					for _, input := range inputs {
						input.Release()
					}
				}()

				b.SetBytes(int64(totalValues))
				b.ReportAllocs()
				for b.Loop() {
					result, err := array.Concatenate(inputs, memory.DefaultAllocator)
					if err != nil {
						b.Fatal(err)
					}
					if result.Len() != totalValues {
						b.Fatalf("result length = %d, want %d", result.Len(), totalValues)
					}
					result.Release()
				}
			})
		}
	}
}

func TestConcatenateFixedWidthSlices(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tests := []struct {
		name  string
		build func(memory.Allocator) arrow.Array
	}{
		{"int32", func(mem memory.Allocator) arrow.Array {
			builder := array.NewInt32Builder(mem)
			builder.AppendValues([]int32{10, 20, 30, 40, 50}, nil)
			result := builder.NewInt32Array()
			builder.Release()
			return result
		}},
		{"int64", func(mem memory.Allocator) arrow.Array {
			builder := array.NewInt64Builder(mem)
			builder.AppendValues([]int64{10, 20, 30, 40, 50}, nil)
			result := builder.NewInt64Array()
			builder.Release()
			return result
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backing := tt.build(mem)
			defer backing.Release()

			inputs := []arrow.Array{
				array.NewSlice(backing, 1, 1),
				array.NewSlice(backing, 2, 4),
				array.NewSlice(backing, 4, 5),
			}
			for _, input := range inputs {
				defer input.Release()
			}

			result, err := array.Concatenate(inputs, mem)
			require.NoError(t, err)
			defer result.Release()

			expected := array.NewSlice(backing, 2, 5)
			defer expected.Release()
			assert.True(t, array.Equal(expected, result))
		})
	}
}

func BenchmarkConcatenateBinary(b *testing.B) {
	const totalValues = 1 << 16

	types := []struct {
		name string
		dt   arrow.BinaryDataType
	}{
		{"binary", arrow.BinaryTypes.Binary},
		{"string", arrow.BinaryTypes.String},
		{"large_binary", arrow.BinaryTypes.LargeBinary},
		{"large_string", arrow.BinaryTypes.LargeString},
	}

	for _, tt := range types {
		for _, valueSize := range []int{8, 32} {
			tt, valueSize := tt, valueSize
			b.Run(fmt.Sprintf("%s/value_size=%d", tt.name, valueSize), func(b *testing.B) {
				mem := memory.NewGoAllocator()
				backing := makeConcatenateBinaryArray(mem, tt.dt, totalValues, valueSize)
				defer backing.Release()

				for _, chunkCount := range []int{1, 8, 64, 1024, 8192} {
					chunkCount := chunkCount
					b.Run(fmt.Sprintf("chunks=%d", chunkCount), func(b *testing.B) {
						chunkSize := totalValues / chunkCount
						inputs := make([]arrow.Array, chunkCount)
						for i := range inputs {
							begin := int64(i * chunkSize)
							inputs[i] = array.NewSlice(backing, begin, begin+int64(chunkSize))
						}
						defer func() {
							for _, input := range inputs {
								input.Release()
							}
						}()

						b.SetBytes(int64(totalValues * valueSize))
						b.ReportAllocs()
						b.ResetTimer()
						for i := 0; i < b.N; i++ {
							result, err := array.Concatenate(inputs, mem)
							if err != nil {
								b.Fatal(err)
							}
							if result.Len() != totalValues {
								b.Fatalf("result length = %d, want %d", result.Len(), totalValues)
							}
							result.Release()
						}
					})
				}
			})
		}
	}
}

func TestConcatenateBinarySlices(t *testing.T) {
	types := []struct {
		name string
		dt   arrow.BinaryDataType
	}{
		{"binary", arrow.BinaryTypes.Binary},
		{"string", arrow.BinaryTypes.String},
		{"large_binary", arrow.BinaryTypes.LargeBinary},
		{"large_string", arrow.BinaryTypes.LargeString},
	}

	for _, tt := range types {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			backing := makeConcatenateBinaryArrayWithValidity(mem, tt.dt,
				[]string{"zero", "one", "two", "", "four"},
				[]bool{true, false, true, true, true})
			defer backing.Release()

			inputs := []arrow.Array{
				array.NewSlice(backing, 1, 4),
				array.NewSlice(backing, 2, 2),
				array.NewSlice(backing, 4, 5),
				array.NewSlice(backing, 0, 1),
			}
			for _, input := range inputs {
				defer input.Release()
			}

			actual, err := array.Concatenate(inputs, mem)
			require.NoError(t, err)
			defer actual.Release()

			expected := makeConcatenateBinaryArrayWithValidity(mem, tt.dt,
				[]string{"one", "two", "", "four", "zero"},
				[]bool{false, true, true, true, true})
			defer expected.Release()

			assert.True(t, array.Equal(expected, actual))
			assert.Equal(t, 1, actual.NullN())
			switch actual.DataType().Layout().Buffers[1].ByteWidth {
			case arrow.Int32SizeBytes:
				assert.Equal(t, []int32{0, 0, 3, 3, 7, 11}, arrow.Int32Traits.CastFromBytes(actual.Data().Buffers()[1].Bytes()))
			case arrow.Int64SizeBytes:
				assert.Equal(t, []int64{0, 0, 3, 3, 7, 11}, arrow.Int64Traits.CastFromBytes(actual.Data().Buffers()[1].Bytes()))
			}
		})
	}
}

func TestConcatenateBinaryViewSharedBuffers(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	makeArray := func(prefix string) *array.StringView {
		bldr := array.NewStringViewBuilder(mem)
		defer bldr.Release()
		bldr.SetBlockSize(64)
		for i := range 8 {
			bldr.Append(fmt.Sprintf("%s value that is not inlined %d", prefix, i))
		}
		bldr.AppendNull()
		bldr.Append("inline")
		return bldr.NewStringViewArray()
	}

	first, second := makeArray("first"), makeArray("second")
	defer first.Release()
	defer second.Release()
	firstBufs, secondBufs := len(first.Data().Buffers())-2, len(second.Data().Buffers())-2

	bldr := array.NewStringViewBuilder(mem)
	defer bldr.Release()
	bldr.AppendValues([]string{"short", "", "also short"}, []bool{true, false, true})
	inline := bldr.NewStringViewArray()
	defer inline.Release()

	type part struct {
		arr        *array.StringView
		start, end int
	}
	for _, tt := range []struct {
		name  string
		parts []part
		bufs  int
	}{
		{"adjacent", []part{{first, 0, 5}, {first, 5, 10}, {second, 4, 10}, {second, 0, 4}}, firstBufs + secondBufs},
		{"interleaved", []part{{first, 0, 5}, {second, 0, 10}, {first, 5, 10}}, 2*firstBufs + secondBufs},
		{"inline chunk between slices", []part{{first, 0, 5}, {inline, 0, 3}, {first, 5, 10}}, 2 * firstBufs},
		{"inline chunk first", []part{{inline, 0, 3}, {first, 2, 10}, {second, 0, 10}}, firstBufs + secondBufs},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var (
				chunks []arrow.Array
				want   []string
			)
			for _, part := range tt.parts {
				slice := array.NewSlice(part.arr, int64(part.start), int64(part.end))
				defer slice.Release()
				chunks = append(chunks, slice)
				for i := range slice.Len() {
					want = append(want, slice.ValueStr(i))
				}
			}

			out, err := array.Concatenate(chunks, mem)
			require.NoError(t, err)
			defer out.Release()
			require.NoError(t, array.ValidateFull(out))

			got := make([]string, out.Len())
			for i := range got {
				got[i] = out.ValueStr(i)
			}
			require.Equal(t, want, got)
			require.Len(t, out.Data().Buffers(), 2+tt.bufs)
		})
	}
}

func makeConcatenateBinaryArray(mem memory.Allocator, dt arrow.BinaryDataType, length, valueSize int) arrow.Array {
	builder := array.NewBinaryBuilder(mem, dt)
	builder.Reserve(length)
	builder.ReserveData(length * valueSize)
	value := strings.Repeat("a", valueSize)
	for i := 0; i < length; i++ {
		builder.AppendString(value)
	}
	return finishConcatenateBinaryArray(builder)
}

func makeConcatenateBinaryArrayWithValidity(mem memory.Allocator, dt arrow.BinaryDataType, values []string, valid []bool) arrow.Array {
	builder := array.NewBinaryBuilder(mem, dt)
	builder.Reserve(len(values))
	for i, value := range values {
		if !valid[i] {
			builder.AppendNull()
			continue
		}
		builder.AppendString(value)
	}
	return finishConcatenateBinaryArray(builder)
}

func finishConcatenateBinaryArray(builder *array.BinaryBuilder) arrow.Array {
	raw := builder.NewArray()
	builder.Release()
	result := array.MakeFromData(raw.Data())
	raw.Release()
	return result
}

type ConcatTestSuite struct {
	suite.Suite

	seed uint64
	rng  gen.RandomArrayGenerator
	dt   arrow.DataType

	nullProbs []float64
	sizes     []int32

	mem *memory.CheckedAllocator
}

func (cts *ConcatTestSuite) SetupSuite() {
	cts.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	cts.rng = gen.NewRandomArrayGenerator(cts.seed, cts.mem)
}

func (cts *ConcatTestSuite) TearDownSuite() {
	cts.mem.AssertSize(cts.T(), 0)
}

func (cts *ConcatTestSuite) generateArr(size int64, nullprob float64) arrow.Array {
	switch cts.dt.ID() {
	case arrow.BOOL:
		return cts.rng.Boolean(size, 0.5, nullprob)
	case arrow.INT8:
		return cts.rng.Int8(size, 0, 127, nullprob)
	case arrow.UINT8:
		return cts.rng.Uint8(size, 0, 127, nullprob)
	case arrow.INT16:
		return cts.rng.Int16(size, 0, 127, nullprob)
	case arrow.UINT16:
		return cts.rng.Uint16(size, 0, 127, nullprob)
	case arrow.INT32:
		return cts.rng.Int32(size, 0, 127, nullprob)
	case arrow.UINT32:
		return cts.rng.Uint32(size, 0, 127, nullprob)
	case arrow.INT64:
		return cts.rng.Int64(size, 0, 127, nullprob)
	case arrow.UINT64:
		return cts.rng.Uint64(size, 0, 127, nullprob)
	case arrow.FLOAT32:
		return cts.rng.Float32(size, 0, 127, nullprob)
	case arrow.FLOAT64:
		return cts.rng.Float64(size, 0, 127, nullprob)
	case arrow.NULL:
		return array.NewNull(int(size))
	case arrow.STRING:
		return cts.rng.String(size, 0, 15, nullprob)
	case arrow.LARGE_STRING:
		return cts.rng.LargeString(size, 0, 15, nullprob)
	case arrow.STRING_VIEW:
		return cts.rng.StringView(size, 0, 20, nullprob)
	case arrow.LIST:
		valuesSize := size * 4
		values := cts.rng.Int8(valuesSize, 0, 127, nullprob).(*array.Int8)
		defer values.Release()
		offsetsVector := cts.offsets(int32(valuesSize), int32(size))
		// ensure the first and last offsets encompass the whole values
		offsetsVector[0] = 0
		offsetsVector[len(offsetsVector)-1] = int32(valuesSize)

		bldr := array.NewListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8)
		defer bldr.Release()

		valid := make([]bool, len(offsetsVector)-1)
		for i := range valid {
			valid[i] = true
		}
		bldr.AppendValues(offsetsVector, valid)
		vb := bldr.ValueBuilder().(*array.Int8Builder)
		for i := 0; i < values.Len(); i++ {
			if values.IsValid(i) {
				vb.Append(values.Value(i))
			} else {
				vb.AppendNull()
			}
		}
		return bldr.NewArray()
	case arrow.LARGE_LIST:
		valuesSize := size * 8
		values := cts.rng.Int8(valuesSize, 0, 127, nullprob).(*array.Int8)
		defer values.Release()
		offsetsVector := cts.largeoffsets(int64(valuesSize), int32(size))
		// ensure the first and last offsets encompass the whole values
		offsetsVector[0] = 0
		offsetsVector[len(offsetsVector)-1] = int64(valuesSize)

		bldr := array.NewLargeListBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8)
		defer bldr.Release()

		valid := make([]bool, len(offsetsVector)-1)
		for i := range valid {
			valid[i] = true
		}
		bldr.AppendValues(offsetsVector, valid)
		vb := bldr.ValueBuilder().(*array.Int8Builder)
		for i := 0; i < values.Len(); i++ {
			if values.IsValid(i) {
				vb.Append(values.Value(i))
			} else {
				vb.AppendNull()
			}
		}
		return bldr.NewArray()
	case arrow.LIST_VIEW:
		arr := cts.rng.ListView(cts.dt.(arrow.VarLenListLikeType), size, 0, 20, nullprob)
		err := arr.ValidateFull()
		cts.NoError(err)
		return arr
	case arrow.LARGE_LIST_VIEW:
		arr := cts.rng.LargeListView(cts.dt.(arrow.VarLenListLikeType), size, 0, 20, nullprob)
		err := arr.ValidateFull()
		cts.NoError(err)
		return arr
	case arrow.FIXED_SIZE_LIST:
		const listsize = 3
		valuesSize := size * listsize
		values := cts.rng.Int8(valuesSize, 0, 127, nullprob)
		defer values.Release()

		data := array.NewData(arrow.FixedSizeListOf(listsize, arrow.PrimitiveTypes.Int8), int(size), []*memory.Buffer{nil}, []arrow.ArrayData{values.Data()}, 0, 0)
		defer data.Release()
		return array.MakeFromData(data)
	case arrow.STRUCT:
		foo := cts.rng.Int8(size, 0, 127, nullprob)
		defer foo.Release()
		bar := cts.rng.Float64(size, 0, 127, nullprob)
		defer bar.Release()
		baz := cts.rng.Boolean(size, 0.5, nullprob)
		defer baz.Release()

		data := array.NewData(arrow.StructOf(
			arrow.Field{Name: "foo", Type: foo.DataType(), Nullable: true},
			arrow.Field{Name: "bar", Type: bar.DataType(), Nullable: true},
			arrow.Field{Name: "baz", Type: baz.DataType(), Nullable: true}),
			int(size), []*memory.Buffer{nil}, []arrow.ArrayData{foo.Data(), bar.Data(), baz.Data()}, 0, 0)
		defer data.Release()
		return array.NewStructData(data)
	case arrow.MAP:
		valuesSize := size * 4
		keys := cts.rng.Uint16(valuesSize, 0, 127, 0).(*array.Uint16)
		defer keys.Release()
		values := cts.rng.Int8(valuesSize, 0, 127, nullprob).(*array.Int8)
		defer values.Release()

		offsetsVector := cts.offsets(int32(valuesSize), int32(size))
		offsetsVector[0] = 0
		offsetsVector[len(offsetsVector)-1] = int32(valuesSize)

		bldr := array.NewMapBuilder(memory.DefaultAllocator, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Int8, false)
		defer bldr.Release()

		kb := bldr.KeyBuilder().(*array.Uint16Builder)
		vb := bldr.ItemBuilder().(*array.Int8Builder)

		valid := make([]bool, len(offsetsVector)-1)
		for i := range valid {
			valid[i] = true
		}
		bldr.AppendValues(offsetsVector, valid)
		for i := 0; i < int(valuesSize); i++ {
			kb.Append(keys.Value(i))
			if values.IsValid(i) {
				vb.Append(values.Value(i))
			} else {
				vb.AppendNull()
			}
		}
		return bldr.NewArray()
	case arrow.DICTIONARY:
		indices := cts.rng.Int32(size, 0, 127, nullprob)
		defer indices.Release()
		dict := cts.rng.Float64(128, 0.0, 127.0, nullprob)
		defer dict.Release()
		return array.NewDictionaryArray(cts.dt, indices, dict)
	case arrow.SPARSE_UNION, arrow.DENSE_UNION:
		dt := cts.dt.(arrow.UnionType)
		children := []arrow.Array{cts.rng.Float64(size, 0, 127, nullprob), cts.rng.String(size, 0, 15, nullprob)}
		for _, c := range children {
			defer c.Release()
		}

		childIDs := cts.rng.Int8(size, 0, 1, 0).(*array.Int8)
		defer childIDs.Release()
		codes := make([]arrow.UnionTypeCode, size)
		offsets := make([]int32, size)
		var next [2]int32
		for i := range codes {
			id := childIDs.Value(i)
			codes[i] = dt.TypeCodes()[id]
			offsets[i] = next[id]
			next[id]++
		}

		codesBuf := memory.NewBufferBytes(arrow.Int8Traits.CastToBytes(codes))
		if dt.Mode() == arrow.SparseMode {
			return array.NewSparseUnion(dt.(*arrow.SparseUnionType), int(size), children, codesBuf, 0)
		}
		offsetsBuf := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))
		return array.NewDenseUnion(dt.(*arrow.DenseUnionType), int(size), children, codesBuf, offsetsBuf, 0)
	default:
		return nil
	}
}

func (cts *ConcatTestSuite) slices(arr arrow.Array, offsets []int32) []arrow.Array {
	slices := make([]arrow.Array, len(offsets)-1)
	for i := 0; i != len(slices); i++ {
		slices[i] = array.NewSlice(arr, int64(offsets[i]), int64(offsets[i+1]))
	}
	return slices
}

func (cts *ConcatTestSuite) checkTrailingBitsZeroed(bitmap *memory.Buffer, length int64) {
	if preceding := bitutil.PrecedingBitmask[length%8]; preceding != 0 {
		lastByte := bitmap.Bytes()[length/8]
		cts.Equal(lastByte&preceding, lastByte, length, preceding)
	}
}

func (cts *ConcatTestSuite) offsets(length, slicecount int32) []int32 {
	offsets := make([]int32, slicecount+1)
	dist := rand.New(rand.NewPCG(cts.seed, 0))
	for i := range offsets {
		offsets[i] = dist.Int32N(length + 1)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	return offsets
}

func (cts *ConcatTestSuite) largeoffsets(length int64, slicecount int32) []int64 {
	offsets := make([]int64, slicecount+1)
	dist := rand.New(rand.NewPCG(cts.seed, 0))
	for i := range offsets {
		offsets[i] = dist.Int64N(length + 1)
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	return offsets
}

func (cts *ConcatTestSuite) TestCheckConcat() {
	for _, sz := range cts.sizes {
		cts.Run(fmt.Sprintf("size %d", sz), func() {
			offsets := cts.offsets(sz, 3)
			for _, np := range cts.nullProbs {
				cts.Run(fmt.Sprintf("nullprob %0.2f", np), func() {
					scopedMem := memory.NewCheckedAllocatorScope(cts.mem)
					defer scopedMem.CheckSize(cts.T())

					arr := cts.generateArr(int64(sz), np)
					defer arr.Release()
					expected := array.NewSlice(arr, int64(offsets[0]), int64(offsets[len(offsets)-1]))
					defer expected.Release()

					slices := cts.slices(arr, offsets)
					for _, s := range slices {
						if s.DataType().ID() == arrow.LIST_VIEW {
							err := s.(*array.ListView).ValidateFull()
							cts.NoError(err)
						}
						defer s.Release()
					}

					actual, err := array.Concatenate(slices, cts.mem)
					cts.NoError(err)
					if arr.DataType().ID() == arrow.LIST_VIEW {
						lv := actual.(*array.ListView)
						err := lv.ValidateFull()
						cts.NoError(err)
					}
					defer actual.Release()
					if u, ok := actual.(array.Union); ok {
						cts.NoError(u.ValidateFull())
					}

					cts.Truef(array.Equal(expected, actual), "expected: %s\ngot: %s\n", expected, actual)
					if len(actual.Data().Buffers()) > 0 {
						if actual.Data().Buffers()[0] != nil {
							cts.checkTrailingBitsZeroed(actual.Data().Buffers()[0], int64(actual.Len()))
						}
						if actual.DataType().ID() == arrow.BOOL {
							cts.checkTrailingBitsZeroed(actual.Data().Buffers()[1], int64(actual.Len()))
						}
					}
				})
			}
		})
	}
}

func TestConcatDifferentDicts(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("simple dicts", func(t *testing.T) {
		scopedMem := memory.NewCheckedAllocatorScope(mem)
		defer scopedMem.CheckSize(t)

		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.BinaryTypes.String}
		dict1, err := array.DictArrayFromJSON(mem, dictType, `[1, 2, null, 3, 0]`, `["A0", "A1", "A2", "A3"]`)
		require.NoError(t, err)
		defer dict1.Release()
		dict2, err := array.DictArrayFromJSON(mem, dictType, `[null, 4, 2, 1]`, `["B0", "B1", "B2", "B3", "B4"]`)
		require.NoError(t, err)
		defer dict2.Release()

		expected, err := array.DictArrayFromJSON(mem, dictType, `[1, 2, null, 3, 0, null, 8, 6, 5]`, `["A0", "A1", "A2", "A3", "B0", "B1", "B2", "B3", "B4"]`)
		require.NoError(t, err)
		defer expected.Release()

		concat, err := array.Concatenate([]arrow.Array{dict1, dict2}, mem)
		assert.NoError(t, err)
		defer concat.Release()
		assert.Truef(t, array.Equal(concat, expected), "got: %s, expected: %s", concat, expected)
	})

	t.Run("larger", func(t *testing.T) {
		scopedMem := memory.NewCheckedAllocatorScope(mem)
		defer scopedMem.CheckSize(t)

		const size = 500
		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint16, ValueType: arrow.BinaryTypes.String}

		idxBuilder, exIdxBldr := array.NewUint16Builder(mem), array.NewUint16Builder(mem)
		defer idxBuilder.Release()
		defer exIdxBldr.Release()
		idxBuilder.Reserve(size)
		exIdxBldr.Reserve(size * 2)

		for i := uint16(0); i < size; i++ {
			idxBuilder.UnsafeAppend(i)
			exIdxBldr.UnsafeAppend(i)
		}
		for i := uint16(size); i < 2*size; i++ {
			exIdxBldr.UnsafeAppend(i)
		}

		indices, expIndices := idxBuilder.NewArray(), exIdxBldr.NewArray()
		defer indices.Release()
		defer expIndices.Release()

		// create three dictionaries. First maps i -> "{i}", second maps i->"{500+i}",
		// each for 500 values and the third maps i -> "{i}" but for 1000 values.
		// first and second concatenated should end up equaling the third. All strings
		// padded to length 8 so we can know the size ahead of time.
		valuesOneBldr, valuesTwoBldr := array.NewStringBuilder(mem), array.NewStringBuilder(mem)
		defer valuesOneBldr.Release()
		defer valuesTwoBldr.Release()

		valuesOneBldr.Reserve(size)
		valuesTwoBldr.Reserve(size)
		valuesOneBldr.ReserveData(size * 8)
		valuesTwoBldr.ReserveData(size * 8)

		for i := 0; i < size; i++ {
			valuesOneBldr.Append(fmt.Sprintf("%-8d", i))
			valuesTwoBldr.Append(fmt.Sprintf("%-8d", i+size))
		}

		dict1, dict2 := valuesOneBldr.NewArray(), valuesTwoBldr.NewArray()
		defer dict1.Release()
		defer dict2.Release()
		expectedDict, err := array.Concatenate([]arrow.Array{dict1, dict2}, mem)
		require.NoError(t, err)
		defer expectedDict.Release()

		one, two := array.NewDictionaryArray(dictType, indices, dict1), array.NewDictionaryArray(dictType, indices, dict2)
		defer one.Release()
		defer two.Release()
		expected := array.NewDictionaryArray(dictType, expIndices, expectedDict)
		defer expected.Release()

		combined, err := array.Concatenate([]arrow.Array{one, two}, mem)
		assert.NoError(t, err)
		defer combined.Release()
		assert.Truef(t, array.Equal(combined, expected), "got: %s, expected: %s", combined, expected)
	})
}

func TestConcatDictionaryPartialOverlap(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.BinaryTypes.String}
	dictOne, err := array.DictArrayFromJSON(mem, dt, `[1, 2, null, 3, 0]`, `["A0", "A1", "C2", "C3"]`)
	require.NoError(t, err)
	defer dictOne.Release()

	dictTwo, err := array.DictArrayFromJSON(mem, dt, `[null, 4, 2, 1]`, `["B0", "B1", "C2", "C3", "B4"]`)
	require.NoError(t, err)
	defer dictTwo.Release()

	expected, err := array.DictArrayFromJSON(mem, dt, `[1, 2, null, 3, 0, null, 6, 2, 5]`, `["A0", "A1", "C2", "C3", "B0", "B1", "B4"]`)
	require.NoError(t, err)
	defer expected.Release()

	actual, err := array.Concatenate([]arrow.Array{dictOne, dictTwo}, mem)
	assert.NoError(t, err)
	defer actual.Release()

	assert.Truef(t, array.Equal(actual, expected), "got: %s, expected: %s", actual, expected)
}

func TestConcatDictionaryDifferentSizeIndex(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.BinaryTypes.String}
	biggerDt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint16, ValueType: arrow.BinaryTypes.String}
	dictOne, err := array.DictArrayFromJSON(mem, dt, `[0]`, `["A0"]`)
	require.NoError(t, err)
	defer dictOne.Release()

	dictTwo, err := array.DictArrayFromJSON(mem, biggerDt, `[0]`, `["B0"]`)
	require.NoError(t, err)
	defer dictTwo.Release()

	arr, err := array.Concatenate([]arrow.Array{dictOne, dictTwo}, mem)
	assert.Nil(t, arr)
	assert.Error(t, err)
}

func TestConcatDictionaryUnifyNullInDict(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.BinaryTypes.String}
	dictOne, err := array.DictArrayFromJSON(mem, dt, `[0, 1]`, `[null, "A"]`)
	require.NoError(t, err)
	defer dictOne.Release()

	dictTwo, err := array.DictArrayFromJSON(mem, dt, `[0, 1]`, `[null, "B"]`)
	require.NoError(t, err)
	defer dictTwo.Release()

	expected, err := array.DictArrayFromJSON(mem, dt, `[0, 1, 0, 2]`, `[null, "A", "B"]`)
	require.NoError(t, err)
	defer expected.Release()

	actual, err := array.Concatenate([]arrow.Array{dictOne, dictTwo}, mem)
	assert.NoError(t, err)
	defer actual.Release()

	assert.Truef(t, array.Equal(actual, expected), "got: %s, expected: %s", actual, expected)
}

func TestConcatDictionaryEnlargedIndices(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const size = math.MaxUint8 + 1
	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint8, ValueType: arrow.PrimitiveTypes.Uint16}

	idxBuilder := array.NewUint8Builder(mem)
	defer idxBuilder.Release()
	idxBuilder.Reserve(size)
	for i := 0; i < size; i++ {
		idxBuilder.UnsafeAppend(uint8(i))
	}
	indices := idxBuilder.NewUint8Array()
	defer indices.Release()

	valuesBuilder := array.NewUint16Builder(mem)
	defer valuesBuilder.Release()
	valuesBuilder.Reserve(size)
	valuesBuilderTwo := array.NewUint16Builder(mem)
	defer valuesBuilderTwo.Release()
	valuesBuilderTwo.Reserve(size)

	for i := uint16(0); i < size; i++ {
		valuesBuilder.UnsafeAppend(i)
		valuesBuilderTwo.UnsafeAppend(i + size)
	}

	dict1, dict2 := valuesBuilder.NewUint16Array(), valuesBuilderTwo.NewUint16Array()
	defer dict1.Release()
	defer dict2.Release()

	d1, d2 := array.NewDictionaryArray(dt, indices, dict1), array.NewDictionaryArray(dt, indices, dict2)
	defer d1.Release()
	defer d2.Release()

	_, err := array.Concatenate([]arrow.Array{d1, d2}, mem)
	assert.Error(t, err)

	biggerDt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint16, ValueType: arrow.PrimitiveTypes.Uint16}
	bigger1, bigger2 := array.NewDictionaryArray(biggerDt, dict1, dict1), array.NewDictionaryArray(biggerDt, dict1, dict2)
	defer bigger1.Release()
	defer bigger2.Release()

	combined, err := array.Concatenate([]arrow.Array{bigger1, bigger2}, mem)
	assert.NoError(t, err)
	defer combined.Release()

	assert.EqualValues(t, size*2, combined.Len())
}

func TestConcatDictionaryNullSlots(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint32, ValueType: arrow.BinaryTypes.String}
	dict1, err := array.DictArrayFromJSON(mem, dt, `[null, null, null, null]`, `[]`)
	require.NoError(t, err)
	defer dict1.Release()

	dict2, err := array.DictArrayFromJSON(mem, dt, `[null, null, null, null, 0, 1]`, `["a", "b"]`)
	require.NoError(t, err)
	defer dict2.Release()

	expected, err := array.DictArrayFromJSON(mem, dt, `[null, null, null, null, null, null, null, null, 0, 1]`, `["a", "b"]`)
	require.NoError(t, err)
	defer expected.Release()

	actual, err := array.Concatenate([]arrow.Array{dict1, dict2}, mem)
	assert.NoError(t, err)
	defer actual.Release()

	assert.Truef(t, array.Equal(actual, expected), "got: %s, expected: %s", actual, expected)
}

func TestConcatDictionaryNullIndexRunsPreserveWideIndices(t *testing.T) {
	tests := []arrow.DataType{
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint64,
	}

	for _, indexType := range tests {
		t.Run(indexType.Name(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			dt := &arrow.DictionaryType{IndexType: indexType, ValueType: arrow.BinaryTypes.String}

			indices1, _, err := array.FromJSON(mem, indexType, strings.NewReader(`[256, null, 1]`))
			require.NoError(t, err)
			defer indices1.Release()
			indices2, _, err := array.FromJSON(mem, indexType, strings.NewReader(`[0]`))
			require.NoError(t, err)
			defer indices2.Release()

			dictBuilder := array.NewStringBuilder(mem)
			defer dictBuilder.Release()
			for i := 0; i <= 256; i++ {
				dictBuilder.Append(fmt.Sprintf("v%03d", i))
			}
			dict1 := dictBuilder.NewStringArray()
			defer dict1.Release()

			dictBuilder.Append("other")
			dict2 := dictBuilder.NewStringArray()
			defer dict2.Release()

			arr1 := array.NewDictionaryArray(dt, indices1, dict1)
			defer arr1.Release()
			arr2 := array.NewDictionaryArray(dt, indices2, dict2)
			defer arr2.Release()

			actual, err := array.Concatenate([]arrow.Array{arr1, arr2}, mem)
			require.NoError(t, err)
			defer actual.Release()

			dict := actual.(*array.Dictionary)
			assert.Equal(t, "v256", dict.ValueStr(0))
			assert.True(t, dict.IsNull(1))
			assert.Equal(t, "v001", dict.ValueStr(2))
			assert.Equal(t, "other", dict.ValueStr(3))
		})
	}
}

func TestConcatRunEndEncoded(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tests := []struct {
		offsetType arrow.DataType
		expected   interface{}
	}{
		{arrow.PrimitiveTypes.Int16, []int16{1, 11, 111, 211, 311, 411, 500, 600}},
		{arrow.PrimitiveTypes.Int32, []int32{1, 11, 111, 211, 311, 411, 500, 600}},
		{arrow.PrimitiveTypes.Int64, []int64{1, 11, 111, 211, 311, 411, 500, 600}},
	}

	for _, tt := range tests {
		t.Run(tt.offsetType.String(), func(t *testing.T) {

			arrs := make([]arrow.Array, 0)
			bldr := array.NewRunEndEncodedBuilder(mem, tt.offsetType, arrow.BinaryTypes.String)
			defer bldr.Release()
			valBldr := bldr.ValueBuilder().(*array.StringBuilder)

			bldr.Append(1)
			valBldr.Append("Hello")
			bldr.AppendNull()
			bldr.ContinueRun(9)

			bldr.Append(100)
			valBldr.Append("World")
			arrs = append(arrs, bldr.NewArray())

			bldr.Append(100)
			valBldr.Append("Goku")
			bldr.Append(100)
			valBldr.Append("Gohan")
			bldr.Append(100)
			valBldr.Append("Goten")
			arrs = append(arrs, bldr.NewArray())

			bldr.AppendNull()
			bldr.ContinueRun(99)
			bldr.Append(100)
			valBldr.Append("Vegeta")
			bldr.Append(100)
			valBldr.Append("Trunks")
			next := bldr.NewArray()
			defer next.Release()
			// remove the initial null with an offset and dig into the next run
			arrs = append(arrs, array.NewSlice(next, 111, int64(next.Len())))

			for _, a := range arrs {
				defer a.Release()
			}

			result, err := array.Concatenate(arrs, mem)
			assert.NoError(t, err)
			defer result.Release()

			rle := result.(*array.RunEndEncoded)
			assert.EqualValues(t, 8, rle.GetPhysicalLength())
			assert.EqualValues(t, 0, rle.GetPhysicalOffset())

			var values interface{}
			switch endsArr := rle.RunEndsArr().(type) {
			case *array.Int16:
				values = endsArr.Int16Values()
			case *array.Int32:
				values = endsArr.Int32Values()
			case *array.Int64:
				values = endsArr.Int64Values()
			}
			assert.Equal(t, tt.expected, values)

			expectedValues, _, _ := array.FromJSON(mem, arrow.BinaryTypes.String,
				strings.NewReader(`["Hello", null, "World", "Goku", "Gohan", "Goten", "Vegeta", "Trunks"]`))
			defer expectedValues.Release()
			assert.Truef(t, array.Equal(expectedValues, rle.Values()), "expected: %s\ngot: %s", expectedValues, rle.Values())
		})
	}
}

func TestConcatRunEndEncodedMidRunSlice(t *testing.T) {
	// A run-end encoded array sliced in the middle of a run keeps that run's physical end, which
	// reaches past the slice's logical length. Concatenating it must clamp that final run end,
	// otherwise the overshoot shifts every following array's run ends and silently corrupts values.
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := array.NewRunEndEncodedBuilder(mem, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64)
	defer bldr.Release()
	valBldr := bldr.ValueBuilder().(*array.Int64Builder)

	// runs: 100x3, 200x2, 300x3 -> run ends [3, 5, 8], logical length 8
	bldr.Append(3)
	valBldr.Append(100)
	bldr.Append(2)
	valBldr.Append(200)
	bldr.Append(3)
	valBldr.Append(300)
	full := bldr.NewArray()
	defer full.Release()

	// slice [1, 4): logical [100, 100, 200], length 3, ending in the middle of the "200" run
	sliced := array.NewSlice(full, 1, 4)
	defer sliced.Release()

	bldr.Append(2)
	valBldr.Append(700)
	tail := bldr.NewArray()
	defer tail.Release()

	result, err := array.Concatenate([]arrow.Array{sliced, tail}, mem)
	require.NoError(t, err)
	defer result.Release()

	rle := result.(*array.RunEndEncoded)
	values := rle.Values().(*array.Int64)
	got := make([]int64, rle.Len())
	for i := range got {
		got[i] = values.Value(rle.GetPhysicalIndex(i))
	}
	assert.Equal(t, []int64{100, 100, 200, 700, 700}, got)
}

func TestConcatRunEndEncodedEmptyInputs(t *testing.T) {
	for _, runEnds := range []arrow.DataType{
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
	} {
		t.Run(runEnds.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			dt := arrow.RunEndEncodedOf(runEnds, arrow.BinaryTypes.String)
			fromJSON := func(js string) arrow.Array {
				arr, _, err := array.FromJSON(mem, dt, strings.NewReader(js))
				require.NoError(t, err)
				return arr
			}

			empty := fromJSON(`[]`)
			defer empty.Release()
			first := fromJSON(`["a", "a", "b", "b", "b"]`)
			defer first.Release()
			second := fromJSON(`["x", "c", "c", null]`)
			defer second.Release()
			sliced := array.NewSlice(second, 1, 4)
			defer sliced.Release()

			for _, tt := range []struct {
				name     string
				in       []arrow.Array
				expected string
			}{
				{"leading", []arrow.Array{empty, first}, `["a", "a", "b", "b", "b"]`},
				{"middle", []arrow.Array{first, empty, sliced}, `["a", "a", "b", "b", "b", "c", "c", null]`},
				{"trailing", []arrow.Array{sliced, empty}, `["c", "c", null]`},
				{"all empty", []arrow.Array{empty, empty}, `[]`},
			} {
				t.Run(tt.name, func(t *testing.T) {
					expected := fromJSON(tt.expected)
					defer expected.Release()

					result, err := array.Concatenate(tt.in, mem)
					require.NoError(t, err)
					defer result.Release()

					assert.Truef(t, array.Equal(expected, result), "expected: %s\ngot: %s", expected, result)
				})
			}
		})
	}
}

func TestConcatRunEndEncodedNearTypeLimitSlice(t *testing.T) {
	// A sliced input whose physical final run end is near the run-end type limit must
	// not trip a false overflow: the overflow check has to use the clamped logical end,
	// not the physical one. int16 prefix of 32760 + a 1-element slice of a physical
	// 32767-length run should yield 32761, not an overflow error.
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	prefixBldr := array.NewRunEndEncodedBuilder(mem, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int64)
	defer prefixBldr.Release()
	prefixBldr.Append(32760)
	prefixBldr.ValueBuilder().(*array.Int64Builder).Append(1)
	prefix := prefixBldr.NewArray()
	defer prefix.Release()

	bigBldr := array.NewRunEndEncodedBuilder(mem, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int64)
	defer bigBldr.Release()
	bigBldr.Append(32767)
	bigBldr.ValueBuilder().(*array.Int64Builder).Append(2)
	big := bigBldr.NewArray()
	defer big.Release()
	oneElem := array.NewSlice(big, 0, 1) // first element of the 32767-length run
	defer oneElem.Release()

	result, err := array.Concatenate([]arrow.Array{prefix, oneElem}, mem)
	require.NoError(t, err)
	defer result.Release()
	assert.EqualValues(t, 32761, result.Len())
}

func TestConcatRunEndEncodedInt64FinalRunEndClamp(t *testing.T) {
	// A run-end-encoded array whose final physical run end is math.MaxInt64,
	// sliced to a small logical length, must clamp the final run end with
	// run-end-typed arithmetic. Converting the value through int overflows on
	// 32-bit targets, turning a valid run end into a negative output value.
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	prefixBldr := array.NewRunEndEncodedBuilder(mem, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64)
	defer prefixBldr.Release()
	prefixBldr.Append(5)
	prefixBldr.ValueBuilder().(*array.Int64Builder).Append(1)
	prefix := prefixBldr.NewArray()
	defer prefix.Release()

	// One logical element from a run ending at math.MaxInt64, as a slice of the
	// run's first element would be. Build it directly: an array whose length is
	// math.MaxInt64 cannot exist when int is 32 bits, but this one is valid there.
	runEndsBldr := array.NewInt64Builder(mem)
	defer runEndsBldr.Release()
	runEndsBldr.Append(math.MaxInt64)
	runEnds := runEndsBldr.NewArray()
	defer runEnds.Release()
	valuesBldr := array.NewInt64Builder(mem)
	defer valuesBldr.Release()
	valuesBldr.Append(2)
	values := valuesBldr.NewArray()
	defer values.Release()
	oneElem := array.NewRunEndEncodedArray(runEnds, values, 1, 0)
	defer oneElem.Release()

	result, err := array.Concatenate([]arrow.Array{prefix, oneElem}, mem)
	require.NoError(t, err)
	defer result.Release()
	assert.EqualValues(t, 6, result.Len())
	ree := result.(*array.RunEndEncoded)
	assert.Equal(t, []int64{5, 6}, ree.RunEndsArr().(*array.Int64).Int64Values())
	assert.Equal(t, []int64{1, 2}, ree.Values().(*array.Int64).Int64Values())
}

func TestConcatAlmostOverflowRunEndEncoding(t *testing.T) {
	tests := []struct {
		offsetType arrow.DataType
		max        uint64
	}{
		{arrow.PrimitiveTypes.Int16, math.MaxInt16},
		{arrow.PrimitiveTypes.Int32, math.MaxInt32},
		{arrow.PrimitiveTypes.Int64, math.MaxInt64},
	}

	for _, tt := range tests {
		t.Run(tt.offsetType.String(), func(t *testing.T) {
			if tt.max > math.MaxInt {
				// The inputs' logical lengths are near tt.max, and array lengths
				// are ints, so this case cannot be built when int is 32 bits.
				t.Skipf("array lengths near %d do not fit in int", tt.max)
			}
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			arrs := make([]arrow.Array, 0)
			bldr := array.NewRunEndEncodedBuilder(mem, tt.offsetType, arrow.BinaryTypes.String)
			defer bldr.Release()
			valBldr := bldr.ValueBuilder().(*array.StringBuilder)

			// max is not evenly divisible by 4, so we add one to each
			// to account for that so our final concatenate will overflow
			bldr.Append((tt.max / 4) + 1)
			valBldr.Append("foo")
			bldr.Append((tt.max / 4) + 1)
			valBldr.Append("bar")
			arrs = append(arrs, bldr.NewArray())

			bldr.Append((tt.max / 4) + 1)
			valBldr.Append("baz")
			bldr.Append((tt.max / 4))
			valBldr.Append("bop")
			arrs = append(arrs, bldr.NewArray())

			defer func() {
				for _, a := range arrs {
					a.Release()
				}
			}()

			arr, err := array.Concatenate(arrs, mem)
			assert.NoError(t, err)
			defer arr.Release()
		})
	}
}

func TestConcatOverflowRunEndEncoding(t *testing.T) {
	tests := []struct {
		offsetType arrow.DataType
		max        uint64
	}{
		{arrow.PrimitiveTypes.Int16, math.MaxInt16},
		{arrow.PrimitiveTypes.Int32, math.MaxInt32},
		{arrow.PrimitiveTypes.Int64, math.MaxInt64},
	}

	for _, tt := range tests {
		t.Run(tt.offsetType.String(), func(t *testing.T) {
			if tt.max > math.MaxInt {
				// The inputs' logical lengths are near tt.max, and array lengths
				// are ints, so this case cannot be built when int is 32 bits.
				t.Skipf("array lengths near %d do not fit in int", tt.max)
			}
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			arrs := make([]arrow.Array, 0)
			bldr := array.NewRunEndEncodedBuilder(mem, tt.offsetType, arrow.BinaryTypes.String)
			defer bldr.Release()
			valBldr := bldr.ValueBuilder().(*array.StringBuilder)

			// max is not evenly divisible by 4, so we add one to each
			// to account for that so our final concatenate will overflow
			bldr.Append((tt.max / 4) + 1)
			valBldr.Append("foo")
			bldr.Append((tt.max / 4) + 1)
			valBldr.Append("bar")
			arrs = append(arrs, bldr.NewArray())

			bldr.Append((tt.max / 4) + 1)
			valBldr.Append("baz")
			bldr.Append((tt.max / 4) + 1)
			valBldr.Append("bop")
			arrs = append(arrs, bldr.NewArray())

			defer func() {
				for _, a := range arrs {
					a.Release()
				}
			}()

			arr, err := array.Concatenate(arrs, mem)
			assert.Nil(t, arr)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

func TestConcatPanic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	allocator := &panicAllocator{
		n:         400,
		Allocator: mem,
	}

	g := gen.NewRandomArrayGenerator(0, memory.DefaultAllocator)
	ar1 := g.ArrayOf(arrow.BinaryTypes.String, 32, 0)
	defer ar1.Release()
	ar2 := g.ArrayOf(arrow.BinaryTypes.String, 32, 0)
	defer ar2.Release()

	concat, err := array.Concatenate([]arrow.Array{ar1, ar2}, allocator)
	assert.Error(t, err)
	assert.Nil(t, concat)
}

type missingBuffersArray struct {
	arrow.Array
	data arrow.ArrayData
}

func (a *missingBuffersArray) Data() arrow.ArrayData { return a.data }

func TestConcatMissingBitmapBufferReleasesOutput(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	backing := array.NewBoolean(512, nil, nil, 1)
	defer backing.Release()
	data := array.NewData(arrow.FixedWidthTypes.Boolean, backing.Len(), nil, nil, 1, 0)
	defer data.Release()

	input := &missingBuffersArray{Array: backing, data: data}
	concat, err := array.Concatenate([]arrow.Array{input}, mem)
	require.Error(t, err)
	require.Nil(t, concat)
}

// github.com/apache/arrow-go/issues/562
func TestREESliceAndConcatenate(t *testing.T) {
	mem := memory.DefaultAllocator

	// Create REE array for: [100, 100, 100, 200, 200, 300, 300, 300]
	// Using builders to construct the values and run ends

	valuesBuilder := array.NewInt64Builder(mem)
	defer valuesBuilder.Release()
	valuesBuilder.AppendValues([]int64{100, 200, 300}, nil)
	values := valuesBuilder.NewInt64Array()
	defer values.Release()

	runEndsBuilder := array.NewInt32Builder(mem)
	defer runEndsBuilder.Release()
	runEndsBuilder.AppendValues([]int32{3, 5, 8}, nil)
	runEnds := runEndsBuilder.NewInt32Array()
	defer runEnds.Release()

	// NewRunEndEncodedArray(runEnds, values, logicalLength, offset)
	// The logical length is 8 (the value of the last run end)
	reeArray := array.NewRunEndEncodedArray(runEnds, values, 8, 0)
	defer reeArray.Release()

	// Verify original array is correct
	t.Log("Original array:")
	ree := reeArray
	reeValues := ree.Values().(*array.Int64)
	for i := 0; i < ree.Len(); i++ {
		physicalIdx := ree.GetPhysicalIndex(i)
		val := reeValues.Value(physicalIdx)
		t.Logf("  [%d] = %d", i, val)
	}

	// Slice the array into three parts
	slice1 := array.NewSlice(reeArray, 0, 3) // [100, 100, 100]
	defer slice1.Release()

	slice2 := array.NewSlice(reeArray, 3, 5) // [200, 200]
	defer slice2.Release()

	slice3 := array.NewSlice(reeArray, 5, 8) // [300, 300, 300]
	defer slice3.Release()

	// Concatenate the slices in reverse order: slice3, slice2, slice1
	// Expected result: [300, 300, 300, 200, 200, 100, 100, 100]
	result, err := array.Concatenate([]arrow.Array{slice3, slice2, slice1}, mem)
	require.NoError(t, err, "Concatenate should succeed")
	defer result.Release()

	require.Equal(t, 8, result.Len(), "Concatenated array should have 8 elements")

	// Verify the concatenated values
	t.Log("Concatenated array:")
	resultREE := result.(*array.RunEndEncoded)
	resultValues := resultREE.Values().(*array.Int64)

	expected := []int64{300, 300, 300, 200, 200, 100, 100, 100}
	actual := make([]int64, result.Len())

	for i := 0; i < result.Len(); i++ {
		physicalIdx := resultREE.GetPhysicalIndex(i)
		actual[i] = resultValues.Value(physicalIdx)
		t.Logf("  [%d] = %d (expected %d)", i, actual[i], expected[i])
	}

	// This assertion will fail due to the bug
	require.Equal(t, expected, actual,
		"Concatenated sliced REE arrays should preserve original values")
}

// TestREESliceAndConcatenateInOrder is a simpler variant that concatenates
// slices in their original order.
// github.com/apache/arrow-go/issues/562
func TestREESliceAndConcatenateInOrder(t *testing.T) {
	mem := memory.DefaultAllocator

	// Create REE array: [100, 100, 200, 200]
	valuesBuilder := array.NewInt64Builder(mem)
	defer valuesBuilder.Release()
	valuesBuilder.AppendValues([]int64{100, 200}, nil)
	values := valuesBuilder.NewInt64Array()
	defer values.Release()

	runEndsBuilder := array.NewInt32Builder(mem)
	defer runEndsBuilder.Release()
	runEndsBuilder.AppendValues([]int32{2, 4}, nil)
	runEnds := runEndsBuilder.NewInt32Array()
	defer runEnds.Release()

	reeArray := array.NewRunEndEncodedArray(runEnds, values, 4, 0)
	defer reeArray.Release()

	// Slice into two parts
	slice1 := array.NewSlice(reeArray, 0, 2) // [100, 100]
	defer slice1.Release()

	slice2 := array.NewSlice(reeArray, 2, 4) // [200, 200]
	defer slice2.Release()

	// Concatenate in order
	result, err := array.Concatenate([]arrow.Array{slice1, slice2}, mem)
	require.NoError(t, err)
	defer result.Release()

	// Verify values
	resultREE := result.(*array.RunEndEncoded)
	resultValues := resultREE.Values().(*array.Int64)

	expected := []int64{100, 100, 200, 200}
	actual := make([]int64, result.Len())

	t.Log("Concatenated array (in order):")
	for i := 0; i < result.Len(); i++ {
		physicalIdx := resultREE.GetPhysicalIndex(i)
		actual[i] = resultValues.Value(physicalIdx)
		t.Logf("  [%d] = %d (expected %d)", i, actual[i], expected[i])
	}

	require.Equal(t, expected, actual,
		"Concatenating sliced REE arrays in order should work correctly")
}

func concatUnionFromJSON(t *testing.T, mem memory.Allocator, dt arrow.DataType, js string) arrow.Array {
	arr, _, err := array.FromJSON(mem, dt, strings.NewReader(js))
	require.NoError(t, err)
	return arr
}

func TestConcatDenseUnionSlices(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// the children have offsets of their own, and no row uses the last one
	ints := concatUnionFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[99, 98, 10, 11, null, 13]`)
	defer ints.Release()
	intsSlice := array.NewSlice(ints, 2, 6)
	defer intsSlice.Release()
	strs := concatUnionFromJSON(t, mem, arrow.BinaryTypes.String, `["skip", "x", "y", null]`)
	defer strs.Release()
	strsSlice := array.NewSlice(strs, 1, 4)
	defer strsSlice.Release()
	unused := concatUnionFromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, false]`)
	defer unused.Release()

	typeIDs := concatUnionFromJSON(t, mem, arrow.PrimitiveTypes.Int8, `[5, 2, 5, 5, 2, 5, 2]`)
	defer typeIDs.Release()
	offsets := concatUnionFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0, 0, 1, 2, 1, 3, 2]`)
	defer offsets.Release()

	arr, err := array.NewDenseUnionFromArraysWithFieldCodes(typeIDs, offsets,
		[]arrow.Array{intsSlice, strsSlice, unused}, []string{"i", "s", "b"}, []arrow.UnionTypeCode{5, 2, 9})
	require.NoError(t, err)
	defer arr.Release()

	concat := func(bounds ...[2]int64) *array.DenseUnion {
		inputs := make([]arrow.Array, len(bounds))
		for i, b := range bounds {
			inputs[i] = array.NewSlice(arr, b[0], b[1])
			defer inputs[i].Release()
		}
		out, err := array.Concatenate(inputs, mem)
		require.NoError(t, err)
		u := out.(*array.DenseUnion)
		require.NoError(t, u.ValidateFull())
		return u
	}

	// rows 4 to 6, nothing, then rows 1 to 3
	out := concat([2]int64{4, 7}, [2]int64{3, 3}, [2]int64{1, 4})
	defer out.Release()
	assert.Equal(t, `[{s=y} {i=13} {s=<nil>} {s=x} {i=11} {i=<nil>}]`, out.String())
	assert.Equal(t, []arrow.UnionTypeCode{2, 5, 2, 2, 5, 5}, out.RawTypeCodes())
	assert.Equal(t, []int32{0, 0, 1, 2, 1, 2}, out.RawValueOffsets())
	// only the values that the slices refer to are copied
	assert.Equal(t, `[13 11 (null)]`, out.Field(0).String())
	assert.Equal(t, `["y" (null) "x"]`, out.Field(1).String())
	assert.Zero(t, out.Field(2).Len())

	single := concat([2]int64{2, 5})
	defer single.Release()
	assert.Equal(t, `[{i=11} {i=<nil>} {s=y}]`, single.String())

	empty := concat([2]int64{0, 0}, [2]int64{7, 7})
	defer empty.Release()
	assert.Zero(t, empty.Len())
}

func TestConcatSparseUnionSlices(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	ints := concatUnionFromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[99, 10, 11, null, 13]`)
	defer ints.Release()
	intsSlice := array.NewSlice(ints, 1, 5)
	defer intsSlice.Release()
	strs := concatUnionFromJSON(t, mem, arrow.BinaryTypes.String, `["w", "x", "y", null]`)
	defer strs.Release()
	typeIDs := concatUnionFromJSON(t, mem, arrow.PrimitiveTypes.Int8, `[5, 2, 5, 2]`)
	defer typeIDs.Release()

	arr, err := array.NewSparseUnionFromArraysWithFieldCodes(typeIDs,
		[]arrow.Array{intsSlice, strs}, []string{"i", "s"}, []arrow.UnionTypeCode{5, 2})
	require.NoError(t, err)
	defer arr.Release()

	inputs := []arrow.Array{array.NewSlice(arr, 2, 4), array.NewSlice(arr, 1, 1), array.NewSlice(arr, 0, 2)}
	for _, in := range inputs {
		defer in.Release()
	}
	out, err := array.Concatenate(inputs, mem)
	require.NoError(t, err)
	defer out.Release()

	u := out.(*array.SparseUnion)
	require.NoError(t, u.ValidateFull())
	assert.Equal(t, `[{i=<nil>} {s=<nil>} {i=10} {s=x}]`, u.String())
	assert.Equal(t, []arrow.UnionTypeCode{5, 2, 5, 2}, u.RawTypeCodes())
	assert.Equal(t, `[(null) 13 10 11]`, u.Field(0).String())
	assert.Equal(t, `["y" (null) "w" "x"]`, u.Field(1).String())
}

func TestConcatNestedUnions(t *testing.T) {
	fields := []arrow.Field{
		{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "l", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
	}
	codes := []arrow.UnionTypeCode{4, 1}

	for _, mode := range []arrow.UnionMode{arrow.SparseMode, arrow.DenseMode} {
		union := arrow.UnionOf(mode, fields, codes)
		tests := []struct {
			name string
			dt   arrow.DataType
			json string
		}{
			{"list child", union, `[[4, 1], [1, ["a", "b"]], [1, []], [4, null], [1, ["c", null]], [4, 2]]`},
			{"list", arrow.ListOf(union), `[[[4, 1]], null, [[1, ["a"]], [4, 2]], [], [[1, ["b", "c"]], [4, null]], [[4, 3]]]`},
			{"fixed size list", arrow.FixedSizeListOf(2, union), `[[[4, 1], [1, ["a"]]], null, [[4, 2], [4, 3]], [[1, []], [1, ["b"]]], [[4, 4], [4, null]], [[1, ["c"]], [4, 5]]]`},
			{"map", arrow.MapOf(arrow.BinaryTypes.String, union), `[[{"key": "a", "value": [4, 1]}], null, [{"key": "b", "value": [1, ["x"]]}, {"key": "c", "value": [4, 2]}], [], [{"key": "d", "value": [1, ["y"]]}], [{"key": "e", "value": [4, 3]}]]`},
			{"struct", arrow.StructOf(arrow.Field{Name: "u", Type: union, Nullable: true}), `[{"u": [4, 1]}, null, {"u": [1, ["a"]]}, {"u": [4, 2]}, {"u": [1, ["b", "c"]]}, {"u": [4, null]}]`},
			{"union", arrow.UnionOf(mode, []arrow.Field{{Name: "u", Type: union, Nullable: true}, {Name: "s", Type: arrow.BinaryTypes.String, Nullable: true}}, []arrow.UnionTypeCode{0, 8}),
				`[[0, [4, 1]], [8, "a"], [0, [1, ["b"]]], [0, [4, 2]], [8, null], [0, [1, ["c", "d"]]]]`},
		}

		for _, tt := range tests {
			t.Run(fmt.Sprintf("%s/%s", mode, tt.name), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				arr := concatUnionFromJSON(t, mem, tt.dt, tt.json)
				defer arr.Release()
				n := int64(arr.Len())

				for i := int64(0); i <= n; i++ {
					for j := i; j <= n; j++ {
						first, second := array.NewSlice(arr, i, j), array.NewSlice(arr, j, n)
						expected := array.NewSlice(arr, i, n)
						out, err := array.Concatenate([]arrow.Array{first, second}, mem)
						first.Release()
						second.Release()
						if assert.NoError(t, err) {
							assert.Truef(t, array.Equal(expected, out), "slices [%d:%d] and [%d:%d]\nexpected: %s\ngot: %s", i, j, j, n, expected, out)
							out.Release()
						}
						expected.Release()
					}
				}
			})
		}
	}
}

func TestConcatDenseUnionOffsetOverflow(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := arrow.DenseUnionOf([]arrow.Field{{Name: "n", Type: arrow.Null, Nullable: true}}, []arrow.UnionTypeCode{0})
	// a null array has no buffers, so a huge child needs no memory
	makeUnion := func(offsets ...int32) arrow.Array {
		child := array.NewNull(math.MaxInt32)
		defer child.Release()
		return array.NewDenseUnion(dt, len(offsets), []arrow.Array{child},
			memory.NewBufferBytes(make([]byte, len(offsets))),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets)), 0)
	}

	big := makeUnion(0, math.MaxInt32-2)
	defer big.Release()
	one := makeUnion(math.MaxInt32 - 1)
	defer one.Release()

	// the child gets exactly MaxInt32 values
	out, err := array.Concatenate([]arrow.Array{big, one}, mem)
	require.NoError(t, err)
	defer out.Release()
	assert.Equal(t, []int32{0, math.MaxInt32 - 2, math.MaxInt32 - 1}, out.(*array.DenseUnion).RawValueOffsets())
	assert.NoError(t, out.(*array.DenseUnion).ValidateFull())

	out, err = array.Concatenate([]arrow.Array{big, one, one}, mem)
	assert.Nil(t, out)
	assert.ErrorContains(t, err, "offset overflow while concatenating arrays")
}

func TestConcatDenseUnionInvalidTypeCode(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	child := array.NewNull(1)
	defer child.Release()
	dt := arrow.DenseUnionOf([]arrow.Field{{Name: "n", Type: arrow.Null, Nullable: true}}, []arrow.UnionTypeCode{0})
	for _, code := range []arrow.UnionTypeCode{-1, 1} {
		arr := array.NewDenseUnion(dt, 1, []arrow.Array{child},
			memory.NewBufferBytes(arrow.Int8Traits.CastToBytes([]int8{code})), memory.NewBufferBytes(make([]byte, 4)), 0)
		defer arr.Release()

		out, err := array.Concatenate([]arrow.Array{arr, arr}, mem)
		assert.Nil(t, out)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	}
}

func TestConcatUnionUnknownNullCount(t *testing.T) {
	for _, mode := range []arrow.UnionMode{arrow.SparseMode, arrow.DenseMode} {
		t.Run(mode.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			arr := concatUnionFromJSON(t, mem, arrow.UnionOf(mode, concatUnionFields, []arrow.UnionTypeCode{0, 1}), `[[0, 1.5], [1, "a"]]`)
			defer arr.Release()
			data := array.NewData(arr.DataType(), arr.Len(), arr.Data().Buffers(), arr.Data().Children(), array.UnknownNullCount, 0)
			defer data.Release()
			unknown := array.MakeFromData(data)
			defer unknown.Release()

			out, err := array.Concatenate([]arrow.Array{unknown, unknown}, mem)
			require.NoError(t, err)
			defer out.Release()
			assert.Nil(t, out.Data().Buffers()[0])
			assert.Zero(t, out.NullN())
			assert.Equal(t, `[{a=1.5} {b=a} {a=1.5} {b=a}]`, out.String())
		})
	}
}

func TestConcatUnionReleasesOnError(t *testing.T) {
	for _, mode := range []arrow.UnionMode{arrow.SparseMode, arrow.DenseMode} {
		t.Run(mode.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			// the first child fits in the limit of the allocator, the second doesn't
			arr := concatUnionFromJSON(t, mem, arrow.UnionOf(mode, concatUnionFields, []arrow.UnionTypeCode{0, 1}),
				fmt.Sprintf(`[[0, 1.5], [1, %q]]`, strings.Repeat("x", 1000)))
			defer arr.Release()

			out, err := array.Concatenate([]arrow.Array{arr, arr}, &panicAllocator{n: 400, Allocator: mem})
			assert.Error(t, err)
			assert.Nil(t, out)
		})
	}
}
