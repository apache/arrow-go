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

package compute_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/stretchr/testify/require"
)

type binaryLengthAllocator struct {
	memory.Allocator
	allocated atomic.Int64
}

func (a *binaryLengthAllocator) Allocate(size int) []byte {
	a.allocated.Add(int64(size))
	return a.Allocator.Allocate(size)
}

func (a *binaryLengthAllocator) Reallocate(size int, b []byte) []byte {
	a.allocated.Add(int64(size))
	return a.Allocator.Reallocate(size, b)
}

func TestBinaryLength(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)
	makeArray := func(dt arrow.DataType, values string) arrow.Array {
		a, _, err := array.FromJSON(mem, dt, strings.NewReader(values))
		require.NoError(t, err)
		return a
	}
	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.LargeString,
		arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView,
	} {
		t.Run(dt.String(), func(t *testing.T) {
			src := makeArray(arrow.BinaryTypes.String, `["", "a", "é", "🙂", "123456789012345678901234567890", null, "尾"]`)
			defer src.Release()
			input, err := compute.CastArray(ctx, src, compute.SafeCastOptions(dt))
			require.NoError(t, err)
			defer input.Release()
			outType := arrow.PrimitiveTypes.Int32
			if dt.ID() == arrow.LARGE_BINARY || dt.ID() == arrow.LARGE_STRING {
				outType = arrow.PrimitiveTypes.Int64
			}
			want := makeArray(outType, `[0, 1, 2, 4, 30, null, 3]`)
			defer want.Release()
			checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(want), nil)

			sliced := array.NewSlice(input, 3, 7)
			defer sliced.Release()
			slicedWant := array.NewSlice(want, 3, 7)
			defer slicedWant.Release()
			checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(sliced), compute.NewDatumWithoutOwning(slicedWant), nil)

			empty := array.NewSlice(input, 2, 2)
			defer empty.Release()
			emptyWant := array.NewSlice(want, 2, 2)
			defer emptyWant.Release()
			checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(empty), compute.NewDatumWithoutOwning(emptyWant), nil)
		})
	}

	for _, width := range []int{1, 3, 16} {
		dt := &arrow.FixedSizeBinaryType{ByteWidth: width}
		t.Run(dt.String(), func(t *testing.T) {
			builder := array.NewFixedSizeBinaryBuilder(mem, dt)
			defer builder.Release()
			value := []byte(strings.Repeat("x", width))
			builder.AppendValues([][]byte{value, nil, value, value}, []bool{true, false, true, true})
			input := builder.NewArray()
			defer input.Release()
			want := makeArray(arrow.PrimitiveTypes.Int32, fmt.Sprintf(`[%d, null, %d, %d]`, width, width, width))
			defer want.Release()

			for _, tc := range []struct {
				name       string
				start, end int64
			}{
				{"full", 0, 4},
				{"sliced", 1, 4},
				{"null", 1, 2},
				{"empty", 2, 2},
			} {
				t.Run(tc.name, func(t *testing.T) {
					sliced := array.NewSlice(input, tc.start, tc.end)
					defer sliced.Release()
					slicedWant := array.NewSlice(want, tc.start, tc.end)
					defer slicedWant.Release()
					got, err := compute.BinaryLength(ctx, compute.NewDatumWithoutOwning(sliced))
					require.NoError(t, err)
					defer got.Release()
					assertDatumsEqual(t, compute.NewDatumWithoutOwning(slicedWant), got, nil, nil)
					checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(sliced),
						compute.NewDatumWithoutOwning(slicedWant), nil)
				})
			}
		})
	}

	t.Run("multi-buffer view", func(t *testing.T) {
		builder := array.NewStringViewBuilder(mem)
		defer builder.Release()
		builder.Append("unused")
		builder.Append(strings.Repeat("é", 10000))
		builder.Append(strings.Repeat("x", 20001))
		builder.AppendNull()
		full := builder.NewArray()
		defer full.Release()
		require.Greater(t, len(full.Data().Buffers()), 3)
		fullWant := makeArray(arrow.PrimitiveTypes.Int32, `[6, 20000, 20001, null]`)
		defer fullWant.Release()
		want := array.NewSlice(fullWant, 1, 4)
		defer want.Release()
		for _, dt := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
			t.Run(dt.String(), func(t *testing.T) {
				data := array.NewData(dt, full.Len(), full.Data().Buffers(), nil, full.NullN(), 0)
				defer data.Release()
				view := array.MakeFromData(data)
				defer view.Release()
				input := array.NewSlice(view, 1, 4)
				defer input.Release()
				check := func(input, expected compute.Datum) {
					alloc := &binaryLengthAllocator{Allocator: mem}
					got, err := compute.BinaryLength(compute.WithAllocator(ctx, alloc), input)
					require.NoError(t, err)
					defer got.Release()
					assertDatumsEqual(t, expected, got, nil, nil)
					// Only the small output buffers are needed, not a copy of the 40 KB payload.
					require.Less(t, alloc.allocated.Load(), int64(1024))
				}
				check(compute.NewDatumWithoutOwning(view), compute.NewDatumWithoutOwning(fullWant))
				check(compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(want))
				require.Greater(t, len(input.Data().Buffers()), 3)
				if values, ok := input.(*array.StringView); ok {
					require.Equal(t, strings.Repeat("x", 20001), values.Value(1))
				} else {
					require.Equal(t, []byte(strings.Repeat("x", 20001)), input.(*array.BinaryView).Value(1))
				}
				chunked := arrow.NewChunked(dt, []arrow.Array{input})
				defer chunked.Release()
				chunkedWant := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{want})
				defer chunkedWant.Release()
				check(compute.NewDatumWithoutOwning(chunked), compute.NewDatumWithoutOwning(chunkedWant))

				// Decoding a scalar that selects the second data buffer should
				// not require copying the entire dictionary first.
				sc := scalar.NewDictScalar(scalar.NewInt8Scalar(2), view)
				defer sc.Release()
				check(compute.NewDatumWithoutOwning(sc), compute.NewDatumWithoutOwning(scalar.NewInt32Scalar(20001)))

				indices := makeArray(arrow.PrimitiveTypes.Int8, `[1, 2, 3]`)
				defer indices.Release()
				dict := array.NewDictionaryArray(&arrow.DictionaryType{
					IndexType: arrow.PrimitiveTypes.Int8, ValueType: dt,
				}, indices, view)
				defer dict.Release()
				checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(dict), compute.NewDatumWithoutOwning(want), nil)
				checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(want), nil)
			})
		}
	})

	t.Run("chunked", func(t *testing.T) {
		var chunks []arrow.Array
		for _, values := range []string{`["é", null]`, `[]`, `["🙂", ""]`} {
			part := makeArray(arrow.BinaryTypes.String, values)
			defer part.Release()
			chunks = append(chunks, part)
		}
		input := arrow.NewChunked(arrow.BinaryTypes.String, chunks)
		defer input.Release()
		want := makeArray(arrow.PrimitiveTypes.Int32, `[2, null, 4, 0]`)
		defer want.Release()
		wantChunked := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{want})
		defer wantChunked.Release()
		got, err := compute.BinaryLength(ctx, compute.NewDatumWithoutOwning(input))
		require.NoError(t, err)
		defer got.Release()
		assertDatumsEqual(t, compute.NewDatumWithoutOwning(wantChunked), got, nil, nil)
	})

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView} {
		t.Run("dictionary/"+dt.String(), func(t *testing.T) {
			input := makeArray(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: dt}, `["é", null, "🙂", "é"]`)
			defer input.Release()
			outType := arrow.PrimitiveTypes.Int32
			if dt.ID() == arrow.LARGE_STRING {
				outType = arrow.PrimitiveTypes.Int64
			}
			want := makeArray(outType, `[2, null, 4, 2]`)
			defer want.Release()
			checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(want), nil)
		})
	}
}
