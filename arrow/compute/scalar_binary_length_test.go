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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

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

	t.Run("sliced multi-buffer view", func(t *testing.T) {
		builder := array.NewStringViewBuilder(mem)
		defer builder.Release()
		builder.Append("unused")
		builder.Append(strings.Repeat("é", 10000))
		builder.Append(strings.Repeat("x", 20001))
		builder.AppendNull()
		full := builder.NewArray()
		defer full.Release()
		require.Greater(t, len(full.Data().Buffers()), 3)
		input := array.NewSlice(full, 1, 4)
		defer input.Release()
		want := makeArray(arrow.PrimitiveTypes.Int32, `[20000, 20001, null]`)
		defer want.Release()
		checkScalarUnary(t, "binary_length", compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(want), nil)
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
