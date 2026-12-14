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

//go:build go1.24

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
)

func BenchmarkBinaryViewToBinaryMaterialization(b *testing.B) {
	for _, valueLen := range []int{4, 32, 256} {
		for _, nullEvery := range []int{0, 10, 2} {
			name := fmt.Sprintf("value-len=%d/null-every=%d", valueLen, nullEvery)
			b.Run(name, func(b *testing.B) {
				const count = 64 * 1024

				values := make([][]byte, count)
				valid := make([]bool, count)
				value := []byte(strings.Repeat("x", valueLen))
				validCount := 0
				for i := range values {
					values[i] = value
					valid[i] = nullEvery == 0 || i%nullEvery != 0
					if valid[i] {
						validCount++
					}
				}

				builder := array.NewBinaryViewBuilder(memory.DefaultAllocator)
				builder.AppendValues(values, valid)
				input := builder.NewArray()
				builder.Release()
				defer input.Release()

				opts := compute.SafeCastOptions(arrow.BinaryTypes.Binary)
				b.SetBytes(int64(validCount * valueLen))
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					out, err := compute.CastArray(context.Background(), input, opts)
					if err != nil {
						b.Fatal(err)
					}
					out.Release()
				}
			})
		}
	}
}

func BenchmarkBinaryToViewCast(b *testing.B) {
	const count = 64 * 1024
	for _, tc := range []struct {
		name      string
		dt        arrow.DataType
		toDT      arrow.DataType
		size      int
		nullEvery int
	}{
		{"string/bytes=8/null-every=0", arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, 8, 0},
		{"string/bytes=8/null-every=10", arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, 8, 10},
		{"string/bytes=32/null-every=0", arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, 32, 0},
		{"string/bytes=32/null-every=10", arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, 32, 10},
		{"string/bytes=256/null-every=0", arrow.BinaryTypes.String, arrow.BinaryTypes.StringView, 256, 0},
		{"large_binary/bytes=64/null-every=0", arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView, 64, 0},
		{"fsb/bytes=32/null-every=0", &arrow.FixedSizeBinaryType{ByteWidth: 32}, arrow.BinaryTypes.BinaryView, 32, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			val := strings.Repeat("x", tc.size)
			values := make([]string, count)
			var valid []bool
			if tc.nullEvery != 0 {
				valid = make([]bool, count)
			}
			for i := range values {
				values[i] = val
				if valid != nil {
					valid[i] = i%tc.nullEvery != 0
				}
			}
			input := newCastBufferTestInput(memory.DefaultAllocator, tc.dt, values, valid)
			defer input.Release()

			opts := compute.SafeCastOptions(tc.toDT)
			b.SetBytes(int64(count * tc.size))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out, err := compute.CastArray(context.Background(), input, opts)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}

func BenchmarkCastDictToBinaryView(b *testing.B) {
	const (
		count    = 64 * 1024
		dictSize = 256
		valSize  = 64
	)
	dictVals := make([]string, dictSize)
	for i := range dictVals {
		dictVals[i] = fmt.Sprintf("%04d-%s", i, strings.Repeat("d", valSize-5))
	}
	indices := make([]int64, count)
	for i := range indices {
		indices[i] = int64(i % dictSize)
	}

	for _, tc := range []struct {
		name   string
		dictDT arrow.DataType
		toDT   arrow.DataType
	}{
		{"dict_string->string_view", arrow.BinaryTypes.String, arrow.BinaryTypes.StringView},
		{"dict_binary->binary_view", arrow.BinaryTypes.Binary, arrow.BinaryTypes.BinaryView},
		{"dict_string_view->string_view", arrow.BinaryTypes.StringView, arrow.BinaryTypes.StringView},
	} {
		b.Run(tc.name, func(b *testing.B) {
			dict := newCastBufferTestInput(memory.DefaultAllocator, tc.dictDT, dictVals, nil)
			defer dict.Release()
			input := makeDictArray(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, dict, indices, nil)
			defer input.Release()

			opts := compute.SafeCastOptions(tc.toDT)
			b.SetBytes(int64(count * valSize))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out, err := compute.CastArray(context.Background(), input, opts)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}

func BenchmarkCastSparseLargeDictToBinaryView(b *testing.B) {
	const (
		dictSize = 16 * 1024
		count    = 1024
		valSize  = 64
	)
	dictVals := make([]string, dictSize)
	for i := range dictVals {
		dictVals[i] = fmt.Sprintf("%05d-%s", i, strings.Repeat("d", valSize-6))
	}
	indices := make([]int64, count)
	for i := range indices {
		indices[i] = int64((i * 7) % 16)
	}

	dict := newCastBufferTestInput(memory.DefaultAllocator, arrow.BinaryTypes.String, dictVals, nil)
	defer dict.Release()
	input := makeDictArray(memory.DefaultAllocator, arrow.PrimitiveTypes.Int32, dict, indices, nil)
	defer input.Release()
	inDatum := compute.NewDatum(input)
	defer inDatum.Release()

	for _, chunkSize := range []int64{0, 64} {
		name := "default_chunk"
		if chunkSize > 0 {
			name = fmt.Sprintf("chunk_size=%d", chunkSize)
		}
		b.Run(name, func(b *testing.B) {
			ctx := context.Background()
			if chunkSize > 0 {
				execCtx := compute.GetExecCtx(ctx)
				execCtx.ChunkSize = chunkSize
				ctx = compute.SetExecCtx(ctx, execCtx)
			}
			opts := compute.SafeCastOptions(arrow.BinaryTypes.StringView)
			b.SetBytes(int64(count * valSize))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out, err := compute.CastDatum(ctx, inDatum, opts)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}

func BenchmarkCastViewZeroCopy(b *testing.B) {
	const (
		count    = 64 * 1024
		valueLen = 64
	)
	valStr := strings.Repeat("x", valueLen)
	valBytes := []byte(valStr)

	svBldr := array.NewStringViewBuilder(memory.DefaultAllocator)
	bvBldr := array.NewBinaryViewBuilder(memory.DefaultAllocator)
	for i := 0; i < count; i++ {
		svBldr.Append(valStr)
		bvBldr.Append(valBytes)
	}
	svInput := svBldr.NewArray()
	bvInput := bvBldr.NewArray()
	svBldr.Release()
	bvBldr.Release()
	defer svInput.Release()
	defer bvInput.Release()

	if len(svInput.Data().Buffers()) <= 3 || len(bvInput.Data().Buffers()) <= 3 {
		b.Fatalf("expected multi-buffer view inputs, got %d and %d buffers",
			len(svInput.Data().Buffers()), len(bvInput.Data().Buffers()))
	}

	cases := []struct {
		name  string
		input arrow.Array
		to    arrow.DataType
	}{
		{"StringViewToBinaryView", svInput, arrow.BinaryTypes.BinaryView},
		{"BinaryViewToStringView", bvInput, arrow.BinaryTypes.StringView},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			opts := compute.SafeCastOptions(tc.to)
			b.SetBytes(int64(count * valueLen))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				out, err := compute.CastArray(context.Background(), tc.input, opts)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}

func BenchmarkCastTimestampTimezone(b *testing.B) {
	const count = 1 << 20
	from := &arrow.TimestampType{Unit: arrow.Microsecond}
	to := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}

	bldr := array.NewTimestampBuilder(memory.DefaultAllocator, from)
	bldr.Reserve(count)
	for i := 0; i < count; i++ {
		bldr.Append(arrow.Timestamp(1_700_000_000_000_000 + int64(i)))
	}
	input := bldr.NewArray()
	bldr.Release()
	defer input.Release()

	opts := compute.SafeCastOptions(to)
	b.SetBytes(int64(count * 8))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		out, err := compute.CastArray(context.Background(), input, opts)
		if err != nil {
			b.Fatal(err)
		}
		out.Release()
	}
}
