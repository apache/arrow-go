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
	for _, payloadSize := range []int{8, 32, 256} {
		for _, nullEvery := range []int{0, 10} {
			name := strings.Repeat("x", payloadSize)
			values := make([]string, count)
			valid := make([]bool, count)
			for i := range values {
				values[i] = name
				valid[i] = nullEvery == 0 || i%nullEvery != 0
			}
			b.Run(fmt.Sprintf("bytes=%d/null-every=%d", payloadSize, nullEvery), func(b *testing.B) {
				input := newCastBufferTestInput(memory.DefaultAllocator, arrow.BinaryTypes.String, values, valid)
				defer input.Release()
				b.SetBytes(int64(count * payloadSize))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					out, err := compute.CastArray(context.Background(), input,
						compute.SafeCastOptions(arrow.BinaryTypes.StringView))
					if err != nil {
						b.Fatal(err)
					}
					out.Release()
				}
			})
		}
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
