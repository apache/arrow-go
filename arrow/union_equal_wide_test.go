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

package arrow_test

import (
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

func wideUnionTestFields(n int, prefix string, withMetadata bool) []arrow.Field {
	types := []arrow.DataType{
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Int64,
		arrow.BinaryTypes.String,
		arrow.PrimitiveTypes.Float64,
	}
	fields := make([]arrow.Field, n)
	for i := range fields {
		fields[i] = arrow.Field{
			Name:     fmt.Sprintf("%sfield_%04d", prefix, i),
			Type:     types[i%len(types)],
			Nullable: i%3 != 0,
		}
		if withMetadata && i%7 == 0 {
			fields[i].Metadata = arrow.NewMetadata([]string{"source"}, []string{fmt.Sprintf("%s%d", prefix, i)})
		}
	}
	return fields
}

func wideUnionTestCodes(n int) []arrow.UnionTypeCode {
	// Multiplication by 7 modulo 128 is a permutation, so codes stay unique
	// and non-contiguous up to MaxUnionTypeCode+1 fields.
	codes := make([]arrow.UnionTypeCode, n)
	for i := range codes {
		codes[i] = arrow.UnionTypeCode((i*7 + 3) % 128)
	}
	return codes
}

func TestWideUnionTypeEqual(t *testing.T) {
	const width = 96
	for _, mode := range []arrow.UnionMode{arrow.SparseMode, arrow.DenseMode} {
		t.Run(fmt.Sprintf("mode=%v", mode), func(t *testing.T) {
			codes := wideUnionTestCodes(width)
			left := arrow.UnionOf(mode, wideUnionTestFields(width, "l_", true), codes)
			right := arrow.UnionOf(mode, wideUnionTestFields(width, "l_", true), wideUnionTestCodes(width))
			if !arrow.TypeEqual(left, right) {
				t.Fatal("equal wide unions reported unequal")
			}
			if !arrow.TypeEqual(left, right, arrow.CheckMetadata()) {
				t.Fatal("equal wide unions with metadata reported unequal")
			}

			// Differences in the last child must still be found.
			fields := wideUnionTestFields(width, "l_", true)
			fields[width-1].Name = "different"
			if arrow.TypeEqual(left, arrow.UnionOf(mode, fields, codes)) {
				t.Fatal("last field name difference ignored")
			}

			fields = wideUnionTestFields(width, "l_", true)
			fields[width-1].Nullable = !fields[width-1].Nullable
			if arrow.TypeEqual(left, arrow.UnionOf(mode, fields, codes)) {
				t.Fatal("last field nullability difference ignored")
			}

			fields = wideUnionTestFields(width, "l_", true)
			fields[width-1].Type = arrow.PrimitiveTypes.Uint8
			if arrow.TypeEqual(left, arrow.UnionOf(mode, fields, codes)) {
				t.Fatal("last field type difference ignored")
			}

			fields = wideUnionTestFields(width, "l_", true)
			fields[width-1].Metadata = arrow.NewMetadata([]string{"source"}, []string{"changed"})
			if !arrow.TypeEqual(left, arrow.UnionOf(mode, fields, codes)) {
				t.Fatal("metadata difference compared without CheckMetadata")
			}
			if arrow.TypeEqual(left, arrow.UnionOf(mode, fields, codes), arrow.CheckMetadata()) {
				t.Fatal("last field metadata difference ignored")
			}

			// A changed type code on the last child must be detected.
			changedCodes := append([]arrow.UnionTypeCode(nil), codes...)
			used := make(map[arrow.UnionTypeCode]bool, len(codes))
			for _, c := range codes {
				used[c] = true
			}
			for c := 0; c <= int(arrow.MaxUnionTypeCode); c++ {
				if !used[arrow.UnionTypeCode(c)] {
					changedCodes[width-1] = arrow.UnionTypeCode(c)
					break
				}
			}
			if arrow.TypeEqual(left, arrow.UnionOf(mode, wideUnionTestFields(width, "l_", true), changedCodes)) {
				t.Fatal("last field type code difference ignored")
			}
		})
	}

	// Sparse and dense unions with identical children are not equal.
	fields := wideUnionTestFields(16, "l_", false)
	codes := wideUnionTestCodes(16)
	if arrow.TypeEqual(arrow.SparseUnionOf(fields, codes), arrow.DenseUnionOf(fields, codes)) {
		t.Fatal("sparse and dense unions reported equal")
	}

}

func BenchmarkWideUnionTypeEqual(b *testing.B) {
	for _, width := range []int{16, 48, 112} {
		b.Run(fmt.Sprintf("width=%d", width), func(b *testing.B) {
			left := arrow.DenseUnionOf(wideUnionTestFields(width, "l_", true), wideUnionTestCodes(width))
			right := arrow.DenseUnionOf(wideUnionTestFields(width, "l_", true), wideUnionTestCodes(width))
			if !arrow.TypeEqual(left, right, arrow.CheckMetadata()) {
				b.Fatal("unions should be equal")
			}
			b.ReportAllocs()
			for b.Loop() {
				wideUnionEqualSink = arrow.TypeEqual(left, right, arrow.CheckMetadata())
			}
		})
	}
}

var wideUnionEqualSink bool
