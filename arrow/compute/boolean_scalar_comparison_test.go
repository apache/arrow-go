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
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func BenchmarkBooleanScalarEqual(b *testing.B) {
	for _, n := range []int{1024, 65536, 1048576} {
		builder := array.NewBooleanBuilder(memory.DefaultAllocator)
		builder.Reserve(n)
		for i := 0; i < n; i++ {
			builder.Append(i%3 == 0)
		}
		a := builder.NewArray()
		builder.Release()
		x := compute.NewDatum(a)
		a.Release()
		for _, v := range []bool{true, false} {
			y := compute.NewDatum(v)
			b.Run(fmt.Sprintf("n=%d/eq=%t", n, v), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					out, err := compute.CallFunction(context.Background(), "equal", nil, x, y)
					if err != nil {
						b.Fatal(err)
					}
					out.Release()
				}
			})
			y.Release()
		}
		x.Release()
	}
}

func TestBooleanScalarComparisonSlices(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)
	b := array.NewBooleanBuilder(mem)
	defer b.Release()
	for i := 0; i < 150; i++ {
		if i%7 == 1 {
			b.AppendNull()
		} else {
			b.Append(i%3 == 0)
		}
	}
	values := b.NewBooleanArray()
	defer values.Release()
	for offset := 0; offset < 8; offset++ {
		for _, n := range []int{0, 1, 7, 8, 9, 63, 64, 65, 129} {
			sl := array.NewSlice(values, int64(offset), int64(offset+n))
			x := compute.NewDatum(sl)
			sl.Release()
			for _, v := range []bool{true, false} {
				y := compute.NewDatum(v)
				for _, op := range []string{"equal", "not_equal"} {
					for _, args := range [][2]compute.Datum{{x, y}, {y, x}} {
						out, err := compute.CallFunction(ctx, op, nil, args[:]...)
						if err != nil {
							t.Fatal(err)
						}
						got := out.(*compute.ArrayDatum).MakeArray().(*array.Boolean)
						out.Release()
						if got.Len() != n {
							t.Fatalf("length %d, want %d", got.Len(), n)
						}
						for i := 0; i < n; i++ {
							j := offset + i
							want := (values.Value(j) == v) == (op == "equal")
							if got.IsNull(i) != values.IsNull(j) || (!got.IsNull(i) && got.Value(i) != want) {
								t.Fatalf("%s scalar %t offset %d length %d row %d", op, v, offset, n, i)
							}
						}
						got.Release()
					}
				}
				y.Release()
			}
			x.Release()
		}
	}
}
