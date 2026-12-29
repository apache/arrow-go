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

//go:build go1.18

package compute_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestLogicalSelectionBounds(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	makeArray := func(dt arrow.DataType, json string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(json))
		require.NoError(t, err)
		t.Cleanup(arr.Release)
		return arr
	}
	int64Type := arrow.PrimitiveTypes.Int64
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: int64Type, Nullable: true},
		{Name: "b", Type: int64Type, Nullable: true},
	}, nil)
	a := makeArray(int64Type, `[11,22,33]`)
	bBacking := makeArray(int64Type, `[0,0,44,55,66]`)
	b := array.NewSlice(bBacking, 2, 5)
	defer b.Release()
	aFirst := array.NewSlice(a, 0, 1)
	defer aFirst.Release()
	aRest := array.NewSlice(a, 1, 3)
	defer aRest.Release()
	bFirst := array.NewSlice(b, 0, 2)
	defer bFirst.Release()
	bRest := array.NewSlice(b, 2, 3)
	defer bRest.Release()
	storage := array.NewTableFromSlice(schema, [][]arrow.Array{{aFirst, aRest}, {bFirst, bRest}})
	defer storage.Release()
	short := array.NewTable(schema, []arrow.Column{*storage.Column(0), *storage.Column(1)}, 2)
	defer short.Release()
	singleCol := arrow.NewColumnFromArr(schema.Field(0), a)
	defer singleCol.Release()
	single := array.NewTable(arrow.NewSchema(schema.Fields()[:1], nil), []arrow.Column{singleCol}, 2)
	defer single.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{a, b}, 2)
	defer batch.Release()

	boolType := arrow.FixedWidthTypes.Boolean
	maskBacking := makeArray(boolType, `[false,true,false,true,true]`)
	firstOnly := array.NewSlice(maskBacking, 1, 3)
	defer firstOnly.Release()
	secondOnly := array.NewSlice(maskBacking, 2, 4)
	defer secondOnly.Release()
	fullMask := array.NewSlice(maskBacking, 0, 3)
	defer fullMask.Release()
	all := array.NewSlice(maskBacking, 3, 5)
	defer all.Release()
	badIndex := makeArray(arrow.PrimitiveTypes.Int32, `[2]`)
	goodIndices := makeArray(arrow.PrimitiveTypes.Int32, `[1,null]`)
	wantA := makeArray(int64Type, `[22,null]`)
	wantB := makeArray(int64Type, `[55,null]`)

	for _, parallel := range []int{1, 4} {
		t.Run(fmt.Sprintf("parallelism-%d", parallel), func(t *testing.T) {
			ctx := serialTakeContext(mem, parallel)
			t.Run("filter", func(t *testing.T) {
				for _, tc := range []struct {
					name   string
					table  arrow.Table
					mask   arrow.Array
					values []int64
				}{
					{"single", single, firstOnly, []int64{11}},
					{"different-chunks", short, secondOnly, []int64{22, 55}},
					{"full-length", storage, fullMask, []int64{22, 55}},
				} {
					t.Run(tc.name, func(t *testing.T) {
						got, err := compute.FilterTable(ctx, tc.table, &compute.ArrayDatum{Value: tc.mask.Data()}, compute.DefaultFilterOptions())
						require.NoError(t, err)
						defer got.Release()
						require.EqualValues(t, 1, got.NumRows())
						for i, want := range tc.values {
							require.Equal(t, want, got.Column(i).Data().Chunk(0).(*array.Int64).Value(0))
						}
					})
				}
				got, err := compute.FilterTable(ctx, short, &compute.ArrayDatum{Value: all.Data()}, compute.DefaultFilterOptions())
				require.NoError(t, err)
				defer got.Release()
				require.Same(t, short, got)
			})
			t.Run("take", func(t *testing.T) {
				for _, tc := range []struct {
					name  string
					input compute.Datum
				}{
					{"single", &compute.TableDatum{Value: single}},
					{"different-chunks", &compute.TableDatum{Value: short}},
					{"record-batch", &compute.RecordDatum{Value: batch}},
				} {
					t.Run(tc.name, func(t *testing.T) {
						result, err := compute.Take(ctx, *compute.DefaultTakeOptions(), tc.input, &compute.ArrayDatum{Value: badIndex.Data()})
						if result != nil {
							result.Release()
						}
						require.ErrorIs(t, err, arrow.ErrIndex)

						result, err = compute.Take(ctx, *compute.DefaultTakeOptions(), tc.input, &compute.ArrayDatum{Value: goodIndices.Data()})
						require.NoError(t, err)
						defer result.Release()
						require.EqualValues(t, 2, result.Len())
						switch got := result.(type) {
						case *compute.TableDatum:
							for i := 0; i < int(got.Value.NumCols()); i++ {
								want := []arrow.Array{wantA, wantB}[i]
								require.True(t, array.Equal(want, got.Value.Column(i).Data().Chunk(0)))
							}
						case *compute.RecordDatum:
							require.True(t, array.Equal(wantA, got.Value.Column(0)))
							require.True(t, array.Equal(wantB, got.Value.Column(1)))
						}
					})
				}
			})
		})
	}
}
