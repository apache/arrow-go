// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//go:build go1.22

package kernels

import (
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	dec "github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func newChunkedSortTestArray(tb testing.TB, mem memory.Allocator, dt arrow.DataType, vals []int64, valid []bool, offset int) arrow.Array {
	tb.Helper()
	b := array.NewBuilder(mem, dt)
	b.Reserve(len(vals))
	for i, v := range vals {
		if !valid[i] {
			b.AppendNull()
			continue
		}
		switch dt.ID() {
		case arrow.INT8:
			b.(*array.Int8Builder).Append(int8(v))
		case arrow.INT16:
			b.(*array.Int16Builder).Append(int16(v))
		case arrow.INT32:
			b.(*array.Int32Builder).Append(int32(v))
		case arrow.INT64:
			b.(*array.Int64Builder).Append(v)
		case arrow.UINT8:
			b.(*array.Uint8Builder).Append(uint8(v))
		case arrow.UINT16:
			b.(*array.Uint16Builder).Append(uint16(v))
		case arrow.UINT32:
			b.(*array.Uint32Builder).Append(uint32(v))
		case arrow.UINT64:
			b.(*array.Uint64Builder).Append(uint64(v))
		case arrow.DATE32:
			b.(*array.Date32Builder).Append(arrow.Date32(v))
		case arrow.DATE64:
			b.(*array.Date64Builder).Append(arrow.Date64(v))
		case arrow.TIME32:
			b.(*array.Time32Builder).Append(arrow.Time32(v))
		case arrow.TIME64:
			b.(*array.Time64Builder).Append(arrow.Time64(v))
		case arrow.TIMESTAMP:
			b.(*array.TimestampBuilder).Append(arrow.Timestamp(v))
		case arrow.DURATION:
			b.(*array.DurationBuilder).Append(arrow.Duration(v))
		case arrow.DECIMAL32:
			b.(*array.Decimal32Builder).Append(dec.Decimal32(v))
		case arrow.DECIMAL64:
			b.(*array.Decimal64Builder).Append(dec.Decimal64(v))
		default:
			tb.Fatalf("unsupported type %s", dt)
		}
	}
	full := b.NewArray()
	b.Release()
	if offset == 0 {
		return full
	}
	sl := array.NewSlice(full, int64(offset), int64(len(vals)))
	full.Release()
	return sl
}

func TestSortIndicesChunkedIntegersMatchComparatorPath(t *testing.T) {
	mem := memory.NewGoAllocator()
	ctx := &exec.KernelCtx{Ctx: exec.WithAllocator(context.Background(), mem)}
	types := []arrow.DataType{
		arrow.PrimitiveTypes.Int8,
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Uint64,
		arrow.FixedWidthTypes.Date32,
		arrow.FixedWidthTypes.Date64,
		arrow.FixedWidthTypes.Time32s,
		arrow.FixedWidthTypes.Time64ns,
		&arrow.TimestampType{Unit: arrow.Nanosecond},
		arrow.FixedWidthTypes.Duration_ns,
		&arrow.Decimal32Type{Precision: 9, Scale: 2},
		&arrow.Decimal64Type{Precision: 18, Scale: 4},
	}
	nullPatterns := []int{0, 1, 37, 100}
	keys := []SortKey{
		{Order: Ascending, NullPlacement: NullsAtEnd},
		{Order: Ascending, NullPlacement: NullsAtStart},
		{Order: Descending, NullPlacement: NullsAtEnd},
		{Order: Descending, NullPlacement: NullsAtStart},
	}

	for _, dt := range types {
		for _, nullPct := range nullPatterns {
			const n = 2048 + 17
			vals := make([]int64, n)
			valid := make([]bool, n)
			for i := range vals {
				vals[i] = int64((i*29)%23 - 11)
				valid[i] = (i*53+7)%100 >= nullPct
			}
			// Four chunks with slices, including an all-null chunk and a short one.
			cuts := []int{0, 5, 29, 1999, n}
			offsets := []int{0, 3, 0, 4}
			chunks := make([]arrow.Array, 0, len(cuts)-1)
			for i := 0; i+1 < len(cuts); i++ {
				lo, hi := cuts[i], cuts[i+1]
				prefix := offsets[i]
				allVals := make([]int64, prefix+hi-lo)
				allValid := make([]bool, prefix+hi-lo)
				for j := 0; j < prefix; j++ {
					allValid[j] = true
				}
				copy(allVals[prefix:], vals[lo:hi])
				copy(allValid[prefix:], valid[lo:hi])
				if i == 1 {
					for j := prefix; j < len(allValid); j++ {
						allValid[j] = false
					}
				}
				ch := newChunkedSortTestArray(t, mem, dt, allVals, allValid, prefix)
				chunks = append(chunks, ch)
			}
			chunked := arrow.NewChunked(dt, chunks)

			for _, key := range keys {
				res, err := SortIndices(ctx, []*arrow.Chunked{chunked}, []SortKey{key})
				if err != nil {
					t.Fatal(err)
				}
				got := append([]uint64(nil), arrow.GetData[uint64](res.Buffers[1].Buf)[:n]...)
				res.Release()

				comp, err := createChunkedComparator(chunks, n, logicalRowMap{}, key.FloatTotalOrder)
				if err != nil {
					t.Fatal(err)
				}
				want := make([]uint64, n)
				for i := range want {
					want[i] = uint64(i)
				}
				sortIndicesSingleColumnChunked(want, chunks, comp, key, make([]uint64, n), make([]chunkIndexSpan, len(chunks)))
				for i := range want {
					if got[i] != want[i] {
						t.Fatalf("%s nullPct=%d key=%+v: index %d: got %d, want %d", dt, nullPct, key, i, got[i], want[i])
					}
				}
			}
			chunked.Release()
			for _, ch := range chunks {
				ch.Release()
			}
		}
	}
}
