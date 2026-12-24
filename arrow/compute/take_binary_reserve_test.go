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
	"math/rand"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sizeRecordingAllocator records the size of every allocation and
// reallocation at least min bytes long, so a test can see how a large buffer
// was grown.
type sizeRecordingAllocator struct {
	memory.Allocator
	min int

	mu    sync.Mutex
	sizes []int
}

func (a *sizeRecordingAllocator) record(size int) {
	if size >= a.min {
		a.mu.Lock()
		a.sizes = append(a.sizes, size)
		a.mu.Unlock()
	}
}

func (a *sizeRecordingAllocator) Allocate(size int) []byte {
	a.record(size)
	return a.Allocator.Allocate(size)
}

func (a *sizeRecordingAllocator) Reallocate(size int, b []byte) []byte {
	a.record(size)
	return a.Allocator.Reallocate(size, b)
}

// variableBinary is n values of lengths drawn from [1, maxLen] (one in nullEvery
// null when nullEvery > 0), and their total byte length.
func variableBinary(t testing.TB, mem memory.Allocator, typ arrow.DataType, n, maxLen, nullEvery int) (arrow.Array, int) {
	t.Helper()
	rng := rand.New(rand.NewSource(1))
	bldr := array.NewBuilder(mem, typ)
	defer bldr.Release()
	total := 0
	for i := 0; i < n; i++ {
		if nullEvery > 0 && i%nullEvery == 0 {
			bldr.AppendNull()
			continue
		}
		v := strings.Repeat("x", 1+rng.Intn(maxLen))
		total += len(v)
		require.NoError(t, bldr.AppendValueFromString(v))
	}
	return bldr.NewArray(), total
}

func reversedIndices(mem memory.Allocator, n int) arrow.Array {
	bldr := array.NewInt64Builder(mem)
	defer bldr.Release()
	for i := n - 1; i >= 0; i-- {
		bldr.Append(int64(i))
	}
	return bldr.NewArray()
}

// valueData is the data buffer of a binary-like array.
func valueData(arr arrow.Array) []byte {
	return arr.Data().Buffers()[2].Bytes()
}

// A take by a permutation copies exactly the input's bytes, so its data buffer
// is allocated once at that size: never from an estimate that has to grow.
// The mean-length estimate rounded down and, past 16 MiB, was capped, so the
// buffer regrew by doubling and briefly held about twice the column.
func TestTakeBinaryPermutationReservesTheExactDataLength(t *testing.T) {
	for _, typ := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString} {
		for _, tc := range []struct {
			name      string
			n, maxLen int
		}{
			// The mean, rounded down, is below the true mean.
			{"small", 1000, 37},
			// Past the 16 MiB pre-allocation cap.
			{"past the cap", 400_000, 100},
		} {
			t.Run(fmt.Sprintf("%s/%s", typ, tc.name), func(t *testing.T) {
				pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
				defer pool.AssertSize(t, 0)
				values, total := variableBinary(t, pool, typ, tc.n, tc.maxLen, 0)
				defer values.Release()
				indices := reversedIndices(pool, tc.n)
				defer indices.Release()

				// Offsets are at most 8*(n+1) bytes; the data buffer is the
				// only allocation as large as the data.
				rec := &sizeRecordingAllocator{Allocator: pool, min: max(total/2, 8*(tc.n+1)+1)}
				ctx := compute.WithAllocator(context.Background(), rec)

				for name, take := range map[string]func() (arrow.Array, error){
					"array": func() (arrow.Array, error) { return compute.TakeArray(ctx, values, indices) },
					"chunked": func() (arrow.Array, error) {
						half := tc.n / 2
						a, b := array.NewSlice(values, 0, int64(half)), array.NewSlice(values, int64(half), int64(tc.n))
						defer a.Release()
						defer b.Release()
						chunked := arrow.NewChunked(typ, []arrow.Array{a, b})
						defer chunked.Release()
						out, err := compute.Take(ctx, *compute.DefaultTakeOptions(),
							&compute.ChunkedDatum{Value: chunked}, &compute.ArrayDatum{Value: indices.Data()})
						if err != nil {
							return nil, err
						}
						defer out.Release()
						got := out.(*compute.ChunkedDatum).Value
						require.Len(t, got.Chunks(), 1)
						got.Chunk(0).Retain()
						return got.Chunk(0), nil
					},
				} {
					t.Run(name, func(t *testing.T) {
						rec.mu.Lock()
						rec.sizes = nil
						rec.mu.Unlock()
						out, err := take()
						require.NoError(t, err)
						defer out.Release()

						assert.Equal(t, total, len(valueData(out)))
						rec.mu.Lock()
						defer rec.mu.Unlock()
						assert.Equal(t, []int{roundUp64(total)}, padTo64(rec.sizes),
							"data buffer allocations (%d bytes of data)", total)
					})
				}
			})
		}
	}
}

// padTo64 rounds each size up to the 64-byte multiple memory.Buffer
// allocates, so sizes compare with the data length's rounding.
func padTo64(sizes []int) []int {
	out := make([]int, len(sizes))
	for i, s := range sizes {
		out[i] = roundUp64(s)
	}
	return out
}

func roundUp64(n int) int { return (n + 63) &^ 63 }

// Null indices and null values contribute no bytes, even where a null value's
// slot spans bytes, which the format allows; repeated indices contribute each
// time. The values a take returns are the ones the indices name.
func TestTakeBinaryExactReserveWithNullsAndRepeats(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	// A null value whose slot holds "zz": offsets [0 1 3 5], validity 1 0 1.
	data := array.NewData(arrow.BinaryTypes.String, 3,
		[]*memory.Buffer{
			memory.NewBufferBytes([]byte{0b101}),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 3, 5})),
			memory.NewBufferBytes([]byte("azzbc")),
		}, nil, 1, 0)
	values := array.MakeFromData(data)
	data.Release()
	defer values.Release()

	idxBldr := array.NewInt64Builder(pool)
	defer idxBldr.Release()
	idxBldr.AppendValues([]int64{2, 1, 0, 2, 0}, []bool{true, true, false, true, true})
	indices := idxBldr.NewArray()
	defer indices.Release()

	ctx := compute.WithAllocator(context.Background(), pool)
	out, err := compute.TakeArray(ctx, values, indices)
	require.NoError(t, err)
	defer out.Release()

	got := out.(*array.String)
	assert.Equal(t, 5, got.Len())
	assert.Equal(t, 2, got.NullN())
	assert.Equal(t, "bc", got.Value(0))
	assert.True(t, got.IsNull(1), "a null value")
	assert.True(t, got.IsNull(2), "a null index")
	assert.Equal(t, "bc", got.Value(3))
	assert.Equal(t, "a", got.Value(4))
	assert.Equal(t, "bcbca", string(valueData(out)))
}

// A take whose output passes what int32 offsets can address fails instead of
// wrapping the offsets: repeating one large value is enough.
func TestTakeBinaryRefusesAnOffsetOverflow(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a 64 MiB value")
	}
	pool := memory.NewGoAllocator()
	bldr := array.NewBinaryBuilder(pool, arrow.BinaryTypes.Binary)
	defer bldr.Release()
	bldr.Append(make([]byte, 64<<20))
	values := bldr.NewArray()
	defer values.Release()

	// 33 copies of 64 MiB is past 2 GiB.
	idx := array.NewInt64Builder(pool)
	defer idx.Release()
	for i := 0; i < 33; i++ {
		idx.Append(0)
	}
	indices := idx.NewArray()
	defer indices.Release()

	_, err := compute.TakeArray(compute.WithAllocator(context.Background(), pool), values, indices)
	assert.ErrorIs(t, err, arrow.ErrInvalid)
}

// BenchmarkTakeBinaryPermutation takes a variable-length binary column by a
// reversed permutation, the shape a sort produces, below and past the 16 MiB
// pre-allocation cap.
func BenchmarkTakeBinaryPermutation(b *testing.B) {
	for _, tc := range []struct {
		name      string
		n, maxLen int
	}{
		{"rows=100k/maxLen=40", 100_000, 40},
		{"rows=1M/maxLen=100", 1_000_000, 100},
	} {
		b.Run(tc.name, func(b *testing.B) {
			mem := memory.DefaultAllocator
			values, total := variableBinary(b, mem, arrow.BinaryTypes.String, tc.n, tc.maxLen, 0)
			defer values.Release()
			indices := reversedIndices(mem, tc.n)
			defer indices.Release()
			ctx := compute.WithAllocator(context.Background(), mem)

			b.SetBytes(int64(total))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := compute.TakeArray(ctx, values, indices)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}
