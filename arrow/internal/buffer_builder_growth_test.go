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

package internal

import (
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

// Numeric limit cases do not allocate any storage.
func TestGeometricBufferCapacity(t *testing.T) {
	for _, maxInt := range []int{math.MaxInt32, math.MaxInt} {
		for _, width := range []int{1, 2, 4, 8, 16, 32} {
			t.Run(fmt.Sprintf("max=%d/width=%d", maxInt, width), func(t *testing.T) {
				limit := (maxInt - 63) / width
				require.Equal(t, limit, bufferCapacityLimit(width, maxInt))
				require.Equal(t, 1024, geometricBufferCapacity(0, 0, 1024, width, maxInt))
				require.Equal(t, 1024, geometricBufferCapacity(1000, 1024, 24, width, maxInt))
				require.Equal(t, 1024, geometricBufferCapacity(1000, 1024, 0, width, maxInt))
				require.Equal(t, 1024, geometricBufferCapacity(1000, 1024, -1, width, maxInt))
				require.Equal(t, 2048, geometricBufferCapacity(1024, 1024, 1, width, maxInt))
				require.Equal(t, 4096, geometricBufferCapacity(1024, 1024, 3072, width, maxInt))
				half := limit / 2
				require.Equal(t, half*2, geometricBufferCapacity(half, half, 1, width, maxInt))
				near := half + 1
				require.Equal(t, near+1, geometricBufferCapacity(near, near, 1, width, maxInt))
				require.Equal(t, limit, geometricBufferCapacity(limit-1, limit-1, 1, width, maxInt))
				require.Panics(t, func() {
					geometricBufferCapacity(limit, limit, 1, width, maxInt)
				})
				require.Panics(t, func() {
					geometricBufferCapacity(maxInt, maxInt, 1, width, maxInt)
				})
			})
		}
	}
}

func TestBufferBuilderReserveGeometricIsOptIn(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	b := NewBufferBuilder[int64](mem)
	defer b.Release()

	b.Reserve(1)
	first := b.Cap()
	require.GreaterOrEqual(t, first, 1)
	for i := 0; i < first; i++ {
		b.UnsafeAppend(int64(i))
	}
	b.Reserve(1)
	// Compare the original Reserve path with the same exact Resize request
	// under the same allocator, rather than prescribing a rounded capacity.
	reference := NewBufferBuilder[int64](mem)
	defer reference.Release()
	reference.Resize(first + 1)
	require.Equal(t, reference.Cap(), b.Cap())
	for b.Len() < b.Cap() {
		b.UnsafeAppend(int64(b.Len()))
	}
	before := b.Cap()
	b.ReserveGeometric(0)
	b.ReserveGeometric(-1)
	require.Equal(t, before, b.Cap())
	b.ReserveGeometric(1)
	require.GreaterOrEqual(t, b.Cap(), before*2)
	grown := b.Cap()
	b.ReserveGeometric(1)
	require.Equal(t, grown, b.Cap())
	for i, v := range b.Values() {
		require.Equal(t, int64(i), v)
	}

	b.Truncate(2)
	out := b.Finish()
	defer out.Release()
	require.Equal(t, []int64{0, 1}, arrow.GetData[int64](out.Bytes()))
	require.Zero(t, b.Len())
	require.Zero(t, b.Cap())
}
