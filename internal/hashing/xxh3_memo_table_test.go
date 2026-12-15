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

package hashing_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/hashing"
	"github.com/stretchr/testify/assert"
)

func TestMemoTableTruncate(t *testing.T) {
	table := hashing.NewMemoTable[int32](0)

	idx, found, err := table.GetOrInsert(int32(10))
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, 0, idx)
	idx, found, err = table.GetOrInsert(int32(20))
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, 1, idx)
	idx, found, err = table.GetOrInsert(int32(30))
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, 2, idx)

	table.Truncate(2)
	assert.Equal(t, 2, table.Size())
	assertGetMemoValue(t, table, int32(10), 0)
	assertGetMemoValue(t, table, int32(20), 1)
	_, found = table.Get(int32(30))
	assert.False(t, found)

	idx, found, err = table.GetOrInsert(int32(30))
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, 2, idx)

	table.Truncate(0)
	assert.Equal(t, 0, table.Size())
	_, found = table.Get(int32(10))
	assert.False(t, found)

	idx, found, err = table.GetOrInsert(int32(40))
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, 0, idx)
}

func TestMemoTableTruncateNoOp(t *testing.T) {
	table := hashing.NewMemoTable[int32](0)

	idx, found, err := table.GetOrInsert(int32(7))
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, 0, idx)

	table.Truncate(1)
	table.Truncate(math.MaxInt)

	assert.Equal(t, 1, table.Size())
	assertGetMemoValue(t, table, int32(7), 0)
}

func assertGetMemoValue(t *testing.T, table *hashing.Table[int32], value int32, want int) {
	t.Helper()
	got, found := table.Get(value)
	assert.True(t, found)
	assert.Equal(t, want, got)
}

func TestBinaryMemoTableShortKeys(t *testing.T) {
	table := hashing.NewBinaryMemoTable(memory.DefaultAllocator, 0, 0)
	defer table.Release()
	values := []string{"", "\x00", "a", "a\x00", "\x00a", "abcdefg", "abcdefg\x00", "\x00\x00\x00\x00\x00\x00\xff"}
	for i, val := range values {
		insertBinaryMemoValue(t, table, val, i)
	}
	for i, val := range values {
		assertGetBinaryMemoValue(t, table, val, i)
		assert.True(t, table.ExistsDirect([]byte(val)))
	}
	table.Truncate(2)
	assert.True(t, table.Exists(nil))
	assert.False(t, table.Exists([]byte("a")))
}

func TestBinaryMemoTableTruncate(t *testing.T) {
	t.Run("reinsert discarded values", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		table := hashing.NewBinaryMemoTable(mem, 0, -1)
		defer table.Release()

		insertBinaryMemoValue(t, table, "a", 0)
		insertBinaryMemoNull(t, table, 1)
		insertBinaryMemoValue(t, table, "discarded", 2)

		table.Truncate(2)
		assert.Equal(t, 2, table.Size())
		assertGetBinaryMemoValue(t, table, "a", 0)
		assertGetBinaryMemoNull(t, table, 1)
		_, found := table.Get("discarded")
		assert.False(t, found)

		insertBinaryMemoValue(t, table, "discarded", 2)
		assertGetBinaryMemoValue(t, table, "discarded", 2)
	})

	t.Run("retains or removes null at the truncation boundary", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		table := hashing.NewBinaryMemoTable(mem, 0, -1)
		defer table.Release()

		insertBinaryMemoValue(t, table, "kept", 0)
		insertBinaryMemoNull(t, table, 1)
		insertBinaryMemoValue(t, table, "removed", 2)

		table.Truncate(1)
		assert.Equal(t, 1, table.Size())
		_, found := table.GetNull()
		assert.False(t, found)
		insertBinaryMemoNull(t, table, 1)
		assertGetBinaryMemoNull(t, table, 1)

		table.Truncate(0)
		assert.Equal(t, 0, table.Size())
		_, found = table.GetNull()
		assert.False(t, found)
		insertBinaryMemoValue(t, table, "after zero", 0)
		assertGetBinaryMemoValue(t, table, "after zero", 0)
	})

	t.Run("rewinds binary data and offsets", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		table := hashing.NewBinaryMemoTable(mem, 0, -1)
		defer table.Release()

		insertBinaryMemoValue(t, table, "alpha", 0)
		insertBinaryMemoValue(t, table, "bravo", 1)
		insertBinaryMemoValue(t, table, "discarded", 2)

		table.Truncate(2)
		assert.Equal(t, len("alphabravo"), table.ValuesSize())
		assert.Equal(t, []int32{0, 5, 10}, binaryMemoOffsets(table))

		insertBinaryMemoValue(t, table, "charlie", 2)
		assert.Equal(t, len("alphabravocharlie"), table.ValuesSize())
		assert.Equal(t, []int32{0, 5, 10, 17}, binaryMemoOffsets(table))
		values := make([]byte, table.ValuesSize())
		table.CopyValues(values)
		assert.Equal(t, "alphabravocharlie", string(values))
	})

	t.Run("preserves hash probing", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		table := hashing.NewBinaryMemoTable(mem, 0, -1)
		defer table.Release()

		first, second := findHashBucketCollision()
		insertBinaryMemoValue(t, table, first, 0)
		insertBinaryMemoValue(t, table, second, 1)

		table.Truncate(1)
		assertGetBinaryMemoValue(t, table, first, 0)
		_, found := table.Get(second)
		assert.False(t, found)

		insertBinaryMemoValue(t, table, second, 1)
		assertGetBinaryMemoValue(t, table, second, 1)
	})
}

func findHashBucketCollision() (string, string) {
	seen := make(map[uint64]string)
	for i := 0; ; i++ {
		value := fmt.Sprintf("collision-%d", i)
		bucket := hashing.Hash([]byte(value), 0) & 31
		if previous, ok := seen[bucket]; ok {
			return previous, value
		}
		seen[bucket] = value
	}
}

func insertBinaryMemoValue(t *testing.T, table *hashing.BinaryMemoTable, value string, want int) {
	t.Helper()
	idx, found, err := table.GetOrInsert(value)
	assert.NoError(t, err)
	assert.False(t, found)
	assert.Equal(t, want, idx)
}

func insertBinaryMemoNull(t *testing.T, table *hashing.BinaryMemoTable, want int) {
	t.Helper()
	idx, found := table.GetOrInsertNull()
	assert.False(t, found)
	assert.Equal(t, want, idx)
}

func assertGetBinaryMemoValue(t *testing.T, table *hashing.BinaryMemoTable, value string, want int) {
	t.Helper()
	idx, found := table.Get(value)
	assert.True(t, found)
	assert.Equal(t, want, idx)
}

func assertGetBinaryMemoNull(t *testing.T, table *hashing.BinaryMemoTable, want int) {
	t.Helper()
	idx, found := table.GetNull()
	assert.True(t, found)
	assert.Equal(t, want, idx)
}

func binaryMemoOffsets(table *hashing.BinaryMemoTable) []int32 {
	offsets := make([]int32, table.Size()+1)
	table.CopyOffsets(offsets)
	return offsets
}

func TestBinaryMemoTableCopyFixedWidthValues(t *testing.T) {
	const width = 3

	tests := []struct {
		name  string
		items []string // "" inserts null
		start int
		want  []byte
	}{
		{
			name:  "only null",
			items: []string{""},
			start: 0,
			want:  []byte{0, 0, 0},
		},
		{
			name:  "null at end of subset",
			items: []string{"aaa", ""},
			start: 1,
			want:  []byte{0, 0, 0},
		},
		{
			name:  "null at start of subset followed by value",
			items: []string{"aaa", "", "bbb"},
			start: 1,
			want:  []byte{0, 0, 0, 'b', 'b', 'b'},
		},
		{
			name:  "null in middle of subset",
			items: []string{"aaa", "bbb", "", "ccc"},
			start: 1,
			want:  []byte{'b', 'b', 'b', 0, 0, 0, 'c', 'c', 'c'},
		},
		{
			name:  "null before start",
			items: []string{"", "aaa", "bbb"},
			start: 1,
			want:  []byte{'a', 'a', 'a', 'b', 'b', 'b'},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			table := hashing.NewBinaryMemoTable(mem, 0, -1)
			defer table.Release()

			for i, item := range tc.items {
				if item == "" {
					insertBinaryMemoNull(t, table, i)
				} else {
					insertBinaryMemoValue(t, table, item, i)
				}
			}

			out := make([]byte, (table.Size()-tc.start)*width)
			table.CopyFixedWidthValues(tc.start, width, out)
			assert.Equal(t, tc.want, out)
		})
	}
}

func TestFloat64MemoTableEdgeCases(t *testing.T) {
	testFloatMemoTableEdgeCases(t,
		float64(0.0),
		math.Copysign(0, -1),
		float64(7.0),
		math.Inf(1),
		math.Inf(-1),
		[]float64{
			math.NaN(),
			math.Float64frombits(0x7FF0000000000001),
			math.Float64frombits(0xFFF7FFFFFFFFFFFF),
		},
	)
}

func TestFloat32MemoTableEdgeCases(t *testing.T) {
	testFloatMemoTableEdgeCases(t,
		float32(0.0),
		float32(math.Copysign(0, -1)),
		float32(7.0),
		float32(math.Inf(1)),
		float32(math.Inf(-1)),
		[]float32{
			float32(math.NaN()),
			math.Float32frombits(0x7F800001),
			math.Float32frombits(0xFFBF0001),
		},
	)
}

func testFloatMemoTableEdgeCases[T float32 | float64](t *testing.T, posZero, negZero, seven, posInf, negInf T, nans []T) {
	t.Run("pos zero before neg zero preserves distinct dictionary indices", func(t *testing.T) {
		tbl := hashing.NewMemoTable[T](0)

		idx, found, err := tbl.InsertOrGet(posZero)
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 0, idx)

		idx, found, err = tbl.InsertOrGet(negZero)
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 1, idx)

		idx, found, err = tbl.InsertOrGet(seven)
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 2, idx)

		assert.Equal(t, 3, tbl.Size())

		got, ok := tbl.Get(posZero)
		assert.True(t, ok)
		assert.Equal(t, 0, got)
		got, ok = tbl.Get(negZero)
		assert.True(t, ok)
		assert.Equal(t, 1, got)
		got, ok = tbl.Get(seven)
		assert.True(t, ok)
		assert.Equal(t, 2, got)

		out := make([]T, 3)
		tbl.CopyValues(out)
		assert.False(t, math.Signbit(float64(out[0])))
		assert.True(t, math.Signbit(float64(out[1])))
		assert.Equal(t, seven, out[2])
	})

	t.Run("neg zero before pos zero remains distinct", func(t *testing.T) {
		tbl := hashing.NewMemoTable[T](0)

		idx, found, err := tbl.InsertOrGet(negZero)
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 0, idx)

		idx, found, err = tbl.InsertOrGet(posZero)
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 1, idx)

		assert.Equal(t, 2, tbl.Size())
		assert.True(t, tbl.Exists(negZero))
		assert.True(t, tbl.Exists(posZero))
		got, ok := tbl.Get(negZero)
		assert.True(t, ok)
		assert.Equal(t, 0, got)
		got, ok = tbl.Get(posZero)
		assert.True(t, ok)
		assert.Equal(t, 1, got)
	})

	t.Run("NaN coalescing and infinities with truncate and reset", func(t *testing.T) {
		tbl := hashing.NewMemoTable[T](0)

		idx, found, err := tbl.InsertOrGet(posInf)
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 0, idx)

		idx, found, err = tbl.InsertOrGet(negInf)
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 1, idx)

		idx, found, err = tbl.InsertOrGet(nans[0])
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 2, idx)

		for _, nanVal := range nans {
			idx, found, err = tbl.InsertOrGet(nanVal)
			assert.NoError(t, err)
			assert.True(t, found)
			assert.Equal(t, 2, idx)
			assert.True(t, tbl.Exists(nanVal))
			got, ok := tbl.Get(nanVal)
			assert.True(t, ok)
			assert.Equal(t, 2, got)
		}

		assert.Equal(t, 3, tbl.Size())

		tbl.Truncate(2)
		assert.Equal(t, 2, tbl.Size())
		assert.False(t, tbl.Exists(nans[0]))
		assert.True(t, tbl.Exists(posInf))
		assert.True(t, tbl.Exists(negInf))

		tbl.Reset()
		assert.Equal(t, 0, tbl.Size())
		assert.False(t, tbl.Exists(posInf))
	})
}

func TestMemoTableHighCardinalityGrowth(t *testing.T) {
	const n = 20_000

	t.Run("int32", func(t *testing.T) {
		tbl := hashing.NewMemoTable[int32](0)
		for i := range n {
			idx, found, err := tbl.InsertOrGet(int32(i * 3))
			assert.NoError(t, err)
			assert.False(t, found)
			assert.Equal(t, i, idx)
		}
		assert.Equal(t, n, tbl.Size())
		for i := range n {
			idx, found, err := tbl.InsertOrGet(int32(i * 3))
			assert.NoError(t, err)
			assert.True(t, found)
			assert.Equal(t, i, idx)
		}
		tbl.Truncate(100)
		assert.Equal(t, 100, tbl.Size())
		assert.True(t, tbl.Exists(int32(99*3)))
		assert.False(t, tbl.Exists(int32(100*3)))
		tbl.Reset()
		assert.Equal(t, 0, tbl.Size())
	})

	t.Run("int64", func(t *testing.T) {
		tbl := hashing.NewMemoTable[int64](0)
		for i := range n {
			val := int64(i)*1_000_000_007 - 5_000_000_000
			idx, found, err := tbl.InsertOrGet(val)
			assert.NoError(t, err)
			assert.False(t, found)
			assert.Equal(t, i, idx)
		}
		assert.Equal(t, n, tbl.Size())
		for i := range n {
			val := int64(i)*1_000_000_007 - 5_000_000_000
			idx, found := tbl.Get(val)
			assert.True(t, found)
			assert.Equal(t, i, idx)
		}
		tbl.Reset()
		assert.Equal(t, 0, tbl.Size())
	})

	t.Run("binary long keys with CheckedAllocator", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		tbl := hashing.NewBinaryMemoTable(mem, 0, -1)
		defer tbl.Release()

		keys := make([][]byte, n)
		for i := range n {
			keys[i] = []byte(fmt.Sprintf("long-key-value-%08d", i))
			idx, found, err := tbl.InsertOrGet(keys[i])
			assert.NoError(t, err)
			assert.False(t, found)
			assert.Equal(t, i, idx)
		}
		assert.Equal(t, n, tbl.Size())
		for i := range n {
			idx, found, err := tbl.InsertOrGet(keys[i])
			assert.NoError(t, err)
			assert.True(t, found)
			assert.Equal(t, i, idx)
		}

		tbl.Truncate(500)
		assert.Equal(t, 500, tbl.Size())
		assert.True(t, tbl.Exists(keys[499]))
		assert.False(t, tbl.Exists(keys[500]))

		tbl.Reset()
		assert.Equal(t, 0, tbl.Size())
		assert.False(t, tbl.Exists(keys[0]))
		idx, found, err := tbl.InsertOrGet(keys[0])
		assert.NoError(t, err)
		assert.False(t, found)
		assert.Equal(t, 0, idx)
	})
}

func TestBinaryMemoTableRetainRelease(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	tbl := hashing.NewBinaryMemoTable(mem, 0, 0)
	insertBinaryMemoValue(t, tbl, "retained-long-key-0", 0)

	tbl.Retain()
	tbl.Release()

	// Table remains usable after intermediate Release.
	assertGetBinaryMemoValue(t, tbl, "retained-long-key-0", 0)
	insertBinaryMemoValue(t, tbl, "retained-long-key-1", 1)
	assertGetBinaryMemoValue(t, tbl, "retained-long-key-1", 1)
	assert.Equal(t, 2, tbl.Size())
	assert.Greater(t, mem.CurrentAlloc(), 0)

	tbl.Release()
	assert.Equal(t, 0, mem.CurrentAlloc())
}
