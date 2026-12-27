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

package array_test

import (
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func newUnionRegressionInt32(t *testing.T, mem memory.Allocator, vals []int32, valid []bool) arrow.Array {
	t.Helper()
	b := array.NewInt32Builder(mem)
	defer b.Release()
	b.AppendValues(vals, valid)
	return b.NewInt32Array()
}

func newUnionRegressionString(t *testing.T, mem memory.Allocator, vals []string, valid []bool) arrow.Array {
	t.Helper()
	b := array.NewStringBuilder(mem)
	defer b.Release()
	b.AppendValues(vals, valid)
	return b.NewStringArray()
}

func newUnionRegressionInt8(t *testing.T, mem memory.Allocator, vals []int8) arrow.Array {
	t.Helper()
	b := array.NewInt8Builder(mem)
	defer b.Release()
	b.AppendValues(vals, nil)
	return b.NewInt8Array()
}

func newUnionRegressionInt32Offsets(t *testing.T, mem memory.Allocator, vals []int32) arrow.Array {
	t.Helper()
	b := array.NewInt32Builder(mem)
	defer b.Release()
	b.AppendValues(vals, nil)
	return b.NewInt32Array()
}

func TestUnionEqualCoalescedStringRuns(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Alternating child IDs make the dense union see three separate runs of
	// string values with contiguous offsets [0,1), [1,2), [2,3). Approximate
	// equality compares them as one coalesced child range, where individual
	// string lengths differ after trimming trailing NUL bytes.
	leftIDs := newUnionRegressionInt8(t, mem, []int8{0, 1, 0, 1, 0, 1})
	defer leftIDs.Release()
	rightIDs := newUnionRegressionInt8(t, mem, []int8{0, 1, 0, 1, 0, 1})
	defer rightIDs.Release()
	leftOffsets := newUnionRegressionInt32Offsets(t, mem, []int32{0, 0, 1, 1, 2, 2})
	defer leftOffsets.Release()
	rightOffsets := newUnionRegressionInt32Offsets(t, mem, []int32{0, 0, 1, 1, 2, 2})
	defer rightOffsets.Release()

	leftInts := newUnionRegressionInt32(t, mem, []int32{1, 2, 3}, nil)
	defer leftInts.Release()
	rightInts := newUnionRegressionInt32(t, mem, []int32{1, 2, 3}, nil)
	defer rightInts.Release()
	leftStrings := newUnionRegressionString(t, mem, []string{"a", "\x00", "b"}, nil)
	defer leftStrings.Release()
	rightStrings := newUnionRegressionString(t, mem, []string{"a\x00", "\x00", "b\x00"}, nil)
	defer rightStrings.Release()

	left, err := array.NewDenseUnionFromArrays(leftIDs, leftOffsets, []arrow.Array{leftInts, leftStrings})
	require.NoError(t, err)
	defer left.Release()
	right, err := array.NewDenseUnionFromArrays(rightIDs, rightOffsets, []arrow.Array{rightInts, rightStrings})
	require.NoError(t, err)
	defer right.Release()

	// Exact equality differs, but trimming trailing NUL bytes makes the string
	// runs equal even though their combined payload lengths differ.
	require.False(t, array.Equal(left, right))
	require.True(t, array.ApproxEqual(left, right))

	// A real difference in the last string must still fail approximate equality.
	rightDifferent := newUnionRegressionString(t, mem, []string{"a\x00", "\x00", "c\x00"}, nil)
	defer rightDifferent.Release()
	rightMismatch, err := array.NewDenseUnionFromArrays(rightIDs, rightOffsets, []arrow.Array{rightInts, rightDifferent})
	require.NoError(t, err)
	defer rightMismatch.Release()
	require.False(t, array.ApproxEqual(left, rightMismatch))
}

func TestUnionEqualAndApproxEqualAvoidPerRunSlices(t *testing.T) {
	const rows = 2048
	mem := memory.NewGoAllocator()

	typeIDs := make([]int8, rows)
	ints := make([]int32, rows)
	strs := make([]string, rows)
	for i := range rows {
		typeIDs[i] = int8(i % 2)
		ints[i] = int32(i)
		strs[i] = fmt.Sprintf("value-%d", i)
	}
	idArr := newUnionRegressionInt8(t, mem, typeIDs)
	defer idArr.Release()
	intArr := newUnionRegressionInt32(t, mem, ints, nil)
	defer intArr.Release()
	strArr := newUnionRegressionString(t, mem, strs, nil)
	defer strArr.Release()

	sparse, err := array.NewSparseUnionFromArrays(idArr, []arrow.Array{intArr, strArr})
	require.NoError(t, err)
	defer sparse.Release()

	counts := [2]int32{}
	offsetsArr := make([]int32, rows)
	for i := range rows {
		c := int(typeIDs[i])
		offsetsArr[i] = counts[c]
		counts[c]++
	}
	offsetArr := newUnionRegressionInt32Offsets(t, mem, offsetsArr)
	defer offsetArr.Release()
	dense, err := array.NewDenseUnionFromArrays(idArr, offsetArr, []arrow.Array{intArr, strArr})
	require.NoError(t, err)
	defer dense.Release()

	for _, arr := range []arrow.Array{sparse, dense} {
		require.True(t, array.Equal(arr, arr))
		require.True(t, array.ApproxEqual(arr, arr))
		// Before allocation-free run comparison this allocated two slices per
		// run (thousands of allocations per call).
		equalAllocs := testing.AllocsPerRun(10, func() {
			if !array.Equal(arr, arr) {
				t.Fatal("Equal returned false")
			}
		})
		require.Less(t, equalAllocs, 16.0, "Equal allocations")
		approxAllocs := testing.AllocsPerRun(10, func() {
			if !array.ApproxEqual(arr, arr) {
				t.Fatal("ApproxEqual returned false")
			}
		})
		require.Less(t, approxAllocs, 16.0, "ApproxEqual allocations")
	}
}

func TestUnionEqualMalformedFixedWidthAllNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// The child has no values buffer and all rows are null. The dense union
	// only references [0,3) of a four-row child, so the range is not the whole
	// child and exercises the range comparison rather than the full shortcut.
	childData := array.NewData(arrow.PrimitiveTypes.Int32, 4,
		[]*memory.Buffer{memory.NewBufferBytes([]byte{0x00}), nil}, nil, 4, 0)
	child := array.MakeFromData(childData)
	childData.Release()
	defer child.Release()

	ids := newUnionRegressionInt8(t, mem, []int8{0, 0, 0})
	defer ids.Release()
	offs := newUnionRegressionInt32Offsets(t, mem, []int32{0, 1, 2})
	defer offs.Release()
	left, err := array.NewDenseUnionFromArrays(ids, offs, []arrow.Array{child})
	require.NoError(t, err)
	defer left.Release()
	right, err := array.NewDenseUnionFromArrays(ids, offs, []arrow.Array{child})
	require.NoError(t, err)
	defer right.Release()

	require.True(t, array.Equal(left, right))
	require.True(t, array.ApproxEqual(left, right))
}

func TestUnionEqualSlicedTypeCodeTails(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	ids := newUnionRegressionInt8(t, mem, []int8{2, 2, 5, 5, 5})
	defer ids.Release()
	ints := newUnionRegressionInt32(t, mem, []int32{10, 20, 30, 40, 50}, nil)
	defer ints.Release()
	strs := newUnionRegressionString(t, mem, []string{"a", "b", "c", "d", "e"}, []bool{true, false, true, true, true})
	defer strs.Release()
	sparse, err := array.NewSparseUnionFromArraysWithFieldCodes(ids, []arrow.Array{strs, ints}, []string{"s", "i"}, []arrow.UnionTypeCode{2, 5})
	require.NoError(t, err)
	defer sparse.Release()
	sparseSlice := array.NewSlice(sparse, 2, 5)
	defer sparseSlice.Release()
	require.True(t, array.Equal(sparseSlice, sparseSlice))
	require.True(t, array.ApproxEqual(sparseSlice, sparseSlice))

	offsets := newUnionRegressionInt32Offsets(t, mem, []int32{0, 1, 0, 1, 2})
	defer offsets.Release()
	dense, err := array.NewDenseUnionFromArraysWithFieldCodes(ids, offsets, []arrow.Array{strs, ints}, []string{"s", "i"}, []arrow.UnionTypeCode{2, 5})
	require.NoError(t, err)
	defer dense.Release()
	denseSlice := array.NewSlice(dense, 1, 5)
	defer denseSlice.Release()
	require.True(t, array.Equal(denseSlice, denseSlice))
	require.True(t, array.ApproxEqual(denseSlice, denseSlice))
	// Slices with different offsets and identical logical values must match.
	other := array.NewSlice(dense, 0, 4)
	defer other.Release()
	require.False(t, array.Equal(denseSlice, other))
}

func TestSparseUnionEqualWideActivePositions(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const width = 12
	codes := make([]int8, 3*width)
	for i := range codes {
		codes[i] = int8(i % width)
	}
	ids := newUnionRegressionInt8(t, mem, codes)
	defer ids.Release()

	build := func(changeLast bool, inactive int32) *array.SparseUnion {
		children := make([]arrow.Array, width)
		for id := range children {
			values := make([]int32, len(codes))
			for i, code := range codes {
				if int(code) == id {
					values[i] = int32(i)
				} else {
					values[i] = inactive
				}
			}
			if changeLast && id == width-1 {
				values[len(values)-1]++
			}
			children[id] = newUnionRegressionInt32(t, mem, values, nil)
			defer children[id].Release()
		}
		u, err := array.NewSparseUnionFromArrays(ids, children)
		require.NoError(t, err)
		return u
	}
	left := build(false, -1)
	defer left.Release()
	right := build(false, -2)
	defer right.Release()
	changed := build(true, -2)
	defer changed.Release()
	require.True(t, array.Equal(left, right))
	require.True(t, array.ApproxEqual(left, right))
	require.False(t, array.Equal(left, changed))
	require.False(t, array.ApproxEqual(left, changed))
}

func TestUnionEqualDenseCoalescedMalformedPartialValidity(t *testing.T) {
	const rows = 16
	mem := memory.NewGoAllocator()
	makePartial := func(vals []int32) arrow.Array {
		vb := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(vals))
		defer vb.Release()
		bb := memory.NewBufferBytes([]byte{0b10101010})
		defer bb.Release()
		d := array.NewData(arrow.PrimitiveTypes.Int32, len(vals), []*memory.Buffer{bb, vb}, nil, 0, 0)
		defer d.Release()
		return array.NewInt32Data(d)
	}
	leftChild := makePartial([]int32{0, 1, 0, 2, 0, 3, 0, 4})
	defer leftChild.Release()
	rightChild := makePartial([]int32{9, 1, 9, 2, 9, 3, 9, 4})
	defer rightChild.Release()
	otherLeft := newUnionRegressionInt32(t, mem, []int32{7, 7, 7, 7, 7, 7, 7, 7}, nil)
	defer otherLeft.Release()
	otherRight := newUnionRegressionInt32(t, mem, []int32{7, 7, 7, 7, 7, 7, 7, 7}, nil)
	defer otherRight.Release()

	ids := make([]int8, rows)
	offsets := make([]int32, rows)
	var next [2]int32
	for i := range rows {
		c := (i / 2) % 2
		ids[i] = int8(c)
		offsets[i] = next[c]
		next[c]++
	}
	idsArr := newUnionRegressionInt8(t, mem, ids)
	defer idsArr.Release()
	offsetsArr := newUnionRegressionInt32Offsets(t, mem, offsets)
	defer offsetsArr.Release()
	left, err := array.NewDenseUnionFromArrays(idsArr, offsetsArr, []arrow.Array{leftChild, otherLeft})
	require.NoError(t, err)
	defer left.Release()
	right, err := array.NewDenseUnionFromArrays(idsArr, offsetsArr, []arrow.Array{rightChild, otherRight})
	require.NoError(t, err)
	defer right.Release()

	// The malformed zero-null-count bitmap makes per-run comparisons skip
	// invalid slots; coalescing runs must not change that behavior.
	require.True(t, array.Equal(left, right))
	require.True(t, array.ApproxEqual(left, right))
}
