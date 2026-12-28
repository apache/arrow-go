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

package internal_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/internal"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestBufferBuilderOwnership(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	b := internal.NewBufferBuilder[int64](mem)
	defer b.Release()

	b.Reserve(512)
	capacity := b.Cap()
	b.UnsafeAppend(7)
	b.UnsafeAppendRepeated(9, 15)
	b.Truncate(2)
	require.Equal(t, capacity, b.Cap())
	b.AppendSlice([]int64{11, 13})

	first := b.Finish()
	defer first.Release()
	require.Less(t, first.Cap(), capacity*8, "do not retain the whole reservation in a small result")
	require.Zero(t, b.Len())
	require.Zero(t, b.Cap())
	b.AppendSlice([]int64{17})
	second := b.Finish()
	defer second.Release()

	require.Equal(t, []int64{7, 9, 11, 13}, arrow.GetData[int64](first.Bytes()))
	require.Equal(t, []int64{17}, arrow.GetData[int64](second.Bytes()))
	empty := b.Finish()
	defer empty.Release()
	require.Empty(t, empty.Bytes())
	require.NotNil(t, empty.Bytes())
}

func TestBufferBuilderRepeatedBytes(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	b := internal.NewBufferBuilder[int8](mem)
	defer b.Release()
	b.UnsafeAppendRepeated(-1, 0)
	b.Reserve(257)
	b.UnsafeAppend(3)
	b.UnsafeAppendRepeated(-17, 256)
	out := b.Finish()
	defer out.Release()
	want := make([]byte, 257)
	want[0] = 3
	for i := 1; i < len(want); i++ {
		want[i] = 239
	}
	require.Equal(t, want, out.Bytes())
	b.Reserve(128)
	empty := b.Finish()
	defer empty.Release()
	require.NotNil(t, empty.Bytes())
	require.Empty(t, empty.Bytes())
	require.Zero(t, b.Cap())
}
