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
	require.Zero(t, empty.Len())
}

func TestBufferBuilderFinishNoShrink(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	b := internal.NewBufferBuilder[int32](mem)
	defer b.Release()

	fresh := b.FinishNoShrink()
	defer fresh.Release()
	require.Zero(t, fresh.Len())
	require.Zero(t, fresh.Cap())
	require.Nil(t, fresh.Bytes())

	b.Reserve(256)
	b.UnsafeAppend(7)
	first := b.FinishNoShrink()
	defer first.Release()
	require.Equal(t, 4, first.Len())
	require.Equal(t, 1024, first.Cap())
	require.Equal(t, []int32{7}, arrow.GetData[int32](first.Bytes()))
	require.Zero(t, b.Len())
	require.Zero(t, b.Cap())

	b.Reserve(128)
	empty := b.FinishNoShrink()
	defer empty.Release()
	require.Equal(t, 512, empty.Len())
	require.Equal(t, 512, empty.Cap())
	require.NotNil(t, empty.Bytes())
	require.Zero(t, b.Len())
	require.Zero(t, b.Cap())
	require.Equal(t, []int32{7}, arrow.GetData[int32](first.Bytes()))

	b.Reserve(256)
	b.UnsafeAppend(17)
	shrunk := b.Finish()
	defer shrunk.Release()
	require.Equal(t, 4, shrunk.Len())
	require.Equal(t, 64, shrunk.Cap())
	require.Equal(t, []int32{17}, arrow.GetData[int32](shrunk.Bytes()))
	require.Equal(t, []int32{7}, arrow.GetData[int32](first.Bytes()))
	require.Zero(t, b.Len())
	require.Zero(t, b.Cap())

	b.Reserve(128)
	defaultEmpty := b.Finish()
	defer defaultEmpty.Release()
	require.Zero(t, defaultEmpty.Len())
	require.Zero(t, defaultEmpty.Cap())
	require.Zero(t, b.Len())
	require.Zero(t, b.Cap())
}
