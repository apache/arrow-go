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

package compute

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func TestIterateExecSpansSingleSpan(t *testing.T) {
	const length = 16

	builder := array.NewInt32Builder(memory.DefaultAllocator)
	builder.AppendValues(make([]int32, length+2), nil)
	full := builder.NewInt32Array()
	builder.Release()
	input := array.NewSlice(full, 1, length+1)
	full.Release()
	defer input.Release()

	batch := &ExecBatch{
		Values: []Datum{
			&ArrayDatum{Value: input.Data()},
			NewDatum(int32(5)),
		},
		Len: int64(input.Len()),
	}

	allScalars, iter, err := iterateExecSpans(batch, DefaultMaxChunkSize, true)
	require.NoError(t, err)
	require.False(t, allScalars)

	span, pos, ok := iter()
	require.True(t, ok)
	require.EqualValues(t, length, span.Len)
	require.EqualValues(t, length, pos)
	require.EqualValues(t, input.Data().Offset(), span.Values[0].Array.Offset)
	require.EqualValues(t, input.Len(), span.Values[0].Array.Len)
	require.True(t, span.Values[1].IsScalar())

	_, pos, ok = iter()
	require.False(t, ok)
	require.EqualValues(t, length, pos)
}

func TestIterateExecSpansPromotesAllScalars(t *testing.T) {
	batch := &ExecBatch{
		Values: []Datum{NewDatum(int32(1)), NewDatum(int32(2))},
		Len:    1,
	}

	allScalars, iter, err := iterateExecSpans(batch, DefaultMaxChunkSize, true)
	require.NoError(t, err)
	require.True(t, allScalars)

	span, pos, ok := iter()
	require.True(t, ok)
	require.EqualValues(t, 1, span.Len)
	require.EqualValues(t, 1, pos)
	require.True(t, span.Values[0].IsArray())
	require.True(t, span.Values[1].IsArray())

	_, pos, ok = iter()
	require.False(t, ok)
	require.EqualValues(t, 1, pos)
}

func TestVectorExecutorErrorReleasesBuffers(t *testing.T) {
	boom := errors.New("boom")

	t.Run("chunkwise_later_chunk_error_releases_accumulated_results", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		b := array.NewInt32Builder(mem)
		b.AppendValues([]int32{1, 2}, nil)
		c1 := b.NewArray()
		defer c1.Release()
		b.AppendValues([]int32{3, 4}, nil)
		c2 := b.NewArray()
		defer c2.Release()
		b.Release()

		chkd := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{c1, c2})
		defer chkd.Release()

		calls := 0
		k := exec.NewVectorKernel(
			[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Int32)},
			exec.NewOutputType(arrow.PrimitiveTypes.Int32),
			func(_ *exec.KernelCtx, _ *exec.ExecSpan, _ *exec.ExecResult) error {
				calls++
				if calls == 2 {
					return boom
				}
				return nil
			},
			nil,
		)
		k.MemAlloc = exec.MemPrealloc
		k.NullHandling = exec.NullComputedPrealloc
		k.Finalize = func(_ *exec.KernelCtx, res []*exec.ArraySpan) ([]*exec.ArraySpan, error) {
			return res, nil
		}

		ctx := WithAllocator(context.Background(), mem)
		kctx := &exec.KernelCtx{Ctx: ctx, Kernel: &k}
		ve := &vectorExecutor{}
		require.NoError(t, ve.Init(kctx, exec.KernelInitArgs{Kernel: &k, Inputs: []arrow.DataType{arrow.PrimitiveTypes.Int32}}))
		defer ve.Clear()

		out := make(chan Datum, 4)
		err := ve.Execute(ctx, &ExecBatch{Values: []Datum{&ChunkedDatum{Value: chkd}}, Len: int64(chkd.Len())}, out)
		require.ErrorIs(t, err, boom)
	})

	t.Run("exec_chunked_error_releases_preallocated_output", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		b := array.NewInt32Builder(mem)
		b.AppendValues([]int32{1, 2}, nil)
		c1 := b.NewArray()
		defer c1.Release()
		b.Release()

		chkd := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{c1})
		defer chkd.Release()

		k := exec.NewVectorKernel(
			[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Int32)},
			exec.NewOutputType(arrow.PrimitiveTypes.Int32),
			nil,
			nil,
		)
		k.CanExecuteChunkWise = false
		k.MemAlloc = exec.MemPrealloc
		k.NullHandling = exec.NullComputedPrealloc
		k.ExecChunked = func(_ *exec.KernelCtx, _ []*arrow.Chunked, _ *exec.ExecResult) ([]*exec.ExecResult, error) {
			return nil, boom
		}

		ctx := WithAllocator(context.Background(), mem)
		kctx := &exec.KernelCtx{Ctx: ctx, Kernel: &k}
		ve := &vectorExecutor{}
		require.NoError(t, ve.Init(kctx, exec.KernelInitArgs{Kernel: &k, Inputs: []arrow.DataType{arrow.PrimitiveTypes.Int32}}))
		defer ve.Clear()

		out := make(chan Datum, 4)
		err := ve.Execute(ctx, &ExecBatch{Values: []Datum{&ChunkedDatum{Value: chkd}}, Len: int64(chkd.Len())}, out)
		require.ErrorIs(t, err, boom)
	})

	t.Run("finalize_error_releases_accumulated_results", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		b := array.NewInt32Builder(mem)
		b.AppendValues([]int32{1, 2}, nil)
		c1 := b.NewArray()
		defer c1.Release()
		b.AppendValues([]int32{3, 4}, nil)
		c2 := b.NewArray()
		defer c2.Release()
		b.Release()

		chkd := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{c1, c2})
		defer chkd.Release()

		k := exec.NewVectorKernel(
			[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Int32)},
			exec.NewOutputType(arrow.PrimitiveTypes.Int32),
			func(_ *exec.KernelCtx, _ *exec.ExecSpan, _ *exec.ExecResult) error {
				return nil
			},
			nil,
		)
		k.MemAlloc = exec.MemPrealloc
		k.NullHandling = exec.NullComputedPrealloc
		k.Finalize = func(kctx *exec.KernelCtx, _ []*exec.ArraySpan) ([]*exec.ArraySpan, error) {
			partial := &exec.ArraySpan{Type: arrow.PrimitiveTypes.Int32, Len: 1}
			buf := memory.NewResizableBuffer(exec.GetAllocator(kctx.Ctx))
			buf.Resize(4)
			partial.Buffers[1].WrapBuffer(buf)
			return []*exec.ArraySpan{partial, nil}, boom
		}

		ctx := WithAllocator(context.Background(), mem)
		kctx := &exec.KernelCtx{Ctx: ctx, Kernel: &k}
		ve := &vectorExecutor{}
		require.NoError(t, ve.Init(kctx, exec.KernelInitArgs{Kernel: &k, Inputs: []arrow.DataType{arrow.PrimitiveTypes.Int32}}))
		defer ve.Clear()

		out := make(chan Datum, 4)
		err := ve.Execute(ctx, &ExecBatch{Values: []Datum{&ChunkedDatum{Value: chkd}}, Len: int64(chkd.Len())}, out)
		require.ErrorIs(t, err, boom)
	})

	t.Run("exec_chunked_error_releases_partial_results_with_nil_slot", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		b := array.NewInt32Builder(mem)
		b.AppendValues([]int32{1, 2}, nil)
		c1 := b.NewArray()
		defer c1.Release()
		b.Release()

		chkd := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{c1})
		defer chkd.Release()

		k := exec.NewVectorKernel(
			[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Int32)},
			exec.NewOutputType(arrow.PrimitiveTypes.Int32),
			nil,
			nil,
		)
		k.CanExecuteChunkWise = false
		k.MemAlloc = exec.MemPrealloc
		k.NullHandling = exec.NullComputedPrealloc
		k.ExecChunked = func(_ *exec.KernelCtx, _ []*arrow.Chunked, _ *exec.ExecResult) ([]*exec.ExecResult, error) {
			buf := memory.NewResizableBuffer(mem)
			buf.Resize(8)
			partial := &exec.ArraySpan{
				Type: arrow.PrimitiveTypes.Int32,
				Len:  2,
			}
			partial.Buffers[1].WrapBuffer(buf)
			return []*exec.ExecResult{partial, nil}, boom
		}

		ctx := WithAllocator(context.Background(), mem)
		kctx := &exec.KernelCtx{Ctx: ctx, Kernel: &k}
		ve := &vectorExecutor{}
		require.NoError(t, ve.Init(kctx, exec.KernelInitArgs{Kernel: &k, Inputs: []arrow.DataType{arrow.PrimitiveTypes.Int32}}))
		defer ve.Clear()

		out := make(chan Datum, 4)
		err := ve.Execute(ctx, &ExecBatch{Values: []Datum{&ChunkedDatum{Value: chkd}}, Len: int64(chkd.Len())}, out)
		require.ErrorIs(t, err, boom)
	})

	t.Run("exec_chunked_independent_results_releases_unused_output", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		b := array.NewInt32Builder(mem)
		b.AppendValues([]int32{1, 2}, nil)
		c1 := b.NewArray()
		defer c1.Release()
		b.Release()

		chkd := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{c1})
		defer chkd.Release()

		k := exec.NewVectorKernel(
			[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Int32)},
			exec.NewOutputType(arrow.PrimitiveTypes.Int32),
			nil,
			nil,
		)
		k.CanExecuteChunkWise = false
		k.MemAlloc = exec.MemPrealloc
		k.NullHandling = exec.NullComputedPrealloc
		k.ExecChunked = func(_ *exec.KernelCtx, _ []*arrow.Chunked, _ *exec.ExecResult) ([]*exec.ExecResult, error) {
			buf := memory.NewResizableBuffer(mem)
			buf.Resize(8)
			indep := &exec.ArraySpan{Type: arrow.PrimitiveTypes.Int32, Len: 2}
			indep.Buffers[1].WrapBuffer(buf)
			return []*exec.ExecResult{indep}, nil
		}

		ctx := WithAllocator(context.Background(), mem)
		kctx := &exec.KernelCtx{Ctx: ctx, Kernel: &k}
		ve := &vectorExecutor{}
		require.NoError(t, ve.Init(kctx, exec.KernelInitArgs{Kernel: &k, Inputs: []arrow.DataType{arrow.PrimitiveTypes.Int32}}))
		defer ve.Clear()

		out := make(chan Datum, 4)
		require.NoError(t, ve.Execute(ctx, &ExecBatch{Values: []Datum{&ChunkedDatum{Value: chkd}}, Len: int64(chkd.Len())}, out))
		close(out)
		for d := range out {
			d.Release()
		}
	})
}
