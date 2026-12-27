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

package kernels

import (
	"fmt"
	"math"
	"reflect"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/scalar"
)

// CumulativeOp identifies a cumulative operation.
type CumulativeOp int8

const (
	CumulativeSum CumulativeOp = iota
	CumulativeSumChecked
	CumulativeProd
	CumulativeProdChecked
	CumulativeMax
	CumulativeMin
)

// CumulativeOptions controls cumulative operations.
type CumulativeOptions struct {
	// Start is the initial value. A nil value uses the identity of the
	// operation: 0 for sums, 1 for products, and for the maximum (minimum) the
	// lowest (highest) value of the input type, which is an infinity for
	// floating-point types. A non-nil null scalar is invalid.
	Start scalar.Scalar `compute:"start"`
	// SkipNulls controls whether a null input stops the cumulative operation.
	// Null positions are still null in the output when this is true.
	SkipNulls bool `compute:"skip_nulls"`
}

func (CumulativeOptions) TypeName() string { return "CumulativeOptions" }

func (opts CumulativeOptions) Release() {
	if isNilScalar(opts.Start) {
		return
	}

	if releasable, ok := opts.Start.(interface{ Release() }); ok {
		releasable.Release()
	}
}

type cumulativeState[T arrow.NumericType] struct {
	current         T
	skipNulls       bool
	encounteredNull bool
	// combine folds an input value into the current value. It is nil for
	// cumulative_sum, which has its own loops to avoid a call per value.
	combine cumulativeCombineFn[T]
}

type cumulativeCombineFn[T arrow.NumericType] func(current, value T) (T, error)

type ScalarCastFn func(*exec.KernelCtx, scalar.Scalar, arrow.DataType) (scalar.Scalar, error)

func isNilScalar(value scalar.Scalar) bool {
	if value == nil {
		return true
	}

	reflected := reflect.ValueOf(value)
	return reflected.Kind() == reflect.Ptr && reflected.IsNil()
}

func safeNumericCastScalar(ctx *exec.KernelCtx, cast ScalarCastFn, start scalar.Scalar, typ arrow.DataType) (scalar.Scalar, error) {
	targetID := typ.ID()
	if !arrow.IsInteger(targetID) && !arrow.IsFloating(targetID) {
		return nil, fmt.Errorf("%w: cumulative input type must be numeric, got %s", arrow.ErrType, typ)
	}
	if arrow.TypeEqual(start.DataType(), typ) {
		return start, nil
	}

	if cast == nil {
		return nil, fmt.Errorf("%w: cumulative start value caster is not configured", arrow.ErrInvalid)
	}

	casted, err := cast(ctx, start, typ)
	if err != nil {
		return nil, fmt.Errorf("%w: cannot cast cumulative start value to %s: %v", arrow.ErrInvalid, typ, err)
	}
	return casted, nil
}

func cumulativeStartValue[T arrow.NumericType](ctx *exec.KernelCtx, cast ScalarCastFn, start scalar.Scalar, typ arrow.DataType, identity T) (T, error) {
	if isNilScalar(start) {
		return identity, nil
	}
	if !start.IsValid() {
		return identity, fmt.Errorf("%w: cumulative start value must be valid", arrow.ErrInvalid)
	}

	casted, err := safeNumericCastScalar(ctx, cast, start, typ)
	if err != nil {
		return identity, err
	}
	if releasable, ok := casted.(scalar.Releasable); ok {
		defer releasable.Release()
	}

	primitive, ok := casted.(scalar.PrimitiveScalar)
	if !ok {
		return identity, fmt.Errorf("%w: cumulative start value is not primitive", arrow.ErrInvalid)
	}

	span := &exec.ArraySpan{Type: typ, Len: 1}
	span.Buffers[1].Buf = primitive.Data()
	return exec.GetSpanValues[T](span, 1)[0], nil
}

func initCumulative[T arrow.NumericType](identity T, combine cumulativeCombineFn[T], cast ScalarCastFn) exec.KernelInitFn {
	return func(ctx *exec.KernelCtx, args exec.KernelInitArgs) (exec.KernelState, error) {
		opts := CumulativeOptions{}
		switch value := args.Options.(type) {
		case nil:
		case CumulativeOptions:
			opts = value
		case *CumulativeOptions:
			if value != nil {
				opts = *value
			}
		default:
			return nil, fmt.Errorf("%w: attempted to initialize cumulative function from invalid function options", arrow.ErrInvalid)
		}

		start, err := cumulativeStartValue(ctx, cast, opts.Start, args.Inputs[0], identity)
		if err != nil {
			return nil, err
		}

		return &cumulativeState[T]{
			current:   start,
			skipNulls: opts.SkipNulls,
			combine:   combine,
		}, nil
	}
}

func addWithOverflow[T arrow.IntType | arrow.UintType](current, value T) (T, error) {
	// Integers wrap, so without overflow the sum is smaller than current exactly
	// when value is negative.
	sum := current + value
	if (sum < current) != (value < 0) {
		return 0, errOverflow
	}
	return sum, nil
}

func addNoError[T arrow.NumericType](current, value T) (T, error) {
	return current + value, nil
}

func mulNoError[T arrow.NumericType](current, value T) (T, error) {
	return current * value, nil
}

// cumulativeMax and cumulativeMin ignore NaN values and replace a NaN current
// value. On a tie they return value, so that signed zeros match Arrow C++.
func cumulativeMax[T arrow.NumericType](current, value T) (T, error) {
	if value < current || math.IsNaN(float64(value)) {
		return current, nil
	}
	return value, nil
}

func cumulativeMin[T arrow.NumericType](current, value T) (T, error) {
	if value > current || math.IsNaN(float64(value)) {
		return current, nil
	}
	return value, nil
}

func prepareCumulativeOutput[T arrow.NumericType](ctx *exec.KernelCtx, out *exec.ExecResult, needsValidity bool) {
	if out.Len == 0 {
		return
	}

	data := ctx.Allocate(int(out.Len) * arrow.GetDataType[T]().(arrow.FixedWidthDataType).Bytes())
	out.Buffers[1].WrapBuffer(data)

	if needsValidity {
		validity := ctx.AllocateBitmap(out.Len)
		validityBytes := validity.Bytes()
		for i := range validityBytes {
			validityBytes[i] = 0xFF
		}
		out.Buffers[0].WrapBuffer(validity)
	}
}

func cumulativeSumNoNulls[T arrow.NumericType](state *cumulativeState[T], inputs []*exec.ArraySpan, values []T) {
	var outputOffset int64
	current := state.current
	for _, input := range inputs {
		inputValues := exec.GetSpanValues[T](input, 1)
		for i := int64(0); i < input.Len; i++ {
			current += inputValues[i]
			values[outputOffset+i] = current
		}
		outputOffset += input.Len
	}
	state.current = current
}

func cumulativeNoNulls[T arrow.NumericType](state *cumulativeState[T], inputs []*exec.ArraySpan, values []T) error {
	var outputOffset int64
	current := state.current
	for _, input := range inputs {
		inputValues := exec.GetSpanValues[T](input, 1)
		for i := int64(0); i < input.Len; i++ {
			var err error
			current, err = state.combine(current, inputValues[i])
			if err != nil {
				return err
			}
			values[outputOffset+i] = current
		}
		outputOffset += input.Len
	}
	state.current = current
	return nil
}

func cumulativeSumWithNulls[T arrow.NumericType](state *cumulativeState[T], inputs []*exec.ArraySpan, values []T, validity []byte) int64 {
	var (
		nulls        int64
		outputOffset int64
	)
	current := state.current
	for _, input := range inputs {
		inputValues := exec.GetSpanValues[T](input, 1)
		for i := int64(0); i < input.Len; i++ {
			valid := len(input.Buffers[0].Buf) == 0 || bitutil.BitIsSet(input.Buffers[0].Buf, int(input.Offset+i))
			outputIndex := outputOffset + i
			if !valid || state.encounteredNull {
				bitutil.ClearBit(validity, int(outputIndex))
				nulls++
				if !valid && !state.skipNulls {
					state.encounteredNull = true
				}
				continue
			}

			current += inputValues[i]
			values[outputIndex] = current
		}
		outputOffset += input.Len
	}
	state.current = current
	return nulls
}

func cumulativeWithNulls[T arrow.NumericType](state *cumulativeState[T], inputs []*exec.ArraySpan, values []T, validity []byte) (int64, error) {
	var (
		nulls        int64
		outputOffset int64
	)
	current := state.current
	for _, input := range inputs {
		inputValues := exec.GetSpanValues[T](input, 1)
		for i := int64(0); i < input.Len; i++ {
			valid := len(input.Buffers[0].Buf) == 0 || bitutil.BitIsSet(input.Buffers[0].Buf, int(input.Offset+i))
			outputIndex := outputOffset + i
			if !valid || state.encounteredNull {
				bitutil.ClearBit(validity, int(outputIndex))
				nulls++
				if !valid && !state.skipNulls {
					state.encounteredNull = true
				}
				continue
			}

			var err error
			current, err = state.combine(current, inputValues[i])
			if err != nil {
				return nulls, err
			}
			values[outputIndex] = current
		}
		outputOffset += input.Len
	}
	state.current = current
	return nulls, nil
}

func cumulativeSpans[T arrow.NumericType](ctx *exec.KernelCtx, state *cumulativeState[T], inputs []*exec.ArraySpan, out *exec.ExecResult, needsValidity bool) error {
	prepareCumulativeOutput[T](ctx, out, needsValidity)
	values := exec.GetSpanValues[T](out, 1)

	if !needsValidity && !state.encounteredNull {
		if state.combine != nil {
			if err := cumulativeNoNulls(state, inputs, values); err != nil {
				out.Release()
				return err
			}
		} else {
			cumulativeSumNoNulls(state, inputs, values)
		}
		return nil
	}

	var (
		nulls int64
		err   error
	)
	if state.combine != nil {
		nulls, err = cumulativeWithNulls(state, inputs, values, out.Buffers[0].Buf)
	} else {
		nulls = cumulativeSumWithNulls(state, inputs, values, out.Buffers[0].Buf)
	}
	if err != nil {
		out.Release()
		return err
	}
	out.Nulls = nulls
	return nil
}

func cumulativeExec[T arrow.NumericType](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	state := ctx.State.(*cumulativeState[T])
	input := &batch.Values[0].Array

	out.Len = input.Len
	if input.Len == 0 {
		return nil
	}

	return cumulativeSpans(ctx, state, []*exec.ArraySpan{input}, out, state.encounteredNull || input.MayHaveNulls())
}

func cumulativeExecChunked[T arrow.NumericType](ctx *exec.KernelCtx, batch []*arrow.Chunked, out *exec.ExecResult) ([]*exec.ExecResult, error) {
	state := ctx.State.(*cumulativeState[T])
	input := batch[0]
	out.Len = int64(input.Len())
	if out.Len == 0 {
		return []*exec.ExecResult{out}, nil
	}

	chunks := input.Chunks()
	spans := make([]exec.ArraySpan, len(chunks))
	inputs := make([]*exec.ArraySpan, len(chunks))
	needsValidity := state.encounteredNull || input.NullN() != 0
	for i, chunk := range chunks {
		spans[i].SetMembers(chunk.Data())
		inputs[i] = &spans[i]
		needsValidity = needsValidity || spans[i].MayHaveNulls()
	}

	if err := cumulativeSpans(ctx, state, inputs, out, needsValidity); err != nil {
		return nil, err
	}
	return []*exec.ExecResult{out}, nil
}

func newCumulativeKernel[T arrow.NumericType](typ arrow.DataType, identity T, combine cumulativeCombineFn[T], cast ScalarCastFn) exec.VectorKernel {
	kernel := exec.NewVectorKernel(
		[]exec.InputType{exec.NewExactInput(typ)},
		exec.NewOutputType(typ),
		cumulativeExec[T],
		initCumulative(identity, combine, cast))
	kernel.Parallelizable = false
	kernel.CanExecuteChunkWise = false
	kernel.ExecChunked = cumulativeExecChunked[T]
	return kernel
}

func cumulativeIntKernel[T arrow.IntType | arrow.UintType](typ arrow.DataType, op CumulativeOp, cast ScalarCastFn) exec.VectorKernel {
	switch op {
	case CumulativeSum:
		return newCumulativeKernel[T](typ, 0, nil, cast)
	case CumulativeSumChecked:
		return newCumulativeKernel(typ, 0, addWithOverflow[T], cast)
	case CumulativeProd:
		return newCumulativeKernel(typ, 1, mulNoError[T], cast)
	case CumulativeProdChecked:
		return newCumulativeKernel(typ, 1, mulWithOverflow[T], cast)
	case CumulativeMax:
		return newCumulativeKernel(typ, MinOf[T](), cumulativeMax[T], cast)
	case CumulativeMin:
		return newCumulativeKernel(typ, MaxOf[T](), cumulativeMin[T], cast)
	default:
		panic(fmt.Errorf("%w: unknown cumulative operation %d", arrow.ErrInvalid, op))
	}
}

func cumulativeFloatKernel[T float32 | float64](typ arrow.DataType, op CumulativeOp, cast ScalarCastFn) exec.VectorKernel {
	switch op {
	case CumulativeSum:
		return newCumulativeKernel[T](typ, 0, nil, cast)
	case CumulativeSumChecked:
		return newCumulativeKernel(typ, 0, addNoError[T], cast)
	case CumulativeProd, CumulativeProdChecked:
		return newCumulativeKernel(typ, 1, mulNoError[T], cast)
	case CumulativeMax:
		return newCumulativeKernel(typ, T(math.Inf(-1)), cumulativeMax[T], cast)
	case CumulativeMin:
		return newCumulativeKernel(typ, T(math.Inf(1)), cumulativeMin[T], cast)
	default:
		panic(fmt.Errorf("%w: unknown cumulative operation %d", arrow.ErrInvalid, op))
	}
}

func GetVectorCumulativeKernels(op CumulativeOp, cast ScalarCastFn) []exec.VectorKernel {
	return []exec.VectorKernel{
		cumulativeIntKernel[int8](arrow.PrimitiveTypes.Int8, op, cast),
		cumulativeIntKernel[int16](arrow.PrimitiveTypes.Int16, op, cast),
		cumulativeIntKernel[int32](arrow.PrimitiveTypes.Int32, op, cast),
		cumulativeIntKernel[int64](arrow.PrimitiveTypes.Int64, op, cast),
		cumulativeIntKernel[uint8](arrow.PrimitiveTypes.Uint8, op, cast),
		cumulativeIntKernel[uint16](arrow.PrimitiveTypes.Uint16, op, cast),
		cumulativeIntKernel[uint32](arrow.PrimitiveTypes.Uint32, op, cast),
		cumulativeIntKernel[uint64](arrow.PrimitiveTypes.Uint64, op, cast),
		cumulativeFloatKernel[float32](arrow.PrimitiveTypes.Float32, op, cast),
		cumulativeFloatKernel[float64](arrow.PrimitiveTypes.Float64, op, cast),
	}
}
