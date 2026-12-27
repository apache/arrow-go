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
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/compute/internal/kernels"
	"github.com/apache/arrow-go/v18/arrow/scalar"
)

var (
	cumulativeSumDoc = FunctionDoc{
		Summary: "Compute the cumulative sum of numeric input",
		Description: `Return the cumulative sum of the input array. Integer values
wrap on overflow; nulls stop the remaining output unless SkipNulls is enabled.
A nil Start uses zero. For chunked input, accumulation continues across all
chunks and the result is returned as a chunked array.`,
		ArgNames:    []string{"values"},
		OptionsType: "CumulativeOptions",
	}
	cumulativeSumCheckedDoc = FunctionDoc{
		Summary: "Compute cumulative sum of numeric input with overflow checking",
		Description: `Return the cumulative sum of the input array and report
integer overflow. Null handling and Start follow CumulativeOptions. For
chunked input, accumulation continues across all chunks and the result is
returned as a chunked array.`,
		ArgNames:    []string{"values"},
		OptionsType: "CumulativeOptions",
	}
	cumulativeProdDoc = FunctionDoc{
		Summary: "Compute the cumulative product of numeric input",
		Description: `Return the cumulative product of the input array. Integer
values wrap on overflow; nulls stop the remaining output unless SkipNulls is
enabled. A nil Start uses one. For chunked input, accumulation continues
across all chunks and the result is returned as a chunked array.`,
		ArgNames:    []string{"values"},
		OptionsType: "CumulativeOptions",
	}
	cumulativeProdCheckedDoc = FunctionDoc{
		Summary: "Compute cumulative product of numeric input with overflow checking",
		Description: `Return the cumulative product of the input array and report
integer overflow. Null handling and Start follow CumulativeOptions. For
chunked input, accumulation continues across all chunks and the result is
returned as a chunked array.`,
		ArgNames:    []string{"values"},
		OptionsType: "CumulativeOptions",
	}
	cumulativeMaxDoc = FunctionDoc{
		Summary: "Compute the cumulative maximum of numeric input",
		Description: `Return the cumulative maximum of the input array. NaN values
are ignored; nulls stop the remaining output unless SkipNulls is enabled.
A nil Start uses the lowest value of the input type, which is negative
infinity for floating-point types. For chunked input, accumulation continues
across all chunks and the result is returned as a chunked array.`,
		ArgNames:    []string{"values"},
		OptionsType: "CumulativeOptions",
	}
	cumulativeMinDoc = FunctionDoc{
		Summary: "Compute the cumulative minimum of numeric input",
		Description: `Return the cumulative minimum of the input array. NaN values
are ignored; nulls stop the remaining output unless SkipNulls is enabled.
A nil Start uses the highest value of the input type, which is positive
infinity for floating-point types. For chunked input, accumulation continues
across all chunks and the result is returned as a chunked array.`,
		ArgNames:    []string{"values"},
		OptionsType: "CumulativeOptions",
	}
)

type CumulativeOptions = kernels.CumulativeOptions

func safeCastScalar(ctx *exec.KernelCtx, start scalar.Scalar, typ arrow.DataType) (scalar.Scalar, error) {
	input := NewDatumWithoutOwning(start)
	result, err := CastDatum(ctx.Ctx, input, SafeCastOptions(typ))
	if err != nil {
		return nil, err
	}

	casted, ok := result.(*ScalarDatum)
	if !ok {
		result.Release()
		return nil, fmt.Errorf("%w: safe cast of cumulative start value returned %T", arrow.ErrInvalid, result)
	}

	value := casted.Value
	casted.Value = nil
	result.Release()
	return value, nil
}

func RegisterVectorCumulative(reg FunctionRegistry) {
	for _, f := range []struct {
		name string
		op   kernels.CumulativeOp
		doc  FunctionDoc
	}{
		{"cumulative_sum", kernels.CumulativeSum, cumulativeSumDoc},
		{"cumulative_sum_checked", kernels.CumulativeSumChecked, cumulativeSumCheckedDoc},
		{"cumulative_prod", kernels.CumulativeProd, cumulativeProdDoc},
		{"cumulative_prod_checked", kernels.CumulativeProdChecked, cumulativeProdCheckedDoc},
		{"cumulative_max", kernels.CumulativeMax, cumulativeMaxDoc},
		{"cumulative_min", kernels.CumulativeMin, cumulativeMinDoc},
	} {
		fn := NewVectorFunction(f.name, Unary(), f.doc)
		fn.SetDefaultOptions(&CumulativeOptions{})
		for _, k := range kernels.GetVectorCumulativeKernels(f.op, safeCastScalar) {
			if err := fn.AddKernel(k); err != nil {
				panic(err)
			}
		}
		reg.AddFunction(fn, false)
	}
}

func CumulativeSum(ctx context.Context, opts CumulativeOptions, values Datum) (Datum, error) {
	return CallFunction(ctx, "cumulative_sum", &opts, values)
}

func CumulativeSumChecked(ctx context.Context, opts CumulativeOptions, values Datum) (Datum, error) {
	return CallFunction(ctx, "cumulative_sum_checked", &opts, values)
}

// CumulativeProd computes the running product of values. Integers wrap on overflow.
func CumulativeProd(ctx context.Context, opts CumulativeOptions, values Datum) (Datum, error) {
	return CallFunction(ctx, "cumulative_prod", &opts, values)
}

// CumulativeProdChecked is like CumulativeProd but returns an error on integer overflow.
func CumulativeProdChecked(ctx context.Context, opts CumulativeOptions, values Datum) (Datum, error) {
	return CallFunction(ctx, "cumulative_prod_checked", &opts, values)
}

// CumulativeMax computes the running maximum of values, ignoring NaN.
func CumulativeMax(ctx context.Context, opts CumulativeOptions, values Datum) (Datum, error) {
	return CallFunction(ctx, "cumulative_max", &opts, values)
}

// CumulativeMin computes the running minimum of values, ignoring NaN.
func CumulativeMin(ctx context.Context, opts CumulativeOptions, values Datum) (Datum, error) {
	return CallFunction(ctx, "cumulative_min", &opts, values)
}
