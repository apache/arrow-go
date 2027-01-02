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
	"math/big"
	"strconv"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	dec "github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/internal/debug"
	"github.com/apache/arrow-go/v18/arrow/internal/decimalstr"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	"golang.org/x/exp/constraints"
)

func CastIntToInt(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	opts := ctx.State.(CastOptions)
	if !opts.AllowIntOverflow {
		if err := intsCanFit(&batch.Values[0].Array, out.Type.ID()); err != nil {
			return err
		}
	}
	castNumberToNumberUnsafe(&batch.Values[0].Array, out)
	return nil
}

func CastFloatingToFloating(_ *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	castNumberToNumberUnsafe(&batch.Values[0].Array, out)
	return nil
}

func CastFloatingToInteger(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	opts := ctx.State.(CastOptions)
	castNumberToNumberUnsafe(&batch.Values[0].Array, out)
	if !opts.AllowFloatTruncate {
		return checkFloatToIntTrunc(&batch.Values[0].Array, out)
	}
	saturateFloatToInt(&batch.Values[0].Array, out)
	return nil
}

func CastIntegerToFloating(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	opts := ctx.State.(CastOptions)
	if !opts.AllowFloatTruncate {
		if err := checkIntToFloatTrunc(&batch.Values[0].Array, out.Type.ID()); err != nil {
			return err
		}
	}
	castNumberToNumberUnsafe(&batch.Values[0].Array, out)
	return nil
}

type decimal[T dec.Decimal128 | dec.Decimal256] interface {
	Less(T) bool
	Greater(T) bool
	LowBits() uint64
}

func decimalToIntImpl[InT dec.Decimal128 | dec.Decimal256, OutT arrow.IntType | arrow.UintType](allowOverflow bool, min, max InT, v decimal[InT], err *error) OutT {
	// min and max are the inclusive bounds of the output integer type, so a
	// value equal to max (e.g. math.MaxInt64) is in range. Use a strict
	// greater-than check rather than >= so the endpoints are not rejected.
	if !allowOverflow && (v.Less(min) || v.Greater(max)) {
		debug.Log("integer value out of bounds from decimal")
		*err = fmt.Errorf("%w: integer value out of bounds", arrow.ErrInvalid)
		return OutT(0)
	}
	return OutT(v.LowBits())
}

func CastDecimal256ToInteger[T arrow.IntType | arrow.UintType](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		opts       = ctx.State.(CastState)
		inputType  = batch.Values[0].Type().(*arrow.Decimal256Type)
		inScale    = inputType.Scale
		ex         exec.ArrayKernelExec
		minLowBits = uint64(MinOf[T]())
		minHiBits  int64
		max        = dec.Decimal256FromU64(uint64(MaxOf[T]()))
	)

	if MinOf[T]() < 0 {
		minHiBits = -1
	}
	min := dec.NewDecimal256(uint64(minHiBits), uint64(minHiBits), uint64(minHiBits), minLowBits)
	if opts.AllowDecimalTruncate {
		if inScale < 0 {
			ex = ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal256, err *error) T {
				v := val.IncreaseScaleBy(-inScale)
				return decimalToIntImpl[dec.Decimal256, T](opts.AllowIntOverflow, min, max, v, err)
			})
		} else {
			ex = ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal256, err *error) T {
				v := val.ReduceScaleBy(inScale, false)
				return decimalToIntImpl[dec.Decimal256, T](opts.AllowIntOverflow, min, max, v, err)
			})
		}
	} else {
		ex = ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal256, err *error) T {
			v, e := val.Rescale(inScale, 0)
			if e != nil {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
				return T(0)
			}
			return decimalToIntImpl[dec.Decimal256, T](opts.AllowIntOverflow, min, max, v, err)
		})
	}

	return ex(ctx, batch, out)
}

func CastDecimal128ToInteger[T arrow.IntType | arrow.UintType](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		opts       = ctx.State.(CastState)
		inputType  = batch.Values[0].Type().(*arrow.Decimal128Type)
		inScale    = inputType.Scale
		ex         exec.ArrayKernelExec
		minLowBits = uint64(MinOf[T]())
		minHiBits  int64
		max        = dec.Decimal128FromU64(uint64(MaxOf[T]()))
	)

	if MinOf[T]() < 0 {
		minHiBits = -1
	}
	min := dec.NewDecimal128(minHiBits, minLowBits)
	if opts.AllowDecimalTruncate {
		if inScale < 0 {
			ex = ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal128, err *error) T {
				v := val.IncreaseScaleBy(-inScale)
				return decimalToIntImpl[dec.Decimal128, T](opts.AllowIntOverflow, min, max, v, err)
			})
		} else {
			ex = ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal128, err *error) T {
				v := val.ReduceScaleBy(inScale, false)
				return decimalToIntImpl[dec.Decimal128, T](opts.AllowIntOverflow, min, max, v, err)
			})
		}
	} else {
		ex = ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal128, err *error) T {
			v, e := val.Rescale(inScale, 0)
			if e != nil {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
				return T(0)
			}
			return decimalToIntImpl[dec.Decimal128, T](opts.AllowIntOverflow, min, max, v, err)
		})
	}

	return ex(ctx, batch, out)
}

func integerToDecimal128[T arrow.IntType | arrow.UintType](inType arrow.Type, outScale int32) exec.ArrayKernelExec {
	var getDecimal func(v T) dec.Decimal128
	switch inType {
	case arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64:
		getDecimal = func(v T) dec.Decimal128 { return dec.Decimal128FromU64(uint64(v)) }
	default:
		getDecimal = func(v T) dec.Decimal128 { return dec.Decimal128FromI64(int64(v)) }
	}
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val T, err *error) dec.Decimal128 {
		out, e := getDecimal(val).Rescale(0, outScale)
		if e != nil {
			*err = e
		}
		return out
	})
}

func integerToDecimal256[T arrow.IntType | arrow.UintType](inType arrow.Type, outScale int32) exec.ArrayKernelExec {
	var getDecimal func(v T) dec.Decimal256
	switch inType {
	case arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64:
		getDecimal = func(v T) dec.Decimal256 { return dec.Decimal256FromU64(uint64(v)) }
	default:
		getDecimal = func(v T) dec.Decimal256 { return dec.Decimal256FromI64(int64(v)) }
	}
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val T, err *error) dec.Decimal256 {
		out, e := getDecimal(val).Rescale(0, outScale)
		if e != nil {
			*err = e
		}
		return out
	})
}

func CastIntegerToDecimal[OutT dec.Decimal128 | dec.Decimal256, Arg0 arrow.IntType | arrow.UintType](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		precision, scale int32
		executor         exec.ArrayKernelExec
	)
	switch dt := out.Type.(type) {
	case *arrow.Decimal128Type:
		precision = dt.Precision
		scale = dt.Scale
		executor = integerToDecimal128[Arg0](batch.Values[0].Array.Type.ID(), scale)
	case *arrow.Decimal256Type:
		precision = dt.Precision
		scale = dt.Scale
		executor = integerToDecimal256[Arg0](batch.Values[0].Array.Type.ID(), scale)
	}

	if scale < 0 {
		return fmt.Errorf("%w: scale must be non-negative", arrow.ErrInvalid)
	}

	minPrecision, err := MaxDecimalDigitsForInt(batch.Values[0].Type().ID())
	if err != nil {
		return err
	}

	minPrecision += scale
	if precision < minPrecision {
		return fmt.Errorf("%w: precision is not great enough for result. It should be at least %d",
			arrow.ErrInvalid, minPrecision)
	}

	return executor(ctx, batch, out)
}

func getCastIntToDecimal[T dec.Decimal128 | dec.Decimal256](inType arrow.Type) exec.ArrayKernelExec {
	switch inType {
	case arrow.UINT8:
		return CastIntegerToDecimal[T, uint8]
	case arrow.INT8:
		return CastIntegerToDecimal[T, int8]
	case arrow.UINT16:
		return CastIntegerToDecimal[T, uint16]
	case arrow.INT16:
		return CastIntegerToDecimal[T, int16]
	case arrow.UINT32:
		return CastIntegerToDecimal[T, uint32]
	case arrow.INT32:
		return CastIntegerToDecimal[T, int32]
	case arrow.UINT64:
		return CastIntegerToDecimal[T, uint64]
	case arrow.INT64:
		return CastIntegerToDecimal[T, int64]
	}
	debug.Assert(false, "invalid integer type")
	return nil
}

type decimalWork[T dec.DecimalTypes] interface {
	dec.DecimalTypes
	dec.Num[T]
}

func unsafeUpscaleDecimal[In, Out dec.DecimalTypes, Work decimalWork[Work]](
	by int32, widen func(In) Work, narrow func(Work) Out,
) exec.ArrayKernelExec {
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val In, err *error) Out {
		res, rescaleErr := widen(val).Rescale(0, by)
		if rescaleErr != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, rescaleErr)
			var zeroOut Out
			return zeroOut
		}
		return narrow(res)
	})
}

func unsafeDownscaleDecimal[In, Out dec.DecimalTypes, Work decimalWork[Work]](
	by int32, widen func(In) Work, narrow func(Work) Out,
) exec.ArrayKernelExec {
	if by > int32(dec.MaxPrecision[Work]()) {
		var zeroOut Out
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, _ In, _ *error) Out {
			return zeroOut
		})
	}
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val In, _ *error) Out {
		return narrow(widen(val).ReduceScaleBy(by, false))
	})
}

func identity[T any](v T) T { return v }

func dec256ToDec128(v dec.Decimal256) dec.Decimal128 {
	vals := v.Array()
	return dec.NewDecimal128(int64(vals[1]), vals[0])
}

func unsafeUpscaleDecimal256Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeUpscaleDecimal(by, func(v dec.Decimal32) dec.Decimal256 { return dec.Decimal256FromI64(int64(v)) }, identity[dec.Decimal256])
	case arrow.DECIMAL64:
		return unsafeUpscaleDecimal(by, func(v dec.Decimal64) dec.Decimal256 { return dec.Decimal256FromI64(int64(v)) }, identity[dec.Decimal256])
	case arrow.DECIMAL128:
		return unsafeUpscaleDecimal(by, dec.Decimal256FromDecimal128, identity[dec.Decimal256])
	}
	return unsafeUpscaleDecimal(by, identity[dec.Decimal256], identity[dec.Decimal256])
}

func unsafeUpscaleDecimal128Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeUpscaleDecimal(by, func(v dec.Decimal32) dec.Decimal128 { return dec.Decimal128FromI64(int64(v)) }, identity[dec.Decimal128])
	case arrow.DECIMAL64:
		return unsafeUpscaleDecimal(by, func(v dec.Decimal64) dec.Decimal128 { return dec.Decimal128FromI64(int64(v)) }, identity[dec.Decimal128])
	case arrow.DECIMAL128:
		return unsafeUpscaleDecimal(by, identity[dec.Decimal128], identity[dec.Decimal128])
	}
	return unsafeUpscaleDecimal(by, identity[dec.Decimal256], dec256ToDec128)
}

func unsafeUpscaleDecimal64Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeUpscaleDecimal(by, func(v dec.Decimal32) dec.Decimal64 { return dec.Decimal64(v) }, identity[dec.Decimal64])
	case arrow.DECIMAL64:
		return unsafeUpscaleDecimal(by, identity[dec.Decimal64], identity[dec.Decimal64])
	case arrow.DECIMAL128:
		return unsafeUpscaleDecimal(by, identity[dec.Decimal128], func(v dec.Decimal128) dec.Decimal64 { return dec.Decimal64(int64(v.LowBits())) })
	}
	return unsafeUpscaleDecimal(by, identity[dec.Decimal256], func(v dec.Decimal256) dec.Decimal64 { return dec.Decimal64(int64(v.Array()[0])) })
}

func unsafeUpscaleDecimal32Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeUpscaleDecimal(by, identity[dec.Decimal32], identity[dec.Decimal32])
	case arrow.DECIMAL64:
		return unsafeUpscaleDecimal(by, identity[dec.Decimal64], func(v dec.Decimal64) dec.Decimal32 { return dec.Decimal32(v) })
	case arrow.DECIMAL128:
		return unsafeUpscaleDecimal(by, identity[dec.Decimal128], func(v dec.Decimal128) dec.Decimal32 { return dec.Decimal32(int64(v.LowBits())) })
	}
	return unsafeUpscaleDecimal(by, identity[dec.Decimal256], func(v dec.Decimal256) dec.Decimal32 { return dec.Decimal32(int64(v.Array()[0])) })
}

func unsafeDownscaleDecimal256Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeDownscaleDecimal(by, func(v dec.Decimal32) dec.Decimal256 { return dec.Decimal256FromI64(int64(v)) }, identity[dec.Decimal256])
	case arrow.DECIMAL64:
		return unsafeDownscaleDecimal(by, func(v dec.Decimal64) dec.Decimal256 { return dec.Decimal256FromI64(int64(v)) }, identity[dec.Decimal256])
	case arrow.DECIMAL128:
		return unsafeDownscaleDecimal(by, dec.Decimal256FromDecimal128, identity[dec.Decimal256])
	}
	return unsafeDownscaleDecimal(by, identity[dec.Decimal256], identity[dec.Decimal256])
}

func unsafeDownscaleDecimal128Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeDownscaleDecimal(by, func(v dec.Decimal32) dec.Decimal128 { return dec.Decimal128FromI64(int64(v)) }, identity[dec.Decimal128])
	case arrow.DECIMAL64:
		return unsafeDownscaleDecimal(by, func(v dec.Decimal64) dec.Decimal128 { return dec.Decimal128FromI64(int64(v)) }, identity[dec.Decimal128])
	case arrow.DECIMAL128:
		return unsafeDownscaleDecimal(by, identity[dec.Decimal128], identity[dec.Decimal128])
	}
	return unsafeDownscaleDecimal(by, identity[dec.Decimal256], dec256ToDec128)
}

func unsafeDownscaleDecimal64Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeDownscaleDecimal(by, func(v dec.Decimal32) dec.Decimal64 { return dec.Decimal64(v) }, identity[dec.Decimal64])
	case arrow.DECIMAL64:
		return unsafeDownscaleDecimal(by, identity[dec.Decimal64], identity[dec.Decimal64])
	case arrow.DECIMAL128:
		return unsafeDownscaleDecimal(by, identity[dec.Decimal128], func(v dec.Decimal128) dec.Decimal64 { return dec.Decimal64(int64(v.LowBits())) })
	}
	return unsafeDownscaleDecimal(by, identity[dec.Decimal256], func(v dec.Decimal256) dec.Decimal64 { return dec.Decimal64(int64(v.Array()[0])) })
}

func unsafeDownscaleDecimal32Out(inputType arrow.Type, by int32) exec.ArrayKernelExec {
	switch inputType {
	case arrow.DECIMAL32:
		return unsafeDownscaleDecimal(by, identity[dec.Decimal32], identity[dec.Decimal32])
	case arrow.DECIMAL64:
		return unsafeDownscaleDecimal(by, identity[dec.Decimal64], func(v dec.Decimal64) dec.Decimal32 { return dec.Decimal32(v) })
	case arrow.DECIMAL128:
		return unsafeDownscaleDecimal(by, identity[dec.Decimal128], func(v dec.Decimal128) dec.Decimal32 { return dec.Decimal32(int64(v.LowBits())) })
	}
	return unsafeDownscaleDecimal(by, identity[dec.Decimal256], func(v dec.Decimal256) dec.Decimal32 { return dec.Decimal32(int64(v.Array()[0])) })
}

func safeRescaleDecimal256Out(inputType arrow.Type, outScale, outPrecision, inScale int32) exec.ArrayKernelExec {
	rescale := func(val dec.Decimal256, err *error) dec.Decimal256 {
		out, e := val.Rescale(inScale, outScale)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			return dec.Decimal256{}
		}

		if out.FitsInPrecision(outPrecision) {
			return out
		}

		*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
		return dec.Decimal256{}
	}

	switch inputType {
	case arrow.DECIMAL32:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal32, err *error) dec.Decimal256 {
			return rescale(dec.Decimal256FromI64(int64(val)), err)
		})
	case arrow.DECIMAL64:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal64, err *error) dec.Decimal256 {
			return rescale(dec.Decimal256FromI64(int64(val)), err)
		})
	case arrow.DECIMAL128:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal128, err *error) dec.Decimal256 {
			return rescale(dec.Decimal256FromDecimal128(val), err)
		})
	}
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal256, err *error) dec.Decimal256 {
		return rescale(val, err)
	})
}

func safeRescaleDecimal128Out(inputType arrow.Type, outScale, outPrecision, inScale int32) exec.ArrayKernelExec {
	rescale := func(val dec.Decimal128, err *error) dec.Decimal128 {
		out, e := val.Rescale(inScale, outScale)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			return dec.Decimal128{}
		}

		if out.FitsInPrecision(outPrecision) {
			return out
		}

		*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
		return dec.Decimal128{}
	}

	switch inputType {
	case arrow.DECIMAL32:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal32, err *error) dec.Decimal128 {
			return rescale(dec.Decimal128FromI64(int64(val)), err)
		})
	case arrow.DECIMAL64:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal64, err *error) dec.Decimal128 {
			return rescale(dec.Decimal128FromI64(int64(val)), err)
		})
	case arrow.DECIMAL128:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal128, err *error) dec.Decimal128 {
			return rescale(val, err)
		})
	}
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal256, err *error) dec.Decimal128 {
		out, e := val.Rescale(inScale, outScale)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			return dec.Decimal128{}
		}

		if out.FitsInPrecision(outPrecision) {
			arr := out.Array()
			return dec.NewDecimal128(int64(arr[1]), arr[0])
		}

		*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
		return dec.Decimal128{}
	})
}

func safeRescaleDecimal64Out(inputType arrow.Type, outScale, outPrecision, inScale int32) exec.ArrayKernelExec {
	rescale := func(val dec.Decimal64, err *error) dec.Decimal64 {
		out, e := val.Rescale(inScale, outScale)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			return 0
		}
		if out.FitsInPrecision(outPrecision) {
			return out
		}
		*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
		return 0
	}

	switch inputType {
	case arrow.DECIMAL32:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal32, err *error) dec.Decimal64 {
			return rescale(dec.Decimal64(val), err)
		})
	case arrow.DECIMAL64:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal64, err *error) dec.Decimal64 {
			return rescale(val, err)
		})
	case arrow.DECIMAL128:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal128, err *error) dec.Decimal64 {
			out, e := val.Rescale(inScale, outScale)
			if e != nil {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
				return 0
			}
			if out.FitsInPrecision(outPrecision) {
				return dec.Decimal64(int64(out.LowBits()))
			}
			*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
			return 0
		})
	}
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal256, err *error) dec.Decimal64 {
		out, e := val.Rescale(inScale, outScale)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			return 0
		}
		if out.FitsInPrecision(outPrecision) {
			return dec.Decimal64(int64(out.Array()[0]))
		}
		*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
		return 0
	})
}

func safeRescaleDecimal32Out(inputType arrow.Type, outScale, outPrecision, inScale int32) exec.ArrayKernelExec {
	rescale := func(val dec.Decimal64, err *error) dec.Decimal32 {
		out, e := val.Rescale(inScale, outScale)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			return 0
		}
		if out.FitsInPrecision(outPrecision) {
			return dec.Decimal32(out)
		}
		*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
		return 0
	}

	switch inputType {
	case arrow.DECIMAL32:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal32, err *error) dec.Decimal32 {
			return rescale(dec.Decimal64(val), err)
		})
	case arrow.DECIMAL64:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal64, err *error) dec.Decimal32 {
			return rescale(val, err)
		})
	case arrow.DECIMAL128:
		return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal128, err *error) dec.Decimal32 {
			out, e := val.Rescale(inScale, outScale)
			if e != nil {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
				return 0
			}
			if out.FitsInPrecision(outPrecision) {
				return dec.Decimal32(int64(out.LowBits()))
			}
			*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
			return 0
		})
	}
	return ScalarUnaryNotNull(func(_ *exec.KernelCtx, val dec.Decimal256, err *error) dec.Decimal32 {
		out, e := val.Rescale(inScale, outScale)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			return 0
		}
		if out.FitsInPrecision(outPrecision) {
			return dec.Decimal32(int64(out.Array()[0]))
		}
		*err = fmt.Errorf("%w: decimal value does not fit in precision", arrow.ErrInvalid)
		return 0
	})
}

func CastDecimalToDecimal(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		opts              = ctx.State.(CastState)
		inType            = batch.Values[0].Type()
		outType           = out.Type
		inScale, outScale int32
		outPrecision      int32
	)

	switch dt := inType.(type) {
	case *arrow.Decimal32Type:
		inScale = dt.Scale
	case *arrow.Decimal64Type:
		inScale = dt.Scale
	case *arrow.Decimal128Type:
		inScale = dt.Scale
	case *arrow.Decimal256Type:
		inScale = dt.Scale
	}

	switch dt := outType.(type) {
	case *arrow.Decimal32Type:
		outScale = dt.Scale
		outPrecision = dt.Precision
	case *arrow.Decimal64Type:
		outScale = dt.Scale
		outPrecision = dt.Precision
	case *arrow.Decimal128Type:
		outScale = dt.Scale
		outPrecision = dt.Precision
	case *arrow.Decimal256Type:
		outScale = dt.Scale
		outPrecision = dt.Precision
	}

	if opts.AllowDecimalTruncate {
		if inScale < outScale {
			// unsafe upscale
			switch outType.ID() {
			case arrow.DECIMAL32:
				return unsafeUpscaleDecimal32Out(inType.ID(), outScale-inScale)(ctx, batch, out)
			case arrow.DECIMAL64:
				return unsafeUpscaleDecimal64Out(inType.ID(), outScale-inScale)(ctx, batch, out)
			case arrow.DECIMAL128:
				return unsafeUpscaleDecimal128Out(inType.ID(), outScale-inScale)(ctx, batch, out)
			default:
				return unsafeUpscaleDecimal256Out(inType.ID(), outScale-inScale)(ctx, batch, out)
			}
		} else {
			// unsafe downscale
			switch outType.ID() {
			case arrow.DECIMAL32:
				return unsafeDownscaleDecimal32Out(inType.ID(), inScale-outScale)(ctx, batch, out)
			case arrow.DECIMAL64:
				return unsafeDownscaleDecimal64Out(inType.ID(), inScale-outScale)(ctx, batch, out)
			case arrow.DECIMAL128:
				return unsafeDownscaleDecimal128Out(inType.ID(), inScale-outScale)(ctx, batch, out)
			default:
				return unsafeDownscaleDecimal256Out(inType.ID(), inScale-outScale)(ctx, batch, out)
			}
		}
	}

	// safe rescale
	switch outType.ID() {
	case arrow.DECIMAL32:
		return safeRescaleDecimal32Out(inType.ID(), outScale, outPrecision, inScale)(ctx, batch, out)
	case arrow.DECIMAL64:
		return safeRescaleDecimal64Out(inType.ID(), outScale, outPrecision, inScale)(ctx, batch, out)
	case arrow.DECIMAL128:
		return safeRescaleDecimal128Out(inType.ID(), outScale, outPrecision, inScale)(ctx, batch, out)
	default:
		return safeRescaleDecimal256Out(inType.ID(), outScale, outPrecision, inScale)(ctx, batch, out)
	}
}

func CastFloat32ToDecimal(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		prec, scale int32
		allowTrunc  bool
		executor    exec.ArrayKernelExec
		opts        = ctx.State.(CastState)
	)

	allowTrunc = opts.AllowDecimalTruncate
	switch dt := out.Type.(type) {
	case *arrow.Decimal32Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float32, err *error) dec.Decimal32 {
			out, e := dec.Decimal32FromFloat(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return 0
		})
	case *arrow.Decimal64Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float32, err *error) dec.Decimal64 {
			out, e := dec.Decimal64FromFloat(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return 0
		})
	case *arrow.Decimal128Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float32, err *error) dec.Decimal128 {
			out, e := dec.Decimal128FromFloat32(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return dec.Decimal128{}
		})
	case *arrow.Decimal256Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float32, err *error) dec.Decimal256 {
			out, e := dec.Decimal256FromFloat32(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return dec.Decimal256{}
		})
	}

	return executor(ctx, batch, out)
}

func CastFloat64ToDecimal(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		prec, scale int32
		allowTrunc  bool
		executor    exec.ArrayKernelExec
		opts        = ctx.State.(CastState)
	)

	allowTrunc = opts.AllowDecimalTruncate
	switch dt := out.Type.(type) {
	case *arrow.Decimal32Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float64, err *error) dec.Decimal32 {
			out, e := dec.Decimal32FromFloat(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return 0
		})
	case *arrow.Decimal64Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float64, err *error) dec.Decimal64 {
			out, e := dec.Decimal64FromFloat(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return 0
		})
	case *arrow.Decimal128Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float64, err *error) dec.Decimal128 {
			out, e := dec.Decimal128FromFloat(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return dec.Decimal128{}
		})
	case *arrow.Decimal256Type:
		prec, scale = dt.Precision, dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v float64, err *error) dec.Decimal256 {
			out, e := dec.Decimal256FromFloat(v, prec, scale)
			if e == nil {
				return out
			}

			if !allowTrunc {
				*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
			}
			return dec.Decimal256{}
		})
	}

	return executor(ctx, batch, out)
}

func CastDecimalToFloat16(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		executor exec.ArrayKernelExec
	)

	switch dt := batch.Values[0].Array.Type.(type) {
	case *arrow.Decimal32Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal32, err *error) float16.Num {
			return float16.New(v.ToFloat32(scale))
		})
	case *arrow.Decimal64Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal64, err *error) float16.Num {
			return float16.New(v.ToFloat32(scale))
		})
	case *arrow.Decimal128Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal128, err *error) float16.Num {
			return float16.New(v.ToFloat32(scale))
		})
	case *arrow.Decimal256Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal256, err *error) float16.Num {
			return float16.New(v.ToFloat32(scale))
		})
	}

	return executor(ctx, batch, out)
}

func CastDecimalToFloating[OutT constraints.Float](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		executor exec.ArrayKernelExec
	)

	switch dt := batch.Values[0].Array.Type.(type) {
	case *arrow.Decimal32Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal32, err *error) OutT {
			return OutT(v.ToFloat64(scale))
		})
	case *arrow.Decimal64Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal64, err *error) OutT {
			return OutT(v.ToFloat64(scale))
		})
	case *arrow.Decimal128Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal128, err *error) OutT {
			return OutT(v.ToFloat64(scale))
		})
	case *arrow.Decimal256Type:
		scale := dt.Scale
		executor = ScalarUnaryNotNull(func(_ *exec.KernelCtx, v dec.Decimal256, err *error) OutT {
			return OutT(v.ToFloat64(scale))
		})
	}

	return executor(ctx, batch, out)
}

func boolToNum[T numeric](_ *exec.KernelCtx, in []byte, inOffset int64, out []T) error {
	var (
		zero T
		one  = T(1)
	)

	for i := range out {
		if bitutil.BitIsSet(in, int(inOffset)+i) {
			out[i] = one
		} else {
			out[i] = zero
		}
	}
	return nil
}

func boolToFloat16(_ *exec.KernelCtx, in []byte, inOffset int64, out []float16.Num) error {
	var (
		zero float16.Num
		one  = float16.New(1)
	)

	for i := range out {
		if bitutil.BitIsSet(in, int(inOffset)+i) {
			out[i] = one
		} else {
			out[i] = zero
		}
	}
	return nil
}

func wasTrunc[InT constraints.Float | float16.Num, OutT arrow.IntType | arrow.UintType](out OutT, in InT, upper float64) bool {
	switch v := any(in).(type) {
	case float16.Num:
		f := v.Float32()
		return float32(out) != f || float64(f) >= upper
	case float32:
		return float32(out) != v || float64(v) >= upper
	case float64:
		return float64(out) != v || v >= upper
	default:
		return false
	}
}

func wasTruncMaybeNull[InT constraints.Float | float16.Num, OutT arrow.IntType | arrow.UintType](out OutT, in InT, upper float64, isValid bool) bool {
	return isValid && wasTrunc(out, in, upper)
}

// intUpperBound returns 2^n, the smallest power of two that does not fit in OutT.
// Go leaves out-of-range float to int conversions implementation-defined: arm64
// saturates, so 2^n converts to the maximum value of OutT, which rounds back to
// 2^n and passes the round-trip check in wasTrunc.
func intUpperBound[OutT arrow.IntType | arrow.UintType]() float64 {
	bits := 8 * int(SizeOf[OutT]())
	if MinOf[OutT]() < 0 {
		bits--
	}
	return math.Ldexp(1, bits)
}

func checkFloatTrunc[InT constraints.Float | float16.Num, OutT arrow.IntType | arrow.UintType](in, out *exec.ArraySpan) error {
	getError := func(val InT) error {
		return fmt.Errorf("%w: float value %f was truncated converting to %s",
			arrow.ErrInvalid, val, out.Type)
	}

	inData := exec.GetSpanValues[InT](in, 1)
	outData := exec.GetSpanValues[OutT](out, 1)
	upper := intUpperBound[OutT]()

	bitmap := in.Buffers[0].Buf
	bitCounter := bitutils.NewOptionalBitBlockCounter(bitmap, in.Offset, in.Len)
	pos, offsetPos := int64(0), in.Offset
	for pos < in.Len {
		block := bitCounter.NextBlock()
		outOfBounds := false
		if block.Popcnt == block.Len {
			// fast path: branchless
			for i := 0; i < int(block.Len); i++ {
				outOfBounds = outOfBounds || wasTrunc(outData[i], inData[i], upper)
			}
		} else if block.Popcnt > 0 {
			// must only bounds check non-null
			for i := 0; i < int(block.Len); i++ {
				outOfBounds = outOfBounds || wasTruncMaybeNull(outData[i], inData[i], upper, bitutil.BitIsSet(bitmap, int(offsetPos)+i))
			}
		}
		if outOfBounds {
			if in.Nulls > 0 {
				for i := 0; i < int(block.Len); i++ {
					if wasTruncMaybeNull(outData[i], inData[i], upper, bitutil.BitIsSet(bitmap, int(offsetPos)+i)) {
						return getError(inData[i])
					}
				}
			} else {
				for i := 0; i < int(block.Len); i++ {
					if wasTrunc(outData[i], inData[i], upper) {
						return getError(inData[i])
					}
				}
			}
		}
		inData = inData[block.Len:]
		outData = outData[block.Len:]
		pos += int64(block.Len)
		offsetPos += int64(block.Len)
	}
	return nil
}

func checkFloatToIntTruncImpl[T constraints.Float | float16.Num](in, out *exec.ArraySpan) error {
	switch out.Type.ID() {
	case arrow.INT8:
		return checkFloatTrunc[T, int8](in, out)
	case arrow.UINT8:
		return checkFloatTrunc[T, uint8](in, out)
	case arrow.INT16:
		return checkFloatTrunc[T, int16](in, out)
	case arrow.UINT16:
		return checkFloatTrunc[T, uint16](in, out)
	case arrow.INT32:
		return checkFloatTrunc[T, int32](in, out)
	case arrow.UINT32:
		return checkFloatTrunc[T, uint32](in, out)
	case arrow.INT64:
		return checkFloatTrunc[T, int64](in, out)
	case arrow.UINT64:
		return checkFloatTrunc[T, uint64](in, out)
	}
	debug.Assert(false, "float to int truncation only for integer output")
	return nil
}

// The vectorized kernels leave NaN and out-of-range float to integer
// conversions undefined: results vary by platform and even by position in
// the array. saturateFloatToInt rewrites those values so that they saturate
// to the minimum or maximum of the output type, and NaN becomes zero.
func saturateFloatToIntImpl[InT constraints.Float | float16.Num, OutT arrow.IntType | arrow.UintType](in, out *exec.ArraySpan) {
	inData := exec.GetSpanValues[InT](in, 1)
	outData := exec.GetSpanValues[OutT](out, 1)
	lower, upper := float64(MinOf[OutT]()), intUpperBound[OutT]()
	saturate := func(f float64) OutT {
		switch {
		case f >= upper:
			return MaxOf[OutT]()
		case f <= lower:
			return MinOf[OutT]()
		default: // NaN
			return 0
		}
	}

	switch in := any(inData).(type) {
	case []float16.Num:
		lo, hi := float32(lower), float32(upper)
		for i, v := range in {
			if f := v.Float32(); !(f > lo && f < hi) {
				outData[i] = saturate(float64(f))
			}
		}
	case []float32:
		lo, hi := float32(lower), float32(upper)
		for i, v := range in {
			if !(v > lo && v < hi) {
				outData[i] = saturate(float64(v))
			}
		}
	case []float64:
		for i, v := range in {
			if !(v > lower && v < upper) {
				outData[i] = saturate(v)
			}
		}
	}
}

func saturateFloatToIntOut[T constraints.Float | float16.Num](in, out *exec.ArraySpan) {
	switch out.Type.ID() {
	case arrow.INT8:
		saturateFloatToIntImpl[T, int8](in, out)
	case arrow.UINT8:
		saturateFloatToIntImpl[T, uint8](in, out)
	case arrow.INT16:
		saturateFloatToIntImpl[T, int16](in, out)
	case arrow.UINT16:
		saturateFloatToIntImpl[T, uint16](in, out)
	case arrow.INT32:
		saturateFloatToIntImpl[T, int32](in, out)
	case arrow.UINT32:
		saturateFloatToIntImpl[T, uint32](in, out)
	case arrow.INT64:
		saturateFloatToIntImpl[T, int64](in, out)
	case arrow.UINT64:
		saturateFloatToIntImpl[T, uint64](in, out)
	}
}

func saturateFloatToInt(in, out *exec.ArraySpan) {
	switch in.Type.ID() {
	case arrow.FLOAT16:
		saturateFloatToIntOut[float16.Num](in, out)
	case arrow.FLOAT32:
		saturateFloatToIntOut[float32](in, out)
	case arrow.FLOAT64:
		saturateFloatToIntOut[float64](in, out)
	}
}

func checkFloatToIntTrunc(in, out *exec.ArraySpan) error {
	switch in.Type.ID() {
	case arrow.FLOAT16:
		return checkFloatToIntTruncImpl[float16.Num](in, out)
	case arrow.FLOAT32:
		return checkFloatToIntTruncImpl[float32](in, out)
	case arrow.FLOAT64:
		return checkFloatToIntTruncImpl[float64](in, out)
	}
	debug.Assert(false, "float to int truncation only for float32 and float64")
	return nil
}

func checkIntToFloatTrunc(in *exec.ArraySpan, outType arrow.Type) error {
	if outType == arrow.FLOAT16 {
		return checkIntToFloat16Trunc(in)
	}
	switch in.Type.ID() {
	case arrow.INT8, arrow.INT16, arrow.UINT8, arrow.UINT16:
		// small integers are all exactly representable as whole numbers
		return nil
	case arrow.INT32:
		if outType == arrow.FLOAT64 {
			return nil
		}
		const limit = int32(1 << 24)
		return intsInRange(in, -limit, limit)
	case arrow.UINT32:
		if outType == arrow.FLOAT64 {
			return nil
		}
		return intsInRange(in, 0, uint32(1<<24))
	case arrow.INT64:
		if outType == arrow.FLOAT32 {
			const limit = int64(1 << 24)
			return intsInRange(in, -limit, limit)
		}
		const limit = int64(1 << 53)
		return intsInRange(in, -limit, limit)
	case arrow.UINT64:
		if outType == arrow.FLOAT32 {
			return intsInRange(in, 0, uint64(1<<24))
		}
		return intsInRange(in, 0, uint64(1<<53))
	}
	debug.Assert(false, "intToFloatTrunc should only be called with int input")
	return nil
}

// checkIntToFloat16Trunc checks that every integer is exactly representable
// in float16, which has an 11-bit significand.
func checkIntToFloat16Trunc(in *exec.ArraySpan) error {
	const limit = 1 << 11
	switch in.Type.ID() {
	case arrow.INT8, arrow.UINT8:
		return nil
	case arrow.INT16:
		return intsInRange(in, int16(-limit), int16(limit))
	case arrow.UINT16:
		return intsInRange(in, 0, uint16(limit))
	case arrow.INT32:
		return intsInRange(in, int32(-limit), int32(limit))
	case arrow.UINT32:
		return intsInRange(in, 0, uint32(limit))
	case arrow.INT64:
		return intsInRange(in, int64(-limit), int64(limit))
	case arrow.UINT64:
		return intsInRange(in, 0, uint64(limit))
	}
	debug.Assert(false, "intToFloat16Trunc should only be called with int input")
	return nil
}

func parseStringToNumberImpl[T arrow.IntType | arrow.UintType | arrow.FloatType, OffsetT int32 | int64](parseFn func(string) (T, error)) exec.ArrayKernelExec {
	return ScalarUnaryNotNullBinaryArg[T, OffsetT](func(_ *exec.KernelCtx, in []byte, err *error) T {
		st := *(*string)(unsafe.Pointer(&in))
		v, e := parseFn(st)
		if e != nil {
			*err = fmt.Errorf("%w: %s", arrow.ErrInvalid, e)
		}
		return v
	})
}

func getParseStringExec[OffsetT int32 | int64](out arrow.Type) exec.ArrayKernelExec {
	switch out {
	case arrow.INT8:
		return parseStringToNumberImpl[int8, OffsetT](func(s string) (int8, error) {
			v, err := strconv.ParseInt(s, 0, 8)
			return int8(v), err
		})
	case arrow.UINT8:
		return parseStringToNumberImpl[uint8, OffsetT](func(s string) (uint8, error) {
			v, err := strconv.ParseUint(s, 0, 8)
			return uint8(v), err
		})
	case arrow.INT16:
		return parseStringToNumberImpl[int16, OffsetT](func(s string) (int16, error) {
			v, err := strconv.ParseInt(s, 0, 16)
			return int16(v), err
		})
	case arrow.UINT16:
		return parseStringToNumberImpl[uint16, OffsetT](func(s string) (uint16, error) {
			v, err := strconv.ParseUint(s, 0, 16)
			return uint16(v), err
		})
	case arrow.INT32:
		return parseStringToNumberImpl[int32, OffsetT](func(s string) (int32, error) {
			v, err := strconv.ParseInt(s, 0, 32)
			return int32(v), err
		})
	case arrow.UINT32:
		return parseStringToNumberImpl[uint32, OffsetT](func(s string) (uint32, error) {
			v, err := strconv.ParseUint(s, 0, 32)
			return uint32(v), err
		})
	case arrow.INT64:
		return parseStringToNumberImpl[int64, OffsetT](func(s string) (int64, error) {
			return strconv.ParseInt(s, 0, 64)
		})
	case arrow.UINT64:
		return parseStringToNumberImpl[uint64, OffsetT](func(s string) (uint64, error) {
			return strconv.ParseUint(s, 0, 64)
		})
	case arrow.FLOAT32:
		return parseStringToNumberImpl[float32, OffsetT](func(s string) (float32, error) {
			v, err := strconv.ParseFloat(s, 32)
			return float32(v), err
		})
	case arrow.FLOAT64:
		return parseStringToNumberImpl[float64, OffsetT](func(s string) (float64, error) {
			return strconv.ParseFloat(s, 64)
		})
	case arrow.FLOAT16:
		return parseStringToNumberImpl[float16.Num, OffsetT](func(s string) (float16.Num, error) {
			v, err := strconv.ParseFloat(s, 32)
			return float16.New(float32(v)), err
		})
	}
	panic("invalid type for getParseStringExec")
}

func parseStringToDecimalImpl[T dec.DecimalTypes, OffsetT int32 | int64](outType arrow.DecimalType, allowTruncate bool, fromBigInt func(*big.Int) T, fitsInPrecision func(T, int32) bool) exec.ArrayKernelExec {
	prec, scale := outType.GetPrecision(), outType.GetScale()
	return ScalarUnaryNotNullBinaryArg[T, OffsetT](func(_ *exec.KernelCtx, in []byte, err *error) (out T) {
		st := *(*string)(unsafe.Pointer(&in))
		lit, ok := decimalstr.Parse(st)
		if !ok {
			*err = fmt.Errorf("%w: the string %q is not a valid decimal number", arrow.ErrInvalid, st)
			return
		}

		val, exact, ok := lit.ScaleAndTruncate(scale)
		// even an unsafe cast can't return a value that the type has no room for
		if !ok || val.BitLen() >= outType.BitWidth() {
			*err = fmt.Errorf("%w: the string %q does not fit in %s", arrow.ErrInvalid, st, outType)
			return
		}

		v := fromBigInt(val)
		if !allowTruncate {
			if !exact {
				*err = fmt.Errorf("%w: casting the string %q to %s would lose data", arrow.ErrInvalid, st, outType)
				return
			}
			if !fitsInPrecision(v, prec) {
				*err = fmt.Errorf("%w: the string %q does not fit in %s", arrow.ErrInvalid, st, outType)
				return
			}
		}
		return v
	})
}

// CastStringToDecimal parses the strings as decimal numbers. A safe cast fails
// for values which need more digits than the output type has, before or after
// the decimal point. With AllowDecimalTruncate extra decimals are cut off
// without rounding, and the precision isn't checked.
func CastStringToDecimal[OffsetT int32 | int64](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		allowTrunc = ctx.State.(CastState).AllowDecimalTruncate
		executor   exec.ArrayKernelExec
	)

	switch dt := out.Type.(type) {
	case *arrow.Decimal32Type:
		executor = parseStringToDecimalImpl[dec.Decimal32, OffsetT](dt, allowTrunc,
			func(v *big.Int) dec.Decimal32 { return dec.Decimal32(v.Int64()) }, dec.Decimal32.FitsInPrecision)
	case *arrow.Decimal64Type:
		executor = parseStringToDecimalImpl[dec.Decimal64, OffsetT](dt, allowTrunc,
			func(v *big.Int) dec.Decimal64 { return dec.Decimal64(v.Int64()) }, dec.Decimal64.FitsInPrecision)
	case *arrow.Decimal128Type:
		executor = parseStringToDecimalImpl[dec.Decimal128, OffsetT](dt, allowTrunc,
			dec.Decimal128FromBigInt, dec.Decimal128.FitsInPrecision)
	case *arrow.Decimal256Type:
		executor = parseStringToDecimalImpl[dec.Decimal256, OffsetT](dt, allowTrunc,
			dec.Decimal256FromBigInt, dec.Decimal256.FitsInPrecision)
	}

	return executor(ctx, batch, out)
}

func addStringToDecimalCasts(outputType exec.OutputType, kernels []exec.ScalarKernel) []exec.ScalarKernel {
	for _, inTy := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.String} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, outputType,
			CastStringToDecimal[int32], nil))
	}
	for _, inTy := range []arrow.DataType{arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.LargeString} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, outputType,
			CastStringToDecimal[int64], nil))
	}
	return kernels
}

func addFloat16Casts(outTy arrow.DataType, kernels []exec.ScalarKernel) []exec.ScalarKernel {
	kernels = append(kernels, GetCommonCastKernels(outTy.ID(), exec.NewOutputType(outTy))...)

	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.FixedWidthTypes.Boolean)},
		exec.NewOutputType(outTy), ScalarUnaryBoolArg(boolToFloat16), nil))

	for _, inTy := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.String} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, exec.NewOutputType(outTy),
			getParseStringExec[int32](outTy.ID()), nil))
	}
	for _, inTy := range []arrow.DataType{arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.LargeString} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, exec.NewOutputType(outTy),
			getParseStringExec[int64](outTy.ID()), nil))
	}
	return kernels
}

func addCommonNumberCasts[T numeric](outTy arrow.DataType, kernels []exec.ScalarKernel) []exec.ScalarKernel {
	kernels = append(kernels, GetCommonCastKernels(outTy.ID(), exec.NewOutputType(outTy))...)

	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.FixedWidthTypes.Boolean)},
		exec.NewOutputType(outTy), ScalarUnaryBoolArg(boolToNum[T]), nil))

	for _, inTy := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.String} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, exec.NewOutputType(outTy),
			getParseStringExec[int32](outTy.ID()), nil))
	}
	for _, inTy := range []arrow.DataType{arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.LargeString} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, exec.NewOutputType(outTy),
			getParseStringExec[int64](outTy.ID()), nil))
	}
	return kernels
}

func GetCastToInteger[T arrow.IntType | arrow.UintType](outType arrow.DataType) []exec.ScalarKernel {
	kernels := make([]exec.ScalarKernel, 0)

	output := exec.NewOutputType(outType)
	for _, inTy := range intTypes {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, output,
			CastIntToInt, nil))
	}

	for _, inTy := range append(floatingTypes, arrow.FixedWidthTypes.Float16) {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, output,
			CastFloatingToInteger, nil))
	}

	kernels = addCommonNumberCasts[T](outType, kernels)
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL128)}, output,
		CastDecimal128ToInteger[T], nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL256)}, output,
		CastDecimal256ToInteger[T], nil))
	return kernels
}

func GetCastToFloating[T constraints.Float | float16.Num](outType arrow.DataType) []exec.ScalarKernel {
	kernels := make([]exec.ScalarKernel, 0)

	output := exec.NewOutputType(outType)
	for _, inTy := range intTypes {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, output,
			CastIntegerToFloating, nil))
	}

	for _, inTy := range append(floatingTypes, arrow.FixedWidthTypes.Float16) {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, output,
			CastFloatingToFloating, nil))
	}

	decIDs := []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256}
	var z T
	switch any(z).(type) {
	case float16.Num:
		kernels = addFloat16Casts(outType, kernels)
		for _, id := range decIDs {
			kernels = append(kernels, exec.NewScalarKernel(
				[]exec.InputType{exec.NewIDInput(id)}, output,
				CastDecimalToFloat16, nil))
		}
	case float32:
		kernels = addCommonNumberCasts[float32](outType, kernels)
		for _, id := range decIDs {
			kernels = append(kernels, exec.NewScalarKernel(
				[]exec.InputType{exec.NewIDInput(id)}, output,
				CastDecimalToFloating[float32], nil))
		}
	case float64:
		kernels = addCommonNumberCasts[float64](outType, kernels)
		for _, id := range decIDs {
			kernels = append(kernels, exec.NewScalarKernel(
				[]exec.InputType{exec.NewIDInput(id)}, output,
				CastDecimalToFloating[float64], nil))
		}
	}

	return kernels
}

func resolveOutputFromOptions(ctx *exec.KernelCtx, _ []arrow.DataType) (arrow.DataType, error) {
	return ctx.State.(CastState).ToType, nil
}

func GetCastToDecimal32() []exec.ScalarKernel {
	outputType := exec.NewComputedOutputType(resolveOutputFromOptions)

	kernels := make([]exec.ScalarKernel, 0)
	kernels = append(kernels, GetCommonCastKernels(arrow.DECIMAL32, outputType)...)
	kernels = addStringToDecimalCasts(outputType, kernels)

	// cast from floating point
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float32)},
		outputType, CastFloat32ToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float64)},
		outputType, CastFloat64ToDecimal, nil))

	for _, inID := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewIDInput(inID)}, outputType,
			CastDecimalToDecimal, nil))
	}
	return kernels
}

func GetCastToDecimal64() []exec.ScalarKernel {
	outputType := exec.NewComputedOutputType(resolveOutputFromOptions)

	kernels := make([]exec.ScalarKernel, 0)
	kernels = append(kernels, GetCommonCastKernels(arrow.DECIMAL64, outputType)...)
	kernels = addStringToDecimalCasts(outputType, kernels)

	// cast from floating point
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float32)},
		outputType, CastFloat32ToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float64)},
		outputType, CastFloat64ToDecimal, nil))

	for _, inID := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256} {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewIDInput(inID)}, outputType,
			CastDecimalToDecimal, nil))
	}
	return kernels
}

func GetCastToDecimal128() []exec.ScalarKernel {
	outputType := exec.NewComputedOutputType(resolveOutputFromOptions)

	kernels := make([]exec.ScalarKernel, 0)
	kernels = append(kernels, GetCommonCastKernels(arrow.DECIMAL128, outputType)...)
	kernels = addStringToDecimalCasts(outputType, kernels)

	// cast from floating point
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float32)},
		outputType, CastFloat32ToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float64)},
		outputType, CastFloat64ToDecimal, nil))

	// cast from integer
	for _, inTy := range intTypes {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, outputType,
			getCastIntToDecimal[dec.Decimal128](inTy.ID()), nil))
	}

	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL32)}, outputType,
		CastDecimalToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL64)}, outputType,
		CastDecimalToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL128)}, outputType,
		CastDecimalToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL256)}, outputType,
		CastDecimalToDecimal, nil))
	return kernels
}

func GetCastToDecimal256() []exec.ScalarKernel {
	outputType := exec.NewComputedOutputType(resolveOutputFromOptions)

	kernels := make([]exec.ScalarKernel, 0)
	kernels = append(kernels, GetCommonCastKernels(arrow.DECIMAL256, outputType)...)
	kernels = addStringToDecimalCasts(outputType, kernels)

	// cast from floating point
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float32)},
		outputType, CastFloat32ToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewExactInput(arrow.PrimitiveTypes.Float64)},
		outputType, CastFloat64ToDecimal, nil))

	// cast from integer
	for _, inTy := range intTypes {
		kernels = append(kernels, exec.NewScalarKernel(
			[]exec.InputType{exec.NewExactInput(inTy)}, outputType,
			getCastIntToDecimal[dec.Decimal256](inTy.ID()), nil))
	}

	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL32)}, outputType,
		CastDecimalToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL64)}, outputType,
		CastDecimalToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL128)}, outputType,
		CastDecimalToDecimal, nil))
	kernels = append(kernels, exec.NewScalarKernel(
		[]exec.InputType{exec.NewIDInput(arrow.DECIMAL256)}, outputType,
		CastDecimalToDecimal, nil))
	return kernels
}
