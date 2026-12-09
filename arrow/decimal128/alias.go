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

// Package decimal128 provides the Decimal128 API of [decimal] under its original
// names. Its types and functions are aliases of and forwarders to [decimal].
package decimal128

import (
	"math/big"

	"github.com/apache/arrow-go/v18/arrow/decimal"
)

const (
	MaxPrecision = 38
	MaxScale     = 38
)

var (
	MaxDecimal128 = New(542101086242752217, 687399551400673280-1)
)

// Num is an alias of [decimal.Decimal128].
type Num = decimal.Decimal128

func GetMaxValue(prec int32) Num { return decimal.Decimal128MaxValue(prec) }

// New returns a new signed 128-bit integer value.
func New(hi int64, lo uint64) Num { return decimal.NewDecimal128(hi, lo) }

// FromU64 returns a new signed 128-bit integer value from the provided uint64 one.
func FromU64(v uint64) Num { return decimal.Decimal128FromU64(v) }

// FromI64 returns a new signed 128-bit integer value from the provided int64 one.
func FromI64(v int64) Num { return decimal.Decimal128FromI64(v) }

// FromBigInt will convert a big.Int to a Num, if the value in v has a
// BitLen > 127, this will panic.
func FromBigInt(v *big.Int) Num { return decimal.Decimal128FromBigInt(v) }

// FromFloat32 returns a new decimal128.Num constructed from the given float32
// value using the provided precision and scale. Will return an error if the
// value cannot be accurately represented with the desired precision and scale.
func FromFloat32(v float32, prec, scale int32) (Num, error) {
	return decimal.Decimal128FromFloat32(v, prec, scale)
}

// FromFloat64 returns a new decimal128.Num constructed from the given float64
// value using the provided precision and scale. Will return an error if the
// value cannot be accurately represented with the desired precision and scale.
func FromFloat64(v float64, prec, scale int32) (Num, error) {
	return decimal.Decimal128FromFloat(v, prec, scale)
}

func FromString(v string, prec, scale int32) (n Num, err error) {
	return decimal.Decimal128FromString(v, prec, scale)
}

// Max returns the largest Decimal128 that was passed in the arguments
func Max(first Num, rest ...Num) Num { return decimal.Decimal128Max(first, rest...) }

// Min returns the smallest Decimal128 that was passed in the arguments
func Min(first Num, rest ...Num) Num { return decimal.Decimal128Min(first, rest...) }

func GetScaleMultiplier(pow int) Num { return decimal.Decimal128ScaleMultiplier(pow) }

func GetHalfScaleMultiplier(pow int) Num { return decimal.Decimal128HalfScaleMultiplier(pow) }

// Calling every method of Num here keeps their inline bodies in the export data of
// this package. Without it, packages that import decimal128 but not decimal stop
// inlining them, see https://github.com/golang/go/issues/82474. Remove it when the
// minimum supported Go version includes the fix.
var _ = func(n Num) {
	_ = n.Abs()
	_ = n.Add(*new(Num))
	_ = n.BigInt()
	_ = n.Cmp(*new(Num))
	_, _ = n.Div(*new(Num))
	_ = n.FitsInPrecision(0)
	_ = n.Greater(*new(Num))
	_ = n.GreaterEqual(*new(Num))
	_ = n.HighBits()
	_ = n.IncreaseScaleBy(0)
	_ = n.Less(*new(Num))
	_ = n.LessEqual(*new(Num))
	_ = n.LowBits()
	_ = n.Mul(*new(Num))
	_ = n.Negate()
	_ = n.Pow(*new(Num))
	_ = n.ReduceScaleBy(0, false)
	_, _ = n.Rescale(0, 0)
	_ = n.Sign()
	_ = n.Sub(*new(Num))
	_ = n.ToBigFloat(0)
	_ = n.ToFloat32(0)
	_ = n.ToFloat64(0)
	_ = n.ToString(0)
}
