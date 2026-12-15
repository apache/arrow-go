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

package decimal

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"strings"

	"github.com/apache/arrow-go/v18/arrow/internal/debug"
	"github.com/apache/arrow-go/v18/arrow/internal/decimalstr"
)

const (
	maxPrecision128 = 38
	maxScale128     = 38
)

func Decimal128MaxValue(prec int32) Decimal128 {
	return scaleMultipliers128[prec].Sub(Decimal128FromU64(1))
}

// Decimal128 represents a signed 128-bit integer in two's complement.
// Calculations wrap around and overflow is ignored.
//
// For a discussion of the algorithms, look at Knuth's volume 2,
// Semi-numerical Algorithms section 4.3.1.
//
// Adapted from the Apache ORC C++ implementation
type Decimal128 struct {
	lo uint64 // low bits
	hi int64  // high bits
}

// NewDecimal128 returns a new signed 128-bit integer value.
func NewDecimal128(hi int64, lo uint64) Decimal128 {
	return Decimal128{lo: lo, hi: hi}
}

// Decimal128FromU64 returns a new signed 128-bit integer value from the provided uint64 one.
func Decimal128FromU64(v uint64) Decimal128 {
	return Decimal128{lo: v}
}

// Decimal128FromI64 returns a new signed 128-bit integer value from the provided int64.
//
// Keep the body a single composite literal so callers that inline it build the
// value in place instead of copying it through stack temporaries.
func Decimal128FromI64(v int64) Decimal128 {
	return Decimal128{lo: uint64(v), hi: v >> 63}
}

// Decimal128FromBigInt converts a big.Int to a Decimal128. It panics if v.BitLen() > 127.
func Decimal128FromBigInt(v *big.Int) Decimal128 {
	b := v.Bits()
	if len(b) == 0 {
		return Decimal128{}
	}

	var lo, hi uint64
	if bits.UintSize == 32 {
		if v.BitLen() > 127 {
			panic("arrow/decimal128: cannot represent value larger than 128bits")
		}
		lo = uint64(b[0])
		if len(b) > 1 {
			lo |= uint64(b[1]) << 32
		}
		if len(b) > 2 {
			hi = uint64(b[2])
		}
		if len(b) > 3 {
			hi |= uint64(b[3]) << 32
		}
	} else {
		switch len(b) {
		case 1:
			lo = uint64(b[0])
		case 2:
			hi = uint64(b[1])
			if hi>>63 != 0 {
				panic("arrow/decimal128: cannot represent value larger than 128bits")
			}
			lo = uint64(b[0])
		default:
			panic("arrow/decimal128: cannot represent value larger than 128bits")
		}
	}
	if v.Sign() < 0 {
		var carry uint64
		lo, carry = bits.Add64(^lo, 1, 0)
		hi, _ = bits.Add64(^hi, 0, carry)
	}
	return Decimal128{lo: lo, hi: int64(hi)}
}

// Negate returns a copy of this Decimal128 value but with the sign negated
func (n Decimal128) Negate() Decimal128 {
	n.lo = ^n.lo + 1
	n.hi = ^n.hi
	if n.lo == 0 {
		n.hi += 1
	}
	return n
}

func (n Decimal128) Add(rhs Decimal128) Decimal128 {
	n.hi += rhs.hi
	var carry uint64
	n.lo, carry = bits.Add64(n.lo, rhs.lo, 0)
	n.hi += int64(carry)
	return n
}

func (n Decimal128) Sub(rhs Decimal128) Decimal128 {
	n.hi -= rhs.hi
	var borrow uint64
	n.lo, borrow = bits.Sub64(n.lo, rhs.lo, 0)
	n.hi -= int64(borrow)
	return n
}

func (n Decimal128) Mul(rhs Decimal128) Decimal128 {
	hi, lo := bits.Mul64(n.lo, rhs.lo)
	hi += (uint64(n.hi) * rhs.lo) + (n.lo * uint64(rhs.hi))
	return Decimal128{hi: int64(hi), lo: lo}
}

func (n Decimal128) Div(rhs Decimal128) (res, rem Decimal128) {
	b := n.BigInt()
	out, remainder := b.QuoRem(b, rhs.BigInt(), &big.Int{})
	return Decimal128FromBigInt(out), Decimal128FromBigInt(remainder)
}

func (n Decimal128) Pow(rhs Decimal128) Decimal128 {
	b := n.BigInt()
	return Decimal128FromBigInt(b.Exp(b, rhs.BigInt(), nil))
}

func scalePositiveFloat64_128(v float64, prec, scale int32) (float64, error) {
	var pscale float64
	if scale >= -38 && scale <= 38 {
		pscale = float64PowersOfTen128[scale+38]
	} else {
		pscale = math.Pow10(int(scale))
	}

	v *= pscale
	v = math.RoundToEven(v)
	maxabs := float64PowersOfTen128[prec+38]
	if v <= -maxabs || v >= maxabs {
		return 0, fmt.Errorf("cannot convert %f to decimal128(precision=%d, scale=%d): overflow", v, prec, scale)
	}
	return v, nil
}

// this has to exist despite sharing some code with Decimal128FromFloat
// because if we don't do the casts back to float32 in between each
// step, we end up with a significantly different answer!
// Aren't floating point values so much fun?
//
// example value to use:
//
//	v := float32(1.8446746e+15)
//
// You'll end up with a different values if you do:
//
//	Decimal128FromFloat(float64(v), 20, 4)
//
// vs
//
//	Decimal128FromFloat32(v, 20, 4)
//
// because float64(v) == 1844674629206016 rather than 1844674600000000
func fromPositiveFloat32_128(v float32, prec, scale int32) (Decimal128, error) {
	val, err := scalePositiveFloat64_128(float64(v), prec, scale)
	if err != nil {
		return Decimal128{}, err
	}

	hi := float32(math.Floor(math.Ldexp(float64(float32(val)), -64)))
	low := float32(val) - float32(math.Ldexp(float64(hi), 64))
	return Decimal128{hi: int64(hi), lo: uint64(low)}, nil
}

// Decimal128FromFloat32 returns a new Decimal128 constructed from the given float32
// value using the provided precision and scale. Will return an error if the
// value cannot be accurately represented with the desired precision and scale.
func Decimal128FromFloat32(v float32, prec, scale int32) (Decimal128, error) {
	if prec <= 0 || prec > maxPrecision128 {
		return Decimal128{}, fmt.Errorf("invalid precision %d for converting float to decimal128", prec)
	}
	f64 := float64(v)
	if math.IsNaN(f64) || math.IsInf(f64, 0) {
		return Decimal128{}, fmt.Errorf("cannot convert %f to decimal128", f64)
	}
	if v <= 0 {
		if v == 0 {
			return Decimal128{}, nil
		}
		dec, err := fromPositiveFloat32_128(-v, prec, scale)
		if err != nil {
			return dec, err
		}
		return dec.Negate(), nil
	}
	return fromPositiveFloat32_128(v, prec, scale)
}

// Decimal128FromFloat returns a new Decimal128 constructed from the given float64
// value using the provided precision and scale. Will return an error if the
// value cannot be accurately represented with the desired precision and scale.
func Decimal128FromFloat(v float64, prec, scale int32) (Decimal128, error) {
	if prec <= 0 || prec > maxPrecision128 {
		return Decimal128{}, fmt.Errorf("invalid precision %d for converting float to decimal128", prec)
	}
	if scale >= 0 && scale <= maxScale128 {
		neg := v < 0
		absV := v
		if neg {
			absV = -absV
		}
		// Round the exact product v*10^scale to nearest even. Multiplying in
		// float64 can lose coefficient digits before rounding.
		if hi, lo, ok := roundScaledFloat64(absV, scale); ok {
			if pm := scaleMultipliers128[prec]; hi > uint64(pm.hi) || (hi == uint64(pm.hi) && lo >= pm.lo) {
				return Decimal128{}, fmt.Errorf("cannot convert %f to decimal128(precision=%d, scale=%d): overflow", absV, prec, scale)
			}
			dec := Decimal128{hi: int64(hi), lo: lo}
			if neg {
				return dec.Negate(), nil
			}
			return dec, nil
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return Decimal128{}, fmt.Errorf("cannot convert %f to decimal128", v)
		}
		// roundScaledFloat64 covers every scale up to 38, so the result is
		// at least 2^127 > 10^38: too large for any decimal128 precision.
		return Decimal128{}, fmt.Errorf("cannot convert %f to decimal128(precision=%d, scale=%d): overflow", absV, prec, scale)
	}

	if math.IsNaN(v) || math.IsInf(v, 0) {
		return Decimal128{}, fmt.Errorf("cannot convert %f to decimal128", v)
	}
	if v == 0 {
		return Decimal128{}, nil
	}

	neg := v < 0
	absV := v
	if neg {
		absV = -absV
	}
	scaled, err := scalePositiveFloat64_128(absV, prec, scale)
	if err != nil {
		return Decimal128{}, err
	}

	hi := math.Floor(math.Ldexp(scaled, -64))
	low := scaled - math.Ldexp(hi, 64)
	dec := Decimal128{hi: int64(hi), lo: uint64(low)}
	if neg {
		return dec.Negate(), nil
	}
	return dec, nil
}

func Decimal128FromString(v string, prec, scale int32) (n Decimal128, err error) {
	if lit, ok := decimalstr.Parse(v); ok {
		return fromDecimalLiteral128(lit, prec, scale)
	}
	return fromFloatLiteral128(v, prec, scale)
}

func fromDecimalLiteral128(lit decimalstr.Parsed, prec, scale int32) (n Decimal128, err error) {
	if scale < -maxScale128 || scale > maxScale128 {
		return Decimal128{}, fmt.Errorf("scale %d out of range for decimal128, must be between %d and %d", scale, -maxScale128, maxScale128)
	}
	if lit.AtLeastTwoPower(int64(scale), 128) {
		return Decimal128{}, errors.New("bitlen too large for decimal128")
	}

	val, ok := lit.ScaleAndRound(int64(scale))
	if !ok || val.BitLen() > 127 {
		return Decimal128{}, errors.New("bitlen too large for decimal128")
	}
	n = Decimal128FromBigInt(val)
	if !n.FitsInPrecision(prec) {
		err = fmt.Errorf("val %v doesn't fit in precision %d", n, prec)
	}
	return
}

func fromFloatLiteral128(v string, prec, scale int32) (n Decimal128, err error) {
	// time for some math!
	// Our input precision means "number of digits of precision" but the
	// math/big library refers to precision in floating point terms
	// where it refers to the "number of bits of precision in the mantissa".
	// So we need to figure out how many bits we should use for precision,
	// based on the input precision. Too much precision and we aren't rounding
	// when we should. Too little precision and we round when we shouldn't.
	//
	// In general, the number of decimal digits you get from a given number
	// of bits will be:
	//
	//	digits = log[base 10](2^nbits)
	//
	// it thus follows that:
	//
	//	digits = nbits * log[base 10](2)
	//  nbits = digits / log[base 10](2)
	//
	// So we need to account for our scale since we're going to be multiplying
	// by 10^scale in order to get the integral value we're actually going to use
	// So to get our number of bits we do:
	//
	// 	(prec + scale + 1) / log[base10](2)
	//
	// Finally, we still have a sign bit, so we -1 to account for the sign bit.
	// Aren't floating point numbers fun?
	var precInBits = uint(math.Round(float64(prec+scale+1)/math.Log10(2))) + 1

	var out *big.Float
	out, _, err = big.ParseFloat(v, 10, 128, big.ToNearestEven)
	if err != nil {
		return
	}
	if out.IsInf() {
		return Decimal128{}, fmt.Errorf("cannot convert %s to decimal128", v)
	}

	if scale < 0 {
		// Check the magnitude before converting, which would allocate as many
		// bits as the value has.
		if out.MantExp(nil) > 127 {
			return Decimal128{}, errors.New("bitlen too large for decimal128")
		}
		if scale < -maxScale128 {
			return Decimal128{}, fmt.Errorf("scale %d out of range for decimal128, must be between %d and %d", scale, -maxScale128, maxScale128)
		}
	} else if scale > maxScale128 {
		return Decimal128{}, fmt.Errorf("scale %d out of range for decimal128, must be between %d and %d", scale, -maxScale128, maxScale128)
	}

	if scale != 0 {
		if scale > 0 {
			p := (&big.Float{}).SetInt(scaleMultipliers128[scale].BigInt())
			out.SetPrec(precInBits).Mul(out, p)
		} else {
			p := (&big.Float{}).SetInt(scaleMultipliers128[-scale].BigInt())
			out.SetPrec(precInBits).Quo(out, p)
		}
		// Reject before rounding and converting, which would allocate as many
		// bits as the value has.
		if scale > 0 && (out.IsInf() || out.MantExp(nil) > 128) {
			return Decimal128{}, errors.New("bitlen too large for decimal128")
		}
	}
	val := decimalstr.RoundScaled(out, v, int64(scale))
	if val.BitLen() > 127 {
		return Decimal128{}, errors.New("bitlen too large for decimal128")
	}
	n = Decimal128FromBigInt(val)
	if !n.FitsInPrecision(prec) {
		err = fmt.Errorf("val %v doesn't fit in precision %d", n, prec)
	}
	return
}

// ToFloat32 returns a float32 value representative of this Decimal128,
// but with the given scale.
func (n Decimal128) ToFloat32(scale int32) float32 {
	return float32(n.ToFloat64(scale))
}

func (n Decimal128) tofloat64Positive(scale int32) float64 {
	const twoTo64 float64 = 1.8446744073709552e+19
	x := float64(n.hi) * twoTo64
	x += float64(n.lo)
	if scale >= -38 && scale <= 38 {
		return x * float64PowersOfTen128[-scale+38]
	}

	return x * math.Pow10(-int(scale))
}

// ToFloat64 returns a float64 value representative of this Decimal128,
// but with the given scale.
func (n Decimal128) ToFloat64(scale int32) float64 {
	if n.hi < 0 {
		return -n.Negate().tofloat64Positive(scale)
	}
	return n.tofloat64Positive(scale)
}

func (n Decimal128) ToBigFloat(scale int32) *big.Float {
	if scale < -maxScale128 || scale > maxScale128 {
		panic("arrow/decimal128: scale out of range")
	}
	f := (&big.Float{}).SetInt(n.BigInt())
	if scale < 0 {
		f.SetPrec(128).Mul(f, (&big.Float{}).SetInt(scaleMultipliers128[-scale].BigInt()))
	} else {
		f.SetPrec(128).Quo(f, (&big.Float{}).SetInt(scaleMultipliers128[scale].BigInt()))
	}
	return f
}

// LowBits returns the low bits of the two's complement representation of the number.
func (n Decimal128) LowBits() uint64 { return n.lo }

// HighBits returns the high bits of the two's complement representation of the number.
func (n Decimal128) HighBits() int64 { return n.hi }

// Sign returns:
//
// -1 if x <  0
//
//	0 if x == 0
//
// +1 if x >  0
func (n Decimal128) Sign() int {
	if n == (Decimal128{}) {
		return 0
	}
	return int(1 | (n.hi >> 63))
}

func toBigIntPositive128(n Decimal128) *big.Int {
	if bits.UintSize == 32 {
		return (&big.Int{}).SetBits([]big.Word{
			big.Word(n.lo), big.Word(n.lo >> 32),
			big.Word(n.hi), big.Word(n.hi >> 32),
		})
	}
	return (&big.Int{}).SetBits([]big.Word{big.Word(n.lo), big.Word(n.hi)})
}

// while the code would be simpler to just do lsh/rsh and add
// it turns out from benchmarking that calling SetBits passing
// in the words and negating ends up being >2x faster
func (n Decimal128) BigInt() *big.Int {
	if n.Sign() < 0 {
		b := toBigIntPositive128(n.Negate())
		return b.Neg(b)
	}
	return toBigIntPositive128(n)
}

// Greater returns true if the value represented by n is > other
func (n Decimal128) Greater(other Decimal128) bool {
	return other.Less(n)
}

// GreaterEqual returns true if the value represented by n is >= other
func (n Decimal128) GreaterEqual(other Decimal128) bool {
	return !n.Less(other)
}

// Less returns true if the value represented by n is < other
func (n Decimal128) Less(other Decimal128) bool {
	return n.hi < other.hi || (n.hi == other.hi && n.lo < other.lo)
}

// LessEqual returns true if the value represented by n is <= other
func (n Decimal128) LessEqual(other Decimal128) bool {
	return !n.Greater(other)
}

// Decimal128Max returns the largest Decimal128 that was passed in the arguments
func Decimal128Max(first Decimal128, rest ...Decimal128) Decimal128 {
	answer := first
	for _, number := range rest {
		if number.Greater(answer) {
			answer = number
		}
	}
	return answer
}

// Decimal128Min returns the smallest Decimal128 that was passed in the arguments
func Decimal128Min(first Decimal128, rest ...Decimal128) Decimal128 {
	answer := first
	for _, number := range rest {
		if number.Less(answer) {
			answer = number
		}
	}
	return answer
}

// Cmp compares the numbers represented by n and other and returns:
//
//	+1 if n > other
//	 0 if n == other
//	-1 if n < other
func (n Decimal128) Cmp(other Decimal128) int {
	switch {
	case n.Greater(other):
		return 1
	case n.Less(other):
		return -1
	}
	return 0
}

// IncreaseScaleBy returns a new Decimal128 with the value scaled up by
// the desired amount. Must be 0 <= increase <= 38. Any data loss from scaling
// is ignored. If you wish to prevent data loss, use Rescale which will
// return an error if data loss is detected.
func (n Decimal128) IncreaseScaleBy(increase int32) Decimal128 {
	debug.Assert(increase >= 0, "invalid increase scale for decimal128")
	debug.Assert(increase <= 38, "invalid increase scale for decimal128")

	v := scaleMultipliers128[increase].BigInt()
	return Decimal128FromBigInt(v.Mul(n.BigInt(), v))
}

// ReduceScaleBy returns a new Decimal128 with the value scaled down by
// the desired amount and, if 'round' is true, the value will be rounded
// accordingly. Assumes 0 <= reduce <= 38. Any data loss from scaling
// is ignored. If you wish to prevent data loss, use Rescale which will
// return an error if data loss is detected.
func (n Decimal128) ReduceScaleBy(reduce int32, round bool) Decimal128 {
	debug.Assert(reduce >= 0, "invalid reduce scale for decimal128")
	debug.Assert(reduce <= 38, "invalid reduce scale for decimal128")

	if reduce == 0 {
		return n
	}

	divisor := scaleMultipliers128[reduce].BigInt()
	result, remainder := divisor.QuoRem(n.BigInt(), divisor, (&big.Int{}))
	if round {
		divisorHalf := scaleMultipliersHalf128[reduce]
		if remainder.Abs(remainder).Cmp(divisorHalf.BigInt()) != -1 {
			result.Add(result, big.NewInt(int64(n.Sign())))
		}
	}
	return Decimal128FromBigInt(result)
}

func (n Decimal128) rescaleWouldCauseDataLoss(deltaScale int64, multiplier Decimal128) (out Decimal128, loss bool) {
	var (
		value, result, remainder *big.Int
	)
	value = n.BigInt()
	if deltaScale < 0 {
		debug.Assert(multiplier.lo != 0 || multiplier.hi != 0, "multiplier needs to not be zero")
		result, remainder = (&big.Int{}).QuoRem(value, multiplier.BigInt(), (&big.Int{}))
		return Decimal128FromBigInt(result), remainder.Cmp(big.NewInt(0)) != 0
	}

	result = (&big.Int{}).Mul(value, multiplier.BigInt())
	if result.BitLen() > 127 {
		return Decimal128{}, true
	}
	return Decimal128FromBigInt(result), false
}

// Rescale returns a new Decimal128 with the value updated assuming
// the current value is scaled to originalScale with the new value scaled
// to newScale. If rescaling this way would cause data loss, an error is
// returned instead.
func (n Decimal128) Rescale(originalScale, newScale int32) (out Decimal128, err error) {
	if originalScale == newScale || n == (Decimal128{}) {
		return n, nil
	}

	deltaScale := int64(newScale) - int64(originalScale)
	absDeltaScale := deltaScale
	if absDeltaScale < 0 {
		absDeltaScale = -absDeltaScale
	}
	// Scaling any nonzero value by 10^39 or more overflows or drops every digit.
	if absDeltaScale >= int64(len(scaleMultipliers128)) {
		return Decimal128{}, errors.New("rescale data loss")
	}

	multiplier := scaleMultipliers128[absDeltaScale]
	var wouldHaveLoss bool
	out, wouldHaveLoss = n.rescaleWouldCauseDataLoss(deltaScale, multiplier)
	if wouldHaveLoss {
		err = errors.New("rescale data loss")
	}
	return
}

// Abs returns a new Decimal128 that contains the absolute value of n
func (n Decimal128) Abs() Decimal128 {
	switch n.Sign() {
	case -1:
		return n.Negate()
	}
	return n
}

// FitsInPrecision returns true or false if the value currently held by
// n would fit within precision (0 < prec <= 38) without losing any data.
func (n Decimal128) FitsInPrecision(prec int32) bool {
	debug.Assert(prec > 0, "precision must be > 0")
	debug.Assert(prec <= 38, "precision must be <= 38")
	return n.Abs().Less(scaleMultipliers128[prec])
}

func (n Decimal128) ToString(scale int32) string {
	if scale < -maxScale128 || scale > maxScale128 {
		panic("arrow/decimal128: scale out of range")
	}

	value := n.BigInt().String()
	digits := len(value)
	if value[0] == '-' {
		digits--
	}
	if digits > maxPrecision128 {
		return n.ToBigFloat(scale).Text('f', int(scale))
	}
	if scale <= 0 {
		if scale < 0 && value != "0" {
			value += strings.Repeat("0", int(-scale))
		}
		return value
	}

	negative := value[0] == '-'
	if negative {
		value = value[1:]
	}
	places := int(scale)
	var result string
	if len(value) <= places {
		result = "0." + strings.Repeat("0", places-len(value)) + value
	} else {
		at := len(value) - places
		result = value[:at] + "." + value[at:]
	}
	if negative {
		return "-" + result
	}
	return result
}

func Decimal128ScaleMultiplier(pow int) Decimal128 { return scaleMultipliers128[pow] }

func Decimal128HalfScaleMultiplier(pow int) Decimal128 { return scaleMultipliersHalf128[pow] }

var (
	scaleMultipliers128 = [...]Decimal128{
		Decimal128FromU64(1),
		Decimal128FromU64(10),
		Decimal128FromU64(100),
		Decimal128FromU64(1000),
		Decimal128FromU64(10000),
		Decimal128FromU64(100000),
		Decimal128FromU64(1000000),
		Decimal128FromU64(10000000),
		Decimal128FromU64(100000000),
		Decimal128FromU64(1000000000),
		Decimal128FromU64(10000000000),
		Decimal128FromU64(100000000000),
		Decimal128FromU64(1000000000000),
		Decimal128FromU64(10000000000000),
		Decimal128FromU64(100000000000000),
		Decimal128FromU64(1000000000000000),
		Decimal128FromU64(10000000000000000),
		Decimal128FromU64(100000000000000000),
		Decimal128FromU64(1000000000000000000),
		NewDecimal128(0, 10000000000000000000),
		NewDecimal128(5, 7766279631452241920),
		NewDecimal128(54, 3875820019684212736),
		NewDecimal128(542, 1864712049423024128),
		NewDecimal128(5421, 200376420520689664),
		NewDecimal128(54210, 2003764205206896640),
		NewDecimal128(542101, 1590897978359414784),
		NewDecimal128(5421010, 15908979783594147840),
		NewDecimal128(54210108, 11515845246265065472),
		NewDecimal128(542101086, 4477988020393345024),
		NewDecimal128(5421010862, 7886392056514347008),
		NewDecimal128(54210108624, 5076944270305263616),
		NewDecimal128(542101086242, 13875954555633532928),
		NewDecimal128(5421010862427, 9632337040368467968),
		NewDecimal128(54210108624275, 4089650035136921600),
		NewDecimal128(542101086242752, 4003012203950112768),
		NewDecimal128(5421010862427522, 3136633892082024448),
		NewDecimal128(54210108624275221, 12919594847110692864),
		NewDecimal128(542101086242752217, 68739955140067328),
		NewDecimal128(5421010862427522170, 687399551400673280),
	}

	scaleMultipliersHalf128 = [...]Decimal128{
		Decimal128FromU64(0),
		Decimal128FromU64(5),
		Decimal128FromU64(50),
		Decimal128FromU64(500),
		Decimal128FromU64(5000),
		Decimal128FromU64(50000),
		Decimal128FromU64(500000),
		Decimal128FromU64(5000000),
		Decimal128FromU64(50000000),
		Decimal128FromU64(500000000),
		Decimal128FromU64(5000000000),
		Decimal128FromU64(50000000000),
		Decimal128FromU64(500000000000),
		Decimal128FromU64(5000000000000),
		Decimal128FromU64(50000000000000),
		Decimal128FromU64(500000000000000),
		Decimal128FromU64(5000000000000000),
		Decimal128FromU64(50000000000000000),
		Decimal128FromU64(500000000000000000),
		Decimal128FromU64(5000000000000000000),
		NewDecimal128(2, 13106511852580896768),
		NewDecimal128(27, 1937910009842106368),
		NewDecimal128(271, 932356024711512064),
		NewDecimal128(2710, 9323560247115120640),
		NewDecimal128(27105, 1001882102603448320),
		NewDecimal128(271050, 10018821026034483200),
		NewDecimal128(2710505, 7954489891797073920),
		NewDecimal128(27105054, 5757922623132532736),
		NewDecimal128(271050543, 2238994010196672512),
		NewDecimal128(2710505431, 3943196028257173504),
		NewDecimal128(27105054312, 2538472135152631808),
		NewDecimal128(271050543121, 6937977277816766464),
		NewDecimal128(2710505431213, 14039540557039009792),
		NewDecimal128(27105054312137, 11268197054423236608),
		NewDecimal128(271050543121376, 2001506101975056384),
		NewDecimal128(2710505431213761, 1568316946041012224),
		NewDecimal128(27105054312137610, 15683169460410122240),
		NewDecimal128(271050543121376108, 9257742014424809472),
		NewDecimal128(2710505431213761085, 343699775700336640),
	}

	float64PowersOfTen128 = [...]float64{
		1e-38, 1e-37, 1e-36, 1e-35, 1e-34, 1e-33, 1e-32, 1e-31, 1e-30, 1e-29,
		1e-28, 1e-27, 1e-26, 1e-25, 1e-24, 1e-23, 1e-22, 1e-21, 1e-20, 1e-19,
		1e-18, 1e-17, 1e-16, 1e-15, 1e-14, 1e-13, 1e-12, 1e-11, 1e-10, 1e-9,
		1e-8, 1e-7, 1e-6, 1e-5, 1e-4, 1e-3, 1e-2, 1e-1, 1e0, 1e1,
		1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11,
		1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19, 1e20, 1e21,
		1e22, 1e23, 1e24, 1e25, 1e26, 1e27, 1e28, 1e29, 1e30, 1e31,
		1e32, 1e33, 1e34, 1e35, 1e36, 1e37, 1e38,
	}
)
