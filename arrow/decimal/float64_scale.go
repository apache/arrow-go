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
	"math"
	"math/big"
	"math/bits"
)

// Exact float64 scaling shared by the Decimal32, Decimal64, Decimal128 and
// Decimal256 conversions.

// float64Parts splits a finite v into m*2^e with m < 2^53, ignoring the sign.
func float64Parts(v float64) (m uint64, e int, ok bool) {
	b := math.Float64bits(v)
	m = b & (1<<52 - 1)
	switch exp := int(b>>52) & 0x7ff; exp {
	case 0x7ff:
		return 0, 0, false
	case 0:
		return m, -1074, true
	default:
		return m | 1<<52, exp - 1075, true
	}
}

// roundScaledFloat64 returns v*10^scale for a non-negative v, rounded to the
// nearest integer with ties to even, as the 128-bit value hi:lo. For scales
// in [-38, 38], ok is false only for non-finite v or a result needing more
// than 127 bits. Decimal256 can fall back to big.Int for wider values.
func roundScaledFloat64(v float64, scale int32) (hi, lo uint64, ok bool) {
	if scale < -maxScale256 || int(scale) >= len(pow10U128) {
		return 0, 0, false
	}
	if scale < 0 {
		return roundDividedFloat64(v, -scale)
	}
	if scale <= 22 {
		// 10^scale is exact in float64 here. Below 2^52 every half-integer is
		// a float64, so unless p itself is one, the exact product lies
		// strictly between the same two half-integers as p and rounding p is
		// exact. When p is a half-integer, the sign of the product's rounding
		// error decides.
		pow := float64PowersOfTen256[scale+76]
		if p := float64(v * pow); p < 1<<52 {
			r := math.RoundToEven(p)
			if p-r == 0.5 || r-p == 0.5 {
				if d := math.FMA(v, pow, -p); d > 0 {
					r = p + 0.5
				} else if d < 0 {
					r = p - 0.5
				}
			}
			return 0, uint64(r), true
		}
	}
	m, e, ok := float64Parts(v)
	if !ok {
		return 0, 0, false
	}
	if scale > 22 {
		return roundScaledMantissa192(m, e, pow10U128[scale])
	}
	// 10^scale < 2^74, so m*10^scale fits in 127 bits.
	hi, lo = bits.Mul64(m, pow10U128[scale].lo)
	hi += m * pow10U128[scale].hi
	if e >= 0 {
		n := 128 - bits.LeadingZeros64(hi)
		if hi == 0 {
			n = 64 - bits.LeadingZeros64(lo)
		}
		if n+e > 127 {
			return 0, 0, false
		}
		if e >= 64 {
			return lo << (e - 64), 0, true
		}
		return hi<<e | lo>>(64-e), lo << e, true
	}
	k := -e
	if k >= 128 {
		// m*10^scale < 2^127, so the product is below 1/2.
		return 0, 0, true
	}
	// half is the bit just below the units digit, sticky says whether any
	// lower bit is set; then shift the fraction out.
	var half, sticky bool
	if j := k - 1; j >= 64 {
		half = hi>>(j-64)&1 == 1
		sticky = lo != 0 || hi&(1<<(j-64)-1) != 0
	} else {
		half = lo>>j&1 == 1
		sticky = lo&(1<<j-1) != 0
	}
	if k >= 64 {
		hi, lo = 0, hi>>(k-64)
	} else {
		hi, lo = hi>>k, lo>>k|hi<<(64-k)
	}
	if half && (sticky || lo&1 == 1) {
		var carry uint64
		lo, carry = bits.Add64(lo, 1, 0)
		hi += carry
	}
	return hi, lo, true
}

// roundScaledMantissa192 is roundScaledFloat64 for 22 < scale <= 38: it
// rounds m*2^e*pw, where m < 2^53 and pw = 10^scale < 2^127, from the exact
// product m*pw < 2^180 held in three 64-bit limbs.
func roundScaledMantissa192(m uint64, e int, pw struct{ hi, lo uint64 }) (hi, lo uint64, ok bool) {
	if e >= 0 {
		// v >= 2^52, so the product is at least 2^52*10^23 > 2^127.
		return 0, 0, false
	}
	// x = m*pw, least significant limb first.
	h0, l0 := bits.Mul64(m, pw.lo)
	h1, l1 := bits.Mul64(m, pw.hi)
	mid, carry := bits.Add64(h0, l1, 0)
	x0, x1, x2 := l0, mid, h1+carry
	k := -e
	if k > 180 {
		// x < 2^180, so the product is below 1/2.
		return 0, 0, true
	}
	// half is the bit just below the units digit, sticky says whether any
	// lower bit is set; then shift the fraction out.
	j := k - 1
	var half, sticky bool
	switch s := uint(j % 64); j / 64 {
	case 0:
		half, sticky = x0>>s&1 == 1, x0&(1<<s-1) != 0
	case 1:
		half, sticky = x1>>s&1 == 1, x0 != 0 || x1&(1<<s-1) != 0
	default:
		half, sticky = x2>>s&1 == 1, x0 != 0 || x1 != 0 || x2&(1<<s-1) != 0
	}
	var q0, q1, q2 uint64
	switch s := uint(k % 64); k / 64 {
	case 0:
		q0, q1, q2 = x0>>s|x1<<(64-s), x1>>s|x2<<(64-s), x2>>s
	case 1:
		q0, q1 = x1>>s|x2<<(64-s), x2>>s
	default:
		q0 = x2 >> s
	}
	if half && (sticky || q0&1 == 1) {
		q0, carry = bits.Add64(q0, 1, 0)
		q1, carry = bits.Add64(q1, 0, carry)
		q2 += carry
	}
	if q2 != 0 || q1>>63 != 0 {
		return 0, 0, false
	}
	return q1, q0, true
}

// roundDividedFloat64 rounds v / 10^places for 1 <= places <= 76. Every
// halfway point is an integer. A fractional part can only affect the result
// when the integer part lands exactly on a tie, in which case we round up.
func roundDividedFloat64(v float64, places int32) (hi, lo uint64, ok bool) {
	if v < 0x1p64 {
		if places > 19 {
			return 0, 0, true
		}
		n, d := uint64(v), pow10U128[places].lo
		q, r := n/d, n%d
		if r > d/2 || (r == d/2 && (q&1 != 0 || float64(n) != v)) {
			q++
		}
		return 0, q, true
	}
	if v >= 0x1p256 || math.IsNaN(v) {
		return 0, 0, false
	}
	// Above 2^64 the input is integral. For Decimal128, any value that
	// could fit after division is below 10^76 < 2^256.
	q, r := divModU256(splitPositiveFloat64_256(v).arr, scaleMultipliers256[places].arr)
	if c := cmpU256(r, scaleMultipliersHalf256[places].arr); c > 0 || (c == 0 && q[0]&1 != 0) {
		q = incU256(q)
	}
	return q[1], q[0], q[3]|q[2] == 0 && q[1] < 1<<63
}

// roundScaledFloat64Big returns v*10^scale rounded to the nearest integer, ties to
// even, computed exactly from the binary value of a non-negative v. It returns
// nil when v is not finite.
func roundScaledFloat64Big(v float64, scale int32) *big.Int {
	m, e, ok := float64Parts(v)
	if !ok {
		return nil
	}
	c := new(big.Int).SetUint64(m)
	if scale < 0 {
		d := scaleMultipliersBig256[-scale]
		if e >= 0 {
			c.Lsh(c, uint(e))
		} else {
			d = new(big.Int).Lsh(d, uint(-e))
		}
		r := new(big.Int)
		c.QuoRem(c, d, r)
		if cmp := r.Lsh(r, 1).Cmp(d); cmp > 0 || (cmp == 0 && c.Bit(0) != 0) {
			c.Add(c, bigIntOne)
		}
		return c
	}
	c.Mul(c, scaleMultipliersBig256[scale])
	if e >= 0 {
		return c.Lsh(c, uint(e))
	}
	k := uint(-e)
	half := c.Bit(int(k-1)) == 1
	sticky := c.TrailingZeroBits() < k-1
	c.Rsh(c, k)
	if half && (sticky || c.Bit(0) == 1) {
		c.Add(c, bigIntOne)
	}
	return c
}

var (
	bigIntOne = big.NewInt(1)
	// pow10U128 holds 10^i as 128-bit values, up to 10^38 < 2^127.
	pow10U128 = func() (t [39]struct{ hi, lo uint64 }) {
		t[0].lo = 1
		for i := 1; i < len(t); i++ {
			hi, lo := bits.Mul64(t[i-1].lo, 10)
			t[i].hi, t[i].lo = t[i-1].hi*10+hi, lo
		}
		return t
	}()
)
