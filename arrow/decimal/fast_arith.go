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
	"math/big"
	"math/bits"
)

// The helpers below work on unsigned magnitudes held in fixed-size integers,
// so decimal arithmetic does not allocate a big.Int per value. Results that
// need the sign bit are reported as overflow, like Decimal128FromBigInt and
// Decimal256FromBigInt do.
const (
	errMsgOverflow128 = "arrow/decimal128: cannot represent value larger than 128bits"
	errMsgOverflow256 = "arrow/decimal256: cannot represent value larger than 256bits"
)

type (
	u128 struct{ lo, hi uint64 }
	u256 = [4]uint64 // little endian, like Decimal256
)

// dec128Magnitude returns |n| and a sign mask, which is all ones when n is negative.
func dec128Magnitude(n Decimal128) (u128, uint64) {
	sign := uint64(n.hi >> 63)
	return negateIf128(u128{n.lo, uint64(n.hi)}, sign), sign
}

func dec128FromMagnitude(mag u128, sign uint64) Decimal128 {
	v := negateIf128(mag, sign)
	return Decimal128{lo: v.lo, hi: int64(v.hi)}
}

func dec256Magnitude(n Decimal256) (u256, uint64) {
	sign := uint64(int64(n.arr[3]) >> 63)
	return negateIf256(n.arr, sign), sign
}

func dec256FromMagnitude(mag u256, sign uint64) Decimal256 {
	return Decimal256{negateIf256(mag, sign)}
}

// negateIf128 returns the two's complement of v if mask is all ones and v if
// it is zero. Not branching on the sign matters for data with mixed signs.
func negateIf128(v u128, mask uint64) u128 {
	lo, c := bits.Add64(v.lo^mask, mask&1, 0)
	hi, _ := bits.Add64(v.hi^mask, 0, c)
	return u128{lo, hi}
}

func negateIf256(v u256, mask uint64) u256 {
	r0, c := bits.Add64(v[0]^mask, mask&1, 0)
	r1, c := bits.Add64(v[1]^mask, 0, c)
	r2, c := bits.Add64(v[2]^mask, 0, c)
	r3, _ := bits.Add64(v[3]^mask, 0, c)
	return u256{r0, r1, r2, r3}
}

func incU128(v u128) u128 {
	lo, c := bits.Add64(v.lo, 1, 0)
	return u128{lo, v.hi + c}
}

func incU256(v u256) u256 {
	var c uint64 = 1
	for i := range v {
		v[i], c = bits.Add64(v[i], 0, c)
	}
	return v
}

func cmpU128(a, b u128) int {
	switch {
	case a == b:
		return 0
	case a.hi > b.hi || a.hi == b.hi && a.lo > b.lo:
		return 1
	}
	return -1
}

func cmpU256(a, b u256) int {
	for i := len(a) - 1; i >= 0; i-- {
		if a[i] != b[i] {
			if a[i] > b[i] {
				return 1
			}
			return -1
		}
	}
	return 0
}

// mulU128 returns the low and high half of a*b.
func mulU128(a, b u128) (lo, hi u128) {
	h0, l0 := bits.Mul64(a.lo, b.lo)
	h1, l1 := bits.Mul64(a.lo, b.hi)
	h2, l2 := bits.Mul64(a.hi, b.lo)
	h3, l3 := bits.Mul64(a.hi, b.hi)
	p1, c1 := bits.Add64(h0, l1, 0)
	p2, c2 := bits.Add64(h1, l3, c1)
	p3 := h3 + c2
	p1, c1 = bits.Add64(p1, l2, 0)
	p2, c2 = bits.Add64(p2, h2, c1)
	return u128{l0, p1}, u128{p2, p3 + c2}
}

// mulPow10U128 returns v*10^k and whether it is less than 2^127. The product is
// only valid if it is.
func mulPow10U128(v u128, k int) (u128, bool) {
	m := scaleMultipliers128[k]
	lo, hi := mulU128(v, u128{m.lo, uint64(m.hi)})
	return lo, hi == u128{} && lo.hi>>63 == 0
}

func lenU256(v u256) int {
	n := len(v)
	for n > 0 && v[n-1] == 0 {
		n--
	}
	return n
}

// mulU256 returns a*b and whether it is less than 2^255. The product is only
// valid if it is.
func mulU256(a, b u256) (u256, bool) {
	na, nb := lenU256(a), lenU256(b)
	if na == 0 || nb == 0 {
		return u256{}, true
	}
	if na+nb > 5 {
		return u256{}, false // at least 2^256
	}
	var p [5]uint64
	for i := 0; i < na; i++ {
		var carry uint64
		for j := 0; j < nb; j++ {
			h, l := bits.Mul64(a[i], b[j])
			var c uint64
			l, c = bits.Add64(l, carry, 0)
			h += c
			p[i+j], c = bits.Add64(p[i+j], l, 0)
			carry = h + c
		}
		p[i+nb] = carry
	}
	return u256{p[0], p[1], p[2], p[3]}, p[4] == 0 && p[3]>>63 == 0
}

// pow10Recip128[k] is floor(2^128 / 10^k), for k > 0.
var pow10Recip128 = func() (t [39]u128) {
	for k := 1; k < len(t); k++ {
		q := new(big.Int).Lsh(big.NewInt(1), 128)
		q.Quo(q, scaleMultipliers128[k].BigInt())
		t[k] = u128{q.Uint64(), new(big.Int).Rsh(q, 64).Uint64()}
	}
	return t
}()

// divModPow10U128 divides v by 10^k, for k > 0. Multiplying by the rounded
// down reciprocal gives the quotient or one less, so it needs at most one
// correction.
func divModPow10U128(v u128, k int) (q, r u128) {
	m := scaleMultipliers128[k]
	d := u128{m.lo, uint64(m.hi)}
	_, q = mulU128(v, pow10Recip128[k])
	p, _ := mulU128(q, d)
	r = subU128(v, p)
	if cmpU128(r, d) >= 0 {
		q, r = incU128(q), subU128(r, d)
	}
	return q, r
}

func subU128(a, b u128) u128 {
	lo, c := bits.Sub64(a.lo, b.lo, 0)
	hi, _ := bits.Sub64(a.hi, b.hi, c)
	return u128{lo, hi}
}

// divModU128 divides n by d, which must not be zero.
func divModU128(n, d u128) (q, r u128) {
	if d.hi == 0 {
		q.hi, r.lo = bits.Div64(0, n.hi, d.lo)
		q.lo, r.lo = bits.Div64(r.lo, n.lo, d.lo)
		return q, r
	}

	// The quotient fits in one word. Dividing n/2 by the top 64 bits of d gives
	// an estimate that is at most one too large, so after subtracting one it is
	// exact or one too small.
	s := bits.LeadingZeros64(d.hi)
	q.lo, _ = bits.Div64(n.hi>>1, n.hi<<63|n.lo>>1, d.hi<<s|d.lo>>(64-s))
	q.lo >>= 63 - s
	if q.lo != 0 {
		q.lo--
	}
	p, _ := mulU128(q, d)
	r = subU128(n, p)
	if cmpU128(r, d) >= 0 {
		q.lo++
		r = subU128(r, d)
	}
	return q, r
}

// divModU256 divides n by d, which must not be zero. This is Knuth's
// algorithm D with 64-bit digits.
func divModU256(n, d u256) (q, r u256) {
	nl, dl := lenU256(n), lenU256(d)
	if nl < dl {
		return q, n
	}
	if dl == 1 {
		for i := nl - 1; i >= 0; i-- {
			q[i], r[0] = bits.Div64(r[0], n[i], d[0])
		}
		return q, r
	}

	// Shift so that the top bit of the divisor is set. Go defines x>>64 as 0,
	// so a shift of zero needs no special case.
	s := bits.LeadingZeros64(d[dl-1])
	var v u256
	var u [5]uint64
	for i := dl - 1; i > 0; i-- {
		v[i] = d[i]<<s | d[i-1]>>(64-s)
	}
	v[0] = d[0] << s
	u[nl] = n[nl-1] >> (64 - s)
	for i := nl - 1; i > 0; i-- {
		u[i] = n[i]<<s | n[i-1]>>(64-s)
	}
	u[0] = n[0] << s

	for j := nl - dl; j >= 0; j-- {
		// The estimate is at most two too large.
		qhat := ^uint64(0)
		if u[j+dl] < v[dl-1] {
			qhat, _ = bits.Div64(u[j+dl], u[j+dl-1], v[dl-1])
		}
		var carry, borrow uint64
		for i := 0; i < dl; i++ {
			h, l := bits.Mul64(qhat, v[i])
			var c uint64
			l, c = bits.Add64(l, carry, 0)
			carry = h + c
			u[j+i], borrow = bits.Sub64(u[j+i], l, borrow)
		}
		u[j+dl], borrow = bits.Sub64(u[j+dl], carry, borrow)
		for borrow != 0 {
			qhat--
			var c uint64
			for i := 0; i < dl; i++ {
				u[j+i], c = bits.Add64(u[j+i], v[i], c)
			}
			u[j+dl], c = bits.Add64(u[j+dl], 0, c)
			borrow -= c
		}
		q[j] = qhat
	}
	for i := 0; i < dl; i++ {
		r[i] = u[i]>>s | u[i+1]<<(64-s)
	}
	return q, r
}
