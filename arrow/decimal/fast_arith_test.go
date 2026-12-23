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

package decimal_test

import (
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// result formats what f returns, or the value it panics with.
func result(f func() []any) (s string) {
	defer func() {
		if r := recover(); r != nil {
			s = fmt.Sprint("panic: ", r)
		}
	}()
	return fmt.Sprint(f()...)
}

type wideDecimal[T any] interface {
	decimal.Decimal128 | decimal.Decimal256
	Div(T) (res, rem T)
	Rescale(int32, int32) (T, error)
	IncreaseScaleBy(int32) T
	ReduceScaleBy(int32, bool) T
	BigInt() *big.Int
}

// testFixedWidth compares the scaling methods and Div with big.Int. words is
// the number of 64-bit words of T.
func testFixedWidth[T wideDecimal[T]](t *testing.T, words, maxScale int, fromBig func(*big.Int) T, extra func(a, b T)) {
	r := rand.New(rand.NewPCG(1, 2))
	one := big.NewInt(1)
	limit := new(big.Int).Lsh(one, uint(64*words-1))
	pow10 := func(k int) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(k)), nil) }

	// Words of all zeros or ones and single bits reach the carries and the
	// quotient corrections that uniformly random words almost never do.
	word := func() uint64 {
		return []uint64{0, 1, 1 << 63, 1<<63 - 1, ^uint64(0), ^uint64(0) >> r.IntN(64), r.Uint64()}[r.IntN(7)]
	}
	random := func() T {
		v := new(big.Int)
		for range 1 + r.IntN(words) {
			v.Lsh(v, 64).Or(v, new(big.Int).SetUint64(word()))
		}
		v.Mod(v, limit)
		switch r.IntN(4) {
		case 0:
			v.Neg(v)
		case 1:
			v.Sub(v, limit)
			if v.CmpAbs(limit) == 0 {
				v.Add(v, one)
			}
		}
		return fromBig(v)
	}
	equal := func(what string, got, want func() []any) {
		t.Helper()
		require.Equal(t, result(want), result(got), what)
	}
	check := func(n T, k int) {
		t.Helper()
		b, m := n.BigInt(), pow10(k)
		up := new(big.Int).Mul(b, m)
		equal(fmt.Sprintf("%v up %d", b, k), func() []any { return []any{n.IncreaseScaleBy(int32(k))} },
			func() []any { return []any{fromBig(up)} })
		out, err := n.Rescale(0, int32(k))
		if up.CmpAbs(limit) < 0 {
			require.NoError(t, err)
			require.Equal(t, fromBig(up), out, "%v rescale up %d", b, k)
		} else {
			require.Error(t, err, "%v rescale up %d", b, k)
			require.Zero(t, out, "%v rescale up %d", b, k)
		}

		q, rem := new(big.Int).QuoRem(b, m, new(big.Int))
		require.Equal(t, fromBig(q), n.ReduceScaleBy(int32(k), false), "%v down %d", b, k)
		out, err = n.Rescale(int32(k), 0)
		require.Equal(t, fromBig(q), out, "%v rescale down %d", b, k)
		require.Equal(t, rem.Sign() != 0, err != nil, "%v rescale down %d", b, k)
		if rem.Lsh(rem, 1).CmpAbs(m) >= 0 {
			q.Add(q, big.NewInt(int64(b.Sign())))
		}
		require.Equal(t, fromBig(q), n.ReduceScaleBy(int32(k), true), "%v round %d", b, k)
	}

	for k := 1; k <= maxScale; k++ {
		half := new(big.Int).Rsh(pow10(k), 1)
		most := new(big.Int).Quo(new(big.Int).Sub(limit, one), pow10(k))
		for _, q := range []*big.Int{new(big.Int), one, new(big.Int).Sub(most, one), most} {
			// Exact multiples, ties and their neighbours.
			for _, rem := range []*big.Int{new(big.Int), half} {
				for d := int64(-1); d <= 1; d++ {
					v := new(big.Int).Mul(q, pow10(k))
					v.Add(v, rem).Add(v, big.NewInt(d))
					if v.CmpAbs(limit) < 0 {
						check(fromBig(v), k)
						check(fromBig(v.Neg(v)), k)
					}
				}
			}
		}
		for range 50 {
			check(random(), k)
		}
	}
	for range 20000 {
		a, b := random(), random()
		equal(fmt.Sprintf("%v / %v", a.BigInt(), b.BigInt()), func() []any {
			q, m := a.Div(b)
			return []any{q, m}
		}, func() []any {
			q, m := new(big.Int).QuoRem(a.BigInt(), b.BigInt(), new(big.Int))
			return []any{fromBig(q), fromBig(m)}
		})
		if extra != nil {
			extra(a, b)
		}
	}
}

func TestFixedWidthMatchesBigInt(t *testing.T) {
	t.Run("Decimal128", func(t *testing.T) {
		testFixedWidth(t, 2, 38, decimal.Decimal128FromBigInt, nil)
	})
	t.Run("Decimal256", func(t *testing.T) {
		testFixedWidth(t, 4, 76, decimal.Decimal256FromBigInt, func(a, b decimal.Decimal256) {
			require.Equal(t, result(func() []any {
				return []any{decimal.Decimal256FromBigInt(new(big.Int).Mul(a.BigInt(), b.BigInt()))}
			}), result(func() []any { return []any{a.Mul(b)} }), "%v * %v", a.BigInt(), b.BigInt())
		})
	})
}

// testFixedWidthLimits covers what testFixedWidth leaves out: the minimum,
// which has no positive counterpart, and scale changes of 0 and above maxScale.
func testFixedWidthLimits[T wideDecimal[T]](t *testing.T, lowest T, maxScale int32, overflow string, from func(int64) T, fromBig func(*big.Int) T) {
	assert.PanicsWithValue(t, overflow, func() { lowest.Div(from(1)) })
	assert.PanicsWithValue(t, overflow, func() { lowest.Div(from(-1)) })
	assert.PanicsWithValue(t, overflow, func() { lowest.IncreaseScaleBy(0) })
	assert.Panics(t, func() { lowest.Div(from(0)) })

	q, rem := lowest.Div(lowest)
	assert.Equal(t, from(1), q)
	assert.Zero(t, rem)
	q, rem = from(7).Div(lowest)
	assert.Zero(t, q)
	assert.Equal(t, from(7), rem)

	tenth := fromBig(new(big.Int).Quo(lowest.BigInt(), big.NewInt(10)))
	assert.Equal(t, tenth, lowest.ReduceScaleBy(1, false))
	out, err := lowest.Rescale(1, 0)
	assert.EqualError(t, err, "rescale data loss")
	assert.Equal(t, tenth, out)
	out, err = lowest.Rescale(0, 1)
	assert.EqualError(t, err, "rescale data loss")
	assert.Zero(t, out)

	for _, v := range []T{lowest, from(-15), from(0), from(15)} {
		assert.Equal(t, v, v.ReduceScaleBy(0, false))
		assert.Equal(t, v, v.ReduceScaleBy(0, true))
		out, err := v.Rescale(3, 3)
		assert.NoError(t, err)
		assert.Equal(t, v, out)
	}
	for _, scales := range [][2]int32{{0, maxScale + 1}, {maxScale + 1, 0}, {math.MinInt32, math.MaxInt32}} {
		out, err := from(1).Rescale(scales[0], scales[1])
		assert.EqualError(t, err, "rescale data loss")
		assert.Zero(t, out)
		_, err = from(0).Rescale(scales[0], scales[1])
		assert.NoError(t, err)
	}
}

func TestFixedWidthLimits(t *testing.T) {
	t.Run("Decimal128", func(t *testing.T) {
		testFixedWidthLimits(t, decimal.NewDecimal128(math.MinInt64, 0), 38,
			"arrow/decimal128: cannot represent value larger than 128bits",
			decimal.Decimal128FromI64, decimal.Decimal128FromBigInt)
	})
	t.Run("Decimal256", func(t *testing.T) {
		lowest := decimal.NewDecimal256(1<<63, 0, 0, 0)
		overflow := "arrow/decimal256: cannot represent value larger than 256bits"
		testFixedWidthLimits(t, lowest, 76, overflow, decimal.Decimal256FromI64, decimal.Decimal256FromBigInt)
		assert.PanicsWithValue(t, overflow, func() { lowest.Mul(decimal.Decimal256FromI64(1)) })
		assert.Zero(t, lowest.Mul(decimal.Decimal256{}))
	})
}

func benchmarkRescale[T wideDecimal[T]](b *testing.B, from func(int64) T) {
	vals := make([]T, 1024)
	for i := range vals {
		vals[i] = from(int64(i-512) * 1_234_560_000)
	}
	for _, newScale := range []int32{14, 6} {
		b.Run(fmt.Sprintf("10to%d", newScale), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for _, v := range vals {
					if _, err := v.Rescale(10, newScale); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func BenchmarkRescale(b *testing.B) {
	b.Run("Decimal128", func(b *testing.B) { benchmarkRescale(b, decimal.Decimal128FromI64) })
	b.Run("Decimal256", func(b *testing.B) { benchmarkRescale(b, decimal.Decimal256FromI64) })
}

func BenchmarkDecimal128Div(b *testing.B) {
	for _, bm := range []struct{ name, num, div string }{
		{"64by64", "123456789012345678", "9876543"},
		{"128by64", "12345678901234567890123456789012345678", "9876543210987"},
		{"128by128", "12345678901234567890123456789012345678", "98765432109876543210987"},
	} {
		b.Run(bm.name, func(b *testing.B) {
			num, _ := new(big.Int).SetString(bm.num, 10)
			div, _ := new(big.Int).SetString(bm.div, 10)
			d := decimal.Decimal128FromBigInt(div)
			vals := make([]decimal.Decimal128, 1024)
			for i := range vals {
				v := new(big.Int).Sub(num, big.NewInt(int64(i)*7919))
				if i%2 == 1 {
					v.Neg(v)
				}
				vals[i] = decimal.Decimal128FromBigInt(v)
			}
			b.ReportAllocs()
			for b.Loop() {
				for _, v := range vals {
					v.Div(d)
				}
			}
		})
	}
}
