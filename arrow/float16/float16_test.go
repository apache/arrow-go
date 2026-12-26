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

package float16

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestFloat16(t *testing.T) {
	cases := map[Num]float32{
		{bits: 0x3c00}: 1,
		{bits: 0x4000}: 2,
		{bits: 0xc000}: -2,
		{bits: 0x0000}: 0,
		{bits: 0x5b8f}: 241.875,
		{bits: 0xdb8f}: -241.875,
		{bits: 0x48c8}: 9.5625,
		{bits: 0xc8c8}: -9.5625,
	}
	for k, v := range cases {
		f := k.Float32()
		assert.Equal(t, v, f, "float32 values should be the same")
		i := New(v)
		assert.Equal(t, k, i, "float16 values should be the same")
		assert.Equal(t, k.Uint16(), i.Uint16(), "float16 values should be the same")
		assert.Equal(t, k.String(), fmt.Sprintf("%v", v), "string representation differ")
	}
}

func TestAdd(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  Num
		want Num
	}{
		{Num{bits: 0x0000}, Num{bits: 0x0000}, Num{bits: 0x0000}}, // 0 + 0 = 0
		{Num{bits: 0x3c00}, Num{bits: 0x4000}, Num{bits: 0x4200}}, // 1 + 2 = 3
		{Num{bits: 0x4248}, Num{bits: 0x3245}, Num{bits: 0x42AC}}, // 3.141 + 0.196 = 3.336
	} {
		t.Run("add", func(t *testing.T) {
			n := tc.n.Add(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestSub(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  Num
		want Num
	}{
		{Num{bits: 0x0000}, Num{bits: 0x0000}, Num{bits: 0x0000}}, // 0 - 0 = 0
		{Num{bits: 0x3c00}, Num{bits: 0x4000}, Num{bits: 0xBC00}}, // 1 - 2 = -1
		{Num{bits: 0x4248}, Num{bits: 0x3245}, Num{bits: 0x41E4}}, // 3.141 - 0.196 = 2.945
	} {
		t.Run("sub", func(t *testing.T) {
			n := tc.n.Sub(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestMul(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  Num
		want Num
	}{
		{Num{bits: 0x0000}, Num{bits: 0x0000}, Num{bits: 0x0000}}, // 0 * 0 = 0
		{Num{bits: 0x3c00}, Num{bits: 0x4000}, Num{bits: 0x4000}}, // 1 * 2 = 2
		{Num{bits: 0x4248}, Num{bits: 0x3245}, Num{bits: 0x38EC}}, // 3.141 * 0.196 = 0.6153
	} {
		t.Run("mul", func(t *testing.T) {
			n := tc.n.Mul(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestDiv(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  Num
		want Num
	}{
		{Num{bits: 0x0000}, Num{bits: 0x3c00}, Num{bits: 0x0000}}, // 0 / 1 = 0
		{Num{bits: 0x3c00}, Num{bits: 0x4000}, Num{bits: 0x3800}}, // 1 / 2 = 0.5
		{Num{bits: 0x4248}, Num{bits: 0x3245}, Num{bits: 0x4C02}}, // 3.141 * 0.196 = 16.03
	} {
		t.Run("div", func(t *testing.T) {
			n := tc.n.Div(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestGreater(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  Num
		want bool
	}{
		{Num{bits: 0x3c00}, Num{bits: 0x4000}, false}, // 1 > 2 = false
		{Num{bits: 0x4900}, Num{bits: 0x4900}, false}, // 10 == 10 = false
		{Num{bits: 0x4248}, Num{bits: 0x3245}, true},  // 3.141 > 0.196 = true
	} {
		t.Run("greater", func(t *testing.T) {
			n := tc.n.Greater(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestLess(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  Num
		want bool
	}{
		{Num{bits: 0x3c00}, Num{bits: 0x4000}, true},  // 1 < 2 = true
		{Num{bits: 0x4900}, Num{bits: 0x4900}, false}, // 10 == 10 = false
		{Num{bits: 0x4248}, Num{bits: 0x3245}, false}, // 3.141 < 0.196 = false
	} {
		t.Run("less", func(t *testing.T) {
			n := tc.n.Less(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestCmp(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  Num
		want int
	}{
		{Num{bits: 0x3c00}, Num{bits: 0x4000}, -1}, // cmp(1, 2) = -1
		{Num{bits: 0x4900}, Num{bits: 0x4900}, 0},  // cmp(10, 10) = 0
		{Num{bits: 0x4248}, Num{bits: 0x3245}, 1},  // cmp(3.141, 0.196) = 1
	} {
		t.Run("cmp", func(t *testing.T) {
			n := tc.n.Cmp(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestMax(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  []Num
		want Num
	}{
		{Num{bits: 0x3c00}, []Num{{bits: 0x4000}, {bits: 0x4580}, {bits: 0x3C00}, {bits: 0x4247}}, Num{bits: 0x4580}}, // max(2, 5.5, 1, 3.14) = 5.5
		{Num{bits: 0x4248}, []Num{{bits: 0xC000}, {bits: 0xC580}, {bits: 0x3C00}, {bits: 0x4247}}, Num{bits: 0x4248}}, // max(-2, -5.5, 1, 3.14) = 3.14
	} {
		t.Run("max", func(t *testing.T) {
			n := Max(tc.n, tc.rhs...)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestMin(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		rhs  []Num
		want Num
	}{
		{Num{bits: 0x3c00}, []Num{{bits: 0x4000}, {bits: 0x4580}, {bits: 0x3C00}, {bits: 0x4247}}, Num{bits: 0x3C00}}, // min(2, 5.5, 1, 3.14) = 1
		{Num{bits: 0x4248}, []Num{{bits: 0x4000}, {bits: 0xC580}, {bits: 0xBC00}, {bits: 0x4247}}, Num{bits: 0xC580}}, // min(2, -5.5, -1, 3.14) = -5.5
	} {
		t.Run("min", func(t *testing.T) {
			n := Min(tc.n, tc.rhs...)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestAbs(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		want Num
	}{
		{Num{bits: 0x4580}, Num{bits: 0x4580}}, // 5.5
		{Num{bits: 0x0000}, Num{bits: 0x0000}}, // 0
		{Num{bits: 0xC580}, Num{bits: 0x4580}}, // -5.5
	} {
		t.Run("abs", func(t *testing.T) {
			n := tc.n.Abs()
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestSign(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		want int
	}{
		{Num{bits: 0x4580}, 1},  // 5.5
		{Num{bits: 0x0000}, 0},  // 0
		{Num{bits: 0x8000}, 0},  // -0
		{Num{bits: 0xC580}, -1}, // -5.5
	} {
		t.Run("sign", func(t *testing.T) {
			n := tc.n.Sign()
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestSignbit(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		want bool
	}{
		{Num{bits: 0x4580}, false}, // 5.5
		{Num{bits: 0x0000}, false}, // 0
		{Num{bits: 0x8000}, true},  // -0
		{Num{bits: 0xC580}, true},  // -5.5
	} {
		t.Run("signbit", func(t *testing.T) {
			n := tc.n.Signbit()
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestIsNaN(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		want bool
	}{
		{NaN(), true},
		{NaN().Negate(), true},
		{Inf(), false},
		{Inf().Negate(), false},
		{Num{bits: 0x7c01}, true}, // nan
		{Num{bits: 0xfc01}, true}, // -nan
		{Num{bits: 0x7e00}, true}, // nan
		{Num{bits: 0xfe00}, true}, // -nan
	} {
		t.Run("isnan", func(t *testing.T) {
			n := tc.n.IsNaN()
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestIsInf(t *testing.T) {
	for _, tc := range []struct {
		n    Num
		want bool
	}{
		{Inf(), true},
		{Inf().Negate(), true},
		{NaN(), false},
		{NaN().Negate(), false},
		{Num{bits: 0x7c01}, false},
		{Num{bits: 0xfc01}, false},
		{Num{bits: 0x7e00}, false},
		{Num{bits: 0xfe00}, false},
		{MaxNum, false},
		{MinNum, false},
		{Num{bits: 0x0000}, false},
		{Num{bits: 0x8000}, false},
		{Num{bits: 0x0001}, false},
	} {
		t.Run(fmt.Sprintf("0x%04x", tc.n.Uint16()), func(t *testing.T) {
			assert.Equal(t, tc.want, tc.n.IsInf())
		})
	}
}

func TestSubnormalAndSpecialFloat32Conversions(t *testing.T) {
	// Exhaustively check all 65,536 binary16 encodings for subnormal, Inf, NaN, and round-trip handling.
	for u := uint32(0); u <= 0xffff; u++ {
		n := FromBits(uint16(u))
		f32 := n.Float32()
		f64 := float64(f32)

		assert.Equal(t, math.IsNaN(f64), n.IsNaN(), "IsNaN mismatch for 0x%04x", u)
		assert.Equal(t, math.IsInf(f64, 0), n.IsInf(), "IsInf mismatch for 0x%04x", u)
		assert.False(t, n.IsNaN() && n.IsInf(), "cannot be both NaN and Inf for 0x%04x", u)

		exp := (u >> 10) & 0x1f
		frac := u & 0x3ff
		if exp == 0 && frac != 0 {
			expected := float32(math.Ldexp(float64(frac), -24))
			if n.Signbit() {
				expected = -expected
			}
			assert.Equal(t, expected, f32, "subnormal Float32 mismatch for 0x%04x", u)
		}

		roundTrip := New(f32)
		assert.Equal(t, n, roundTrip, "round-trip mismatch for 0x%04x", u)
	}

	// Float32 subnormals must underflow to signed zero in float16.
	assert.Equal(t, uint16(0x0000), New(math.Float32frombits(0x00400000)).Uint16())
	assert.Equal(t, uint16(0x0000), New(math.Float32frombits(0x00000001)).Uint16())
	assert.Equal(t, uint16(0x8000), New(math.Float32frombits(0x80400000)).Uint16())

	// Float32 NaNs whose payload only occupies the lower 13 bits must remain NaN, not Inf.
	posLowNaN := New(math.Float32frombits(0x7f800001))
	assert.True(t, posLowNaN.IsNaN())
	assert.False(t, posLowNaN.IsInf())
	assert.False(t, posLowNaN.Signbit())

	negLowNaN := New(math.Float32frombits(0xff800001))
	assert.True(t, negLowNaN.IsNaN())
	assert.False(t, negLowNaN.IsInf())
	assert.True(t, negLowNaN.Signbit())
}

func TestNewRoundsToNearestEven(t *testing.T) {
	for _, tc := range []struct {
		f32  uint32
		want uint16
	}{
		{0x3e99999a, 0x34cd}, // 0.3
		{0xbe99999a, 0xb4cd}, // -0.3
		{0x45003000, 0x6802}, // 2051
		{0x45001000, 0x6800}, // 2049, tie rounds down to even
		{0x3f803000, 0x3c02}, // 1 + 3*2^-11, tie rounds up to even
		{0x3f801080, 0x3c01}, // just above a tie
		{0x477fef00, 0x7bff}, // 65519
		{0x477ff000, 0x7c00}, // 65520 overflows to +Inf
		{0xc77ff000, 0xfc00}, // -65520 overflows to -Inf
		{0x33d6bf95, 0x0002}, // 1e-7, subnormal
		{0x33c00000, 0x0002}, // 3*2^-25, subnormal tie rounds up to even
		{0x33000000, 0x0000}, // 2^-25, tie rounds down to zero
		{0x387ff000, 0x0400}, // 2^-14 - 2^-26 rounds up to the smallest normal
	} {
		got := New(math.Float32frombits(tc.f32))
		assert.Equalf(t, tc.want, got.Uint16(), "New(%g)", math.Float32frombits(tc.f32))
	}
}

func TestFromFloat64RoundsOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		f    float64
		want uint16
	}{
		// New(float32(f)) rounds these to a tie first, then to the wrong even neighbour
		{"1+2^-11+2^-40", 1 + 0x1p-11 + 0x1p-40, 0x3c01},
		{"-(1+2^-11+2^-40)", -(1 + 0x1p-11 + 0x1p-40), 0xbc01},
		{"1+3*2^-11-2^-40", 1 + 3*0x1p-11 - 0x1p-40, 0x3c01},
		{"65520-2^-30", 65520 - 0x1p-30, 0x7bff},
		{"2^-25+2^-60", 0x1p-25 + 0x1p-60, 0x0001},
		{"3*2^-25-2^-70", 3*0x1p-25 - 0x1p-70, 0x0001},
		// exact ties still round to even
		{"1+2^-11", 1 + 0x1p-11, 0x3c00},
		{"2^-25", 0x1p-25, 0x0000},
		{"65520", 65520, 0x7c00},
		{"0.1", 0.1, 0x2e66},
		{"-0", math.Copysign(0, -1), 0x8000},
		{"1e300", 1e300, 0x7c00},
		{"-1e300", -1e300, 0xfc00},
		{"1e-300", 1e-300, 0x0000},
		{"+Inf", math.Inf(1), 0x7c00},
		{"-Inf", math.Inf(-1), 0xfc00},
	} {
		assert.Equalf(t, tc.want, FromFloat64(tc.f).Uint16(), "FromFloat64(%s)", tc.name)
	}
	assert.True(t, FromFloat64(math.NaN()).IsNaN())
	// the top bits of a NaN payload are kept, and it never turns into Inf
	assert.Equal(t, uint16(0x7e01), FromFloat64(math.Float64frombits(0x7ff8040000000000)).Uint16())
	assert.Equal(t, uint16(0xfe01), FromFloat64(math.Float64frombits(0xfff8040000000000)).Uint16())
	assert.Equal(t, uint16(0x7e00), FromFloat64(math.Float64frombits(0x7ff0000000000001)).Uint16())

	// float32 values convert to float64 exactly, so both functions round the same value once
	for i := uint64(0); i < 1<<32; i += 4093 {
		f := math.Float32frombits(uint32(i))
		if f != f {
			continue
		}
		if New(f) != FromFloat64(float64(f)) {
			t.Fatalf("New(%g) = %#04x, FromFloat64 = %#04x", f, New(f).Uint16(), FromFloat64(float64(f)).Uint16())
		}
	}
}
