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

package decimal256_test

import (
	"fmt"
	"math"
	"math/big"
	"runtime"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFromU64(t *testing.T) {
	for _, tc := range []struct {
		v    uint64
		want decimal256.Num
		sign int
	}{
		{0, decimal256.New(0, 0, 0, 0), 0},
		{1, decimal256.New(0, 0, 0, 1), +1},
		{2, decimal256.New(0, 0, 0, 2), +1},
		{math.MaxInt64, decimal256.New(0, 0, 0, math.MaxInt64), +1},
		{math.MaxUint64, decimal256.New(0, 0, 0, math.MaxUint64), +1},
	} {
		t.Run(fmt.Sprintf("%+0#x", tc.v), func(t *testing.T) {
			v := decimal256.FromU64(tc.v)
			ref := new(big.Int).SetUint64(tc.v)
			if got, want := v, tc.want; got != want {
				t.Fatalf("invalid value. got=%+0#x, want=%+0#x (big-int=%+0#x)", got, want, ref)
			}
			if got, want := v.Sign(), tc.sign; got != want {
				t.Fatalf("invalid sign for %+0#x: got=%v, want=%v", v, got, want)
			}
			if got, want := v.Sign(), ref.Sign(); got != want {
				t.Fatalf("invalid sign for %+0#x: got=%v, want=%v", v, got, want)
			}
			if got, want := v.Array(), tc.want.Array(); got != want {
				t.Fatalf("invalid array: got=%+0#v, want=%+0#v", got, want)
			}
		})
	}
}

func u64Cnv(i int64) uint64 { return uint64(i) }

func TestFromI64(t *testing.T) {
	for _, tc := range []struct {
		v    int64
		want decimal256.Num
		sign int
	}{
		{0, decimal256.New(0, 0, 0, 0), 0},
		{1, decimal256.New(0, 0, 0, 1), 1},
		{2, decimal256.New(0, 0, 0, 2), 1},
		{math.MaxInt64, decimal256.New(0, 0, 0, math.MaxInt64), 1},
		{math.MinInt64, decimal256.New(math.MaxUint64, math.MaxUint64, math.MaxUint64, u64Cnv(math.MinInt64)), -1},
	} {
		t.Run(fmt.Sprintf("%+0#x", tc.v), func(t *testing.T) {
			v := decimal256.FromI64(tc.v)
			ref := big.NewInt(tc.v)
			if got, want := v, tc.want; got != want {
				t.Fatalf("invalid value. got=%+0#x, want=%+0#x (big-int=%+0#x)", got, want, ref)
			}
			if got, want := v.Sign(), tc.sign; got != want {
				t.Fatalf("invalid sign for %+0#x: got=%v, want=%v", v, got, want)
			}
			if got, want := v.Sign(), ref.Sign(); got != want {
				t.Fatalf("invalid sign for %+0#x: got=%v, want=%v", v, got, want)
			}
			if got, want := v.Array(), tc.want.Array(); got != want {
				t.Fatalf("invalid array: got=%+0#v, want=%+0#v", got, want)
			}
		})
	}
}

func TestAdd(t *testing.T) {
	for _, tc := range []struct {
		n    decimal256.Num
		rhs  decimal256.Num
		want decimal256.Num
	}{
		{decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 3)},
		{decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 3, 0)},
		{decimal256.New(0, 1, 0, 0), decimal256.New(0, 2, 0, 0), decimal256.New(0, 3, 0, 0)},
		{decimal256.New(1, 0, 0, 0), decimal256.New(2, 0, 0, 0), decimal256.New(3, 0, 0, 0)},
		{decimal256.New(0, 0, 2, 1), decimal256.New(0, 0, 1, 2), decimal256.New(0, 0, 3, 3)},
		{decimal256.New(0, 2, 1, 0), decimal256.New(0, 1, 2, 0), decimal256.New(0, 3, 3, 0)},
		{decimal256.New(2, 1, 0, 0), decimal256.New(1, 2, 0, 0), decimal256.New(3, 3, 0, 0)},
		{decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, math.MaxUint64), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 0, 0, math.MaxUint64), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, math.MaxUint64, 0), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(0, 0, math.MaxUint64, 0), decimal256.New(0, 0, 1, 0), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(0, 1, 0, 0), decimal256.New(0, math.MaxUint64, 0, 0), decimal256.New(1, 0, 0, 0)},
		{decimal256.New(0, math.MaxUint64, 0, 0), decimal256.New(0, 1, 0, 0), decimal256.New(1, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 1)},
		{decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 1, 0, 0), decimal256.New(0, 0, 0, 0), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 1, 0, 0), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(1, 0, 0, 0), decimal256.New(0, 0, 0, 0), decimal256.New(1, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(1, 0, 0, 0), decimal256.New(1, 0, 0, 0)},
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
		n    decimal256.Num
		rhs  decimal256.Num
		want decimal256.Num
	}{
		{decimal256.New(0, 0, 0, 3), decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 1)},
		{decimal256.New(0, 0, 3, 0), decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 3, 0, 0), decimal256.New(0, 2, 0, 0), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(3, 0, 0, 0), decimal256.New(2, 0, 0, 0), decimal256.New(1, 0, 0, 0)},
		{decimal256.New(0, 0, 3, 3), decimal256.New(0, 0, 1, 2), decimal256.New(0, 0, 2, 1)},
		{decimal256.New(0, 3, 3, 0), decimal256.New(0, 1, 2, 0), decimal256.New(0, 2, 1, 0)},
		{decimal256.New(3, 3, 0, 0), decimal256.New(1, 2, 0, 0), decimal256.New(2, 1, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, math.MaxUint64), decimal256.New(math.MaxUint64, math.MaxUint64, math.MaxUint64, 1)},
		{decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, 0, math.MaxUint64), decimal256.New(0, 0, 0, 1)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, math.MaxUint64, 0), decimal256.New(math.MaxUint64, math.MaxUint64, 1, 0)},
		{decimal256.New(0, 1, 0, 0), decimal256.New(0, 0, math.MaxUint64, 0), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, math.MaxUint64, 0, 0), decimal256.New(math.MaxUint64, 1, 0, 0)},
		{decimal256.New(1, 0, 0, 0), decimal256.New(0, math.MaxUint64, 0, 0), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1)},
		{decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 1, 0, 0), decimal256.New(0, 0, 0, 0), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(1, 0, 0, 0), decimal256.New(0, 0, 0, 0), decimal256.New(1, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxUint64)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 1, 0), decimal256.New(math.MaxUint64, math.MaxUint64, math.MaxUint64, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 1, 0, 0), decimal256.New(math.MaxUint64, math.MaxUint64, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(1, 0, 0, 0), decimal256.New(math.MaxUint64, 0, 0, 0)},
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
		n    decimal256.Num
		rhs  decimal256.Num
		want decimal256.Num
	}{
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 3), decimal256.New(0, 0, 0, 6)},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 0, 3), decimal256.New(0, 0, 6, 0)},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 0, 0, 3), decimal256.New(0, 6, 0, 0)},
		{decimal256.New(2, 0, 0, 0), decimal256.New(0, 0, 0, 3), decimal256.New(6, 0, 0, 0)},
		{decimal256.New(0, 0, 3, 3), decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 6, 6)},
		{decimal256.New(0, 3, 3, 0), decimal256.New(0, 0, 0, 2), decimal256.New(0, 6, 6, 0)},
		{decimal256.New(3, 3, 0, 0), decimal256.New(0, 0, 0, 2), decimal256.New(6, 6, 0, 0)},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 3, 3), decimal256.New(0, 0, 6, 6)},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 3, 3), decimal256.New(0, 6, 6, 0)},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 0, 3, 3), decimal256.New(6, 6, 0, 0)},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, math.MaxUint64), decimal256.New(0, 0, 1, math.MaxUint64-1)},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, math.MaxUint64, 0), decimal256.New(0, 1, math.MaxUint64-1, 0)},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, math.MaxUint64, 0, 0), decimal256.New(1, math.MaxUint64-1, 0, 0)},
		{decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 1, 0, 0), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(1, 0, 0, 0), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 1, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 1, 0, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(1, 0, 0, 0), decimal256.New(0, 0, 0, 0)},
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
		n        decimal256.Num
		rhs      decimal256.Num
		want_res decimal256.Num
		want_rem decimal256.Num
	}{
		{decimal256.New(0, 0, 0, 3), decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 1)},
		{decimal256.New(0, 0, 3, 0), decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 1, 0)},
		{decimal256.New(0, 3, 0, 0), decimal256.New(0, 2, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 1, 0, 0)},
		{decimal256.New(3, 0, 0, 0), decimal256.New(2, 0, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(1, 0, 0, 0)},
		{decimal256.New(0, 0, 3, 2), decimal256.New(0, 0, 2, 3), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, math.MaxUint64)},
		{decimal256.New(0, 3, 2, 0), decimal256.New(0, 2, 3, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, math.MaxUint64, 0)},
		{decimal256.New(3, 2, 0, 0), decimal256.New(2, 3, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, math.MaxUint64, 0, 0)},
		{decimal256.New(0, 0, 0, math.MaxUint64), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, math.MaxUint64), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 0, math.MaxUint64, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, math.MaxUint64, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, math.MaxUint64, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, math.MaxUint64, 0, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(math.MaxUint64, 0, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(math.MaxUint64, 0, 0, 0), decimal256.New(0, 0, 0, 0)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 0)},
	} {
		t.Run("div", func(t *testing.T) {
			res, rem := tc.n.Div(tc.rhs)
			if got, want := res, tc.want_res; got != want {
				t.Fatalf("invalid res value. got=%v, want=%v", got, want)
			}
			if got, want := rem, tc.want_rem; got != want {
				t.Fatalf("invalid rem value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestRescale(t *testing.T) {
	fiveE76 := decimal256.FromBigInt(new(big.Int).Mul(big.NewInt(5), new(big.Int).Exp(big.NewInt(10), big.NewInt(76), nil)))
	for _, tc := range []struct {
		n                  int64
		original, newScale int32
		want               decimal256.Num
		wantErr            bool
	}{
		{111, 0, 2, decimal256.FromI64(11100), false},
		{-11100, 2, 0, decimal256.FromI64(-111), false},
		{555, 2, 1, decimal256.Num{}, true},
		{5, 0, 76, fiveE76, false},
		{-6, 0, 76, decimal256.Num{}, true},
		{0, -9, 76, decimal256.Num{}, false},
		{0, 76, -9, decimal256.Num{}, false},
		{12, 0, 77, decimal256.Num{}, true},
		{-12, 77, 0, decimal256.Num{}, true},
		{10, math.MinInt32, math.MaxInt32, decimal256.Num{}, true},
	} {
		t.Run(fmt.Sprintf("%d_%d_%d", tc.n, tc.original, tc.newScale), func(t *testing.T) {
			got, err := decimal256.FromI64(tc.n).Rescale(tc.original, tc.newScale)
			if tc.wantErr {
				assert.EqualError(t, err, "rescale data loss")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestPow(t *testing.T) {
	for _, tc := range []struct {
		n    decimal256.Num
		rhs  decimal256.Num
		want decimal256.Num
	}{
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 3), decimal256.New(0, 0, 0, 8)},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 0, 3), decimal256.New(8, 0, 0, 0)},
		{decimal256.New(0, 0, 2, 2), decimal256.New(0, 0, 0, 3), decimal256.New(8, 24, 24, 8)},
		{decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1)},
		{decimal256.New(0, 0, 0, 0), decimal256.New(0, 0, 0, 1), decimal256.New(0, 0, 0, 0)},
	} {
		t.Run("pow", func(t *testing.T) {
			n := tc.n.Pow(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestMax(t *testing.T) {
	for _, tc := range []struct {
		n    decimal256.Num
		rhs  []decimal256.Num
		want decimal256.Num
	}{
		{decimal256.New(0, 0, 0, 2), []decimal256.Num{decimal256.New(8, 4, 2, 1), decimal256.New(9, 0, 0, 8), decimal256.New(0, 17, 0, 0)}, decimal256.New(9, 0, 0, 8)},
		{decimal256.New(0, 0, 0, 10), []decimal256.Num{decimal256.New(0, 4, 0, 1), decimal256.New(0, 0, 0, 8), decimal256.New(0, 0, 3, 0)}, decimal256.New(0, 4, 0, 1)},
	} {
		t.Run("max", func(t *testing.T) {
			n := decimal256.Max(tc.n, tc.rhs...)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestMin(t *testing.T) {
	for _, tc := range []struct {
		n    decimal256.Num
		rhs  []decimal256.Num
		want decimal256.Num
	}{
		{decimal256.New(0, 0, 0, 2), []decimal256.Num{decimal256.New(8, 4, 2, 1), decimal256.New(9, 0, 0, 8), decimal256.New(0, 17, 0, 0)}, decimal256.New(0, 0, 0, 2)},
		{decimal256.New(0, 0, 0, 10), []decimal256.Num{decimal256.New(0, 4, 0, 1), decimal256.New(0, 0, 0, 8), decimal256.New(0, 0, 3, 0)}, decimal256.New(0, 0, 0, 8)},
	} {
		t.Run("min", func(t *testing.T) {
			n := decimal256.Min(tc.n, tc.rhs...)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestGreater(t *testing.T) {
	for _, tc := range []struct {
		n    decimal256.Num
		rhs  decimal256.Num
		want bool
	}{
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 1), true},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 1, 0), true},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 1, 0, 0), true},
		{decimal256.New(2, 0, 0, 0), decimal256.New(1, 0, 0, 0), true},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 3), false},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 3, 0), false},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 3, 0, 0), false},
		{decimal256.New(2, 0, 0, 0), decimal256.New(3, 0, 0, 0), false},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 2), false},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 2, 0), false},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 2, 0, 0), false},
		{decimal256.New(2, 0, 0, 0), decimal256.New(2, 0, 0, 0), false},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 2, 1), true},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 2, 1, 0), true},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(2, 1, 0, 0), true},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 3, 1), false},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 3, 1, 0), false},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(3, 1, 0, 0), false},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 2, math.MaxUint64), false},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 2, math.MaxUint64, 0), false},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(2, math.MaxUint64, 0, 0), false},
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
		n    decimal256.Num
		rhs  decimal256.Num
		want bool
	}{
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 1), false},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 1, 0), false},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 1, 0, 0), false},
		{decimal256.New(2, 0, 0, 0), decimal256.New(1, 0, 0, 0), false},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 3), true},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 3, 0), true},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 3, 0, 0), true},
		{decimal256.New(2, 0, 0, 0), decimal256.New(3, 0, 0, 0), true},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 2), false},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 2, 0), false},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 2, 0, 0), false},
		{decimal256.New(2, 0, 0, 0), decimal256.New(2, 0, 0, 0), false},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 2, 1), false},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 2, 1, 0), false},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(2, 1, 0, 0), false},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 3, 1), true},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 3, 1, 0), true},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(3, 1, 0, 0), true},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 2, math.MaxUint64), false},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 2, math.MaxUint64, 0), false},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(2, math.MaxUint64, 0, 0), false},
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
		n    decimal256.Num
		rhs  decimal256.Num
		want int
	}{
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 1), 1},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 1, 0), 1},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 1, 0, 0), 1},
		{decimal256.New(2, 0, 0, 0), decimal256.New(1, 0, 0, 0), 1},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 3), -1},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 3, 0), -1},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 3, 0, 0), -1},
		{decimal256.New(2, 0, 0, 0), decimal256.New(3, 0, 0, 0), -1},
		{decimal256.New(0, 0, 0, 2), decimal256.New(0, 0, 0, 2), 0},
		{decimal256.New(0, 0, 2, 0), decimal256.New(0, 0, 2, 0), 0},
		{decimal256.New(0, 2, 0, 0), decimal256.New(0, 2, 0, 0), 0},
		{decimal256.New(2, 0, 0, 0), decimal256.New(2, 0, 0, 0), 0},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 2, 1), 1},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 2, 1, 0), 1},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(2, 1, 0, 0), 1},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 3, 1), -1},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 3, 1, 0), -1},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(3, 1, 0, 0), -1},
		{decimal256.New(0, 0, 2, math.MaxUint64), decimal256.New(0, 0, 2, math.MaxUint64), 0},
		{decimal256.New(0, 2, math.MaxUint64, 0), decimal256.New(0, 2, math.MaxUint64, 0), 0},
		{decimal256.New(2, math.MaxUint64, 0, 0), decimal256.New(2, math.MaxUint64, 0, 0), 0},
	} {
		t.Run("cmp", func(t *testing.T) {
			n := tc.n.Cmp(tc.rhs)
			if got, want := n, tc.want; got != want {
				t.Fatalf("invalid value. got=%v, want=%v", got, want)
			}
		})
	}
}

func TestDecimalToBigInt(t *testing.T) {
	tests := []struct {
		arr [4]uint64
		exp string
	}{
		{[4]uint64{0, 10084168908774762496, 12965995782233477362, 159309191113245227}, "1000000000000000000000000000000000000000000000000000000000000000000000000000"},
		{[4]uint64{0, 8362575164934789120, 5480748291476074253, 18287434882596306388}, "-1000000000000000000000000000000000000000000000000000000000000000000000000000"},
		{[4]uint64{0, 0, 0, 0}, "0"},
		{[4]uint64{17877984925544397504, 5352188884907840935, 234631617561833724, 196678011949953713}, "1234567890123456789012345678901234567890123456789012345678901234567890123456"},
		{[4]uint64{568759148165154112, 13094555188801710680, 18212112456147717891, 18250066061759597902}, "-1234567890123456789012345678901234567890123456789012345678901234567890123456"},
		{[4]uint64{1}, "1"},
		{[4]uint64{math.MaxUint32}, "4294967295"},
		{[4]uint64{1 << 32}, "4294967296"},
		{[4]uint64{math.MaxUint64}, "18446744073709551615"},
		{[4]uint64{0, 1}, "18446744073709551616"},
		{[4]uint64{0, 1 << 32}, "79228162514264337593543950336"},
		{[4]uint64{0, 0, 1}, "340282366920938463463374607431768211456"},
		{[4]uint64{0, 0, 1 << 32}, "1461501637330902918203684832716283019655932542976"},
		{[4]uint64{0, 0, 0, 1}, "6277101735386680763835789423207666416102355444464034512896"},
		{[4]uint64{0, 0, 0, 1 << 32}, "26959946667150639794667015087019630673637144422540572481103610249216"},
		{[4]uint64{math.MaxUint64, math.MaxUint64, math.MaxUint64, math.MaxInt64}, "57896044618658097711785492504343953926634992332820282019728792003956564819967"},
	}
	for _, tc := range tests {
		t.Run("", func(t *testing.T) {
			n := decimal256.New(tc.arr[3], tc.arr[2], tc.arr[1], tc.arr[0])
			bi := n.BigInt()

			assert.Equal(t, tc.exp, bi.String())
			n2 := decimal256.FromBigInt(bi)
			assert.Equal(t, n2.Array(), n.Array())

			bi, ok := new(big.Int).SetString(tc.exp, 10)
			require.True(t, ok)
			assert.Equal(t, n, decimal256.FromBigInt(bi))
		})
	}
}

func TestDecimalFromFloat(t *testing.T) {
	tests := []struct {
		val              float64
		precision, scale int32
		expected         string
	}{
		{0, 1, 0, "0"},
		{math.Copysign(0, -1), 1, 0, "0"},
		{0, 19, 4, "0.0000"},
		{math.Copysign(0, -1), 19, 4, "0.0000"},
		{123.0, 7, 4, "123.0000"},
		{-123, 7, 4, "-123.0000"},
		{456.78, 7, 4, "456.7800"},
		{-456.78, 7, 4, "-456.7800"},
		{456.784, 5, 2, "456.78"},
		{-456.784, 5, 2, "-456.78"},
		{456.786, 5, 2, "456.79"},
		{-456.786, 5, 2, "-456.79"},
		{999.99, 5, 2, "999.99"},
		{-999.99, 5, 2, "-999.99"},
		{123, 19, 0, "123"},
		{-123, 19, 0, "-123"},
		{123.4, 19, 0, "123"},
		{-123.4, 19, 0, "-123"},
		{123.6, 19, 0, "124"},
		{-123.6, 19, 0, "-124"},
		// 2**62
		{4.611686018427387904e+18, 19, 0, "4611686018427387904"},
		{-4.611686018427387904e+18, 19, 0, "-4611686018427387904"},
		// 2**63
		{9.223372036854775808e+18, 19, 0, "9223372036854775808"},
		{-9.223372036854775808e+18, 19, 0, "-9223372036854775808"},
		// 2**64
		{1.8446744073709551616e+19, 20, 0, "18446744073709551616"},
		{-1.8446744073709551616e+19, 20, 0, "-18446744073709551616"},
		{9.999999999999999e+75, 76, 0, "9999999999999998863663300700064420349597509066704028242075715752105414230016"},
		{-9.999999999999999e+75, 76, 0, "-9999999999999998863663300700064420349597509066704028242075715752105414230016"},
	}

	t.Run("float64", func(t *testing.T) {
		for _, tt := range tests {
			t.Run(tt.expected, func(t *testing.T) {
				n, err := decimal256.FromFloat64(tt.val, tt.precision, tt.scale)
				assert.NoError(t, err)

				assert.Equal(t, tt.expected, big.NewFloat(n.ToFloat64(tt.scale)).Text('f', int(tt.scale)))
			})
		}

		t.Run("large values", func(t *testing.T) {
			// test entire float64 range
			for scale := int32(-308); scale <= 308; scale++ {
				val := math.Pow10(int(scale))
				n, err := decimal256.FromFloat64(val, 1, -scale)
				assert.NoError(t, err)
				assert.Equal(t, "1", n.BigInt().String())
			}

			for scale := int32(-307); scale <= 306; scale++ {
				val := 123 * math.Pow10(int(scale))
				n, err := decimal256.FromFloat64(val, 2, -scale-1)
				assert.NoError(t, err)
				assert.Equal(t, "12", n.BigInt().String())
				n, err = decimal256.FromFloat64(val, 3, -scale)
				assert.NoError(t, err)
				assert.Equal(t, "123", n.BigInt().String())
				n, err = decimal256.FromFloat64(val, 4, -scale+1)
				assert.NoError(t, err)
				assert.Equal(t, "1230", n.BigInt().String())
			}
		})
	})

	t.Run("float32", func(t *testing.T) {
		for _, tt := range tests {
			if tt.precision > 38 {
				continue
			}
			t.Run(tt.expected, func(t *testing.T) {
				n, err := decimal256.FromFloat32(float32(tt.val), tt.precision, tt.scale)
				assert.NoError(t, err)

				assert.Equal(t, tt.expected, big.NewFloat(float64(n.ToFloat32(tt.scale))).Text('f', int(tt.scale)))
			})
		}

		t.Run("large values", func(t *testing.T) {
			// test entire float32 range
			for scale := int32(-38); scale <= 38; scale++ {
				val := float32(math.Pow10(int(scale)))
				n, err := decimal256.FromFloat32(val, 1, -scale)
				assert.NoError(t, err)
				assert.Equal(t, "1", n.BigInt().String())
			}

			for scale := int32(-37); scale <= 36; scale++ {
				val := 123 * float32(math.Pow10(int(scale)))
				n, err := decimal256.FromFloat32(val, 2, -scale-1)
				assert.NoError(t, err)
				assert.Equal(t, "12", n.BigInt().String())
				n, err = decimal256.FromFloat32(val, 3, -scale)
				assert.NoError(t, err)
				assert.Equal(t, "123", n.BigInt().String())
				n, err = decimal256.FromFloat32(val, 4, -scale+1)
				assert.NoError(t, err)
				assert.Equal(t, "1230", n.BigInt().String())
			}
		})

		t.Run("scaled past float32 range", func(t *testing.T) {
			// decimal256 can hold values far larger than math.MaxFloat32,
			// so scaling a float32 up must not overflow the conversion
			tests := []struct {
				val              float32
				precision, scale int32
			}{
				{456.78, 38, 30}, // stays below math.MaxFloat32 once scaled
				{123.5, 76, 38},
				{-123.5, 76, 38},
				{1, 76, 39},
				{1e30, 60, 20},
				{3.4e38, 50, 5},
				{-3.4e38, 50, 5},
				{math.MaxFloat32, 40, 1},
			}

			for _, tt := range tests {
				n, err := decimal256.FromFloat32(tt.val, tt.precision, tt.scale)
				assert.NoError(t, err)
				assert.Equal(t, tt.val, n.ToFloat32(tt.scale), "FromFloat32(%v, %d, %d) = %s",
					tt.val, tt.precision, tt.scale, n.ToString(tt.scale))
			}
		})
	})
}

func TestFromString(t *testing.T) {
	tests := []struct {
		s             string
		expected      int64
		expectedScale int32
	}{
		{"12.3", 123, 1},
		{"0.00123", 123, 5},
		{"1.23e-8", 123, 10},
		{"-1.23E-8", -123, 10},
		{"1.23e+3", 1230, 0},
		{"-1.23E+3", -1230, 0},
		{"1.23e+5", 123000, 0},
		{"1.2345E+7", 12345000, 0},
		{"1.23e-8", 123, 10},
		{"-1.23E-8", -123, 10},
		{"1.23E+3", 1230, 0},
		{"-1.23e+3", -1230, 0},
		{"1.23e+5", 123000, 0},
		{"1.2345e+7", 12345000, 0},
		{"0000000", 0, 0},
		{"000.0000", 0, 4},
		{".00000", 0, 5},
		{"1e1", 10, 0},
		{"+234.567", 234567, 3},
		{"1e-37", 1, 37},
		{"2112.33", 211233, 2},
		{"-2112.33", -211233, 2},
		{"12E2", 12, -2},
		{"0", 0, 0},
		{"0.24", 0, 0},
		{"0.5", 1, 0},
		{"-0.5", -1, 0},
		{"0.51", 1, 0},
		{"-0.51", -1, 0},
		{"0.0051", 1, 2},
		{"-0.0051", -1, 2},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s_%d", tt.s, tt.expectedScale), func(t *testing.T) {
			n, err := decimal256.FromString(tt.s, 35, tt.expectedScale)
			assert.NoError(t, err)

			ex := decimal256.FromI64(tt.expected)
			assert.Equal(t, ex, n)
		})
	}

	for _, s := range []string{"Inf", "+Inf", "-inf"} {
		for _, scale := range []int32{2, -2} {
			_, err := decimal256.FromString(s, 35, scale)
			assert.ErrorContains(t, err, "cannot convert", "%s at scale %d", s, scale)
		}
	}

	// These used to overflow big.ParseFloat to ±Inf ("cannot convert"). The
	// digit path reports the same overflow as other huge finite literals.
	for _, s := range []string{"1e1000000000", "-1e1000000000"} {
		for _, scale := range []int32{2, -2} {
			_, err := decimal256.FromString(s, 35, scale)
			assert.ErrorContains(t, err, "bitlen too large for decimal256", "%s at scale %d", s, scale)
		}
	}

	for _, tc := range []struct {
		s     string
		scale int32
	}{
		{"1e646456990", 76},
		{"-1e600000000", -2},
	} {
		_, err := decimal256.FromString(tc.s, 35, tc.scale)
		assert.ErrorContains(t, err, "bitlen too large for decimal256", "%s at scale %d", tc.s, tc.scale)
	}

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	tiny, err := decimal256.FromString("-1e-20000000", 37, 0)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	assert.Equal(t, decimal256.Num{}, tiny)
	// Rounding this value directly would allocate about 16 MB.
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20))
}

// Test issues from GH-38395
func TestToString(t *testing.T) {
	const decStr = "3379334159166193114608287418738414931564221155305735605033949613740461239999"

	integer, _ := (&big.Int{}).SetString(decStr, 10)
	dec := decimal256.FromBigInt(integer)

	expected := "0." + decStr
	assert.Equal(t, expected, dec.ToString(int32(len(decStr))))
	assert.Equal(t, decStr+"0000", dec.ToString(-4))
}

func TestToStringMatchesBigFloat(t *testing.T) {
	values := []string{
		"0",
		"1",
		"-1",
		"9",
		"-9",
		"1234567890123456789012345678901234567890123456789012345678901234567890123456",
		"-1234567890123456789012345678901234567890123456789012345678901234567890123456",
		"57896044618658097711785492504343953926634992332820282019728792003956564819967",
		"-57896044618658097711785492504343953926634992332820282019728792003956564819967",
	}
	scales := []int32{-76, -10, -1, 0, 1, 2, 10, 38, 76}

	for _, value := range values {
		integer, ok := new(big.Int).SetString(value, 10)
		assert.True(t, ok)
		number := decimal256.FromBigInt(integer)
		for _, scale := range scales {
			want := number.ToBigFloat(scale).Text('f', int(scale))
			assert.Equalf(t, want, number.ToString(scale), "value=%s scale=%d", value, scale)
		}
	}
}

func TestToStringRejectsInvalidScale(t *testing.T) {
	for _, scale := range []int32{-77, 77} {
		assert.Panics(t, func() { decimal256.FromI64(1).ToString(scale) })
	}
}

func TestToBigFloatRejectsInvalidScale(t *testing.T) {
	for _, scale := range []int32{77, -77, math.MinInt32} {
		assert.PanicsWithValue(t, "arrow/decimal256: scale out of range", func() { decimal256.FromI64(12345).ToBigFloat(scale) }, "scale %d", scale)
	}
}

func TestFromStringScaleOutOfRange(t *testing.T) {
	for _, tc := range []struct {
		s     string
		scale int32
		want  string
	}{
		{"1e-77", 77, "scale 77 out of range for decimal256, must be between -76 and 76"},
		{"1", -77, "scale -77 out of range for decimal256, must be between -76 and 76"},
		{"1", math.MinInt32, "scale -2147483648 out of range for decimal256, must be between -76 and 76"},
	} {
		_, err := decimal256.FromString(tc.s, 76, tc.scale)
		assert.EqualError(t, err, tc.want, "%s at scale %d", tc.s, tc.scale)
	}

	n, err := decimal256.FromString("1e76", 76, -76)
	require.NoError(t, err)
	assert.Equal(t, decimal256.FromI64(1), n)

	// 1e78 scaled by -77 is 10, which fits; the invalid scale is the error.
	_, err = decimal256.FromString("1e78", 76, -77)
	assert.EqualError(t, err, "scale -77 out of range for decimal256, must be between -76 and 76")
	_, err = decimal256.FromString("1e1000", 76, -77)
	assert.EqualError(t, err, "scale -77 out of range for decimal256, must be between -76 and 76")
	_, err = decimal256.FromString("Inf", 76, 77)
	assert.EqualError(t, err, "cannot convert Inf to decimal256")
}

func TestFromStringNegativeScaleLargeLiterals(t *testing.T) {
	for _, tc := range []struct {
		s           string
		prec, scale int32
		want        int64
	}{
		{"1e77", 2, -76, 10},
		{"2e76", 1, -76, 2},
		{"5e50", 1, -50, 5},
	} {
		t.Run(tc.s, func(t *testing.T) {
			got, err := decimal256.FromString(tc.s, tc.prec, tc.scale)
			require.NoError(t, err)
			assert.Equal(t, decimal256.FromI64(tc.want), got)
		})
	}
}

// Test issues from GH-38395
func TestHexFromString(t *testing.T) {
	const decStr = "11111111111111111111111111111111111111.00000000000000000000000000000000000000"

	num, err := decimal256.FromString(decStr, 76, 38)
	if err != nil {
		t.Error(err)
	} else if decStr != num.ToString(38) {
		t.Errorf("expected: %s, actual: %s\n", decStr, num.ToString(38))

		actualCoeff := num.BigInt()
		expectedCoeff, _ := (&big.Int{}).SetString(strings.ReplaceAll(decStr, ".", ""), 10)
		t.Errorf("expected(hex): %X, actual(hex): %X\n", expectedCoeff.Bytes(), actualCoeff.Bytes())
	}
}

func TestBitLen(t *testing.T) {
	n := decimal256.GetScaleMultiplier(76)
	b := n.BigInt()
	b.Mul(b, big.NewInt(25))
	assert.Greater(t, b.BitLen(), 255)

	assert.Panics(t, func() {
		decimal256.FromBigInt(b)
	})

	_, err := decimal256.FromString(b.String(), decimal256.MaxPrecision, 0)
	assert.ErrorContains(t, err, "bitlen too large for decimal256")
	// Scaled by -1 the magnitude fits in 256 bits, but it has too many
	// digits for the requested precision.
	_, err = decimal256.FromString(b.String(), decimal256.MaxPrecision, -1)
	assert.ErrorContains(t, err, "doesn't fit in precision 76")

	// At scale -1 the stored value is the literal divided by 10, so even
	// 2^255 fits in signed 256-bit storage.
	limit := new(big.Int).Lsh(big.NewInt(1), 255)
	for _, value := range []*big.Int{new(big.Int).Set(limit), new(big.Int).Sub(limit, big.NewInt(1))} {
		got, err := decimal256.FromString(value.String(), decimal256.MaxPrecision, -1)
		require.NoError(t, err)
		// Division by 10 leaves a remainder above 5 and rounds away from zero.
		want := new(big.Int).Quo(new(big.Int).Set(value), big.NewInt(10))
		want.Add(want, big.NewInt(1))
		assert.Equal(t, want.String(), got.BigInt().String())
	}
}

func TestFromStringRoundsExactTies(t *testing.T) {
	// These halfway values are not exact in binary, so rounding a binary
	// approximation sent some of them down. Ties round away from zero.
	tests := []struct {
		s        string
		scale    int32
		expected int64
	}{
		{"0.35", 1, 4},
		{"0.15", 1, 2},
		{"2.675", 1, 27},
		{"2.675", 2, 268},
		{"1.005", 2, 101},
		{"-0.35", 1, -4},
		{"-1.005", 2, -101},
		{"0.349999", 1, 3},
		{"35e-2", 1, 4},
		{"19", -1, 2},
		{"15", -1, 2},
		{"14", -1, 1},
		{"-15", -1, -2},
		{"-19", -1, -2},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s_%d", tt.s, tt.scale), func(t *testing.T) {
			n, err := decimal256.FromString(tt.s, 76, tt.scale)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, n.BigInt().Int64())
		})
	}
}

func TestFromStringLongFraction(t *testing.T) {
	// Fractions longer than 1024 digits must still round from the first
	// dropped digit instead of being rejected as too large.
	tests := []struct {
		s        string
		scale    int32
		expected int64
	}{
		{"0." + strings.Repeat("7", 1000), 2, 78},
		{"0." + strings.Repeat("7", 1030), 2, 78},
		{"0." + strings.Repeat("7", 5000), 2, 78},
		{"-0." + strings.Repeat("7", 5000), 2, -78},
		{"0.125" + strings.Repeat("0", 2000), 2, 13},
		{"0.124" + strings.Repeat("9", 2000), 2, 12},
	}
	for i, tt := range tests {
		t.Run(fmt.Sprintf("%d_%d", i, len(tt.s)), func(t *testing.T) {
			n, err := decimal256.FromString(tt.s, 76, tt.scale)
			require.NoError(t, err)
			assert.Equal(t, tt.expected, n.BigInt().Int64())
		})
	}
}
