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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package compute_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func buildIgnoreCaseArray(t *testing.T, mem memory.Allocator, dt arrow.DataType, values []string, valid []bool) arrow.Array {
	t.Helper()
	b := array.NewBuilder(mem, dt).(interface {
		array.Builder
		AppendString(string)
	})
	defer b.Release()
	for i, v := range values {
		if valid != nil && !valid[i] {
			b.AppendNull()
		} else {
			b.AppendString(v)
		}
	}
	return b.NewArray()
}

func assertIgnoreCaseResult(t *testing.T, ctx context.Context, mode string, opts compute.MatchSubstringOptions, input arrow.Array, want string) {
	t.Helper()
	datum := compute.NewDatumWithoutOwning(input)
	var (
		got compute.Datum
		err error
	)
	switch mode {
	case "match_substring":
		got, err = compute.MatchSubstring(ctx, opts, datum)
	case "starts_with":
		got, err = compute.StartsWith(ctx, opts, datum)
	case "ends_with":
		got, err = compute.EndsWith(ctx, opts, datum)
	default:
		t.Fatalf("unknown mode %q", mode)
	}
	require.NoError(t, err)
	defer got.Release()
	arr := got.(*compute.ArrayDatum).MakeArray()
	defer arr.Release()
	bools := arr.(*array.Boolean)
	require.Equal(t, len(want), bools.Len())
	for i := 0; i < bools.Len(); i++ {
		require.Equal(t, want[i] == 'N', bools.IsNull(i), "index %d null mismatch", i)
		if !bools.IsNull(i) {
			require.Equal(t, want[i] == '1', bools.Value(i), "index %d value mismatch", i)
		}
	}
}

// TestMatchSubstringIgnoreCaseASCIIAndUnicodeFallback covers the byte fast
// paths for ASCII patterns/values and the Unicode fallback whenever a value
// contains a non-ASCII byte that may simple-fold to an ASCII letter.
func TestMatchSubstringIgnoreCaseASCIIAndUnicodeFallback(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	strTypes := []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	}
	binTypes := []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView,
	}
	allTypes := append(append([]arrow.DataType{}, strTypes...), binTypes...)

	cases := []struct {
		name, mode, pattern string
		types               []arrow.DataType
		values              []string
		valid               []bool
		want                string
	}{
		{
			name: "contains ascii anchor and case variants", mode: "match_substring", pattern: "StAtUs=ShIpPeD",
			values: []string{"prefix status=shipped suffix", "STATUS=SHIPPED", "status=shippe", "xxstatus=shippedyy", ""},
			valid:  []bool{true, true, true, true, false},
			want:   "1101N",
		},
		{
			name: "contains overlapping candidates", mode: "match_substring", pattern: "AbAbC",
			values: []string{"xABABaBcY", "ABABAb", "ababc", "ABABAB", ""},
			valid:  []bool{true, true, true, true, false},
			want:   "1010N",
		},
		{
			name: "prefix ascii", mode: "starts_with", pattern: "ORDER-000",
			values: []string{"order-0001", "ORDER-0002", "xorder-000", "order-001", ""},
			valid:  []bool{true, true, true, true, false},
			want:   "1100N",
		},
		{
			name: "suffix ascii", mode: "ends_with", pattern: "DeLiVeRy WiNdOw",
			values: []string{"a delivery window", "A DELIVERY WINDOW", "delivery windowx", "delivery", ""},
			valid:  []bool{true, true, true, true, false},
			want:   "1100N",
		},
		{
			name: "unicode folds in ascii contains", mode: "match_substring", pattern: "ks", types: strTypes,
			values: []string{"x\u212a\u017fz", "xKSz", "xKz", "xkz", ""},
			valid:  []bool{true, true, true, true, true},
			want:   "11000",
		},
		{
			name: "non-ascii before ascii match", mode: "match_substring", pattern: "status=shipped", types: strTypes,
			values: []string{"Caf\u00e9 status=shipped", "Caf\u00e9 status=SHIPPED", "Caf\u00e9 pending", "\u212a status=shipped"},
			want:   "1101",
		},
		{
			name: "unicode folds in ascii prefix", mode: "starts_with", pattern: "k", types: strTypes,
			values: []string{"\u212a x", "Kx", "sx", "\u017f x"},
			want:   "1100",
		},
		{
			name: "unicode suffix", mode: "ends_with", pattern: "s", types: strTypes,
			values: []string{"x\u017f", "xS", "xK", "x\u017f"},
			want:   "1101",
		},
		{
			name: "binary folds ascii only", mode: "match_substring", pattern: "\xe0a", types: binTypes,
			values: []string{"x\xe0Ay", "x\xc0Ay", "x\xe0ay"},
			want:   "101",
		},
		{
			name: "empty pattern", mode: "match_substring", pattern: "",
			values: []string{"", "\u212a", "status=shipPed", ""},
			valid:  []bool{true, true, true, false},
			want:   "111N",
		},
		{
			name: "contains anchor at first and last positions", mode: "match_substring", pattern: "abc",
			values: []string{"xxabc", "ab", "ABC", "xxab", "zabcd"},
			want:   "10101",
		},
		{
			name: "contains repeated anchor candidates", mode: "match_substring", pattern: "aaa",
			values: []string{"aaaa", "aa", "Aaa", "aAa", "banana"},
			want:   "10110",
		},
		{
			name: "prefix ignores trailing non-ascii and invalid bytes", mode: "starts_with", pattern: "a", types: strTypes,
			values: []string{"a\xff", "\xffa", "a\u00e9", "A", ""},
			want:   "10110",
		},
		{
			name: "suffix with non-ascii and invalid bytes", mode: "ends_with", pattern: "a", types: strTypes,
			values: []string{"a\xff", "\xffa", "\u00e9a", "A", ""},
			want:   "01110",
		},
		{
			name: "unicode folds in ascii prefix pairs", mode: "starts_with", pattern: "ks", types: strTypes,
			values: []string{"\u212a\u017f", "KS", "k\u017f", "xk"},
			want:   "1110",
		},
		{
			name: "unicode folds in ascii suffix pairs", mode: "ends_with", pattern: "ks", types: strTypes,
			values: []string{"x\u212a\u017f", "xKS", "xK\u017f", "s"},
			want:   "1110",
		},
		{
			name: "unicode fold after ascii in suffix window", mode: "ends_with", pattern: "abck", types: strTypes,
			values: []string{"abc\u212a", "xabc\u212a", "abc\u212b"},
			want:   "110",
		},
		{
			name: "long s after ascii in suffix window", mode: "ends_with", pattern: "xyzs", types: strTypes,
			values: []string{"xyz\u017f", "XYZ\u017f", "xyy\u017f"},
			want:   "110",
		},
		{
			name: "binary prefix folds ascii only", mode: "starts_with", pattern: "\xe0a", types: binTypes,
			values: []string{"\xe0A", "\xe0a", "\xc0A", "\xe0"},
			want:   "1100",
		},
		{
			name: "binary suffix folds ascii only", mode: "ends_with", pattern: "\xe0a", types: binTypes,
			values: []string{"x\xe0A", "x\xe0a", "x\xc0A", "\xe0"},
			want:   "1100",
		},
	}
	for _, tc := range cases {
		types := tc.types
		if len(types) == 0 {
			types = allTypes
		}
		for _, dt := range types {
			t.Run(tc.name+"/"+dt.String(), func(t *testing.T) {
				input := buildIgnoreCaseArray(t, mem, dt, tc.values, tc.valid)
				defer input.Release()
				assertIgnoreCaseResult(t, ctx, tc.mode, compute.MatchSubstringOptions{
					Pattern: tc.pattern, IgnoreCase: true,
				}, input, tc.want)
			})
		}
	}

	t.Run("sliced offset and nulls", func(t *testing.T) {
		for _, dt := range allTypes {
			t.Run(dt.String(), func(t *testing.T) {
				values := []string{"sentinel", "status=shipped", "STATUS=SHIPPED", "status=pending", "", "SENTINEL"}
				valid := []bool{true, true, true, true, false, true}
				full := buildIgnoreCaseArray(t, mem, dt, values, valid)
				defer full.Release()
				input := array.NewSlice(full, 1, 5)
				defer input.Release()
				assertIgnoreCaseResult(t, ctx, "match_substring",
					compute.MatchSubstringOptions{Pattern: "status=shipped", IgnoreCase: true}, input, "110N")
			})
		}
	})

	t.Run("invalid utf8 pattern errors for utf8 but not binary", func(t *testing.T) {
		for _, dt := range strTypes {
			input := buildIgnoreCaseArray(t, mem, dt, []string{"x"}, nil)
			_, err := compute.MatchSubstring(ctx, compute.MatchSubstringOptions{Pattern: "\xff", IgnoreCase: true},
				compute.NewDatumWithoutOwning(input))
			require.ErrorIs(t, err, arrow.ErrInvalid)
			input.Release()
		}
		for _, dt := range binTypes {
			input := buildIgnoreCaseArray(t, mem, dt, []string{"x\xff"}, nil)
			assertIgnoreCaseResult(t, ctx, "match_substring",
				compute.MatchSubstringOptions{Pattern: "\xff", IgnoreCase: true}, input, "1")
			input.Release()
		}
	})

	t.Run("invalid utf8 values fall back without matching replacement", func(t *testing.T) {
		for _, dt := range strTypes {
			input := buildIgnoreCaseArray(t, mem, dt, []string{"x\ufffdAy", "x\xffAy", "\xff\ufffdAy"}, nil)
			assertIgnoreCaseResult(t, ctx, "match_substring",
				compute.MatchSubstringOptions{Pattern: "\ufffda", IgnoreCase: true}, input, "101")
			assertIgnoreCaseResult(t, ctx, "match_substring",
				compute.MatchSubstringOptions{Pattern: "xA", IgnoreCase: true}, input, "000")
			input.Release()
		}
	})

	t.Run("chunked input", func(t *testing.T) {
		input := buildIgnoreCaseArray(t, mem, arrow.BinaryTypes.String, []string{"x", "status=shipped"}, nil)
		defer input.Release()
		chunked := arrow.NewChunked(arrow.BinaryTypes.String, []arrow.Array{input})
		defer chunked.Release()
		got, err := compute.MatchSubstring(ctx, compute.MatchSubstringOptions{
			Pattern: "STATUS=SHIPPED", IgnoreCase: true,
		}, compute.NewDatumWithoutOwning(chunked))
		require.NoError(t, err)
		defer got.Release()
		bb := array.NewBooleanBuilder(mem)
		defer bb.Release()
		bb.Append(false)
		bb.Append(true)
		boolWant := bb.NewArray()
		defer boolWant.Release()
		wantChunked := arrow.NewChunked(arrow.FixedWidthTypes.Boolean, []arrow.Array{boolWant})
		defer wantChunked.Release()
		assertDatumsEqual(t, compute.NewDatumWithoutOwning(wantChunked), got, nil, nil)
	})
}

// TestMatchSubstringIgnoreCaseMultiBufferStringView builds a string_view
// array whose out-of-line values span several data buffers, exercising the
// ASCII fast paths over multi-buffer views.
func TestMatchSubstringIgnoreCaseMultiBufferStringView(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	b := array.NewStringViewBuilder(mem)
	defer b.Release()
	b.SetBlockSize(32)
	const rows = 128
	for i := 0; i < rows; i++ {
		if i%11 == 0 {
			b.AppendNull()
			continue
		}
		b.Append(fmt.Sprintf("ORDER-%04d Status=%s Note=Standard Delivery Window Padding Padding", i,
			map[bool]string{true: "SHIPPED", false: "PENDING"}[i%2 == 0]))
	}
	input := b.NewArray()
	defer input.Release()
	if got := len(input.Data().Buffers()); got <= 3 {
		t.Fatalf("expected multiple string_view data buffers, got %d total buffers", got)
	}

	got, err := compute.MatchSubstring(ctx, compute.MatchSubstringOptions{
		Pattern: "status=shipped", IgnoreCase: true,
	}, compute.NewDatumWithoutOwning(input))
	require.NoError(t, err)
	arr := got.(*compute.ArrayDatum).MakeArray()
	defer arr.Release()
	defer got.Release()
	bools := arr.(*array.Boolean)
	require.Equal(t, rows, bools.Len())
	for i := 0; i < rows; i++ {
		switch {
		case i%11 == 0:
			require.True(t, bools.IsNull(i), "row %d", i)
		case i%2 == 0:
			require.True(t, bools.Value(i), "row %d", i)
		default:
			require.False(t, bools.Value(i), "row %d", i)
		}
	}

	for _, tc := range []struct {
		fn      string
		opts    compute.MatchSubstringOptions
		wantAll bool
	}{
		{"starts_with", compute.MatchSubstringOptions{Pattern: "order-", IgnoreCase: true}, true},
		{"ends_with", compute.MatchSubstringOptions{Pattern: "padding padding", IgnoreCase: true}, true},
		{"ends_with", compute.MatchSubstringOptions{Pattern: "delivery window", IgnoreCase: true}, false},
	} {
		got, err := compute.CallFunction(ctx, tc.fn, &tc.opts, compute.NewDatumWithoutOwning(input))
		require.NoError(t, err)
		arr := got.(*compute.ArrayDatum).MakeArray()
		bools := arr.(*array.Boolean)
		require.Equal(t, rows, bools.Len())
		for i := 0; i < rows; i++ {
			if i%11 == 0 {
				require.True(t, bools.IsNull(i), "%s row %d", tc.fn, i)
			} else {
				require.Equal(t, tc.wantAll, bools.Value(i), "%s row %d", tc.fn, i)
			}
		}
		arr.Release()
		got.Release()
	}
}
