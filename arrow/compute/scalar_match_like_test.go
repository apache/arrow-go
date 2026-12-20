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

package compute_test

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMatchLike(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)
	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		t.Run(dt.String(), func(t *testing.T) {
			isUTF8 := dt.(arrow.BinaryDataType).IsUtf8()
			oneUnit := "[false,true,false,null]"
			folded := "[false,true,false,true]"
			if isUTF8 {
				oneUnit = "[true,true,false,null]"
				folded = "[true,true,false,true]"
			}
			for _, tc := range []struct {
				name, pattern, input, want string
				fold                       bool
			}{
				{"whole value", "a%b", `["ab","a\nb","a\nbc","zab",null]`, "[true,true,false,false,null]", false},
				{"one unit", "_", `["界","\n","",null]`, oneUnit, false},
				{"empty", "", `["","x",null]`, "[true,false,null]", false},
				{"many", "%%%%", `["","界\n",null]`, "[true,true,null]", false},
				{"escaped wildcards", `a\%\_\\%[.]`, `["a%_\\[.]","a%_\\x[.]","ax_\\x[.]","a%_\\x[a]"]`, "[true,true,false,false]", false},
				{"case folding", "%k_", `["Kx","Kx","K","ak\n"]`, folded, true},
				{"empty input", "%", "[]", "[]", false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					strs, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(tc.input))
					require.NoError(t, err)
					defer strs.Release()
					in, err := compute.CastArray(ctx, strs, compute.SafeCastOptions(dt))
					require.NoError(t, err)
					defer in.Release()
					want, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(tc.want))
					require.NoError(t, err)
					defer want.Release()
					got, err := compute.CallFunction(ctx, "match_like",
						&compute.MatchSubstringOptions{Pattern: tc.pattern, IgnoreCase: tc.fold}, compute.NewDatumWithoutOwning(in))
					require.NoError(t, err)
					defer got.Release()
					assert.Truef(t, got.Equals(compute.NewDatumWithoutOwning(want)), "got %s, want %s", got, want)
				})
			}
		})
	}
}

func TestMatchLikeOptions(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		input      any
		pattern    string
		fold, want bool
	}{
		{[]byte{0xff, 'A'}, "\xff_", false, true},
		{[]byte{0xff, 'A'}, "_a", true, true},
		{[]byte{0xe0}, "\xc0", true, false},
		{[]byte("é"), "__", false, true},
		{"é", "__", false, false},
		{"ab", "ab\\", false, true},
		{"x\ufffd", "_\ufffd", false, true},
		{"x\xff", "_\ufffd", false, false},
	} {
		in := compute.NewDatum(tc.input)
		got, err := compute.MatchLike(ctx, compute.MatchSubstringOptions{Pattern: tc.pattern, IgnoreCase: tc.fold}, in)
		in.Release()
		require.NoError(t, err)
		assert.Truef(t, got.Equals(compute.NewDatum(tc.want)), "input %q, pattern %q: got %s, want %t", tc.input, tc.pattern, got, tc.want)
		got.Release()
	}
	in := compute.NewDatum("input")
	defer in.Release()
	for _, opts := range []compute.FunctionOptions{nil, (*compute.MatchSubstringOptions)(nil), &compute.ArithmeticOptions{}, compute.MatchSubstringOptions{Pattern: "\xff"}} {
		_, err := compute.CallFunction(ctx, "match_like", opts, in)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	}
}

func TestMatchLikeSlicedView(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	b := array.NewStringViewBuilder(mem)
	defer b.Release()
	b.SetBlockSize(32)
	b.Append("discard")
	b.Append(strings.Repeat("x", 32) + "A")
	b.Append(strings.Repeat("y", 32) + "b")
	b.AppendNull()
	a := b.NewArray()
	defer a.Release()
	require.Greater(t, len(a.Data().Buffers()), 3)
	in := array.NewSlice(a, 1, 4)
	defer in.Release()
	got, err := compute.MatchLike(compute.WithAllocator(context.Background(), mem), compute.MatchSubstringOptions{Pattern: "%_a", IgnoreCase: true}, compute.NewDatumWithoutOwning(in))
	require.NoError(t, err)
	defer got.Release()
	want, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Boolean, strings.NewReader("[true,false,null]"))
	require.NoError(t, err)
	defer want.Release()
	assert.Truef(t, got.Equals(compute.NewDatumWithoutOwning(want)), "got %s, want %s", got, want)
}
