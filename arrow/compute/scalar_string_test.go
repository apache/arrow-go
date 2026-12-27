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
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func checkStartsWith(t *testing.T, ctx context.Context, opts compute.MatchSubstringOptions, input, expected compute.Datum) {
	t.Helper()
	got, err := compute.StartsWith(ctx, opts, input)
	require.NoError(t, err)
	defer got.Release()
	assertDatumsEqual(t, expected, got, nil, nil)
}

func BenchmarkStringViewKernels(b *testing.B) {
	const rows = 65536
	for _, layout := range []struct{ size, buffers int }{{24, 1}, {256, 1}, {256, 512}} {
		b.Run(fmt.Sprintf("bytes=%d/buffers=%d", layout.size, layout.buffers), func(b *testing.B) {
			bldr := array.NewStringViewBuilder(memory.DefaultAllocator)
			defer bldr.Release()
			bldr.Reserve(rows)
			bldr.SetBlockSize(uint(rows * layout.size / layout.buffers))
			value := strings.Repeat("abcdefgh", layout.size/8)
			for range rows {
				bldr.Append(value)
			}
			arr := bldr.NewArray()
			defer arr.Release()
			require.Len(b, arr.Data().Buffers(), 2+layout.buffers)

			ctx := context.Background()
			in := compute.NewDatumWithoutOwning(arr)
			for _, fn := range []struct {
				name string
				opts compute.FunctionOptions
			}{
				{"starts_with", &compute.MatchSubstringOptions{Pattern: "abcdef"}},
				{"match_substring", &compute.MatchSubstringOptions{Pattern: "cdefgh"}},
				{"utf8_length", nil},
				{"binary_length", nil},
			} {
				b.Run(fn.name, func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						out, err := compute.CallFunction(ctx, fn.name, fn.opts, in)
						if err != nil {
							b.Fatal(err)
						}
						out.Release()
					}
				})
			}
		})
	}
}

func TestStartsWith(t *testing.T) {
	newCtx := func(t *testing.T) (context.Context, memory.Allocator) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { mem.AssertSize(t, 0) })
		return compute.WithAllocator(context.Background(), mem), mem
	}
	fromJSON := func(t *testing.T, mem memory.Allocator, dt arrow.DataType, json string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(json))
		require.NoError(t, err)
		return arr
	}

	tests := []struct {
		name, pattern, input, expected string
	}{
		{"mixed", "ab", `["", "a", "ab", "abc", "ba", "xabc", null]`, `[false, false, true, true, false, false, null]`},
		{"empty pattern", "", `["", "a", null]`, `[true, true, null]`},
		{"all null", "ab", `[null, null]`, `[null, null]`},
		{"empty", "ab", `[]`, `[]`},
		{"long pattern", "abcdef",
			`["abcdefghijklm", "abcdeXghijklm", "abcdefghijkl", "Xbcdefghijklm"]`,
			`[true, false, true, false]`},
		{"long values", "ab", `["abcdefghijklm", "aXcdefghijklm"]`, `[true, false]`},
		{"pattern longer than value", "abcdefghijklmn", `["abcdefghijklm", "nopqrstuvwxyz"]`, `[false, false]`},
	}

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString,
		arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView,
	} {
		for _, tt := range tests {
			t.Run(dt.String()+"/"+tt.name, func(t *testing.T) {
				ctx, mem := newCtx(t)

				strs := fromJSON(t, mem, arrow.BinaryTypes.String, tt.input)
				defer strs.Release()
				input, err := compute.CastArray(ctx, strs, compute.SafeCastOptions(dt))
				require.NoError(t, err)
				defer input.Release()
				expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, tt.expected)
				defer expected.Release()

				in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
				checkScalarUnary(t, "starts_with", in, exp, &compute.MatchSubstringOptions{Pattern: tt.pattern})
			})
		}
	}

	t.Run("non-utf8 binary", func(t *testing.T) {
		ctx, mem := newCtx(t)
		input := fromJSON(t, mem, arrow.BinaryTypes.Binary, `["//5h", "/w==", "Yf8=", ""]`)
		defer input.Release()
		expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, true, false, false]`)
		defer expected.Release()

		checkStartsWith(t, ctx, compute.MatchSubstringOptions{Pattern: "\xff"},
			compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected))
	})

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView} {
		t.Run("sliced/"+dt.String(), func(t *testing.T) {
			ctx, mem := newCtx(t)
			full := fromJSON(t, mem, dt,
				`["ab", null, "x", "abc", null, "ab", "b", "abd", "a", "ab"]`)
			defer full.Release()
			input := array.NewSlice(full, 3, 9)
			defer input.Release()
			expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, null, true, false, true, false]`)
			defer expected.Release()

			checkStartsWith(t, ctx, compute.MatchSubstringOptions{Pattern: "ab"},
				compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected))
		})
	}

	t.Run("multi-buffer view", func(t *testing.T) {
		ctx, mem := newCtx(t)
		long := strings.Repeat("x", 20000)
		bldr := array.NewBinaryViewBuilder(mem)
		defer bldr.Release()
		for _, v := range []string{"abcdef" + long, "abcdef" + long, "abcdXf" + long, "abcdef", "abcdef" + long} {
			bldr.Append([]byte(v))
		}
		bldr.AppendNull()
		full := bldr.NewArray()
		defer full.Release()
		require.Greater(t, len(full.Data().Buffers()), 3)
		input := array.NewSlice(full, 1, 6)
		defer input.Release()
		expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, false, true, true, null]`)
		defer expected.Release()

		checkStartsWith(t, ctx, compute.MatchSubstringOptions{Pattern: "abcdef"},
			compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected))
	})

	t.Run("chunked", func(t *testing.T) {
		ctx, mem := newCtx(t)
		var chunks []arrow.Array
		for _, json := range []string{`["ab", null]`, `[]`, `["xab", "abc"]`} {
			c := fromJSON(t, mem, arrow.BinaryTypes.String, json)
			defer c.Release()
			chunks = append(chunks, c)
		}
		input := arrow.NewChunked(arrow.BinaryTypes.String, chunks)
		defer input.Release()
		want := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, null, false, true]`)
		defer want.Release()
		expected := arrow.NewChunked(arrow.FixedWidthTypes.Boolean, []arrow.Array{want})
		defer expected.Release()

		checkStartsWith(t, ctx, compute.MatchSubstringOptions{Pattern: "ab"},
			compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected))
	})

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView} {
		t.Run("dictionary/"+dt.String(), func(t *testing.T) {
			ctx, mem := newCtx(t)
			dict := fromJSON(t, mem, dt, `["ab", null, "xab"]`)
			defer dict.Release()
			indices := fromJSON(t, mem, arrow.PrimitiveTypes.Int8, `[0, 1, 2, null, 0]`)
			defer indices.Release()
			input := array.NewDictionaryArray(&arrow.DictionaryType{
				IndexType: arrow.PrimitiveTypes.Int8, ValueType: dt}, indices, dict)
			defer input.Release()
			expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, null, false, null, true]`)
			defer expected.Release()

			checkStartsWith(t, ctx, compute.MatchSubstringOptions{Pattern: "ab"},
				compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected))
		})
	}

	t.Run("ignore case", func(t *testing.T) {
		strs := []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView}
		bins := []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView}
		tests := []struct {
			name, pattern string
			types         []arrow.DataType
			input         []string
			expected      string
		}{
			{"multibyte folds", "\u212a\u017f", strs, []string{"ks", "KSx", "\u212a\u017f", "k"}, `[true, true, true, false]`},
			{"no full folding", "\u00df", strs, []string{"SS", "\u1e9e", "\u00df"}, `[false, true, true]`},
			{"no special casing", "i", strs, []string{"I", "\u0130", "\u0131"}, `[true, false, false]`},
			{"invalid input", "\ufffd", strs, []string{"\ufffd", "\xff", "\xffbcdefghijklm"}, `[true, false, false]`},
			{"fold changes length", "abcdefghijk\u212a", strs,
				[]string{"abcdefghijkxyz", "abcdefghijkK", "ABCDEFGHIJKkxyz", "abcdefghijk\u212a\u212a", "abcdefghijkx"},
				`[false, true, true, true, false]`},
			{"ascii folds only", "\xe0a", bins,
				[]string{"\xe0A", "\xc0a", "\xe0", "\xc0abcdefghijklm", "\xe0Abcdefghijklm"},
				`[true, false, false, false, true]`},
			{"empty pattern", "", append(strs, bins...), []string{"", "\xff"}, `[true, true]`},
		}

		for _, tt := range tests {
			for _, dt := range tt.types {
				t.Run(tt.name+"/"+dt.String(), func(t *testing.T) {
					_, mem := newCtx(t)
					bldr := array.NewBuilder(mem, dt)
					defer bldr.Release()
					bldr.(interface{ AppendStringValues([]string, []bool) }).AppendStringValues(tt.input, nil)
					input := bldr.NewArray()
					defer input.Release()
					expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, tt.expected)
					defer expected.Release()

					in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
					opts := compute.MatchSubstringOptions{Pattern: tt.pattern, IgnoreCase: true}
					checkScalarUnary(t, "starts_with", in, exp, &opts)
				})
			}
		}

		for _, dt := range []arrow.DataType{arrow.BinaryTypes.StringView, arrow.BinaryTypes.BinaryView} {
			t.Run("sliced/"+dt.String(), func(t *testing.T) {
				ctx, mem := newCtx(t)
				bldr := array.NewBuilder(mem, dt).(interface {
					array.Builder
					AppendString(string)
				})
				defer bldr.Release()
				bldr.AppendString("abc")
				bldr.AppendString("ABcdefghijklmn")
				bldr.AppendNull()
				for _, v := range []string{"aBc", "abXdefghijklmn", "xbcdefghijklmn"} {
					bldr.AppendString(v)
				}
				full := bldr.NewArray()
				defer full.Release()
				input := array.NewSlice(full, 1, 6)
				defer input.Release()
				expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, null, true, false, false]`)
				defer expected.Release()

				checkStartsWith(t, ctx, compute.MatchSubstringOptions{Pattern: "abc", IgnoreCase: true},
					compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected))
			})
		}
	})

	t.Run("options", func(t *testing.T) {
		fn, ok := compute.GetFunctionRegistry().GetFunction("starts_with")
		require.True(t, ok)
		assert.NoError(t, fn.Validate())

		ctx, mem := newCtx(t)
		arr := fromJSON(t, mem, arrow.BinaryTypes.String, `["ab", "b"]`)
		defer arr.Release()
		input := compute.NewDatumWithoutOwning(arr)
		expected := fromJSON(t, mem, arrow.FixedWidthTypes.Boolean, `[true, false]`)
		defer expected.Release()

		got, err := compute.CallFunction(ctx, "starts_with", compute.MatchSubstringOptions{Pattern: "a"}, input)
		require.NoError(t, err)
		defer got.Release()
		assertDatumsEqual(t, compute.NewDatumWithoutOwning(expected), got, nil, nil)

		_, err = compute.CallFunction(ctx, "starts_with", nil, input)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
		_, err = compute.CallFunction(ctx, "starts_with", (*compute.MatchSubstringOptions)(nil), input)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
		_, err = compute.CallFunction(ctx, "starts_with", &compute.ArithmeticOptions{}, input)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
		_, err = compute.StartsWith(ctx, compute.MatchSubstringOptions{Pattern: "\xff", IgnoreCase: true}, input)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
		sv := fromJSON(t, mem, arrow.BinaryTypes.StringView, `["ab"]`)
		defer sv.Release()
		_, err = compute.StartsWith(ctx, compute.MatchSubstringOptions{Pattern: "\xff", IgnoreCase: true},
			compute.NewDatumWithoutOwning(sv))
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	})
}

func TestUtf8Length(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)
	fromJSON := func(dt arrow.DataType, json string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(json))
		require.NoError(t, err)
		t.Cleanup(arr.Release)
		return arr
	}

	tests := []struct {
		name, input, expected string
	}{
		{"ascii", `["", "a", "abc"]`, `[0, 1, 3]`},
		{"multibyte", `["", "ábc", "日本語", "🦄", "aá日🦄", null]`, `[0, 3, 3, 1, 4, null]`},
		{"all null", `[null, null]`, `[null, null]`},
		{"empty array", `[]`, `[]`},
	}

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		for _, tt := range tests {
			t.Run(dt.String()+"/"+tt.name, func(t *testing.T) {
				strs := fromJSON(arrow.BinaryTypes.String, tt.input)
				input, err := compute.CastArray(ctx, strs, compute.SafeCastOptions(dt))
				require.NoError(t, err)
				defer input.Release()

				outType := arrow.PrimitiveTypes.Int32
				if dt.ID() == arrow.LARGE_STRING {
					outType = arrow.PrimitiveTypes.Int64
				}
				expected := fromJSON(outType, tt.expected)

				in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
				defer in.Release()
				defer exp.Release()
				checkScalarUnary(t, "utf8_length", in, exp, nil)
			})
		}
	}

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView} {
		t.Run("sliced/"+dt.String(), func(t *testing.T) {
			full := fromJSON(dt, `["ab", null, "x", "abc", null, "ab", "b", "abd", "a", "ab"]`)
			input := array.NewSlice(full, 3, 9)
			defer input.Release()
			expected := fromJSON(arrow.PrimitiveTypes.Int32, `[3, null, 2, 1, 3, 1]`)

			in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
			defer in.Release()
			defer exp.Release()
			checkScalarUnary(t, "utf8_length", in, exp, nil)
		})
	}

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView} {
		t.Run("dictionary/"+dt.String(), func(t *testing.T) {
			dict := fromJSON(dt, `["ab", null, "xab"]`)
			indices := fromJSON(arrow.PrimitiveTypes.Int8, `[0, 1, 2, null, 0]`)
			input := array.NewDictionaryArray(&arrow.DictionaryType{
				IndexType: arrow.PrimitiveTypes.Int8, ValueType: dt}, indices, dict)
			defer input.Release()
			expected := fromJSON(arrow.PrimitiveTypes.Int32, `[2, null, 3, null, 2]`)

			in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
			defer in.Release()
			defer exp.Release()
			checkScalarUnary(t, "utf8_length", in, exp, nil)
		})
	}

	t.Run("sliced multi-buffer view", func(t *testing.T) {
		// Equal byte lengths in different buffers, but different rune counts.
		values := []string{"skip", strings.Repeat("a", 20000), strings.Repeat("é", 10000), "end"}
		full := buildMultiBufferView(t, mem, arrow.BinaryTypes.StringView, len(values), func(i int) ([]byte, bool) {
			return []byte(values[i]), true
		})
		defer full.Release()
		input := array.NewSlice(full, 1, 4)
		defer input.Release()
		expected := fromJSON(arrow.PrimitiveTypes.Int32, `[20000, 10000, 3]`)
		in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
		defer in.Release()
		defer exp.Release()
		checkScalarUnary(t, "utf8_length", in, exp, nil)
	})

	t.Run("invalid utf8 counted by code point headers", func(t *testing.T) {
		bldr := array.NewStringBuilder(mem)
		defer bldr.Release()
		for _, v := range []string{"\xff\x80", "\xff", "\xc3\x28"} {
			bldr.Append(v)
		}
		input := bldr.NewArray()
		defer input.Release()
		expected := fromJSON(arrow.PrimitiveTypes.Int32, `[1, 1, 2]`)

		in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
		defer in.Release()
		defer exp.Release()
		checkScalarUnary(t, "utf8_length", in, exp, nil)
	})
}

func TestUtf8CaseConversion(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)
	fromJSON := func(dt arrow.DataType, json string) arrow.Array {
		arr, _, err := array.FromJSON(mem, dt, strings.NewReader(json))
		require.NoError(t, err)
		t.Cleanup(arr.Release)
		return arr
	}

	tests := []struct {
		name, input, upper, lower string
	}{
		{"ascii", `["", "abc", "ABC", "aBc"]`, `["", "ABC", "ABC", "ABC"]`, `["", "abc", "abc", "abc"]`},
		{"latin1", `["ábc", "ÁBC"]`, `["ÁBC", "ÁBC"]`, `["ábc", "ábc"]`},
		{"greek", `["ω", "Ω", "ς"]`, `["Ω", "Ω", "Σ"]`, `["ω", "ω", "ς"]`},
		{"cyrillic", `["д", "Д"]`, `["Д", "Д"]`, `["д", "д"]`},
		{"turkish dotted i and eszett", `["ß", "ı", "İ"]`, `["ß", "I", "İ"]`, `["ß", "ı", "i"]`},
		{"unchanged", `["日本語", "🦄", "42"]`, `["日本語", "🦄", "42"]`, `["日本語", "🦄", "42"]`},
		{"nulls", `["ab", null, "AB"]`, `["AB", null, "AB"]`, `["ab", null, "ab"]`},
		{"all null", `[null, null]`, `[null, null]`, `[null, null]`},
		{"empty array", `[]`, `[]`, `[]`},
	}

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		for _, tt := range tests {
			for _, fn := range []struct{ name, expected string }{
				{"utf8_upper", tt.upper}, {"utf8_lower", tt.lower},
			} {
				t.Run(dt.String()+"/"+fn.name+"/"+tt.name, func(t *testing.T) {
					strs := fromJSON(arrow.BinaryTypes.String, tt.input)
					input, err := compute.CastArray(ctx, strs, compute.SafeCastOptions(dt))
					require.NoError(t, err)
					defer input.Release()

					expected := fromJSON(arrow.BinaryTypes.String, fn.expected)
					want, err := compute.CastArray(ctx, expected, compute.SafeCastOptions(dt))
					require.NoError(t, err)
					defer want.Release()

					in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(want)
					defer in.Release()
					defer exp.Release()
					checkScalarUnary(t, fn.name, in, exp, nil)
				})
			}
		}
	}

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		t.Run("sliced/"+dt.String(), func(t *testing.T) {
			full := fromJSON(dt, `["ab", null, "x", "AbC", null, "aB", "b", "abD", "a", "ab"]`)
			input := array.NewSlice(full, 3, 9)
			defer input.Release()
			expected := fromJSON(dt, `["ABC", null, "AB", "B", "ABD", "A"]`)

			in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
			defer in.Release()
			defer exp.Release()
			checkScalarUnary(t, "utf8_upper", in, exp, nil)
		})
	}

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.StringView} {
		t.Run("dictionary/"+dt.String(), func(t *testing.T) {
			dict := fromJSON(dt, `["ab", null, "xAB"]`)
			indices := fromJSON(arrow.PrimitiveTypes.Int8, `[0, 1, 2, null, 0]`)
			input := array.NewDictionaryArray(&arrow.DictionaryType{
				IndexType: arrow.PrimitiveTypes.Int8, ValueType: dt}, indices, dict)
			defer input.Release()
			expected := fromJSON(dt, `["AB", null, "XAB", null, "AB"]`)

			in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
			defer in.Release()
			defer exp.Release()
			checkScalarUnary(t, "utf8_upper", in, exp, nil)
		})
	}

	t.Run("multi-buffer view", func(t *testing.T) {
		long := strings.Repeat("x", 20000)
		upperLong := strings.Repeat("X", 20000)
		bldr := array.NewStringViewBuilder(mem)
		defer bldr.Release()
		for _, v := range []string{"abcdef" + long, "abcdef" + long, "abcdXf" + long, "abcdef", "abcdef" + long} {
			bldr.Append(v)
		}
		bldr.AppendNull()
		full := bldr.NewArray()
		defer full.Release()
		require.Greater(t, len(full.Data().Buffers()), 3)
		input := array.NewSlice(full, 1, 6)
		defer input.Release()

		expBldr := array.NewStringViewBuilder(mem)
		defer expBldr.Release()
		expBldr.Append("ABCDEF" + upperLong)
		expBldr.Append("ABCDXF" + upperLong)
		expBldr.Append("ABCDEF")
		expBldr.Append("ABCDEF" + upperLong)
		expBldr.AppendNull()
		expected := expBldr.NewArray()
		defer expected.Release()

		in, exp := compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected)
		defer in.Release()
		defer exp.Release()
		checkScalarUnary(t, "utf8_upper", in, exp, nil)
	})

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		t.Run("invalid utf8/"+dt.String(), func(t *testing.T) {
			bldr := array.NewBuilder(mem, dt)
			defer bldr.Release()
			type appender interface{ AppendString(string) }
			ap := bldr.(appender)
			ap.AppendString("\xffbcdefghijklm")
			ap.AppendString("ab\xff")
			input := bldr.NewArray()
			defer input.Release()

			d := compute.NewDatumWithoutOwning(input)
			defer d.Release()
			_, err := compute.CallFunction(ctx, "utf8_upper", nil, d)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
			_, err = compute.CallFunction(ctx, "utf8_lower", nil, d)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}
}

// TestUtf8CaseViewSingleBuffer verifies that the string_view kernels
// return their output in one data buffer. The reservation covers the whole
// input, inline values included: a 12-byte inline value of two-byte code
// points maps to 18 bytes. Every code point is checked against
// strings.ToUpper and strings.ToLower, which apply the same simple case
// mapping.
func TestUtf8CaseViewSingleBuffer(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)

	fns := []struct {
		name string
		call func(context.Context, compute.Datum) (compute.Datum, error)
		ref  func(string) string
	}{
		{"utf8_upper", compute.Utf8Upper, strings.ToUpper},
		{"utf8_lower", compute.Utf8Lower, strings.ToLower},
	}
	check := func(t *testing.T, values []string, input arrow.Array) {
		in := compute.NewDatumWithoutOwning(input)
		defer in.Release()

		for _, fn := range fns {
			t.Run(fn.name, func(t *testing.T) {
				got, err := fn.call(ctx, in)
				require.NoError(t, err)
				defer got.Release()

				out := got.(*compute.ArrayDatum).Value
				require.Len(t, out.Buffers(), 3, "output must fit one data buffer")
				arr := array.MakeFromData(out).(*array.StringView)
				defer arr.Release()
				require.Equal(t, len(values), arr.Len())
				for i, v := range values {
					require.Equal(t, fn.ref(v), arr.Value(i), "value %d: %q", i, v)
				}
			})
		}
	}

	t.Run("inline values that grow out of line", func(t *testing.T) {
		// 2000 values of 18 bytes need more than one 32 KiB block if the
		// reservation does not cover them.
		bldr := array.NewStringViewBuilder(mem)
		v := strings.Repeat("\u0250", 6)
		values := make([]string, 2000)
		for i := range values {
			values[i] = v
			bldr.Append(v)
		}
		input := bldr.NewArray()
		defer input.Release()
		check(t, values, input)
	})

	t.Run("all code points", func(t *testing.T) {
		// Six copies of a two-byte code point make an inline value.
		var values []string
		bldr := array.NewStringViewBuilder(mem)
		for r := rune(0); r <= utf8.MaxRune; r++ {
			if !utf8.ValidRune(r) {
				continue
			}
			s := strings.Repeat(string(r), 6)
			values = append(values, s)
			bldr.Append(s)
		}
		input := bldr.NewArray()
		defer input.Release()
		check(t, values, input)
	})
}

func TestUtf8StringFuncs(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)

	input, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["aBá", null]`))
	require.NoError(t, err)
	defer input.Release()
	in := compute.NewDatumWithoutOwning(input)
	defer in.Release()

	lengths, err := compute.Utf8Length(ctx, in)
	require.NoError(t, err)
	defer lengths.Release()
	expLen, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[3, null]`))
	require.NoError(t, err)
	defer expLen.Release()
	assertDatumsEqual(t, compute.NewDatumWithoutOwning(expLen), lengths, nil, nil)

	upper, err := compute.Utf8Upper(ctx, in)
	require.NoError(t, err)
	defer upper.Release()
	expUpper, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["ABÁ", null]`))
	require.NoError(t, err)
	defer expUpper.Release()
	assertDatumsEqual(t, compute.NewDatumWithoutOwning(expUpper), upper, nil, nil)

	lower, err := compute.Utf8Lower(ctx, in)
	require.NoError(t, err)
	defer lower.Release()
	expLower, _, err := array.FromJSON(mem, arrow.BinaryTypes.String, strings.NewReader(`["abá", null]`))
	require.NoError(t, err)
	defer expLower.Release()
	assertDatumsEqual(t, compute.NewDatumWithoutOwning(expLower), lower, nil, nil)
}

func TestEndsWith(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)
	fromJSON := func(t *testing.T, dt arrow.DataType, values string) arrow.Array {
		t.Helper()
		a, _, err := array.FromJSON(mem, dt, strings.NewReader(values))
		require.NoError(t, err)
		return a
	}
	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		t.Run(dt.String(), func(t *testing.T) {
			type testCase struct {
				pattern, values, want string
				ignoreCase            bool
			}
			cases := []testCase{
				{"ab", `["", "ab", "ba", "xab", "abx", "long-out-of-line-ab", "ab-long-out-of-line", null]`, `[false, true, false, true, false, true, false, null]`, false},
				{"", `["", "abc", null]`, `[true, true, null]`, false},
				{"aB", `["zzAB", "ABzz", "Ab", "B", null]`, `[true, false, true, false, null]`, true},
			}
			if dt.(arrow.BinaryDataType).IsUtf8() {
				cases = append(cases, testCase{"kΣ", `["xKς", "kσ", "Kςx", "xK", null]`, `[true, true, false, false, null]`, true})
			}
			for _, c := range cases {
				src := fromJSON(t, arrow.BinaryTypes.String, c.values)
				defer src.Release()
				in, err := compute.CastArray(ctx, src, compute.SafeCastOptions(dt))
				require.NoError(t, err)
				defer in.Release()
				want := fromJSON(t, arrow.FixedWidthTypes.Boolean, c.want)
				defer want.Release()
				got, err := compute.CallFunction(ctx, "ends_with",
					&compute.MatchSubstringOptions{Pattern: c.pattern, IgnoreCase: c.ignoreCase},
					compute.NewDatumWithoutOwning(in))
				require.NoError(t, err)
				defer got.Release()
				assertDatumsEqual(t, compute.NewDatumWithoutOwning(want), got, nil, nil)
			}
		})
	}

	t.Run("ignore case with Unicode and invalid UTF-8", func(t *testing.T) {
		for _, dt := range []arrow.DataType{
			arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
		} {
			t.Run(dt.String(), func(t *testing.T) {
				b := array.NewBuilder(mem, dt).(array.StringLikeBuilder)
				defer b.Release()
				b.Append("x\u212a")
				b.Append("xK")
				b.Append("xk\xff")
				b.AppendNull()
				in := b.NewArray()
				defer in.Release()

				want := fromJSON(t, arrow.FixedWidthTypes.Boolean, `[true, true, false, null]`)
				defer want.Release()
				got, err := compute.EndsWith(ctx, compute.MatchSubstringOptions{Pattern: "k", IgnoreCase: true},
					compute.NewDatumWithoutOwning(in))
				require.NoError(t, err)
				defer got.Release()
				assertDatumsEqual(t, compute.NewDatumWithoutOwning(want), got, nil, nil)
			})
		}
	})

	t.Run("sliced multi-buffer view", func(t *testing.T) {
		b := array.NewBinaryViewBuilder(mem)
		defer b.Release()
		long := strings.Repeat("x", 20000)
		for _, value := range []string{long + "ab", long + "AB", "ab" + long, "Ab", long + "aB"} {
			b.Append([]byte(value))
		}
		b.AppendNull()
		full := b.NewArray()
		defer full.Release()
		require.Greater(t, len(full.Data().Buffers()), 3)
		in := array.NewSlice(full, 1, 6)
		defer in.Release()
		want := fromJSON(t, arrow.FixedWidthTypes.Boolean, `[true, false, true, true, null]`)
		defer want.Release()
		got, err := compute.EndsWith(ctx, compute.MatchSubstringOptions{Pattern: "ab", IgnoreCase: true},
			compute.NewDatumWithoutOwning(in))
		require.NoError(t, err)
		defer got.Release()
		assertDatumsEqual(t, compute.NewDatumWithoutOwning(want), got, nil, nil)
	})

}

func TestMatchSubstring(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)

	// Build directly so binary values and malformed UTF-8 reach the kernel
	// without JSON decoding or casts changing the bytes.
	makeInput := func(t *testing.T, dt arrow.DataType, values []string, valid []bool) arrow.Array {
		t.Helper()
		b := array.NewBuilder(mem, dt).(interface {
			array.Builder
			AppendString(string)
		})
		defer b.Release()
		for i, value := range values {
			if valid != nil && !valid[i] {
				b.AppendNull()
			} else {
				b.AppendString(value)
			}
		}
		input := b.NewArray()
		t.Cleanup(input.Release)
		return input
	}
	check := func(t *testing.T, input compute.Datum, pattern string, ignoreCase bool, expected string) {
		t.Helper()
		got, err := compute.CallFunction(ctx, "match_substring",
			&compute.MatchSubstringOptions{Pattern: pattern, IgnoreCase: ignoreCase}, input)
		require.NoError(t, err)
		defer got.Release()
		want, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(expected))
		require.NoError(t, err)
		defer want.Release()
		if _, ok := input.(*compute.ChunkedDatum); ok {
			chunked := arrow.NewChunked(want.DataType(), []arrow.Array{want})
			defer chunked.Release()
			assertDatumsEqual(t, compute.NewDatumWithoutOwning(chunked), got, nil, nil)
		} else {
			assertDatumsEqual(t, compute.NewDatumWithoutOwning(want), got, nil, nil)
		}
	}

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		t.Run(dt.String(), func(t *testing.T) {
			t.Run("literal positions", func(t *testing.T) {
				in := makeInput(t, dt, []string{"a.b-prefix", "in-a.b-the-middle", "suffix-a.b", "aXb", "A.B", "", "a.b"},
					[]bool{true, true, true, true, true, true, false})
				check(t, compute.NewDatumWithoutOwning(in), "a.b", false, "[true, true, true, false, false, false, null]")
			})
			t.Run("empty pattern and empty array", func(t *testing.T) {
				in := makeInput(t, dt, []string{"", "something", ""}, []bool{true, true, false})
				check(t, compute.NewDatumWithoutOwning(in), "", false, "[true, true, null]")
				check(t, compute.NewDatumWithoutOwning(in), "", true, "[true, true, null]")
				empty := makeInput(t, dt, nil, nil)
				check(t, compute.NewDatumWithoutOwning(empty), "a", true, "[]")
			})
			t.Run("overlapping folded candidates", func(t *testing.T) {
				in := makeInput(t, dt, []string{"xABABaBcY", "ABABAB", "aBA", "ababc"}, nil)
				check(t, compute.NewDatumWithoutOwning(in), "AbAbC", true, "[true, false, false, true]")
			})
			if dt.(arrow.BinaryDataType).IsUtf8() {
				t.Run("Unicode simple folds", func(t *testing.T) {
					in := makeInput(t, dt, []string{"x\u212a\u03c2y", "xK\u03c3", "k\u03a3x", "k\ufffd", "k\xff\u03c3"}, nil)
					check(t, compute.NewDatumWithoutOwning(in), "k\u03a3", true, "[true, true, true, false, false]")
				})
				t.Run("invalid bytes are not replacement characters", func(t *testing.T) {
					in := makeInput(t, dt, []string{"x\ufffdAy", "x\xffAy", "\xff\ufffdAy"}, nil)
					check(t, compute.NewDatumWithoutOwning(in), "\ufffda", true, "[true, false, true]")
				})
				t.Run("no multi-rune expansion", func(t *testing.T) {
					in := makeInput(t, dt, []string{"x\u1e9ey", "x\u00dfy", "xSSy"}, nil)
					check(t, compute.NewDatumWithoutOwning(in), "\u00df", true, "[true, true, false]")
				})
				return
			}
			t.Run("binary folds ASCII only", func(t *testing.T) {
				in := makeInput(t, dt, []string{"x\xe0Ay", "x\xc0Ay", "x\xe0by", "x\xe0ay"}, nil)
				check(t, compute.NewDatumWithoutOwning(in), "\xe0a", true, "[true, false, false, true]")
				check(t, compute.NewDatumWithoutOwning(in), "\xe0A", false, "[true, false, false, false]")
			})
		})
	}

	for _, dt := range []arrow.DataType{arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView} {
		t.Run("sliced multibuffer/"+dt.String(), func(t *testing.T) {
			long := strings.Repeat("x", 20000)
			full := makeInput(t, dt, []string{"discard", long + "aB" + long, long, "zabz", long + "AB", ""},
				[]bool{true, true, true, true, true, false})
			require.Greater(t, len(full.Data().Buffers()), 3)
			in := array.NewSlice(full, 1, 6)
			defer in.Release()
			check(t, compute.NewDatumWithoutOwning(in), "ab", false, "[false, false, true, false, null]")
			check(t, compute.NewDatumWithoutOwning(in), "ab", true, "[true, false, true, true, null]")
		})
	}

	t.Run("chunked dictionary", func(t *testing.T) {
		dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
		first := makeInput(t, dt.ValueType, []string{"xABy", "neither", ""}, []bool{true, true, false})
		second := makeInput(t, dt.ValueType, []string{"AB", "ends with ab"}, nil)
		makeChunk := func(dict arrow.Array, indices string) arrow.Array {
			i, _, err := array.FromJSON(mem, dt.IndexType, strings.NewReader(indices))
			require.NoError(t, err)
			defer i.Release()
			chunk := array.NewDictionaryArray(dt, i, dict)
			t.Cleanup(chunk.Release)
			return chunk
		}
		in := arrow.NewChunked(dt, []arrow.Array{
			makeChunk(first, "[1, 0, 2, null]"), makeChunk(second, "[]"), makeChunk(second, "[0, 1]"),
		})
		defer in.Release()
		check(t, compute.NewDatumWithoutOwning(in), "ab", true, "[false, true, null, null, true, true]")
	})

	t.Run("scalar", func(t *testing.T) {
		input := compute.NewDatum("before-needle-after")
		defer input.Release()
		got, err := compute.MatchSubstring(ctx, compute.MatchSubstringOptions{Pattern: "needle"}, input)
		require.NoError(t, err)
		defer got.Release()
		assertDatumsEqual(t, compute.NewDatum(true), got, nil, nil)
	})

	t.Run("invalid options", func(t *testing.T) {
		in := makeInput(t, arrow.BinaryTypes.String, []string{"input"}, nil)
		datum := compute.NewDatumWithoutOwning(in)
		for _, opts := range []compute.FunctionOptions{
			nil, (*compute.MatchSubstringOptions)(nil), &compute.ArithmeticOptions{},
			&compute.MatchSubstringOptions{Pattern: "\xff", IgnoreCase: true},
		} {
			_, err := compute.CallFunction(ctx, "match_substring", opts, datum)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		}
	})
}

func TestMatchSubstringRegex(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	ctx := compute.WithAllocator(context.Background(), mem)
	check := func(t *testing.T, input arrow.Array, pattern string, ignoreCase bool, expected string) {
		t.Helper()
		got, err := compute.CallFunction(ctx, "match_substring_regex",
			&compute.MatchSubstringOptions{Pattern: pattern, IgnoreCase: ignoreCase}, compute.NewDatumWithoutOwning(input))
		require.NoError(t, err, "pattern %q", pattern)
		defer got.Release()
		want, _, err := array.FromJSON(mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(expected))
		require.NoError(t, err)
		defer want.Release()
		assertDatumsEqual(t, compute.NewDatumWithoutOwning(want), got, nil, nil)
	}

	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	} {
		t.Run(dt.String(), func(t *testing.T) {
			in := buildIgnoreCaseArray(t, mem, dt, []string{"xid-42y", "ID-9", "id-a", "", "id-3"},
				[]bool{true, true, true, true, false})
			defer in.Release()
			check(t, in, "id-[0-9]+", false, "[true, false, false, false, null]")
			check(t, in, "^id-[0-9]+$", true, "[false, true, false, false, null]")
			check(t, in, "(?-i)^id-[0-9]+$", true, "[false, false, false, false, null]")
			check(t, in, "", false, "[true, true, true, true, null]")

			text := buildIgnoreCaseArray(t, mem, dt, []string{"Σ", "ς", "ß", "SS", "🦄", "\n"}, nil)
			defer text.Release()
			check(t, text, "^.$", false, "[true, true, true, false, true, false]")
			check(t, text, "^(σ|ß)$", true, "[true, true, true, false, false, false]")
		})
	}

	t.Run("sliced multi-buffer view", func(t *testing.T) {
		long := strings.Repeat("x", 20000)
		values := []string{"skip", long + "1", long, "", "x2"}
		full := buildMultiBufferView(t, mem, arrow.BinaryTypes.StringView, len(values), func(i int) ([]byte, bool) {
			return []byte(values[i]), i != 3
		})
		defer full.Release()
		in := array.NewSlice(full, 1, 5)
		defer in.Release()
		check(t, in, "x\\d$", false, "[true, false, null, true]")
	})

	t.Run("dictionary", func(t *testing.T) {
		values := buildIgnoreCaseArray(t, mem, arrow.BinaryTypes.String, []string{"abc", "abc12", ""}, []bool{true, true, false})
		defer values.Release()
		dict := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int8, []dictTestIndex{
			{1, true}, {0, true}, {1, true}, {2, true}, {-1, false},
		})
		defer dict.Release()
		check(t, dict, "[0-9]+$", false, "[true, false, true, null, null]")
	})

	t.Run("binary inputs", func(t *testing.T) {
		for _, dt := range []arrow.DataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.BinaryView} {
			in := buildIgnoreCaseArray(t, mem, dt, []string{"é"}, nil)
			_, err := compute.MatchSubstringRegex(ctx, compute.MatchSubstringOptions{Pattern: "^.$"}, compute.NewDatumWithoutOwning(in))
			in.Release()
			require.ErrorIs(t, err, arrow.ErrNotImplemented)
		}
	})

	t.Run("scalar", func(t *testing.T) {
		in := compute.NewDatum("order 123")
		defer in.Release()
		got, err := compute.MatchSubstringRegex(ctx, compute.MatchSubstringOptions{Pattern: "[0-9]+$"}, in)
		require.NoError(t, err)
		defer got.Release()
		assertDatumsEqual(t, compute.NewDatum(true), got, nil, nil)
	})

	t.Run("invalid pattern", func(t *testing.T) {
		in := compute.NewDatum("input")
		defer in.Release()
		for _, pattern := range []string{"[", `\C`, "\xff"} {
			_, err := compute.CallFunction(ctx, "match_substring_regex", compute.MatchSubstringOptions{Pattern: pattern}, in)
			require.ErrorIs(t, err, arrow.ErrInvalid)
		}
	})
}
