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

package compute

import (
	"context"
	"unicode"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/compute/internal/kernels"
)

// MatchSubstringOptions controls the substring matching functions such as
// starts_with, ends_with and match_substring, which match Pattern literally.
// match_like instead interprets Pattern as a SQL LIKE pattern.
// With IgnoreCase, string and string_view input match Unicode
// simple case folds and require a valid UTF-8 pattern, while binary and
// binary_view input match ASCII case folds only. String case folding uses
// the tables of the Go toolchain's unicode package, so results can differ
// between Go versions.
type MatchSubstringOptions = kernels.MatchSubstringOptions

var startsWithDoc = FunctionDoc{
	Summary: "Check if strings start with a literal pattern",
	Description: "For each string in \"strings\", emit true iff it starts with a\n" +
		"given pattern. The pattern must be given in MatchSubstringOptions.\n" +
		"Null inputs emit null. Dictionary inputs are decoded to their value\n" +
		"type, and extension inputs use their storage type.",
	ArgNames:        []string{"strings"},
	OptionsType:     "MatchSubstringOptions",
	OptionsRequired: true,
}

var endsWithDoc = FunctionDoc{
	Summary: "Check if strings end with a literal pattern",
	Description: "For each string in \"strings\", emit true iff it ends with a\n" +
		"given pattern. The pattern must be given in MatchSubstringOptions.\n" +
		"Null inputs emit null. Dictionary inputs are decoded to their value\n" +
		"type, and extension inputs use their storage type.",
	ArgNames:        []string{"strings"},
	OptionsType:     "MatchSubstringOptions",
	OptionsRequired: true,
}

var matchSubstringDoc = FunctionDoc{
	Summary: "Check if strings contain a literal pattern",
	Description: "For each string in \"strings\", emit true iff it contains a\n" +
		"given pattern. The pattern must be given in MatchSubstringOptions.\n" +
		"An empty pattern matches every non-null input. Null inputs emit null.\n" +
		"Dictionary inputs are decoded to their value type, and extension\n" +
		"inputs use their storage type.",
	ArgNames:        []string{"strings"},
	OptionsType:     "MatchSubstringOptions",
	OptionsRequired: true,
}

var matchLikeDoc = FunctionDoc{
	Summary: "Match strings against a SQL LIKE pattern",
	Description: "Match the entire value. '%' matches any sequence, '_' one character.\n" +
		"Both include newlines. Backslash escapes the next character; a lone\n" +
		"trailing backslash is ignored. Binary input counts bytes; string input\n" +
		"counts code points. Invalid UTF-8 in string input matches only patterns\n" +
		"consisting of one or more unescaped '%' after ignoring a lone trailing\n" +
		"backslash. Nulls emit null.",
	ArgNames:        []string{"strings"},
	OptionsType:     "MatchSubstringOptions",
	OptionsRequired: true,
}

// unaryStringFunc is a scalar function over a single string-like argument.
type unaryStringFunc struct {
	ScalarFunction
}

func (fn *unaryStringFunc) Execute(ctx context.Context, opts FunctionOptions, args ...Datum) (Datum, error) {
	if len(args) == 1 && isBinaryLikeDictionaryArray(args[0], false) {
		if out, ok := liftDictionaryArray(ctx, fn, opts, args, 0); ok {
			return out, nil
		}
	}
	return execInternal(ctx, fn, opts, -1, args...)
}

func (fn *unaryStringFunc) DispatchBest(vals ...arrow.DataType) (exec.Kernel, error) {
	ensureDictionaryDecoded(vals...)
	ensureNoExtensionType(vals...)
	return fn.DispatchExact(vals...)
}

var (
	binaryLengthDoc = FunctionDoc{
		Summary: "Compute string lengths in bytes",
		Description: "For each binary or string value, emit its length in bytes.\n" +
			"Fixed-size binary values emit their byte width. Null values emit null.",
		ArgNames: []string{"strings"},
	}
	utf8LengthDoc = FunctionDoc{
		Summary:     "Compute UTF8 string lengths",
		Description: "For each string in \"strings\", emit its length in UTF8 characters.\nNull values emit null.",
		ArgNames:    []string{"strings"},
	}
	utf8UpperDoc = FunctionDoc{
		Summary:     "Transform input to uppercase",
		Description: "For each string in \"strings\", return an uppercase version.",
		ArgNames:    []string{"strings"},
	}
	utf8LowerDoc = FunctionDoc{
		Summary:     "Transform input to lowercase",
		Description: "For each string in \"strings\", return a lowercase version.",
		ArgNames:    []string{"strings"},
	}
)

// RegisterScalarString registers the scalar string functions.
func RegisterScalarString(reg FunctionRegistry) {
	fns := []struct {
		fn      *unaryStringFunc
		kernels []exec.ScalarKernel
	}{
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("starts_with", Unary(), startsWithDoc)},
			kernels.GetMatchSubstringKernels(kernels.MatchPrefix)},
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("ends_with", Unary(), endsWithDoc)},
			kernels.GetMatchSubstringKernels(kernels.MatchSuffix)},
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("match_substring", Unary(), matchSubstringDoc)},
			kernels.GetMatchSubstringKernels(kernels.MatchContains)},
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("match_like", Unary(), matchLikeDoc)},
			kernels.GetMatchSubstringKernels(kernels.MatchLike)},
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("binary_length", Unary(), binaryLengthDoc)},
			kernels.GetBinaryLengthKernels()},
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("utf8_length", Unary(), utf8LengthDoc)},
			kernels.GetUtf8LengthKernels()},
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("utf8_upper", Unary(), utf8UpperDoc)},
			kernels.GetUtf8CaseKernels(unicode.ToUpper)},
		{&unaryStringFunc{ScalarFunction: *NewScalarFunction("utf8_lower", Unary(), utf8LowerDoc)},
			kernels.GetUtf8CaseKernels(unicode.ToLower)},
	}
	for _, f := range fns {
		for _, k := range f.kernels {
			if err := f.fn.AddKernel(k); err != nil {
				panic(err)
			}
		}
		reg.AddFunction(f.fn, false)
	}
}

// StartsWith returns, for each value in input, whether it starts with
// opts.Pattern. Null values produce null. Dictionary inputs are decoded
// to their value type, and extension inputs use their storage type.
func StartsWith(ctx context.Context, opts MatchSubstringOptions, input Datum) (Datum, error) {
	return CallFunction(ctx, "starts_with", &opts, input)
}

// EndsWith returns, for each value in input, whether it ends with
// opts.Pattern. Null values produce null. Dictionary inputs are decoded
// to their value type, and extension inputs use their storage type.
func EndsWith(ctx context.Context, opts MatchSubstringOptions, input Datum) (Datum, error) {
	return CallFunction(ctx, "ends_with", &opts, input)
}

// MatchSubstring returns, for each value in input, whether it contains
// opts.Pattern. An empty pattern matches every non-null value. Null values
// produce null. Dictionary inputs are decoded to their value type, and
// extension inputs use their storage type.
func MatchSubstring(ctx context.Context, opts MatchSubstringOptions, input Datum) (Datum, error) {
	return CallFunction(ctx, "match_substring", &opts, input)
}

// MatchLike reports whether each entire value matches opts.Pattern. The SQL
// wildcards '%' and '_' match any sequence and any single character,
// respectively. Backslash escapes the next character; a lone trailing
// backslash is ignored. String input matches Unicode code points; binary
// input matches bytes. Invalid UTF-8 in string input matches only patterns
// consisting of one or more unescaped '%' after ignoring a lone trailing
// backslash. Null values produce null.
func MatchLike(ctx context.Context, opts MatchSubstringOptions, input Datum) (Datum, error) {
	return CallFunction(ctx, "match_like", &opts, input)
}

// Utf8Length returns, for each value in input, its length in Unicode code
// points. Null values produce null. Dictionary inputs are decoded to
// their value type, and extension inputs use their storage type.
func Utf8Length(ctx context.Context, input Datum) (Datum, error) {
	return CallFunction(ctx, "utf8_length", nil, input)
}

// Utf8Upper returns an uppercase version of each value in input, mapping
// each Unicode code point with the Go toolchain's unicode tables, so
// results can differ between Go versions. Null values produce null.
// Invalid UTF-8 input returns an error. Dictionary inputs are decoded
// to their value type, and extension inputs use their storage type.
func Utf8Upper(ctx context.Context, input Datum) (Datum, error) {
	return CallFunction(ctx, "utf8_upper", nil, input)
}

// Utf8Lower returns a lowercase version of each value in input, mapping
// each Unicode code point with the Go toolchain's unicode tables, so
// results can differ between Go versions. Null values produce null.
// Invalid UTF-8 input returns an error. Dictionary inputs are decoded
// to their value type, and extension inputs use their storage type.
func Utf8Lower(ctx context.Context, input Datum) (Datum, error) {
	return CallFunction(ctx, "utf8_lower", nil, input)
}

// BinaryLength returns the length in bytes of each regular, large, or view
// binary or string value in input. Fixed-size binary values return their
// byte width. Null values produce null. The result is int64 for large binary
// and string input, and int32 otherwise. Dictionary inputs are decoded to
// their value type, and extension inputs use their storage type.
func BinaryLength(ctx context.Context, input Datum) (Datum, error) {
	return CallFunction(ctx, "binary_length", nil, input)
}
