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

package kernels

import (
	"bytes"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
)

type likePattern struct {
	all        bool
	fast       substringMatchFunc
	fastCtx    exec.KernelCtx
	re         *regexp.Regexp
	utf8Input  bool
	foldBinary bool
}

// simpleLike recognizes a single literal with optional surrounding percent runs.
// Scanning bytes preserves both Unicode literals and arbitrary binary patterns.
func simpleLike(pattern string) (literal string, mode SubstringMatch, simple bool) {
	var b strings.Builder
	leading, trailing := false, false
	for i := 0; i < len(pattern); i++ {
		switch pattern[i] {
		case '%':
			if b.Len() == 0 {
				leading = true
			} else {
				trailing = true
			}
			continue
		case '_':
			return "", 0, false
		case '\\':
			i++
			if i == len(pattern) {
				continue
			}
		}
		if trailing {
			return "", 0, false
		}
		b.WriteByte(pattern[i])
	}
	switch {
	case leading && trailing:
		mode = MatchContains
	case leading:
		mode = MatchSuffix
	case trailing:
		mode = MatchPrefix
	default:
		mode = matchExact
	}
	return b.String(), mode, true
}

// Compile once per kernel invocation, keeping user literals out of regexp syntax.
func compileLike(opts MatchSubstringOptions, utf8Input bool) (*likePattern, error) {
	if utf8Input && !utf8.ValidString(opts.Pattern) {
		return nil, fmt.Errorf("%w: LIKE pattern must be valid UTF-8 for string input", arrow.ErrInvalid)
	}
	if opts.Pattern != "" && strings.Trim(opts.Pattern, "%") == "" {
		return &likePattern{all: true}, nil
	}
	if lit, mode, ok := simpleLike(opts.Pattern); ok {
		// A lone trailing escape contributes nothing. If the remaining
		// pattern consists only of unescaped percents, it matches all.
		if lit == "" && mode == MatchSuffix {
			return &likePattern{all: true}, nil
		}
		opts.Pattern = lit
		p := &likePattern{utf8Input: utf8Input}
		state, err := initMatchSubstring(utf8Input, mode)(nil, exec.KernelInitArgs{Options: opts})
		if err != nil {
			return nil, err
		}
		p.fastCtx.State = state
		a, b, c := mode.matchers()
		switch {
		case !opts.IgnoreCase:
			p.fast = a
		case utf8Input:
			p.fast = b
		default:
			p.fast = c
		}
		return p, nil
	}
	var expr strings.Builder
	expr.WriteString("(?s)\\A")
	if utf8Input && opts.IgnoreCase {
		expr.WriteString("(?i)")
	}
	escaped, many := false, false
	for pattern := opts.Pattern; len(pattern) > 0; {
		r, size := rune(pattern[0]), 1
		if utf8Input {
			r, size = utf8.DecodeRuneInString(pattern)
		}
		pattern = pattern[size:]
		if !escaped && r == '%' {
			if !many {
				expr.WriteString(".*")
			}
			many = true
			continue
		}
		many = false
		switch {
		case !escaped && r == '_':
			expr.WriteByte('.')
		case !escaped && r == '\\':
			escaped = true
		default:
			if !utf8Input && opts.IgnoreCase {
				r = rune(foldASCII(byte(r)))
			}
			expr.WriteString(regexp.QuoteMeta(string(r)))
			escaped = false
		}
	}
	// As in Arrow C++, an unmatched final escape contributes no character.
	expr.WriteString("\\z")
	re, err := regexp.Compile(expr.String())
	if err != nil {
		return nil, fmt.Errorf("%w: invalid LIKE pattern: %v", arrow.ErrInvalid, err)
	}
	return &likePattern{re: re, utf8Input: utf8Input, foldBinary: !utf8Input && opts.IgnoreCase}, nil
}

// regexp normally decodes UTF-8. Present binary values as one rune per byte,
// including invalid UTF-8, without making a transcoded copy of the value.
type likeByteReader struct {
	data []byte
	fold bool
}

func (r *likeByteReader) ReadRune() (rune, int, error) {
	if len(r.data) == 0 {
		return 0, 0, io.EOF
	}
	b := r.data[0]
	r.data = r.data[1:]
	if r.fold {
		b = foldASCII(b)
	}
	return rune(b), 1, nil
}

func matchLike(ctx *exec.KernelCtx, value []byte, _ *error) bool {
	p := ctx.State.(*likePattern)
	if p.all {
		return true
	}
	if p.fast != nil {
		// Reject cheap mismatches before scanning the whole value. Successful
		// non-exact matches still require valid UTF-8 outside the literal.
		return p.fast(&p.fastCtx, value, nil) && (!p.utf8Input || utf8.Valid(value))
	}
	if p.utf8Input {
		// regexp would otherwise interpret a malformed byte as a literal U+FFFD.
		return utf8.Valid(value) && p.re.Match(value)
	}
	return p.re.MatchReader(&likeByteReader{value, p.foldBinary})
}

func exactLike(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	return bytes.Equal(v, ctx.State.(matchSubstringState).pattern)
}
func exactLikeFoldUTF8(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	for _, p := range ctx.State.(foldUTF8State).pattern {
		r, n := utf8.DecodeRune(v)
		if n == 0 || !equalSimpleFold(r, p) {
			return false
		}
		v = v[n:]
	}
	return len(v) == 0
}
func exactLikeFoldASCII(ctx *exec.KernelCtx, v []byte, err *error) bool {
	return len(v) == len(ctx.State.(foldASCIIState).pattern) && startsWithFoldASCII(ctx, v, err)
}
