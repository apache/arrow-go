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
	"encoding/binary"
	"fmt"
	"regexp"
	"slices"
	"unicode"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/internal/bitutils"
)

// MatchSubstringOptions controls the substring matching functions such as
// starts_with, ends_with and match_substring, which match Pattern literally, not as a regular
// expression. With IgnoreCase, string input matches Unicode simple case
// folds and binary input matches ASCII case folds.
//
// match_substring_regex interprets Pattern as a Go regular expression
// and accepts only UTF-8 string types.
type MatchSubstringOptions struct {
	Pattern    string `compute:"pattern"`
	IgnoreCase bool   `compute:"ignore_case"`
}

func (MatchSubstringOptions) TypeName() string { return "MatchSubstringOptions" }

type matchSubstringState struct {
	pattern []byte
}

type foldUTF8State struct {
	pattern      []rune
	failure      []int
	asciiPattern []byte // folded pattern when every pattern rune is ASCII
	ascii        bool
	anchor       int // index of the rarest byte in asciiPattern
}

// foldASCIIState holds the pattern with each byte lowered by foldASCII.
type foldASCIIState struct {
	pattern []byte
	failure []int
	anchor  int
}

type SubstringMatch uint8

const (
	MatchPrefix SubstringMatch = iota
	MatchSuffix
	MatchRegex
	MatchContains
)

func initMatchSubstring(utf8Input bool, mode SubstringMatch) exec.KernelInitFn {
	return func(_ *exec.KernelCtx, args exec.KernelInitArgs) (exec.KernelState, error) {
		opts, ok := args.Options.(MatchSubstringOptions)
		if p, isPtr := args.Options.(*MatchSubstringOptions); isPtr && p != nil {
			opts, ok = *p, true
		}
		if !ok {
			return nil, fmt.Errorf("%w: attempted to initialize kernel state from invalid function options",
				arrow.ErrInvalid)
		}

		if mode == MatchRegex {
			if opts.IgnoreCase {
				opts.Pattern = "(?i)" + opts.Pattern
			}
			re, err := regexp.Compile(opts.Pattern)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid regular expression: %v", arrow.ErrInvalid, err)
			}
			return re, nil
		}

		switch {
		case !opts.IgnoreCase:
			return matchSubstringState{pattern: []byte(opts.Pattern)}, nil
		case utf8Input:
			if !utf8.ValidString(opts.Pattern) {
				return nil, fmt.Errorf("%w: case-insensitive pattern must be valid UTF-8 for string input",
					arrow.ErrInvalid)
			}
			state := foldUTF8State{pattern: []rune(opts.Pattern)}
			if mode == MatchContains {
				// containsFoldASCIIValue also uses this table with asciiPattern and
				// equalByte. That is safe: for ASCII runes, simple-fold equality is
				// the same as folded byte equality.
				state.failure = substringFailureTable(state.pattern, equalSimpleFold)
			}
			// When the pattern is entirely ASCII, values that are also
			// entirely ASCII can be matched with byte operations. Any value
			// containing a non-ASCII byte falls back to the Unicode matcher
			// below, since characters such as the Kelvin sign or long s
			// simple-fold to ASCII letters.
			state.ascii = true
			for _, r := range state.pattern {
				if r >= utf8.RuneSelf {
					state.ascii = false
					break
				}
			}
			if state.ascii {
				state.asciiPattern = make([]byte, len(state.pattern))
				for i, r := range state.pattern {
					state.asciiPattern[i] = foldASCII(byte(r))
				}
				state.anchor = chooseAnchor(state.asciiPattern)
			}
			return state, nil
		default:
			pattern := []byte(opts.Pattern)
			for i, b := range pattern {
				pattern[i] = foldASCII(b)
			}
			state := foldASCIIState{pattern: pattern, anchor: chooseAnchor(pattern)}
			if mode == MatchContains {
				state.failure = substringFailureTable(pattern, equalByte)
			}
			return state, nil
		}
	}
}

func matchRegex(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	return ctx.State.(*regexp.Regexp).Match(v)
}

func startsWith(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	return bytes.HasPrefix(v, ctx.State.(matchSubstringState).pattern)
}

func endsWith(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	return bytes.HasSuffix(v, ctx.State.(matchSubstringState).pattern)
}

// viewDataBuffers collects the byte slices once per batch. View headers
// index the data buffers starting at zero, after the validity and view buffers.
func viewDataBuffers(input *exec.ArraySpan) [][]byte {
	if len(input.ExtraBuffers) == 0 {
		return [][]byte{input.Buffers[2].Buf}
	}
	data := make([][]byte, 1+len(input.ExtraBuffers))
	data[0] = input.Buffers[2].Buf
	for i := range input.ExtraBuffers {
		data[i+1] = input.ExtraBuffers[i].Buf
	}
	return data
}

// viewStartsWith decides from the view header alone when it can, and
// reads the data buffer only for the part of pattern past the prefix.
func viewStartsWith(h *arrow.ViewHeader, buffers [][]byte, pattern []byte) bool {
	if h.Len() < len(pattern) {
		return false
	}
	if h.IsInline() {
		return bytes.HasPrefix(h.InlineBytes(), pattern)
	}
	prefix := h.Prefix()
	if len(pattern) <= arrow.ViewPrefixLen {
		return bytes.HasPrefix(prefix[:], pattern)
	}
	if prefix != [arrow.ViewPrefixLen]byte(pattern) {
		return false
	}
	data := buffers[h.BufferIndex()]
	off := int(h.BufferOffset())
	return bytes.Equal(data[off+arrow.ViewPrefixLen:off+len(pattern)], pattern[arrow.ViewPrefixLen:])
}

func viewBytes(h *arrow.ViewHeader, buffers [][]byte) []byte {
	if h.IsInline() {
		return h.InlineBytes()
	}
	data := buffers[0]
	if len(buffers) > 1 {
		data = buffers[h.BufferIndex()]
	}
	off := int(h.BufferOffset())
	return data[off : off+h.Len()]
}

func matchSubstringView(mode SubstringMatch) exec.ArrayKernelExec {
	literal, foldUTF8, foldASCII := mode.matchers()
	return func(ctx *exec.KernelCtx, in *exec.ExecSpan, out *exec.ExecResult) error {
		var (
			arg0    = &in.Values[0].Array
			views   = arrow.ViewHeaderTraits.CastFromBytes(arg0.Buffers[1].Buf)[arg0.Offset:]
			buffers = viewDataBuffers(arg0)
			outData = out.Buffers[1].Buf
			outPos  = int(out.Offset)
		)
		visitMatch := func(match func(*exec.KernelCtx, []byte, *error) bool) func(int64) {
			return func(pos int64) {
				bitutil.SetBitTo(outData, outPos, match(ctx, viewBytes(&views[pos], buffers), nil))
				outPos++
			}
		}
		var visitValid func(pos int64)
		switch st := ctx.State.(type) {
		case matchSubstringState:
			pattern := st.pattern
			switch mode {
			case MatchPrefix:
				visitValid = func(pos int64) {
					bitutil.SetBitTo(outData, outPos, viewStartsWith(&views[pos], buffers, pattern))
					outPos++
				}
			case MatchContains:
				visitValid = func(pos int64) {
					bitutil.SetBitTo(outData, outPos, bytes.Contains(viewBytes(&views[pos], buffers), pattern))
					outPos++
				}
			default:
				visitValid = visitMatch(literal)
			}
		case foldUTF8State:
			visitValid = visitMatch(foldUTF8)
		case foldASCIIState:
			visitValid = visitMatch(foldASCII)
		case *regexp.Regexp:
			visitValid = visitMatch(matchRegex)
		}
		bitutils.VisitBitBlocks(arg0.Buffers[0].Buf, arg0.Offset, arg0.Len, visitValid,
			func() {
				bitutil.ClearBit(outData, outPos)
				outPos++
			})
		return nil
	}
}

// startsWithFoldASCIIBytes is the byte fast path for an ASCII folded
// pattern. It reports decided=false when the compared prefix contains a
// non-ASCII byte, in which case the caller must use the Unicode matcher.
func startsWithFoldASCIIBytes(v, pattern []byte) (matched, decided bool) {
	if len(v) < len(pattern) {
		return false, true
	}
	for i, p := range pattern {
		b := v[i]
		if b >= utf8.RuneSelf {
			return false, false
		}
		if foldASCII(b) != p {
			return false, true
		}
	}
	return true, true
}

func startsWithFoldUTF8(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	state := ctx.State.(foldUTF8State)
	if state.ascii {
		if matched, decided := startsWithFoldASCIIBytes(v, state.asciiPattern); decided {
			return matched
		}
	}
	for _, p := range state.pattern {
		r, size := utf8.DecodeRune(v)
		if (r == utf8.RuneError && size <= 1) || !equalSimpleFold(r, p) {
			return false
		}
		v = v[size:]
	}
	return true
}

func endsWithFoldUTF8(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	state := ctx.State.(foldUTF8State)
	if state.ascii {
		n := len(state.asciiPattern)
		if len(v) < n {
			return false
		}
		// Scan from the end so every byte compared before the first
		// non-ASCII byte is a whole character in the right position.
		tail := v[len(v)-n:]
		decided := true
		for i := n - 1; i >= 0; i-- {
			if tail[i] >= utf8.RuneSelf {
				decided = false
				break
			}
			if foldASCII(tail[i]) != state.asciiPattern[i] {
				return false
			}
		}
		if decided {
			return true
		}
	}
	pattern := state.pattern
	for i := len(pattern) - 1; i >= 0; i-- {
		r, size := utf8.DecodeLastRune(v)
		if (r == utf8.RuneError && size <= 1) || !equalSimpleFold(r, pattern[i]) {
			return false
		}
		v = v[:len(v)-size]
	}
	return true
}

func equalSimpleFold(r, p rune) bool {
	if r < utf8.RuneSelf && p < utf8.RuneSelf {
		return foldASCII(byte(r)) == foldASCII(byte(p))
	}
	for f := r; ; {
		if f == p {
			return true
		}
		if f = unicode.SimpleFold(f); f == r {
			return false
		}
	}
}

func startsWithFoldASCII(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	pattern := ctx.State.(foldASCIIState).pattern
	if len(v) < len(pattern) {
		return false
	}
	for i, p := range pattern {
		if foldASCII(v[i]) != p {
			return false
		}
	}
	return true
}

func endsWithFoldASCII(ctx *exec.KernelCtx, v []byte, err *error) bool {
	n := len(ctx.State.(foldASCIIState).pattern)
	if len(v) < n {
		return false
	}
	return startsWithFoldASCII(ctx, v[len(v)-n:], err)
}

func foldASCII(b byte) byte {
	if 'A' <= b && b <= 'Z' {
		return b + 0x20
	}
	return b
}

// isASCIIBytes reports whether every byte of v is below 128, eight bytes at a
// time once no high bit is present.
func isASCIIBytes(v []byte) bool {
	const highBits = uint64(0x8080808080808080)
	i := 0
	for ; i+8 <= len(v); i += 8 {
		if binary.LittleEndian.Uint64(v[i:])&highBits != 0 {
			return false
		}
	}
	for ; i < len(v); i++ {
		if v[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// chooseAnchor picks the rarest byte of a folded pattern for bytes.IndexByte.
// Letters count double because a value can contain either ASCII case.
func chooseAnchor(pattern []byte) int {
	if len(pattern) == 0 {
		return 0
	}
	var counts [256]int
	for _, b := range pattern {
		counts[b]++
	}
	best, bestWeight := 0, int(^uint(0)>>1)
	for i, b := range pattern {
		weight := counts[b]
		if 'a' <= b && b <= 'z' {
			weight *= 2
		}
		if weight < bestWeight {
			best, bestWeight = i, weight
		}
	}
	return best
}

func indexFoldASCIIByte(v []byte, b byte) int {
	idx := bytes.IndexByte(v, b)
	if 'a' <= b && b <= 'z' {
		if upper := bytes.IndexByte(v, b-'a'+'A'); upper >= 0 && (idx < 0 || upper < idx) {
			return upper
		}
	}
	return idx
}

func matchesFoldASCIIAt(v, pattern []byte) bool {
	for i, p := range pattern {
		if foldASCII(v[i]) != p {
			return false
		}
	}
	return true
}

// containsFoldASCIIValue searches v for folded pattern using the rarest
// pattern byte as the IndexByte anchor, then verifies each candidate.
func containsFoldASCIIValue(v, pattern []byte, anchor int, failure []int) bool {
	if len(pattern) == 0 {
		return true
	}
	if len(v) < len(pattern) {
		return false
	}
	n := len(pattern)
	// A match starting at s has its anchor byte at s+anchor, so valid anchor
	// positions run from anchor through len(v)-n+anchor.
	search := v[anchor : len(v)-n+anchor+1]
	anchorByte := pattern[anchor]
	// Limit rescans when one case of the anchor byte occurs frequently
	// but the other is absent. KMP bounds the remaining work linearly.
	for skipped, attempts := 0, 0; len(search) > 0; attempts++ {
		if attempts == 8 {
			matched := 0
			for _, b := range v[skipped:] {
				matched = advanceSubstring(pattern, failure, matched, foldASCII(b), equalByte)
				if matched == n {
					return true
				}
			}
			return false
		}
		rel := indexFoldASCIIByte(search, anchorByte)
		if rel < 0 {
			return false
		}
		start := skipped + rel
		if matchesFoldASCIIAt(v[start:start+n], pattern) {
			return true
		}
		search = search[rel+1:]
		skipped = start + 1
	}
	return false
}

func containsSubstring(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	return bytes.Contains(v, ctx.State.(matchSubstringState).pattern)
}

func containsFoldUTF8(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	state := ctx.State.(foldUTF8State)
	if len(state.pattern) == 0 {
		return true
	}
	if state.ascii {
		if len(v) < len(state.asciiPattern) {
			return false
		}
		if isASCIIBytes(v) {
			return containsFoldASCIIValue(v, state.asciiPattern, state.anchor, state.failure)
		}
		// Non-ASCII input: fall back to Unicode simple folding below, since
		// characters such as the Kelvin sign or long s fold to ASCII.
	}
	matched := 0
	for len(v) != 0 {
		r, size := utf8.DecodeRune(v)
		v = v[size:]
		if r == utf8.RuneError && size == 1 {
			// A malformed byte cannot be part of a Unicode match.
			matched = 0
			continue
		}
		matched = advanceSubstring(state.pattern, state.failure, matched, r, equalSimpleFold)
		if matched == len(state.pattern) {
			return true
		}
	}
	return false
}

func containsFoldASCII(ctx *exec.KernelCtx, v []byte, _ *error) bool {
	state := ctx.State.(foldASCIIState)
	return containsFoldASCIIValue(v, state.pattern, state.anchor, state.failure)
}

func equalByte(a, b byte) bool { return a == b }

// substringFailureTable stores the length of the longest proper prefix
// that also ends at each pattern position. On a mismatch, the matcher can
// reuse that prefix instead of rescanning the input (Knuth-Morris-Pratt).
func substringFailureTable[T comparable](pattern []T, equal func(T, T) bool) []int {
	failure := make([]int, len(pattern))
	for i := 1; i < len(pattern); i++ {
		failure[i] = advanceSubstring(pattern, failure, failure[i-1], pattern[i], equal)
	}
	return failure
}

func advanceSubstring[T comparable](pattern []T, failure []int, matched int, next T, equal func(T, T) bool) int {
	for !equal(pattern[matched], next) {
		if matched == 0 {
			return 0
		}
		matched = failure[matched-1]
	}
	return matched + 1
}

type substringMatchFunc func(*exec.KernelCtx, []byte, *error) bool

func (mode SubstringMatch) matchers() (literal, foldedUTF8, foldedASCII substringMatchFunc) {
	switch mode {
	case MatchRegex:
		// The compiled expression already includes the case-folding mode.
		return matchRegex, matchRegex, matchRegex
	case MatchPrefix:
		return startsWith, startsWithFoldUTF8, startsWithFoldASCII
	case MatchSuffix:
		return endsWith, endsWithFoldUTF8, endsWithFoldASCII
	case MatchContains:
		return containsSubstring, containsFoldUTF8, containsFoldASCII
	default:
		panic("invalid substring match mode")
	}
}

func matchSubstringExec[OffsetT int32 | int64](mode SubstringMatch) exec.ArrayKernelExec {
	match, matchUTF8, matchASCII := mode.matchers()
	caseSensitive := ScalarUnaryNotNullBinaryArgBoolOut[OffsetT](false, match)
	foldUTF8 := ScalarUnaryNotNullBinaryArgBoolOut[OffsetT](false, matchUTF8)
	foldASCII := ScalarUnaryNotNullBinaryArgBoolOut[OffsetT](false, matchASCII)
	return func(ctx *exec.KernelCtx, in *exec.ExecSpan, out *exec.ExecResult) error {
		switch ctx.State.(type) {
		case foldUTF8State:
			return foldUTF8(ctx, in, out)
		case foldASCIIState:
			return foldASCII(ctx, in, out)
		default:
			return caseSensitive(ctx, in, out)
		}
	}
}

// GetMatchSubstringKernels returns substring predicate kernels over the
// binary, string and view types. Regular expressions operate on UTF-8 only.
func GetMatchSubstringKernels(mode SubstringMatch) []exec.ScalarKernel {
	out := exec.NewOutputType(arrow.FixedWidthTypes.Boolean)
	types := append(slices.Clip(baseBinaryTypes), arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView)
	kernels := make([]exec.ScalarKernel, 0, len(types))
	for _, ty := range types {
		utf8Input := ty.(arrow.BinaryDataType).IsUtf8()
		if mode == MatchRegex && !utf8Input {
			// Go's regexp matches code points, not individual bytes.
			continue
		}
		var ex exec.ArrayKernelExec
		switch ty.ID() {
		case arrow.BINARY_VIEW, arrow.STRING_VIEW:
			ex = matchSubstringView(mode)
		case arrow.LARGE_BINARY, arrow.LARGE_STRING:
			ex = matchSubstringExec[int64](mode)
		default:
			ex = matchSubstringExec[int32](mode)
		}
		k := exec.NewScalarKernel([]exec.InputType{exec.NewExactInput(ty)}, out, ex,
			initMatchSubstring(utf8Input, mode))
		k.NullHandling = exec.NullIntersection
		k.MemAlloc = exec.MemPrealloc
		kernels = append(kernels, k)
	}
	return kernels
}

// utf8Length returns the number of Unicode code points in v by counting
// the bytes that are not UTF-8 continuation bytes. This matches the C++
// kernels, which count the same way and only assume valid UTF-8.
func utf8Length(v []byte) int {
	var n int
	for _, b := range v {
		if b&0xc0 != 0x80 {
			n++
		}
	}
	return n
}

func utf8Length32(_ *exec.KernelCtx, v []byte, _ *error) int32 {
	return int32(utf8Length(v))
}

func utf8Length64(_ *exec.KernelCtx, v []byte, _ *error) int64 {
	return int64(utf8Length(v))
}

func utf8LengthView(h *arrow.ViewHeader, buffers [][]byte) int32 {
	return int32(utf8Length(viewBytes(h, buffers)))
}

// viewLengthExec reads byte lengths directly from the headers. Only
// counting UTF-8 code points needs the out-of-line data buffers.
func viewLengthExec(countRunes bool) exec.ArrayKernelExec {
	return func(_ *exec.KernelCtx, in *exec.ExecSpan, out *exec.ExecResult) error {
		input := &in.Values[0].Array
		views := arrow.ViewHeaderTraits.CastFromBytes(input.Buffers[1].Buf)[input.Offset:]
		outVals := exec.GetSpanValues[int32](out, 1)
		if !countRunes {
			// NullIntersection propagates validity separately.
			for i := range input.Len {
				outVals[i] = int32(views[i].Len())
			}
			return nil
		}
		buffers := viewDataBuffers(input)
		if !input.MayHaveNulls() {
			for i := range input.Len {
				outVals[i] = utf8LengthView(&views[i], buffers)
			}
			return nil
		}
		bitutils.VisitBitBlocks(input.Buffers[0].Buf, input.Offset, input.Len,
			func(pos int64) {
				outVals[pos] = utf8LengthView(&views[pos], buffers)
			}, func() {})
		return nil
	}
}

func lengthKernel(inType exec.InputType, outType arrow.DataType, ex exec.ArrayKernelExec) exec.ScalarKernel {
	k := exec.NewScalarKernel([]exec.InputType{inType}, exec.NewOutputType(outType), ex, nil)
	k.NullHandling = exec.NullIntersection
	k.MemAlloc = exec.MemPrealloc
	return k
}

// GetUtf8LengthKernels returns the kernels for the utf8_length function
// over the string types. The output width follows the offset width of the
// input type, matching the C++ kernels (utf8 -> int32, large_utf8 ->
// int64). The string_view kernel is a Go addition; the C++ registry
// registers utf8_length for utf8 and large_utf8 only.
func GetUtf8LengthKernels() []exec.ScalarKernel {
	return []exec.ScalarKernel{
		lengthKernel(exec.NewExactInput(arrow.BinaryTypes.String), arrow.PrimitiveTypes.Int32,
			ScalarUnaryNotNullBinaryArg[int32, int32](utf8Length32)),
		lengthKernel(exec.NewExactInput(arrow.BinaryTypes.LargeString), arrow.PrimitiveTypes.Int64,
			ScalarUnaryNotNullBinaryArg[int64, int64](utf8Length64)),
		lengthKernel(exec.NewExactInput(arrow.BinaryTypes.StringView), arrow.PrimitiveTypes.Int32,
			viewLengthExec(true)),
	}
}

// utf8CodePointMapper is a per-code-point case mapping such as
// unicode.ToUpper or unicode.ToLower. Like the utf8proc calls used by the
// C++ kernels, these are simple one-to-one Unicode case mappings.
type utf8CodePointMapper func(rune) rune

// appendMapped appends v to dst with each of its code points mapped
// through mapRune. ASCII bytes are mapped without decoding, which relies
// on mapRune keeping ASCII closed, as unicode.ToUpper and unicode.ToLower
// do for simple Unicode case mappings. Returns an error wrapping
// arrow.ErrInvalid when v is not valid UTF-8, matching the C++ kernels
// which fail on invalid UTF-8 input.
func appendMapped(dst, v []byte, mapRune utf8CodePointMapper) ([]byte, error) {
	for len(v) > 0 {
		if v[0] < utf8.RuneSelf {
			dst = append(dst, byte(mapRune(rune(v[0]))))
			v = v[1:]
			continue
		}
		r, size := utf8.DecodeRune(v)
		if r == utf8.RuneError && size == 1 {
			return nil, fmt.Errorf("%w: Invalid UTF8 sequence in input", arrow.ErrInvalid)
		}
		if u := mapRune(r); u != r {
			dst = utf8.AppendRune(dst, u)
		} else {
			dst = append(dst, v[:size]...)
		}
		v = v[size:]
	}
	return dst, nil
}

// visitStringValues calls visit for each valid value of the utf8 or
// large_utf8 array arg0, and nullFn for each null value.
func visitStringValues[OffsetT int32 | int64](arg0 *exec.ArraySpan,
	visit func([]byte), nullFn func()) {
	offsets := exec.GetSpanOffsets[OffsetT](arg0, 1)
	data := arg0.Buffers[2].Buf
	bitutils.VisitBitBlocks(arg0.Buffers[0].Buf, arg0.Offset, arg0.Len,
		func(pos int64) { visit(data[offsets[pos]:offsets[pos+1]]) }, nullFn)
}

// dataReservation tracks the bytes reserved on a string builder so a
// kernel can append with UnsafeAppend and still grow safely. The initial
// reservation is a size hint rather than a bound: UnsafeAppend does not
// grow the data buffer itself, so append grows the reservation before
// writing a value that would outgrow it, and fails with arrow.ErrInvalid
// once the output would exceed what the builder can address. A string_view
// output has to stay in one data buffer, so for a view builder the hint
// must bound the output: append fails rather than grow it.
type dataReservation struct {
	bldr     array.StringLikeBuilder
	limit    int64 // most data bytes bldr can address
	reserved int64 // bytes reserved on bldr in total
	written  int64 // bytes appended so far
	view     bool  // view builder: no data for inline values, and no growth
}

// newDataReservation reserves hint bytes of out-of-line data on bldr. A
// view builder's output has to fit its reservation, so its hint is taken
// as is and one over the builder's single data buffer limit returns
// reserveFormattedDataExact's arrow.ErrInvalid. An offset builder's buffer
// grows in place, so its hint is only capped at the limit: an output that
// fits the limit is not rejected for its hint, and append enforces the
// limit on the actual output.
func newDataReservation(bldr array.StringLikeBuilder, hint int64) (*dataReservation, error) {
	r := &dataReservation{bldr: bldr, limit: formattedDataLimit(bldr), view: isViewBuilder(bldr)}
	if !r.view {
		hint = min(hint, r.limit)
	}
	if err := reserveFormattedDataExact(bldr, hint); err != nil {
		return nil, err
	}
	r.reserved = hint
	return r, nil
}

// append appends v with UnsafeAppend, growing the reservation first if v
// would outgrow it. Inline view values live in their headers and consume
// no reserved data, so they count against neither the reservation nor the
// limit. Past the hint there is no basis for a tighter estimate, so the
// reservation doubles up to the limit; growing by one value at a time
// would reallocate the data buffer on every value. A view builder's data
// buffer cannot grow in place, so for it an output that outgrows the hint
// fails instead of spilling into a second buffer. The limit only comes
// into play for utf8 and string_view: large_utf8's is MaxInt64, more
// bytes than an output can hold.
func (r *dataReservation) append(v []byte) error {
	if r.view && arrow.IsViewInline(len(v)) {
		r.bldr.UnsafeAppend(v)
		return nil
	}
	end := r.written + int64(len(v))
	if end > r.limit {
		return fmt.Errorf("%w: output (%d bytes) exceeds single data buffer limit (%d bytes) for %s",
			arrow.ErrInvalid, end, r.limit, r.bldr.Type())
	}
	if end > r.reserved {
		if r.view {
			return fmt.Errorf("%w: string_view output (%d bytes) outgrew its %d byte reservation",
				arrow.ErrInvalid, end, r.reserved)
		}
		r.reserved = min(max(2*r.reserved, end), r.limit)
		r.bldr.ReserveData(int(r.reserved - r.written))
	}
	r.bldr.UnsafeAppend(v)
	r.written = end
	return nil
}

// utf8CaseExecOffset is the utf8 or large_utf8 kernel of the utf8_upper
// and utf8_lower functions.
func utf8CaseExecOffset[OffsetT int32 | int64](mapRune utf8CodePointMapper) exec.ArrayKernelExec {
	return func(ctx *exec.KernelCtx, in *exec.ExecSpan, out *exec.ExecResult) error {
		arg0 := &in.Values[0].Array
		bldr := array.NewBuilder(exec.GetAllocator(ctx.Ctx), out.Type).(array.StringLikeBuilder)
		defer bldr.Release()

		// Half again the input bytes fits the output under today's
		// Unicode tables, where a simple case mapping grows a code point
		// by at most one byte (two to three).
		var total int64
		visitStringValues[OffsetT](arg0, func(v []byte) { total += int64(len(v)) }, func() {})
		bldr.Reserve(int(arg0.Len))
		resv, err := newDataReservation(bldr, total*3/2)
		if err != nil {
			return err
		}

		var scratch []byte
		visitStringValues[OffsetT](arg0, func(v []byte) {
			if err != nil {
				return
			}
			if scratch, err = appendMapped(scratch[:0], v, mapRune); err == nil {
				err = resv.append(scratch)
			}
		}, bldr.AppendNull)
		if err != nil {
			return err
		}

		arr := bldr.NewArray()
		out.TakeOwnership(arr.Data())
		arr.Release()
		return nil
	}
}

// utf8CaseExecView is the string_view kernel of the utf8_upper and
// utf8_lower functions.
func utf8CaseExecView(mapRune utf8CodePointMapper) exec.ArrayKernelExec {
	return func(ctx *exec.KernelCtx, in *exec.ExecSpan, out *exec.ExecResult) error {
		arg0 := &in.Values[0].Array
		views := arrow.ViewHeaderTraits.CastFromBytes(arg0.Buffers[1].Buf)[arg0.Offset:]
		buffers := viewDataBuffers(arg0)
		bldr := array.NewBuilder(exec.GetAllocator(ctx.Ctx), out.Type).(array.StringLikeBuilder)
		defer bldr.Release()

		// Half again the input bytes bounds the output under today's
		// Unicode tables, where a simple case mapping grows a code point
		// by at most one byte (two to three). The bound has to hold: a
		// string_view data buffer cannot grow in place, and an inline
		// value can grow out of line (12 bytes to 18), so every value
		// counts toward it.
		var total int64
		bitutils.VisitBitBlocks(arg0.Buffers[0].Buf, arg0.Offset, arg0.Len,
			func(pos int64) { total += int64(views[pos].Len()) }, func() {})
		bldr.Reserve(int(arg0.Len))
		resv, err := newDataReservation(bldr, total*3/2)
		if err != nil {
			return err
		}

		var scratch []byte
		bitutils.VisitBitBlocks(arg0.Buffers[0].Buf, arg0.Offset, arg0.Len,
			func(pos int64) {
				if err != nil {
					return
				}
				if scratch, err = appendMapped(scratch[:0], viewBytes(&views[pos], buffers), mapRune); err == nil {
					err = resv.append(scratch)
				}
			}, bldr.AppendNull)
		if err != nil {
			return err
		}

		arr := bldr.NewArray()
		out.TakeOwnership(arr.Data())
		arr.Release()
		return nil
	}
}

// GetUtf8CaseKernels returns the kernels for the utf8_upper and utf8_lower
// functions over the string types. The output type of each kernel matches
// its input type, like the C++ kernels, which register utf8_upper and
// utf8_lower for utf8 and large_utf8 only; the string_view kernels are a
// Go addition.
func GetUtf8CaseKernels(mapRune utf8CodePointMapper) []exec.ScalarKernel {
	types := []arrow.DataType{
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
	}
	kernels := make([]exec.ScalarKernel, 0, len(types))
	for _, ty := range types {
		var ex exec.ArrayKernelExec
		switch ty.ID() {
		case arrow.STRING_VIEW:
			ex = utf8CaseExecView(mapRune)
		case arrow.LARGE_STRING:
			ex = utf8CaseExecOffset[int64](mapRune)
		default:
			ex = utf8CaseExecOffset[int32](mapRune)
		}
		k := exec.NewScalarKernel([]exec.InputType{exec.NewExactInput(ty)},
			exec.NewOutputType(ty), ex, nil)
		k.NullHandling = exec.NullComputedNoPrealloc
		k.MemAlloc = exec.MemNoPrealloc
		kernels = append(kernels, k)
	}
	return kernels
}

func binaryLength[T int32 | int64](_ *exec.KernelCtx, v []byte, _ *error) T {
	return T(len(v))
}

func fixedSizeBinaryLength(_ *exec.KernelCtx, in *exec.ExecSpan, out *exec.ExecResult) error {
	width := int32(in.Values[0].Type().(*arrow.FixedSizeBinaryType).ByteWidth)
	outVals := exec.GetSpanValues[int32](out, 1)
	for i := range outVals {
		outVals[i] = width
	}
	return nil
}

// GetBinaryLengthKernels returns byte-length kernels for binary, string and
// view types, plus fixed-size binary. Output width follows the input's offset
// width; view and fixed-size binary inputs use int32.
// The view kernels are Go additions; C++ registers the regular, large and
// fixed-size binary types only.
func GetBinaryLengthKernels() []exec.ScalarKernel {
	types := append(slices.Clip(baseBinaryTypes), arrow.BinaryTypes.BinaryView, arrow.BinaryTypes.StringView)
	kernels := make([]exec.ScalarKernel, 0, len(types)+1)
	for _, ty := range types {
		outType := arrow.PrimitiveTypes.Int32
		ex := ScalarUnaryNotNullBinaryArg[int32, int32](binaryLength[int32])
		switch ty.ID() {
		case arrow.BINARY_VIEW, arrow.STRING_VIEW:
			ex = viewLengthExec(false)
		case arrow.LARGE_BINARY, arrow.LARGE_STRING:
			outType = arrow.PrimitiveTypes.Int64
			ex = ScalarUnaryNotNullBinaryArg[int64, int64](binaryLength[int64])
		}
		kernels = append(kernels, lengthKernel(exec.NewExactInput(ty), outType, ex))
	}
	kernels = append(kernels, lengthKernel(exec.NewIDInput(arrow.FIXED_SIZE_BINARY),
		arrow.PrimitiveTypes.Int32, fixedSizeBinaryLength))
	return kernels
}
