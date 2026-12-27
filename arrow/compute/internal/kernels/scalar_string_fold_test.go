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

package kernels

import (
	"testing"
	"unicode"
)

func referenceEqualSimpleFold(r, p rune) bool {
	for f := r; ; {
		if f == p {
			return true
		}
		if f = unicode.SimpleFold(f); f == r {
			return false
		}
	}
}

func TestEqualSimpleFoldASCIIMatchesUnicode(t *testing.T) {
	for r := rune(0); r < 128; r++ {
		for p := rune(0); p < 128; p++ {
			got := equalSimpleFold(r, p)
			want := referenceEqualSimpleFold(r, p)
			if got != want {
				t.Fatalf("equalSimpleFold(%U, %U) = %v, want %v", r, p, got, want)
			}
		}
	}
	// Non-ASCII characters that simple-fold to ASCII letters must keep using
	// the Unicode path.
	for _, tc := range []struct {
		r, p rune
		want bool
	}{
		{'\u212a', 'k', true}, {'k', '\u212a', true},
		{'\u212a', 'K', true}, {'K', '\u212a', true},
		{'\u017f', 's', true}, {'s', '\u017f', true},
		{'\u017f', 'S', true}, {'S', '\u017f', true},
		{'\u212a', 's', false}, {'\u00e9', 'e', false},
	} {
		if got := equalSimpleFold(tc.r, tc.p); got != tc.want {
			t.Fatalf("equalSimpleFold(%U, %U) = %v, want %v", tc.r, tc.p, got, tc.want)
		}
	}
}

func referenceContainsFoldASCII(v, pattern []byte) bool {
	if len(pattern) == 0 {
		return true
	}
	for start := 0; start+len(pattern) <= len(v); start++ {
		match := true
		for i, p := range pattern {
			if foldASCII(v[start+i]) != p {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func referenceStartsWithFoldASCII(v, pattern []byte) bool {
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

func TestContainsAndStartsWithFoldASCIIExhaustive(t *testing.T) {
	alphabet := []byte{'a', 'A', 'b', 'B', 0, 0xff}
	build := func(maxLen int) [][]byte {
		out := [][]byte{{}}
		level := [][]byte{{}}
		for n := 0; n < maxLen; n++ {
			next := make([][]byte, 0, len(level)*len(alphabet))
			for _, prefix := range level {
				for _, b := range alphabet {
					s := append(append([]byte(nil), prefix...), b)
					next = append(next, s)
				}
			}
			out = append(out, next...)
			level = next
		}
		return out
	}
	values := build(4)
	foldedPatterns := make([][]byte, 0)
	for _, raw := range build(3) {
		folded := append([]byte(nil), raw...)
		for i, b := range folded {
			folded[i] = foldASCII(b)
		}
		foldedPatterns = append(foldedPatterns, folded)
	}
	for _, pattern := range foldedPatterns {
		anchor := chooseAnchor(pattern)
		for _, value := range values {
			gotContains := containsFoldASCIIValue(value, pattern, anchor, substringFailureTable(pattern, equalByte))
			wantContains := referenceContainsFoldASCII(value, pattern)
			if gotContains != wantContains {
				t.Fatalf("containsFoldASCIIValue(%q, %q, anchor %d) = %v, want %v",
					value, pattern, anchor, gotContains, wantContains)
			}
			gotStarts, decided := startsWithFoldASCIIBytes(value, pattern)
			if !decided {
				continue // value has non-ASCII byte in compared prefix; caller falls back
			}
			wantStarts := referenceStartsWithFoldASCII(value, pattern)
			if gotStarts != wantStarts {
				t.Fatalf("startsWithFoldASCIIBytes(%q, %q) = %v, want %v",
					value, pattern, gotStarts, wantStarts)
			}
		}
	}
}

func TestContainsFoldASCIIRepeatedCandidates(t *testing.T) {
	pattern := []byte("aaaab")
	failure := substringFailureTable(pattern, equalByte)
	for _, value := range []string{"AAAAAAAAAAAAAAAAAAAB", "AAAAAAAAAAAAAAAAAAAC"} {
		if containsFoldASCIIValue([]byte(value), pattern, 0, failure) != (value[len(value)-1] == 'B') {
			t.Fatalf("incorrect match after repeated candidates for %q", value)
		}
	}
}
