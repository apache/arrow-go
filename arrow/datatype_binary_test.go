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

package arrow_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

func TestBinaryType(t *testing.T) {
	var nt *arrow.BinaryType
	if got, want := nt.ID(), arrow.BINARY; got != want {
		t.Fatalf("invalid binary type id. got=%v, want=%v", got, want)
	}

	if got, want := nt.Name(), "binary"; got != want {
		t.Fatalf("invalid binary type name. got=%v, want=%v", got, want)
	}

	if got, want := nt.String(), "binary"; got != want {
		t.Fatalf("invalid binary type stringer. got=%v, want=%v", got, want)
	}
}

func TestStringType(t *testing.T) {
	var nt *arrow.StringType
	if got, want := nt.ID(), arrow.STRING; got != want {
		t.Fatalf("invalid string type id. got=%v, want=%v", got, want)
	}

	if got, want := nt.Name(), "utf8"; got != want {
		t.Fatalf("invalid string type name. got=%v, want=%v", got, want)
	}

	if got, want := nt.String(), "utf8"; got != want {
		t.Fatalf("invalid string type stringer. got=%v, want=%v", got, want)
	}
}

func TestLargeBinaryType(t *testing.T) {
	var nt *arrow.LargeBinaryType
	if got, want := nt.ID(), arrow.LARGE_BINARY; got != want {
		t.Fatalf("invalid binary type id. got=%v, want=%v", got, want)
	}

	if got, want := nt.Name(), "large_binary"; got != want {
		t.Fatalf("invalid binary type name. got=%v, want=%v", got, want)
	}

	if got, want := nt.String(), "large_binary"; got != want {
		t.Fatalf("invalid binary type stringer. got=%v, want=%v", got, want)
	}
}

func TestLargeStringType(t *testing.T) {
	var nt *arrow.LargeStringType
	if got, want := nt.ID(), arrow.LARGE_STRING; got != want {
		t.Fatalf("invalid string type id. got=%v, want=%v", got, want)
	}

	if got, want := nt.Name(), "large_utf8"; got != want {
		t.Fatalf("invalid string type name. got=%v, want=%v", got, want)
	}

	if got, want := nt.String(), "large_utf8"; got != want {
		t.Fatalf("invalid string type stringer. got=%v, want=%v", got, want)
	}
}

func TestBinaryViewType(t *testing.T) {
	var nt *arrow.BinaryViewType
	if got, want := nt.ID(), arrow.BINARY_VIEW; got != want {
		t.Fatalf("invalid string type id. got=%v, want=%v", got, want)
	}

	if got, want := nt.Name(), "binary_view"; got != want {
		t.Fatalf("invalid string type name. got=%v, want=%v", got, want)
	}

	if got, want := nt.String(), "binary_view"; got != want {
		t.Fatalf("invalid string type stringer. got=%v, want=%v", got, want)
	}
}

func TestStringViewType(t *testing.T) {
	var nt *arrow.StringViewType
	if got, want := nt.ID(), arrow.STRING_VIEW; got != want {
		t.Fatalf("invalid string type id. got=%v, want=%v", got, want)
	}

	if got, want := nt.Name(), "string_view"; got != want {
		t.Fatalf("invalid string type name. got=%v, want=%v", got, want)
	}

	if got, want := nt.String(), "string_view"; got != want {
		t.Fatalf("invalid string type stringer. got=%v, want=%v", got, want)
	}
}

func TestViewHeaderSetInlineClearsTrailingPadding(t *testing.T) {
	for _, tc := range []struct {
		name  string
		set   func(h *arrow.ViewHeader, s string)
		first string
		next  string
	}{
		{"SetBytes/inline", func(h *arrow.ViewHeader, s string) { h.SetBytes([]byte(s)) }, "0123456789ab", "hi"},
		{"SetBytes/empty", func(h *arrow.ViewHeader, s string) { h.SetBytes([]byte(s)) }, "0123456789ab", ""},
		{"SetBytes/out-of-line", func(h *arrow.ViewHeader, s string) { h.SetBytes([]byte(s)) }, "0123456789abcdef", "abc"},
		{"SetString/inline", func(h *arrow.ViewHeader, s string) { h.SetString(s) }, "0123456789ab", "go"},
		{"SetString/empty", func(h *arrow.ViewHeader, s string) { h.SetString(s) }, "0123456789ab", ""},
		{"SetString/out-of-line", func(h *arrow.ViewHeader, s string) { h.SetString(s) }, "0123456789abcdef", "xyz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var h arrow.ViewHeader
			tc.set(&h, tc.first)
			if !h.IsInline() {
				h.SetIndexOffset(3, 42)
			}
			tc.set(&h, tc.next)
			if !h.IsInline() || string(h.InlineBytes()) != tc.next {
				t.Fatalf("got inline=%v bytes=%q, want %q", h.IsInline(), h.InlineBytes(), tc.next)
			}
			raw := arrow.ViewHeaderTraits.CastToBytes([]arrow.ViewHeader{h})
			for i := 4 + len(tc.next); i < arrow.ViewHeaderSizeBytes; i++ {
				if raw[i] != 0 {
					t.Fatalf("non-zero padding byte 0x%x at offset %d", raw[i], i)
				}
			}
		})
	}
}
