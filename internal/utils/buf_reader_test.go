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

package utils

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"testing"
)

type readerReturningDataAndError struct {
	*bytes.Reader
	err      error
	returned bool
}

func (r *readerReturningDataAndError) Read(p []byte) (int, error) {
	if r.returned {
		return 0, r.err
	}
	r.returned = true
	n, _ := r.Reader.Read(p)
	return n, r.err
}

func TestBufferedReaderResetClearsPendingError(t *testing.T) {
	r := NewBufferedReader(&readerReturningDataAndError{
		Reader: bytes.NewReader([]byte("a")),
		err:    io.ErrUnexpectedEOF,
	}, 2)

	buf := make([]byte, 1)
	if n, err := r.Read(buf); n != 1 || err != nil || string(buf) != "a" {
		t.Fatalf("initial read = (%d, %v, %q), want (1, nil, %q)", n, err, buf, "a")
	}

	r.Reset(bytes.NewReader([]byte("b")))
	if n, err := r.Read(buf); n != 1 || err != nil || string(buf) != "b" {
		t.Fatalf("read after reset = (%d, %v, %q), want (1, nil, %q)", n, err, buf, "b")
	}
}

func TestBufferedReaderPeekReturnsAvailableBytesOnError(t *testing.T) {
	r := NewBufferedReader(bytes.NewReader([]byte("a")), 2)

	got, err := r.Peek(2)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("Peek error = %v, want EOF", err)
	}
	if string(got) != "a" {
		t.Fatalf("Peek = %q, want %q", got, "a")
	}
}

func TestByteReaderSeekErrorPreservesPosition(t *testing.T) {
	r := NewByteReader([]byte("abc"))
	buf := make([]byte, 1)
	if n, err := r.Read(buf); n != 1 || err != nil {
		t.Fatalf("Read = (%d, %v), want (1, nil)", n, err)
	}

	if _, err := r.Seek(0, -1); err == nil {
		t.Fatal("Seek with invalid whence returned nil error")
	}
	if got, err := r.Peek(1); err != nil || string(got) != "b" {
		t.Fatalf("Peek after failed seek = (%q, %v), want (%q, nil)", got, err, "b")
	}
}

func TestByteReaderDiscardExactRemainingBytes(t *testing.T) {
	r := NewByteReader([]byte("abc"))
	if n, err := r.Discard(3); n != 3 || err != nil {
		t.Fatalf("Discard = (%d, %v), want (3, nil)", n, err)
	}
}

func TestByteReaderNextBytes(t *testing.T) {
	src := []byte("abcdefgh")
	r := NewByteReader(src)

	if _, err := r.NextBytes(-1); !errors.Is(err, bufio.ErrNegativeCount) {
		t.Fatalf("NextBytes(-1) err = %v, want ErrNegativeCount", err)
	}

	// Zero-length read at start returns empty 0-cap slice without advancing.
	got, err := r.NextBytes(0)
	if err != nil || len(got) != 0 || cap(got) != 0 {
		t.Fatalf("NextBytes(0) = (len=%d cap=%d err=%v), want (0, 0, nil)", len(got), cap(got), err)
	}

	// Zero-copy slice clipped to capacity n so append cannot overwrite subsequent bytes.
	got, err = r.NextBytes(3)
	if err != nil || string(got) != "abc" || cap(got) != 3 {
		t.Fatalf("NextBytes(3) = (%q, cap=%d, err=%v), want (%q, cap=3, nil)", got, cap(got), err, "abc")
	}
	if &got[0] != &src[0] {
		t.Fatal("NextBytes(3) did not alias underlying buffer")
	}
	_ = append(got, 'Z')
	if src[3] != 'd' {
		t.Fatalf("append to clipped NextBytes slice mutated src[3] = %q, want 'd'", src[3])
	}

	// Verify Read and Peek stay in sync after NextBytes.
	var one [1]byte
	if n, err := r.Read(one[:]); n != 1 || err != nil || one[0] != 'd' {
		t.Fatalf("Read after NextBytes = (%d, %v, %q), want (1, nil, 'd')", n, err, one[0])
	}
	if peeked, err := r.Peek(2); err != nil || string(peeked) != "ef" {
		t.Fatalf("Peek after Read = (%q, %v), want (%q, nil)", peeked, err, "ef")
	}

	// Backward seek then NextBytes.
	if pos, err := r.Seek(1, io.SeekStart); err != nil || pos != 1 {
		t.Fatalf("Seek(1) = (%d, %v), want (1, nil)", pos, err)
	}
	got, err = r.NextBytes(4)
	if err != nil || string(got) != "bcde" || cap(got) != 4 || &got[0] != &src[1] {
		t.Fatalf("NextBytes(4) after Seek = (%q, cap=%d, err=%v)", got, cap(got), err)
	}

	// Short read with remaining bytes advances to EOF and returns io.ErrUnexpectedEOF.
	if _, err := r.NextBytes(5); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("NextBytes(5) with 3 remaining err = %v, want ErrUnexpectedEOF", err)
	}
	if pos, err := r.Seek(0, io.SeekCurrent); err != nil || pos != int64(len(src)) {
		t.Fatalf("position after short NextBytes = (%d, %v), want (%d, nil)", pos, err, len(src))
	}

	// Read at EOF returns io.EOF; zero-length read at EOF still succeeds.
	if _, err := r.NextBytes(1); !errors.Is(err, io.EOF) {
		t.Fatalf("NextBytes(1) at EOF err = %v, want EOF", err)
	}
	if got, err := r.NextBytes(0); err != nil || len(got) != 0 || cap(got) != 0 {
		t.Fatalf("NextBytes(0) at EOF = (len=%d cap=%d err=%v), want (0, 0, nil)", len(got), cap(got), err)
	}

	// Seeking past EOF returns io.EOF for n > 0 without rewinding, and empty slice for n == 0.
	const pastEOF = 20
	if pos, err := r.Seek(pastEOF, io.SeekStart); err != nil || pos != pastEOF {
		t.Fatalf("Seek(%d) = (%d, %v), want (%d, nil)", pastEOF, pos, err, pastEOF)
	}
	if got, err := r.NextBytes(0); err != nil || len(got) != 0 || cap(got) != 0 {
		t.Fatalf("NextBytes(0) past EOF = (len=%d cap=%d err=%v), want (0, 0, nil)", len(got), cap(got), err)
	}
	if _, err := r.NextBytes(1); !errors.Is(err, io.EOF) {
		t.Fatalf("NextBytes(1) past EOF err = %v, want EOF", err)
	}
	if pos, err := r.Seek(0, io.SeekCurrent); err != nil || pos != pastEOF {
		t.Fatalf("position after NextBytes past EOF = (%d, %v), want (%d, nil)", pos, err, pastEOF)
	}

	// Nil backing slice handles 0 and >0 cleanly.
	empty := NewByteReader(nil)
	if got, err := empty.NextBytes(0); err != nil || len(got) != 0 || cap(got) != 0 {
		t.Fatalf("nil NextBytes(0) = (len=%d cap=%d err=%v), want (0, 0, nil)", len(got), cap(got), err)
	}
	if _, err := empty.NextBytes(1); !errors.Is(err, io.EOF) {
		t.Fatalf("nil NextBytes(1) err = %v, want EOF", err)
	}
}
