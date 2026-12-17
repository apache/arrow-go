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
	"sync"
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

func TestBufReaderBucket(t *testing.T) {
	tests := []struct {
		size      int
		wantIdx   int
		wantCap   int
		wantValid bool
	}{
		{-1, 0, 0, false},
		{0, 0, 0, false},
		{1, 0, 16 << 10, true},
		{16 << 10, 0, 16 << 10, true},
		{(16 << 10) + 1, 1, 32 << 10, true},
		{1 << 20, numBufReaderBuckets - 1, 1 << 20, true},
		{(1 << 20) + 1, 0, 0, false},
	}
	for _, tt := range tests {
		idx, bucketCap, ok := bufReaderBucket(tt.size)
		if idx != tt.wantIdx || bucketCap != tt.wantCap || ok != tt.wantValid {
			t.Errorf("bufReaderBucket(%d) = (%d, %d, %v), want (%d, %d, %v)",
				tt.size, idx, bucketCap, ok, tt.wantIdx, tt.wantCap, tt.wantValid)
		}
	}
}

func TestGetBufferedReaderPeekAndRelease(t *testing.T) {
	data := make([]byte, (1<<20)+1024)
	for i := range data {
		data[i] = byte(i % 251)
	}
	mustPeek := func(r interface{ Peek(int) ([]byte, error) }, n int) []byte {
		t.Helper()
		p, err := r.Peek(n)
		if err != nil || !bytes.Equal(p, data[:n]) {
			t.Fatalf("Peek(%d) = (len=%d, err=%v), want %d matching bytes", n, len(p), err, n)
		}
		return p
	}

	// BufferSize() matches requested sz even when sz < 16 KiB, and Peek(16 KiB)
	// expands len within cap without reallocating the backing array.
	r := GetBufferedReader(bytes.NewReader(data), 128)
	if r.BufferSize() != 128 || cap(r.buf) != minPooledBufReaderSize {
		t.Fatalf("BufferSize=%d cap=%d, want 128 and %d", r.BufferSize(), cap(r.buf), minPooledBufReaderSize)
	}
	p1 := mustPeek(r, 64)
	origPtr, origCap := &p1[0], cap(r.buf)

	p2 := mustPeek(r, minPooledBufReaderSize)
	if &p2[0] != origPtr || cap(r.buf) != origCap {
		t.Fatalf("Peek(16KiB) reallocated backing array: ptrChanged=%v cap=%d want=%d", &p2[0] != origPtr, cap(r.buf), origCap)
	}

	// Peek beyond 16 KiB preserves buffered bytes and keeps power-of-2 cap up to 1 MiB.
	mustPeek(r, (16<<10)+123)
	if cap(r.buf) != 32<<10 {
		t.Fatalf("cap(r.buf) after growth = %d, want %d", cap(r.buf), 32<<10)
	}

	// Release detaches the underlying reader and returns the backing slice to its pool.
	r.Release()
	if r.Outer() != nil || r.buf != nil {
		t.Fatal("Release() did not clear reader state")
	}

	// Growth past 1 MiB drops backing slice and clears Outer() on Release, and
	// double Release is a safe no-op.
	r2 := GetBufferedReader(bytes.NewReader(data), 1<<20)
	mustPeek(r2, (1<<20)+64)
	r2.Release()
	if r2.buf != nil || r2.Outer() != nil {
		t.Fatal("oversized Release() did not drop backing slice and clear Outer()")
	}
	r2.Release()

	// Release on an unpooled NewBufferedReader is a safe no-op.
	unpooled := NewBufferedReader(bytes.NewReader(data[:64]), 32)
	unpooled.Release()
	if unpooled.Outer() != nil || unpooled.buf != nil {
		t.Fatal("unpooled Release() did not clear state")
	}
	unpooled.Release()
}

func TestGetBufferedReaderDoubleReleaseSafety(t *testing.T) {
	first := bytes.Repeat([]byte("A"), 256)
	second := bytes.Repeat([]byte("B"), 256)

	r := GetBufferedReader(bytes.NewReader(first), 256)
	if got, err := r.Peek(16); err != nil || !bytes.Equal(got, first[:16]) {
		t.Fatalf("Peek(16) = (%q, %v)", got, err)
	}
	r.Release()
	r.Release()

	r2 := GetBufferedReader(bytes.NewReader(second), 256)
	defer r2.Release()
	// Calling Release on the already-released handle must not affect r2.
	r.Release()
	got, err := r2.Peek(64)
	if err != nil || !bytes.Equal(got, second[:64]) {
		t.Fatalf("r2.Peek(64) = (len=%d, err=%v), want 64 'B' bytes", len(got), err)
	}
	rest, err := io.ReadAll(r2)
	if err != nil || !bytes.Equal(rest, second) {
		t.Fatalf("r2.ReadAll() mismatch (len=%d, err=%v)", len(rest), err)
	}
}

func TestBufferedReaderPeekClipsCapacity(t *testing.T) {
	r := GetBufferedReader(bytes.NewReader([]byte("abcdef")), 64)
	defer r.Release()

	if got, err := r.Peek(0); err != nil || len(got) != 0 || cap(got) != 0 {
		t.Fatalf("Peek(0) = (len=%d, cap=%d, err=%v), want (0, 0, nil)", len(got), cap(got), err)
	}
	if got, err := r.Peek(3); err != nil || string(got) != "abc" || cap(got) != 3 {
		t.Fatalf("Peek(3) = (%q, cap=%d, err=%v), want (%q, cap=3, nil)", got, cap(got), err, "abc")
	}
	if got, err := r.Peek(10); !errors.Is(err, io.EOF) || string(got) != "abcdef" || cap(got) != 6 {
		t.Fatalf("Peek(10) = (%q, cap=%d, err=%v), want (%q, cap=6, EOF)", got, cap(got), err, "abcdef")
	}
}

func TestGetBufferedReaderZeroSize(t *testing.T) {
	r := GetBufferedReader(bytes.NewReader([]byte("hello world")), 0)
	defer r.Release()

	if r.BufferSize() != 0 || r.pooled != nil || cap(r.buf) != 0 {
		t.Fatalf("BufferSize=%d pooled=%v cap=%d, want 0, nil, 0", r.BufferSize(), r.pooled, cap(r.buf))
	}
	if n, err := r.Discard(0); n != 0 || err != nil {
		t.Fatalf("Discard(0) on zero-size buffer = (%d, %v), want (0, nil)", n, err)
	}
	if got, err := r.Peek(0); err != nil || len(got) != 0 || cap(got) != 0 {
		t.Fatalf("Peek(0) on zero-size buffer = (len=%d, cap=%d, err=%v), want (0, 0, nil)", len(got), cap(got), err)
	}
	if n, err := r.Discard(1); n != 0 || !errors.Is(err, bufio.ErrBufferFull) {
		t.Fatalf("Discard(1) on zero-size buffer = (%d, %v), want (0, ErrBufferFull)", n, err)
	}
	if got, err := r.Peek(4); err != nil || string(got) != "hell" || cap(got) != 4 {
		t.Fatalf("Peek(4) = (%q, cap=%d, err=%v), want (%q, cap=4, nil)", got, cap(got), err, "hell")
	}
	rest, err := io.ReadAll(r)
	if err != nil || string(rest) != "hello world" {
		t.Fatalf("ReadAll = (%q, %v), want (%q, nil)", rest, err, "hello world")
	}
	r.Release()
	if r.Outer() != nil || r.buf != nil || r.pooled != nil {
		t.Fatal("Release() did not clear zero-size reader state")
	}
}

func TestGetBufferedReaderConcurrent(t *testing.T) {
	sizes := []int{64, 4 << 10, 16 << 10, 48 << 10, 128 << 10}
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			payload := bytes.Repeat([]byte{byte('a' + id)}, 64<<10)
			for i := range 20 {
				sz := sizes[(id+i)%len(sizes)]
				r := GetBufferedReader(bytes.NewReader(payload), sz)
				peekN := min(len(payload), sz+17)
				got, err := r.Peek(peekN)
				if err != nil || len(got) != peekN || got[0] != payload[0] || got[peekN-1] != payload[peekN-1] {
					t.Errorf("goroutine %d iter %d: Peek(%d) mismatch (len=%d, err=%v)", id, i, peekN, len(got), err)
				}
				rest, err := io.ReadAll(r)
				if err != nil || !bytes.Equal(rest, payload) {
					t.Errorf("goroutine %d iter %d: ReadAll mismatch (len=%d, err=%v)", id, i, len(rest), err)
				}
				r.Release()
			}
		}(g)
	}
	wg.Wait()
}
