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

//go:build unix

package encoding

import (
	"syscall"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

// guardedPage copies page to the end of a mapping that is followed by an
// inaccessible page, so that a read past the last byte faults.
func guardedPage(t *testing.T, page []byte) []byte {
	t.Helper()
	size := (len(page) + syscall.Getpagesize() - 1) / syscall.Getpagesize() * syscall.Getpagesize()
	mem, err := syscall.Mmap(-1, 0, size+syscall.Getpagesize(), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		t.Skipf("mmap: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Munmap(mem) })
	if err := syscall.Mprotect(mem[size:], syscall.PROT_NONE); err != nil {
		t.Skipf("mprotect: %v", err)
	}
	dst := unsafe.Slice(&mem[size-len(page)], len(page))
	copy(dst, page)
	return dst
}

func checkNoOverread[T pforInt](t *testing.T, values []T) {
	t.Helper()
	page := guardedPage(t, pforEncodePage(t, values))
	require.Equal(t, values, pforDecodePage[T](t, page, len(values)))
}

// The decoder reads only the bytes of the page it is given, for every bit width
// and for lengths that are not a multiple of 32, so a caller needs no padding.
func TestPFORDecoderStaysInsideThePage(t *testing.T) {
	for width := 1; width <= 31; width++ {
		for _, n := range []int{1, 31, 33, 100} {
			values := make([]int32, n)
			for i := range values {
				values[i] = int32(uint32(i*2654435761) & (1<<width - 1))
			}
			checkNoOverread(t, values)
		}
	}
	for width := 1; width <= 63; width += 3 {
		values := make([]int64, 77)
		for i := range values {
			values[i] = int64(uint64(i) * 0x9E3779B97F4A7C15 & (1<<width - 1))
		}
		checkNoOverread(t, values)
	}
}
