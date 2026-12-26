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

package fastlanes

import (
	"syscall"
	"testing"
	"unsafe"
)

// guarded returns n words that end exactly at an inaccessible page, so that a
// load past the last word faults instead of reading whatever follows.
func guarded(t *testing.T, n int) []uint32 {
	t.Helper()
	page := syscall.Getpagesize()
	mem, err := syscall.Mmap(-1, 0, 2*page, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_PRIVATE)
	if err != nil {
		t.Skipf("mmap: %v", err)
	}
	t.Cleanup(func() { _ = syscall.Munmap(mem) })
	if err := syscall.Mprotect(mem[page:], syscall.PROT_NONE); err != nil {
		t.Skipf("mprotect: %v", err)
	}
	return unsafe.Slice((*uint32)(unsafe.Pointer(&mem[page-4*n])), n)
}

// No kernel reads or writes past the words it is given: every input and output
// here ends at a guard page.
func TestKernelsStayInsideTheirSlices(t *testing.T) {
	grid, out, bases := guarded(t, BlockSize), guarded(t, BlockSize), guarded(t, Lanes)
	for w := 1; w <= 32; w++ {
		packed := guarded(t, w*Lanes)
		activeKernels.unpackBlock(w, packed, grid, 3)
		activeKernels.fusedDecode(w, packed, 3, bases, out)
	}
	activeKernels.prefixSumAndUntranspose(grid, bases, out)
}
