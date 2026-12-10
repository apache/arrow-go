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

//go:build !noasm && (arm64 || amd64)
// +build !noasm
// +build arm64 amd64

package fastlanes

import "unsafe"

// The SIMD kernels are C compiled to Go assembly. unpackBlock unpacks into the
// grid. prefixSumAndUntranspose and fusedDecode keep the running sums of a group
// of lanes in registers and store each lane's part of a transposed tile straight
// to its run: prefixSumAndUntranspose reads the grid once and never writes it,
// and fusedDecode unpacks as it sums and uses no grid. init installs the kernels
// when the CPU has the feature; a noasm build keeps the scalar kernels. They read
// and write only the words of the slices they are given, so callers need no
// padding.

// vectorKernels serve every bit width. A row's shifts depend only on the row and
// the bit width, so the kernels that unpack take the table stepTable builds for
// the width, and the width's mask.
type vectorKernels struct {
	unpackBlock             func(packed, grid unsafe.Pointer, frame, mask uint64, steps unsafe.Pointer)
	prefixSumAndUntranspose func(grid, bases, out unsafe.Pointer)
	fusedDecode             func(packed, out, bases unsafe.Pointer, frame, mask uint64, steps unsafe.Pointer)
}

// installVector replaces the scalar kernels with the SIMD kernels of v.
func installVector(v vectorKernels) {
	for w := 1; w < len(fastestKernels); w++ {
		steps := stepTable(w)
		mask := uint64(1)<<w - 1
		fastestKernels[w] = kernels{
			unpackBlock: func(packed, grid []uint32, frame uint32) {
				v.unpackBlock(unsafe.Pointer(&packed[0]), unsafe.Pointer(&grid[0]),
					uint64(frame), mask, unsafe.Pointer(&steps[0]))
			},
			fusedDecode: func(packed []uint32, frame uint32, bases, out []uint32) {
				v.fusedDecode(unsafe.Pointer(&packed[0]), unsafe.Pointer(&out[0]), unsafe.Pointer(&bases[0]),
					uint64(frame), mask, unsafe.Pointer(&steps[0]))
			},
		}
	}
	fastestPrefixSumAndUntranspose = func(grid, bases, out []uint32) {
		v.prefixSumAndUntranspose(unsafe.Pointer(&grid[0]), unsafe.Pointer(&bases[0]), unsafe.Pointer(&out[0]))
	}
}

// stepTable gives, for each chain step of a block packed at bitWidth bits, the
// four values the SIMD kernels extract a row with: the byte offsets of its low
// and high words in the packed block, the right shift negated, and the left
// shift of the high word. A row that does not straddle two words has equal
// offsets.
func stepTable(bitWidth int) []int32 {
	const rowBytes = Lanes * 4
	table := make([]int32, 0, 4*rows)
	for step := 0; step < rows; step++ {
		bit := chainRow(step) * bitWidth
		word, shift := bit/32, bit%32
		lo, hi, hiShift := word*rowBytes, word*rowBytes, 32
		if shift+bitWidth > 32 {
			hi, hiShift = (word+1)*rowBytes, 32-shift
		}
		table = append(table, int32(lo), int32(hi), int32(-shift), int32(hiShift))
	}
	return table
}
