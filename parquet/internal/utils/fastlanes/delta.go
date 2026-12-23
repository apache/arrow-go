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

package fastlanes

type kernels struct {
	unpackBlock func(packed, grid []uint32, frame uint32)
	fusedDecode func(packed []uint32, frame uint32, bases, out []uint32)
}

// scalarKernels is indexed by bit width from 1 to 32. fastestKernels and
// fastestPrefixSumAndUntranspose start as the scalar kernels; the platform's init
// replaces them with SIMD kernels when the CPU supports them.
var (
	scalarKernels = func() (table [33]kernels) {
		for w := 1; w < len(table); w++ {
			table[w] = kernels{
				unpackBlock: func(packed, grid []uint32, frame uint32) {
					unpackBlock(w, packed, grid, frame)
				},
				fusedDecode: func(packed []uint32, frame uint32, bases, out []uint32) {
					fusedDecode(w, packed, frame, bases, out)
				},
			}
		}
		return table
	}()
	fastestKernels                 = scalarKernels
	fastestPrefixSumAndUntranspose = prefixSumAndUntranspose
)

// PrefixSumAndUntranspose takes the running sum of every lane of grid, a block
// of differences in FL_ORDER, from the lane's entry in bases, and writes the
// sums to out in file order. grid is left undefined; grid, bases, and out must
// not overlap.
func PrefixSumAndUntranspose(grid, bases, out []uint32) {
	checkBases(bases)
	checkGrid(grid, out)
	fastestPrefixSumAndUntranspose(grid, bases, out)
}

func prefixSumAndUntranspose(grid, bases, out []uint32) {
	prefixSumInPlace(grid, bases)
	untranspose(grid, out)
}

func prefixSumInPlace(grid, bases []uint32) {
	var acc [Lanes]uint32
	copy(acc[:], bases)
	for step := 0; step < rows; step++ {
		row := grid[chainRow(step)*Lanes:][:Lanes]
		for lane := range row {
			acc[lane] += row[lane]
			row[lane] = acc[lane]
		}
	}
}

// FusedDecode unpacks a block packed at bitWidth bits, adds frame to every
// difference, and writes the running sum of every lane, from the lane's entry in
// bases, to out in file order, in one pass. The decoder uses it for vectors
// without exceptions, which are patched between the unpack and the sums.
// packed, bases, and out must not overlap.
func FusedDecode(bitWidth int, packed []uint32, frame uint32, bases, out []uint32) {
	checkPacked(packed, bitWidth)
	checkBases(bases)
	checkGrid(out)
	fastestKernels[bitWidth].fusedDecode(packed, frame, bases, out)
}

func fusedDecode(bitWidth int, packed []uint32, frame uint32, bases, out []uint32) {
	mask := uint32(1)<<bitWidth - 1
	var acc [Lanes]uint32
	copy(acc[:], bases)
	for step := 0; step < rows; step++ {
		bit := chainRow(step) * bitWidth
		word, shift := bit/32, bit%32
		lo := packed[word*Lanes:][:Lanes]
		var hi []uint32
		if shift+bitWidth > 32 {
			hi = packed[(word+1)*Lanes:][:Lanes]
		}
		for lane := range acc {
			v := lo[lane] >> shift
			if hi != nil {
				v |= hi[lane] << (32 - shift)
			}
			acc[lane] += v&mask + frame
			out[RunStart(lane)+step] = acc[lane]
		}
	}
}

func checkBases(bases []uint32) { _ = bases[Lanes-1] }
