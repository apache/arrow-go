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

// Package fastlanes holds the FastLanes bit-packing container (Afroozeh and
// Boncz, VLDB 2023) for one block of 1024 32-bit values, the FL_ORDER
// permutation, and the delta decode kernels that PFOR uses.
//
// The block is 32 rows of 32 lanes, and position row*32 + lane holds the value
// of that row and lane. A block packed at w bits takes w words per lane. The
// value in row r of lane l starts at bit r*w of that lane's bit stream, whose
// words are packed[j*32+l] for j from 0 to w-1, read least significant bit
// first. A value that runs past the end of a word continues in the low bits of
// the next. The shifts depend on the row and not on the lane, so every lane
// does the same work. The payload is 128*w bytes, the size of sequential
// bit-packing. The container packs the values in the order it is given, and
// unpacks them to the same order.
package fastlanes

const (
	BlockSize = 1024
	Lanes     = 32
	rows      = 32
)

// PackBlock packs a block of values, each below 2^bitWidth, into the
// bitWidth*Lanes words of out. in holds the value of row r and lane l at
// in[r*Lanes+l].
func PackBlock(bitWidth int, in, out []uint32) {
	checkPacked(out, bitWidth)
	checkGrid(in)
	clear(out[:bitWidth*Lanes])
	mask := uint32(1)<<bitWidth - 1
	for r := 0; r < rows; r++ {
		word, shift := (r*bitWidth)/32, (r*bitWidth)%32
		for lane := 0; lane < Lanes; lane++ {
			v := in[r*Lanes+lane] & mask
			out[word*Lanes+lane] |= v << shift
			if shift+bitWidth > 32 {
				out[(word+1)*Lanes+lane] |= v >> (32 - shift)
			}
		}
	}
}

// UnpackBlock unpacks a block that PackBlock packed at bitWidth bits into grid,
// in the order PackBlock was given it, and adds frame to every value.
func UnpackBlock(bitWidth int, packed, grid []uint32, frame uint32) {
	checkPacked(packed, bitWidth)
	checkGrid(grid)
	activeKernels.unpackBlock(bitWidth, packed, grid, frame)
}

func unpackBlock(bitWidth int, packed, grid []uint32, frame uint32) {
	mask := uint32(1)<<bitWidth - 1
	for r := 0; r < rows; r++ {
		word, shift := (r*bitWidth)/32, (r*bitWidth)%32
		for lane := 0; lane < Lanes; lane++ {
			v := packed[word*Lanes+lane] >> shift
			if shift+bitWidth > 32 {
				v |= packed[(word+1)*Lanes+lane] << (32 - shift)
			}
			grid[r*Lanes+lane] = v&mask + frame
		}
	}
}

// The exported functions check their slices before they read or write a value,
// so that a short slice panics instead of leaving a partial block.

// checkPacked panics unless bitWidth is from 1 to 32 and packed holds the
// bitWidth rows of a block.
func checkPacked(packed []uint32, bitWidth int) {
	if bitWidth < 1 || bitWidth > 32 {
		panic("fastlanes: bit width out of range")
	}
	_ = packed[bitWidth*Lanes-1]
}

// checkGrid panics unless every slice holds a whole block.
func checkGrid(grids ...[]uint32) {
	for _, g := range grids {
		_ = g[BlockSize-1]
	}
}
