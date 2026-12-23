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

// FastLanes' FL_ORDER permutation for one block, at 32-bit lanes. Position p
// holds the value at file index
//
//	(p%16)*64 + flOrder[(p/16)%8]*8 + p/128
//
// Lane l then holds the 32 consecutive values from its run start, so a
// difference down a lane is the difference of adjacent values. Step k of every
// lane sits in the chain row of k, so a lane's running sum visits the rows in
// chain order, not 0, 1, 2 and so on.

// flOrder is FastLanes' FL_ORDER table, the paper's tile order 04261537.
var flOrder = [8]int{0, 4, 2, 6, 1, 5, 3, 7}

// RunStart is the file index of step 0 of lane. It panics if lane is outside
// [0, Lanes).
func RunStart(lane int) int {
	if lane < 0 || lane >= Lanes {
		panic("fastlanes: lane out of range")
	}
	return (lane%16)*64 + flOrder[lane/16]*8
}

func chainRow(step int) int { return (flOrder[step/8]*16 + (step%8)*128) / Lanes }

// Transpose writes a block in file order to its FL_ORDER positions in grid.
// in and grid must not overlap.
func Transpose(in, grid []uint32) {
	checkGrid(in, grid)
	for lane := 0; lane < Lanes; lane++ {
		run := in[RunStart(lane):]
		for step := 0; step < rows; step++ {
			grid[chainRow(step)*Lanes+lane] = run[step]
		}
	}
}

func untranspose(grid, out []uint32) {
	for lane := 0; lane < Lanes; lane++ {
		run := out[RunStart(lane):]
		for step := 0; step < rows; step++ {
			run[step] = grid[chainRow(step)*Lanes+lane]
		}
	}
}
