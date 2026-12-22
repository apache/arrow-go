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

import (
	"math/rand/v2"
	"slices"
	"testing"
)

// fileIndex is the file index of the value at position of a block's FL_ORDER
// grid.
func fileIndex(position int) int {
	return (position%16)*64 + flOrder[(position/16)%8]*8 + position/128
}

func TestFileIndexMatchesTheReference(t *testing.T) {
	seen := make([]bool, BlockSize)
	for p := 0; p < BlockSize; p++ {
		got := fileIndex(p)
		if got != int(referenceFileIndexOfPosition[p]) {
			t.Fatalf("position %d: got %d, reference %d", p, got, referenceFileIndexOfPosition[p])
		}
		seen[got] = true
	}
	if slices.Contains(seen, false) {
		t.Fatal("the file index is not a permutation of the block")
	}
}

// The run starts and chain rows describe the same permutation as the file
// index: step k of lane l sits at position chainRow(k)*32 + l.
func TestFormulasAreConsistent(t *testing.T) {
	for lane := 0; lane < Lanes; lane++ {
		for k := 0; k < rows; k++ {
			p := chainRow(k)*Lanes + lane
			if fileIndex(p) != RunStart(lane)+k {
				t.Fatalf("lane %d step %d: position %d holds file index %d, want %d",
					lane, k, p, fileIndex(p), RunStart(lane)+k)
			}
		}
	}
}

func TestChainVisitsTheRowsInPaperOrder(t *testing.T) {
	want := []int{
		0, 4, 8, 12, 16, 20, 24, 28, 2, 6, 10, 14, 18, 22, 26, 30,
		1, 5, 9, 13, 17, 21, 25, 29, 3, 7, 11, 15, 19, 23, 27, 31,
	}
	for k, w := range want {
		if got := chainRow(k); got != w {
			t.Fatalf("step %d is in row %d, want %d", k, got, w)
		}
	}
}

func TestTransposeFollowsTheFileIndex(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 0))
	in := make([]uint32, BlockSize)
	for i := range in {
		in[i] = rng.Uint32()
	}
	grid := make([]uint32, BlockSize)
	Transpose(in, grid)
	for p := range grid {
		if grid[p] != in[fileIndex(p)] {
			t.Fatalf("position %d holds %d, want in[%d]", p, grid[p], fileIndex(p))
		}
	}
	out := make([]uint32, BlockSize)
	untranspose(grid, out)
	if !slices.Equal(out, in) {
		t.Fatal("untranspose does not invert Transpose")
	}
}
