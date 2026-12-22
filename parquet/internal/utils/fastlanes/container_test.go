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

func randomResiduals(rng *rand.Rand, bitWidth int) []uint32 {
	res := make([]uint32, BlockSize)
	for i := range res {
		res[i] = rng.Uint32() & (uint32(1)<<bitWidth - 1)
	}
	return res
}

func pack(bitWidth int, res []uint32) []uint32 {
	out := make([]uint32, bitWidth*Lanes)
	PackBlock(bitWidth, res, out)
	return out
}

// Every bit of every value is placed from the container's definition alone.
func TestPackMatchesTheLayoutDefinition(t *testing.T) {
	for w := 1; w <= 32; w++ {
		res := randomResiduals(rand.New(rand.NewPCG(uint64(w), 0)), w)
		want := make([]uint32, w*Lanes)
		for row := 0; row < rows; row++ {
			for lane := 0; lane < Lanes; lane++ {
				v := res[row*Lanes+lane]
				for b := 0; b < w; b++ {
					if v>>b&1 == 0 {
						continue
					}
					bit := row*w + b
					want[(bit/32)*Lanes+lane] |= 1 << (bit % 32)
				}
			}
		}
		if !slices.Equal(pack(w, res), want) {
			t.Fatalf("width %d: PackBlock differs from the layout definition", w)
		}
	}
}

func TestUnpackInvertsPackAndAddsTheFrame(t *testing.T) {
	const frame = 7
	for w := 1; w <= 32; w++ {
		res := randomResiduals(rand.New(rand.NewPCG(uint64(w), 0)), w)
		grid := make([]uint32, BlockSize)
		UnpackBlock(w, pack(w, res), grid, frame)
		for i, v := range grid {
			if v != res[i]+frame {
				t.Fatalf("width %d: value %d is %d, want %d", w, i, v, res[i]+frame)
			}
		}
	}
}
