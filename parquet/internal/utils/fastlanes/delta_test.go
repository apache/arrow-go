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
	"reflect"
	"slices"
	"testing"
)

// referenceDecode decodes a block from the definitions alone: the residual at
// each FL_ORDER position plus the frame, summed down each lane in step order
// from the lane's base, and written in file order.
func referenceDecode(res []uint32, frame uint32, bases []uint32) []uint32 {
	out := make([]uint32, BlockSize)
	for lane := 0; lane < Lanes; lane++ {
		acc := bases[lane]
		for k := 0; k < rows; k++ {
			acc += res[chainRow(k)*Lanes+lane] + frame
			out[RunStart(lane)+k] = acc
		}
	}
	return out
}

func randomBases(rng *rand.Rand) []uint32 {
	bases := make([]uint32, Lanes)
	for i := range bases {
		bases[i] = rng.Uint32()
	}
	return bases
}

func TestPrefixSumAndUntransposeMatchesASumDownEachRun(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 0))
	grid := make([]uint32, BlockSize)
	for i := range grid {
		grid[i] = rng.Uint32()
	}
	bases := randomBases(rng)
	want := referenceDecode(grid, 0, bases)
	out := make([]uint32, BlockSize)
	PrefixSumAndUntranspose(grid, bases, out)
	if !slices.Equal(out, want) {
		t.Fatal("PrefixSumAndUntranspose differs from a sum down each run")
	}
}

func TestFusedDecodeMatchesTheUnfusedDecodeAtEveryWidth(t *testing.T) {
	const frame = 5
	for w := 1; w <= 32; w++ {
		rng := rand.New(rand.NewPCG(uint64(w), 0))
		res, bases := randomResiduals(rng, w), randomBases(rng)
		p := pack(w, res)
		grid, unfused, fused := make([]uint32, BlockSize), make([]uint32, BlockSize), make([]uint32, BlockSize)
		UnpackBlock(w, p, grid, frame)
		PrefixSumAndUntranspose(grid, bases, unfused)
		FusedDecode(w, p, frame, bases, fused)
		if !slices.Equal(fused, unfused) {
			t.Fatalf("width %d: FusedDecode differs from UnpackBlock and PrefixSumAndUntranspose", w)
		}
		if !slices.Equal(fused, referenceDecode(res, frame, bases)) {
			t.Fatalf("width %d: FusedDecode differs from the definition", w)
		}
	}
}

// usesSIMDKernels reports whether dispatch replaced the scalar kernels.
func usesSIMDKernels() bool {
	return reflect.ValueOf(activeKernels.fusedDecode).Pointer() !=
		reflect.ValueOf(scalarKernels.fusedDecode).Pointer()
}

// Every SIMD kernel this build and CPU have gives the same block as the scalar
// kernel, at every bit width.
func TestSIMDKernelsMatchTheScalarKernels(t *testing.T) {
	const frame = 9
	for w := 1; w <= 32; w++ {
		rng := rand.New(rand.NewPCG(uint64(w), 0))
		res, bases := randomResiduals(rng, w), randomBases(rng)
		p := pack(w, res)
		want, got := make([]uint32, BlockSize), make([]uint32, BlockSize)
		scalarKernels.unpackBlock(w, p, want, frame)
		activeKernels.unpackBlock(w, p, got, frame)
		if !slices.Equal(got, want) {
			t.Fatalf("width %d: the unpack differs from the scalar kernel", w)
		}
		scalarKernels.fusedDecode(w, p, frame, bases, want)
		activeKernels.fusedDecode(w, p, frame, bases, got)
		if !slices.Equal(got, want) {
			t.Fatalf("width %d: the fused decode differs from the scalar kernel", w)
		}
	}
	rng := rand.New(rand.NewPCG(4, 0))
	grid := randomResiduals(rng, 32)
	bases := randomBases(rng)
	want, got := make([]uint32, BlockSize), make([]uint32, BlockSize)
	// The scalar kernel sums the grid in place, so each kernel gets its own copy.
	scalarKernels.prefixSumAndUntranspose(slices.Clone(grid), bases, want)
	activeKernels.prefixSumAndUntranspose(slices.Clone(grid), bases, got)
	if !slices.Equal(got, want) {
		t.Fatal("the prefix sum and untranspose differs from the scalar kernel")
	}
}
