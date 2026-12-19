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

package utils_test

import (
	"math"
	"math/rand"
	"testing"

	"github.com/apache/arrow-go/v18/internal/utils"
)

var (
	src     = make([]int8, 1000)
	mapping = make([]int32, 50)
)

func init() {
	for i := range mapping {
		mapping[i] = int32(i * 100)
	}

	for i := range src {
		src[i] = int8(rand.Intn(50))
	}
}

func BenchmarkTransposeASM(b *testing.B) {
	dest := make([]int64, len(src))
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		utils.TransposeInts(src, dest, mapping)
	}
}

type integer interface {
	~int8 | ~uint8 | ~int16 | ~uint16 | ~int32 | ~uint32 | ~int64 | ~uint64
}

func testTransposePair[S, D integer](t *testing.T, maxIndex int, mapping []int32) {
	for n := 1; n <= 9; n++ {
		src := make([]S, n)
		dest := make([]D, n)
		for i := range src {
			// Start at the highest index, so uint8 and uint16 use their top bit.
			src[i] = S(maxIndex - i*13)
		}

		utils.TransposeInts(src, dest, mapping)

		for i, got := range dest {
			if want := D(mapping[src[i]]); got != want {
				t.Fatalf("%T to %T, length %d: dest[%d] = %v, want %v", src[i], got, n, i, got, want)
			}
		}
	}
}

func testTransposeFrom[S integer](t *testing.T, maxIndex int, mapping []int32) {
	testTransposePair[S, int8](t, maxIndex, mapping)
	testTransposePair[S, uint8](t, maxIndex, mapping)
	testTransposePair[S, int16](t, maxIndex, mapping)
	testTransposePair[S, uint16](t, maxIndex, mapping)
	testTransposePair[S, int32](t, maxIndex, mapping)
	testTransposePair[S, uint32](t, maxIndex, mapping)
	testTransposePair[S, int64](t, maxIndex, mapping)
	testTransposePair[S, uint64](t, maxIndex, mapping)
}

func TestTransposeIntsAllPairs(t *testing.T) {
	// Spread the values over all 32 bits, so they are negative or get cut off
	// in some of the destination types.
	mapping := make([]int32, math.MaxUint16+1)
	for i := range mapping {
		mapping[i] = int32(uint32(i) * 2654435761)
	}

	testTransposeFrom[int8](t, math.MaxInt8, mapping)
	testTransposeFrom[uint8](t, math.MaxUint8, mapping)
	testTransposeFrom[int16](t, math.MaxInt16, mapping)
	testTransposeFrom[uint16](t, math.MaxUint16, mapping)
	testTransposeFrom[int32](t, math.MaxUint16, mapping)
	testTransposeFrom[uint32](t, math.MaxUint16, mapping)
	testTransposeFrom[int64](t, math.MaxUint16, mapping)
	testTransposeFrom[uint64](t, math.MaxUint16, mapping)
}
