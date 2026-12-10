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

import "testing"

// A slice too short for a block, or a bit width outside 1 to 32, makes every
// exported function panic before it reads or writes a value.
func TestKernelsRejectShortSlices(t *testing.T) {
	packed, grid, bases := make([]uint32, 5*Lanes), make([]uint32, BlockSize), make([]uint32, Lanes)
	out := make([]uint32, BlockSize)
	for name, call := range map[string]func(){
		"pack, short out":         func() { PackBlock(5, grid, packed[:5*Lanes-1]) },
		"pack, short in":          func() { PackBlock(5, grid[:BlockSize-1], packed) },
		"unpack, width 0":         func() { UnpackBlock(0, packed, grid, 0) },
		"unpack, width 33":        func() { UnpackBlock(33, make([]uint32, 33*Lanes), grid, 0) },
		"unpack, short packed":    func() { UnpackBlock(5, packed[:5*Lanes-1], grid, 0) },
		"unpack, short grid":      func() { UnpackBlock(5, packed, grid[:BlockSize-1], 0) },
		"prefix sum, short bases": func() { PrefixSumAndUntranspose(grid, bases[:Lanes-1], out) },
		"prefix sum, short grid":  func() { PrefixSumAndUntranspose(grid[:BlockSize-1], bases, out) },
		"prefix sum, short out":   func() { PrefixSumAndUntranspose(grid, bases, out[:BlockSize-1]) },
		"transpose, short grid":   func() { Transpose(out, grid[:BlockSize-1]) },
		"fused, width 0":          func() { FusedDecode(0, packed, 0, bases, out) },
		"fused, short packed":     func() { FusedDecode(5, packed[:5*Lanes-1], 0, bases, out) },
		"fused, short bases":      func() { FusedDecode(5, packed, 0, bases[:Lanes-1], out) },
		"fused, short out":        func() { FusedDecode(5, packed, 0, bases, out[:BlockSize-1]) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			call()
		})
	}
}
