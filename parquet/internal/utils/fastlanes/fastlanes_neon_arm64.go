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

//go:build !noasm
// +build !noasm

package fastlanes

import "unsafe"

// The NEON kernels of fastlanes_neon_arm64.s, generated from
// _lib/fastlanes_neon.c.

//go:noescape
func _unpack_block_neon(packed, grid unsafe.Pointer, frame, mask uint64, steps unsafe.Pointer)

//go:noescape
func _prefix_sum_and_untranspose_neon(grid, bases, out unsafe.Pointer)

//go:noescape
func _fused_decode_neon(packed, out, bases unsafe.Pointer, frame, mask uint64, steps unsafe.Pointer)

var neonKernels = vectorKernels{
	unpackBlock:             _unpack_block_neon,
	prefixSumAndUntranspose: _prefix_sum_and_untranspose_neon,
	fusedDecode:             _fused_decode_neon,
}
