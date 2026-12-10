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

import (
	"testing"

	"golang.org/x/sys/cpu"
)

// With AVX2, dispatch installs the AVX2 kernels, which
// TestSIMDKernelsMatchTheScalarKernels then checks against the scalar ones;
// without it the scalar kernels stay.
func TestDispatchSelectsAVX2(t *testing.T) {
	if cpu.X86.HasAVX2 != usesSIMDKernels() {
		t.Fatalf("the CPU has AVX2: %v, but the SIMD kernels are installed: %v",
			cpu.X86.HasAVX2, usesSIMDKernels())
	}
}
