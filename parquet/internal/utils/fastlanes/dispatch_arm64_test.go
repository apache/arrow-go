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
	"os"
	"os/exec"
	"testing"

	"github.com/klauspost/cpuid/v2"
)

// On a CPU with ASIMD, dispatch installs the NEON kernels, which
// TestSIMDKernelsMatchTheScalarKernels then checks against the scalar ones.
func TestDispatchSelectsNEON(t *testing.T) {
	if !cpuid.CPU.Has(cpuid.ASIMD) {
		t.Skip("ASIMD is not available")
	}
	if !usesSIMDKernels() {
		t.Fatal("the CPU has ASIMD, but the scalar kernels are installed")
	}
}

// ARM_ENABLE_EXT=DISABLE turns ASIMD off before dispatch runs, which then keeps
// the scalar kernels. The test runs itself again with that setting.
func TestDispatchHonorsARMEnableExt(t *testing.T) {
	if os.Getenv("ARM_ENABLE_EXT") == "DISABLE" {
		if usesSIMDKernels() {
			t.Fatal("ASIMD is disabled, but the NEON kernels are installed")
		}
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestDispatchHonorsARMEnableExt$")
	cmd.Env = append(os.Environ(), "ARM_ENABLE_EXT=DISABLE")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("with ARM_ENABLE_EXT=DISABLE: %v\n%s", err, out)
	}
}
