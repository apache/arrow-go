# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The SIMD kernels are written in C under _lib and compiled to Go assembly, as
# in the directory above: with clang and ../_lib/neon2goasm.py for arm64, and
# with clang and c2goasm for amd64. `make assembly` regenerates the assembly,
# and `make check-assembly` fails if the result differs from the checked-in
# files. _lib/README.md lists the tools and versions both need.

CLANG ?= clang
C2GOASM ?= c2goasm

# The flags ../Makefile builds bit_packing_neon_arm64.s with, kept identical so
# that the assembly of both directories comes from the same settings; change
# them together. -fvectorize, -force-vector-width and -I_lib have no effect on
# this intrinsic code.
C_FLAGS_NEON_GOASM=-target aarch64-unknown-linux-gnu -ffreestanding -O3 -fvectorize -mllvm -force-vector-width=16 \
	-fno-asynchronous-unwind-tables -fno-exceptions -fno-builtin -ffast-math -fno-jump-tables -I_lib \
	-fomit-frame-pointer -ffixed-x18 -ffixed-x27 -ffixed-x28
# The flags ../Makefile builds its AVX2 assembly with, plus the instruction set.
C_FLAGS_AVX2=-target x86_64-unknown-none -masm=intel -mno-red-zone -mstackrealign -mllvm -inline-threshold=1000 \
	-fno-asynchronous-unwind-tables -fno-exceptions -fno-rtti -O3 -fno-builtin -ffast-math -fno-jump-tables -I_lib \
	-mavx2 -mfma

# The C functions of _lib/fastlanes_neon.c and the Go names of their arguments.
NEON_FUNCS := \
	'unpack_block_neon(packed,grid,frame,mask,steps)' \
	'prefix_sum_and_untranspose_neon(grid,bases,out)' \
	'fused_decode_neon(packed,out,bases,frame,mask,steps)'

GENERATED := fastlanes_neon_arm64.s _lib/fastlanes_avx2.s fastlanes_avx2_amd64.s

.PHONY: assembly check-assembly

assembly: $(GENERATED)

fastlanes_neon_arm64.s: _lib/fastlanes_neon.c ../_lib/neon2goasm.py
	$(CLANG) -c $(C_FLAGS_NEON_GOASM) $< -o _lib/fastlanes_neon.o
	python3 ../_lib/neon2goasm.py _lib/fastlanes_neon.o _lib/fastlanes_neon.c $(NEON_FUNCS) > $@
	rm -f _lib/fastlanes_neon.o

_lib/fastlanes_avx2.s: _lib/fastlanes_avx2.c
	$(CLANG) -S $(C_FLAGS_AVX2) $< -o $@

# c2goasm writes a "//+build" line that the go tool ignores; replace it so that
# the noasm tag drops this file as it drops the Go declarations.
fastlanes_avx2_amd64.s: _lib/fastlanes_avx2.s fastlanes_avx2_amd64.go
	$(C2GOASM) -a -f $< $@
	perl -i -pe 's|^//\+build !noasm !appengine$$|//go:build !noasm|' $@

check-assembly:
	@tmp=$$(mktemp -d) && trap 'rm -rf "$$tmp"' EXIT && \
	mkdir -p "$$tmp/_lib" "$$tmp/fastlanes" && cp ../_lib/neon2goasm.py "$$tmp/_lib/" && \
	cp -R . "$$tmp/fastlanes/" && \
	$(MAKE) --no-print-directory -C "$$tmp/fastlanes" -B $(GENERATED) >/dev/null && \
	for f in $(GENERATED); do diff -q "$$tmp/fastlanes/$$f" "$$f" || exit 1; done
