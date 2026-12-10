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

// AVX2 implementation of the FastLanes delta kernels at 32-bit lanes. It follows
// fastlanes_neon.c: one kernel serves every bit width through the per-step
// table that stepTable in vector.go builds, applied with the variable shifts
// VPSRLVD and VPSLLVD, whose shift by 32 gives zero just as NEON's does. A
// register holds 8 lanes, so the tiles stored to file order are 8 lanes by 8
// steps.

#include <immintrin.h>
#include <stdint.h>

static inline int fl_order(int j) { return ((j & 1) << 2) | (j & 2) | ((j >> 2) & 1); }
static inline int run_start(int l) { return (l & 15) * 64 + fl_order(l >> 4) * 8; }
static inline int chain_row(int k) {
  int j = k >> 3;
  return 4 * (k & 7) + (((j & 1) << 1) | (j >> 1));
}

// The value of one chain step in 8 lanes, plus the frame. step points at the
// table entry {low offset, high offset, -shift, high shift}, offsets in bytes.
static inline __m256i extract_row(const uint8_t* packed, int lane, const int32_t* step,
                                  __m256i mask, __m256i frame) {
  const uint8_t* p = packed + 4 * lane;
  __m256i lo = _mm256_srlv_epi32(_mm256_loadu_si256((const __m256i*)(p + step[0])),
                                 _mm256_set1_epi32(-step[2]));
  __m256i hi = _mm256_sllv_epi32(_mm256_loadu_si256((const __m256i*)(p + step[1])),
                                 _mm256_set1_epi32(step[3]));
  return _mm256_add_epi32(_mm256_and_si256(_mm256_or_si256(lo, hi), mask), frame);
}

// Stores a tile to file order: rN holds step kb + N of 8 lanes, whose runs start
// 64 values apart.
static inline void store_tile(__m256i r0, __m256i r1, __m256i r2, __m256i r3, __m256i r4,
                              __m256i r5, __m256i r6, __m256i r7, uint32_t* dst) {
  __m256i t0 = _mm256_unpacklo_epi32(r0, r1), t1 = _mm256_unpackhi_epi32(r0, r1);
  __m256i t2 = _mm256_unpacklo_epi32(r2, r3), t3 = _mm256_unpackhi_epi32(r2, r3);
  __m256i t4 = _mm256_unpacklo_epi32(r4, r5), t5 = _mm256_unpackhi_epi32(r4, r5);
  __m256i t6 = _mm256_unpacklo_epi32(r6, r7), t7 = _mm256_unpackhi_epi32(r6, r7);
  __m256i u0 = _mm256_unpacklo_epi64(t0, t2), u1 = _mm256_unpackhi_epi64(t0, t2);
  __m256i u2 = _mm256_unpacklo_epi64(t1, t3), u3 = _mm256_unpackhi_epi64(t1, t3);
  __m256i u4 = _mm256_unpacklo_epi64(t4, t6), u5 = _mm256_unpackhi_epi64(t4, t6);
  __m256i u6 = _mm256_unpacklo_epi64(t5, t7), u7 = _mm256_unpackhi_epi64(t5, t7);
  _mm256_storeu_si256((__m256i*)(dst + 0 * 64), _mm256_permute2x128_si256(u0, u4, 0x20));
  _mm256_storeu_si256((__m256i*)(dst + 1 * 64), _mm256_permute2x128_si256(u1, u5, 0x20));
  _mm256_storeu_si256((__m256i*)(dst + 2 * 64), _mm256_permute2x128_si256(u2, u6, 0x20));
  _mm256_storeu_si256((__m256i*)(dst + 3 * 64), _mm256_permute2x128_si256(u3, u7, 0x20));
  _mm256_storeu_si256((__m256i*)(dst + 4 * 64), _mm256_permute2x128_si256(u0, u4, 0x31));
  _mm256_storeu_si256((__m256i*)(dst + 5 * 64), _mm256_permute2x128_si256(u1, u5, 0x31));
  _mm256_storeu_si256((__m256i*)(dst + 6 * 64), _mm256_permute2x128_si256(u2, u6, 0x31));
  _mm256_storeu_si256((__m256i*)(dst + 7 * 64), _mm256_permute2x128_si256(u3, u7, 0x31));
}

void unpack_block_avx2(const uint8_t* packed, uint32_t* grid, uint64_t frame,
                       uint64_t mask, const int32_t* steps) {
  __m256i m = _mm256_set1_epi32((int)mask), f = _mm256_set1_epi32((int)frame);
  for (int k = 0; k < 32; k++, steps += 4) {
    uint32_t* row = grid + chain_row(k) * 32;
    for (int g = 0; g < 32; g += 8)
      _mm256_storeu_si256((__m256i*)(row + g), extract_row(packed, g, steps, m, f));
  }
}

void prefix_sum_and_untranspose_avx2(const uint32_t* grid, const uint32_t* bases,
                                     uint32_t* out) {
  for (int lane = 0; lane < 32; lane += 8) {
    __m256i a = _mm256_loadu_si256((const __m256i*)(bases + lane));
    for (int kb = 0; kb < 32; kb += 8) {
#define S(i) _mm256_loadu_si256((const __m256i*)(grid + chain_row(kb + i) * 32 + lane))
      __m256i s0 = a = _mm256_add_epi32(a, S(0));
      __m256i s1 = a = _mm256_add_epi32(a, S(1));
      __m256i s2 = a = _mm256_add_epi32(a, S(2));
      __m256i s3 = a = _mm256_add_epi32(a, S(3));
      __m256i s4 = a = _mm256_add_epi32(a, S(4));
      __m256i s5 = a = _mm256_add_epi32(a, S(5));
      __m256i s6 = a = _mm256_add_epi32(a, S(6));
      a = _mm256_add_epi32(a, S(7));
#undef S
      store_tile(s0, s1, s2, s3, s4, s5, s6, a, out + run_start(lane) + kb);
    }
  }
}

void fused_decode_avx2(const uint8_t* packed, uint32_t* out, const uint32_t* bases,
                       uint64_t frame, uint64_t mask, const int32_t* steps) {
  __m256i m = _mm256_set1_epi32((int)mask), f = _mm256_set1_epi32((int)frame);
  for (int lane = 0; lane < 32; lane += 8) {
    __m256i a = _mm256_loadu_si256((const __m256i*)(bases + lane));
    const int32_t* t = steps;
    for (int kb = 0; kb < 32; kb += 8, t += 32) {
      __m256i s0 = a = _mm256_add_epi32(a, extract_row(packed, lane, t, m, f));
      __m256i s1 = a = _mm256_add_epi32(a, extract_row(packed, lane, t + 4, m, f));
      __m256i s2 = a = _mm256_add_epi32(a, extract_row(packed, lane, t + 8, m, f));
      __m256i s3 = a = _mm256_add_epi32(a, extract_row(packed, lane, t + 12, m, f));
      __m256i s4 = a = _mm256_add_epi32(a, extract_row(packed, lane, t + 16, m, f));
      __m256i s5 = a = _mm256_add_epi32(a, extract_row(packed, lane, t + 20, m, f));
      __m256i s6 = a = _mm256_add_epi32(a, extract_row(packed, lane, t + 24, m, f));
      a = _mm256_add_epi32(a, extract_row(packed, lane, t + 28, m, f));
      store_tile(s0, s1, s2, s3, s4, s5, s6, a, out + run_start(lane) + kb);
    }
  }
}
