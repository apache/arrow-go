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

// NEON implementation of the FastLanes delta kernels at 32-bit lanes, one
// function per kernel, each serving every bit width. A row's shifts depend only
// on the row and the width, so the caller passes them as a table with one entry
// per chain step (see stepTable in vector.go): the byte offsets of the row's low
// and high words and the two shift amounts. The kernels apply them with register shifts,
// which cost the same as immediate ones on NEON. A row whose value does not
// straddle two words has equal offsets, and the unpack reads only that one
// word. The fused decode reads both words of every row. The layout they decode
// is the one container.go and order.go describe.
//
// The functions use no stack and none of the registers Go reserves, so
// neon2goasm.py can turn the object file into Go assembly.

#include <arm_neon.h>
#include <stdint.h>

// FL_ORDER, the 04261537 tile order, is the bit reversal of a 3-bit index.
static inline int fl_order(int j) { return ((j & 1) << 2) | (j & 2) | ((j >> 2) & 1); }

// The file index of step 0 of lane l.
static inline int run_start(int l) { return (l & 15) * 64 + fl_order(l >> 4) * 8; }

// The row that holds step k.
static inline int chain_row(int k) {
  int j = k >> 3;
  return 4 * (k & 7) + (((j & 1) << 1) | (j >> 1));
}

// Row extraction. step points at the table entry {low offset, high offset,
// -shift, high shift}, offsets in bytes from the start of the packed block.

static inline uint32x4_t row_one_word(const uint8_t* __restrict p,
                                      const int32_t* __restrict step, uint32x4_t mask,
                                      uint32x4_t frame) {
  uint32x4_t v =
      vshlq_u32(vld1q_u32((const uint32_t*)(p + step[0])), vdupq_n_s32(step[2]));
  return vaddq_u32(vandq_u32(v, mask), frame);
}

static inline uint32x4_t row_two_words(const uint8_t* __restrict p,
                                       const int32_t* __restrict step, uint32x4_t mask,
                                       uint32x4_t frame) {
  uint32x4_t v =
      vshlq_u32(vld1q_u32((const uint32_t*)(p + step[0])), vdupq_n_s32(step[2]));
  v = vorrq_u32(
      v, vshlq_u32(vld1q_u32((const uint32_t*)(p + step[1])), vdupq_n_s32(step[3])));
  return vaddq_u32(vandq_u32(v, mask), frame);
}

// Stores a tile to file order: s0 to s3 hold steps k to k + 3 of four lanes,
// whose runs start 64 values apart.
static inline void store_tile(uint32x4_t s0, uint32x4_t s1, uint32x4_t s2, uint32x4_t s3,
                              uint32_t* dst) {
  uint32x4x2_t a = vtrnq_u32(s0, s1), b = vtrnq_u32(s2, s3);
  vst1q_u32(dst, vcombine_u32(vget_low_u32(a.val[0]), vget_low_u32(b.val[0])));
  vst1q_u32(dst + 64, vcombine_u32(vget_low_u32(a.val[1]), vget_low_u32(b.val[1])));
  vst1q_u32(dst + 128, vcombine_u32(vget_high_u32(a.val[0]), vget_high_u32(b.val[0])));
  vst1q_u32(dst + 192, vcombine_u32(vget_high_u32(a.val[1]), vget_high_u32(b.val[1])));
}

void unpack_block_neon(const uint8_t* __restrict packed, uint32_t* __restrict grid,
                       uint64_t frame, uint64_t mask, const int32_t* __restrict steps) {
  uint32x4_t m = vdupq_n_u32((uint32_t)mask), f = vdupq_n_u32((uint32_t)frame);
#pragma clang loop unroll(disable)
  for (int k = 0; k < 32; k++, steps += 4) {
    uint32_t* row = grid + chain_row(k) * 32;
    if (steps[0] == steps[1]) {
#pragma clang loop unroll(full)
      for (int g = 0; g < 32; g += 4) {
        vst1q_u32(row + g, row_one_word(packed + 4 * g, steps, m, f));
      }
    } else {
#pragma clang loop unroll(full)
      for (int g = 0; g < 32; g += 4) {
        vst1q_u32(row + g, row_two_words(packed + 4 * g, steps, m, f));
      }
    }
  }
}

// Four lane groups advance together, so four sum chains are in flight.
void prefix_sum_and_untranspose_neon(const uint32_t* grid, const uint32_t* bases,
                                     uint32_t* out) {
#pragma clang loop unroll(disable)
  for (int half = 0; half < 32; half += 16) {
    uint32x4_t a0 = vld1q_u32(bases + half), a1 = vld1q_u32(bases + half + 4),
               a2 = vld1q_u32(bases + half + 8), a3 = vld1q_u32(bases + half + 12);
#pragma clang loop unroll(disable)
    for (int kb = 0; kb < 32; kb += 4) {
      const uint32_t* r0 = grid + chain_row(kb) * 32 + half;
      const uint32_t* r1 = grid + chain_row(kb + 1) * 32 + half;
      const uint32_t* r2 = grid + chain_row(kb + 2) * 32 + half;
      const uint32_t* r3 = grid + chain_row(kb + 3) * 32 + half;
#define GROUP(a, g)                                                \
  {                                                                \
    uint32x4_t s0 = vaddq_u32(a, vld1q_u32(r0 + 4 * g));           \
    uint32x4_t s1 = vaddq_u32(s0, vld1q_u32(r1 + 4 * g));          \
    uint32x4_t s2 = vaddq_u32(s1, vld1q_u32(r2 + 4 * g));          \
    a = vaddq_u32(s2, vld1q_u32(r3 + 4 * g));                      \
    store_tile(s0, s1, s2, a, out + run_start(half + 4 * g) + kb); \
  }
      GROUP(a0, 0) GROUP(a1, 1) GROUP(a2, 2) GROUP(a3, 3)
#undef GROUP
    }
  }
}

void fused_decode_neon(const uint8_t* packed, uint32_t* out, const uint32_t* bases,
                       uint64_t frame, uint64_t mask, const int32_t* steps) {
  uint32x4_t m = vdupq_n_u32((uint32_t)mask), f = vdupq_n_u32((uint32_t)frame);
  // Two lane groups at a time, so two sum chains are in flight; more would
  // spill to the stack. Every row reads both of its words, since a branch on
  // that would double the code and spill too.
#pragma clang loop unroll(disable)
  for (int lane = 0; lane < 32; lane += 8) {
    uint32x4_t a = vld1q_u32(bases + lane), b = vld1q_u32(bases + lane + 4);
    const int32_t* t = steps;
#pragma clang loop unroll(disable)
    for (int kb = 0; kb < 32; kb += 4, t += 16) {
      uint32x4_t s0 = a = vaddq_u32(a, row_two_words(packed + 4 * lane, t, m, f));
      uint32x4_t t0 = b = vaddq_u32(b, row_two_words(packed + 4 * (lane + 4), t, m, f));
      uint32x4_t s1 = a = vaddq_u32(a, row_two_words(packed + 4 * lane, t + 4, m, f));
      uint32x4_t t1 = b =
          vaddq_u32(b, row_two_words(packed + 4 * (lane + 4), t + 4, m, f));
      uint32x4_t s2 = a = vaddq_u32(a, row_two_words(packed + 4 * lane, t + 8, m, f));
      uint32x4_t t2 = b =
          vaddq_u32(b, row_two_words(packed + 4 * (lane + 4), t + 8, m, f));
      a = vaddq_u32(a, row_two_words(packed + 4 * lane, t + 12, m, f));
      b = vaddq_u32(b, row_two_words(packed + 4 * (lane + 4), t + 12, m, f));
      store_tile(s0, s1, s2, a, out + run_start(lane) + kb);
      store_tile(t0, t1, t2, b, out + run_start(lane + 4) + kb);
    }
  }
}
