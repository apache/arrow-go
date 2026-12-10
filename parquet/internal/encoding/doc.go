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

// Package encoding holds the Parquet value encoders and decoders.
//
// PFOR pages hold INT32 or INT64 values in vectors of 2^log_vector_size values,
// 1,024 by default. A page starts with a 7-byte header: packing mode (uint8),
// log2 of the vector size (uint8), value byte width (uint8) and the value count
// (int32). One uint32 offset per vector follows, each counted from the start of
// the offset array. A vector holds:
//
//	frame of reference (int32 or int64), bit width (1 byte), exception count (uint16)
//	the start value (int32 or int64), only in a delta vector
//	the values minus the frame, bit-packed least significant bit first
//	the exception positions (uint16 each), then the exception values
//
// A residual that needs more bits than the vector's width is an exception: its
// value is stored verbatim and patched in after unpacking.
//
// Bits 0 to 6 of the bit width byte hold the width and bit 7 marks a delta
// vector, which stores the differences between neighbors with a zero in slot 0.
// Its exceptions are differences too, patched in before the sum from the start
// value.
//
// In packing mode 1, a delta vector of one full block of INT32 values stores its
// differences in FL_ORDER, packed in the FastLanes container (see package
// fastlanes). The 31 bases of lanes 1 to 31 follow the start value, which is
// lane 0's base, and an exception position is a position in FL_ORDER. Plain
// vectors and the short tail use the sequential layout. The packing mode, the
// vector's delta flag and its element count say which vectors are in FL_ORDER.
// Packing mode 1 is for INT32 pages only; an INT64 page in mode 1 is rejected.
//
// Every integer in a page is little-endian. The decoder reads integers with
// encoding/binary loads, which need no alignment, and moves packed words into a
// []uint32 by byte copy on little-endian hosts and by word loads on big-endian
// hosts, so pages decode the same on both. It reads only the bytes it is given
// and needs no padding after the page.
package encoding
