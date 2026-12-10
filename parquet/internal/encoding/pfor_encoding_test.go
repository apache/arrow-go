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

package encoding

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pforVector returns the bit width byte and exception count of vector v of a
// page, so a test can assert what the encoder chose.
func pforVector[T pforInt](page []byte, v int) (width byte, numExc int) {
	off := binary.LittleEndian.Uint32(page[pforHeaderSize+v*pforOffsetSize:])
	at := pforHeaderSize + int(off) + pforByteWidth[T]()
	return page[at], int(binary.LittleEndian.Uint16(page[at+1:]))
}

func pforRoundTrip[T pforInt](t *testing.T, values []T) []byte {
	t.Helper()
	page := pforEncodePage(t, values)
	require.Equal(t, values, pforDecodePage[T](t, page, len(values)))
	return page
}

func TestPFORPackUnpackEveryWidth(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for width := 1; width <= 64; width++ {
		for _, n := range []int{1, 7, 8, 63, 64, 1024} {
			values := make([]uint64, n)
			for i := range values {
				values[i] = rng.Uint64() & pforLowMask(width)
			}
			packed := pforPack(nil, values, width)
			require.Len(t, packed, (n*width+7)/8, "width %d", width)
			out := make([]uint64, n)
			pforUnpackScalar(packed, out, width)
			require.Equal(t, values, out, "width %d n %d", width, n)
		}
	}
}

func TestPFORHeaderBytes(t *testing.T) {
	page := pforEncodePage(t, []int32{5, 6, 7})
	require.Equal(t, []byte{0, 10, 4, 3, 0, 0, 0}, page[:pforHeaderSize])
	require.Equal(t, uint32(4), binary.LittleEndian.Uint32(page[pforHeaderSize:]))
	// frame 5, width 2, no exceptions, then 0b100100 packed.
	require.Equal(t, []byte{5, 0, 0, 0, 2, 0, 0, 0x24}, page[pforHeaderSize+4:])

	page = pforEncodePage(t, []int64{})
	require.Equal(t, []byte{0, 10, 8, 0, 0, 0, 0}, page)
}

func TestPFORRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for _, n := range []int{0, 1, 2, 7, 1023, 1024, 1025, 3000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			v32 := make([]int32, n)
			v64 := make([]int64, n)
			for i := range v32 {
				v32[i] = int32(rng.IntN(1000)) - 500
				v64[i] = rng.Int64N(1<<40) - 1<<39
			}
			pforRoundTrip(t, v32)
			pforRoundTrip(t, v64)
		})
	}
}

func TestPFORExtremesAtFullWidth(t *testing.T) {
	v32 := []int32{math.MinInt32, math.MaxInt32, 0, -1, 1}
	page := pforRoundTrip(t, v32)
	width, numExc := pforVector[int32](page, 0)
	assert.EqualValues(t, 32, width)
	assert.Zero(t, numExc)

	// With six values, full width (384 bits) beats patching all but the minimum
	// (400 bits). With five the two tie and the narrower width is kept.
	v64 := []int64{math.MinInt64, math.MaxInt64, 0, -1, 1, 2}
	page = pforRoundTrip(t, v64)
	width, numExc = pforVector[int64](page, 0)
	assert.EqualValues(t, 64, width)
	assert.Zero(t, numExc)
}

func TestPFORConstantPacksAtWidthZero(t *testing.T) {
	values := slices.Repeat([]int64{-77}, 1500)
	page := pforRoundTrip(t, values)
	for v := range 2 {
		width, numExc := pforVector[int64](page, v)
		assert.Zero(t, width)
		assert.Zero(t, numExc)
	}
}

func TestPFORExceptionsArePatched(t *testing.T) {
	values := make([]int32, 1024)
	for i := range values {
		values[i] = int32(i % 8)
	}
	// Outliers above the cluster leave the frame, the minimum, where it is.
	values[0], values[511], values[1023] = 1<<30, 1<<20, math.MaxInt32
	page := pforRoundTrip(t, values)
	width, numExc := pforVector[int32](page, 0)
	assert.EqualValues(t, 3, width)
	assert.Equal(t, 3, numExc)
}

func TestPFORWidthZeroWithExceptions(t *testing.T) {
	values := slices.Repeat([]int32{9}, 1024)
	values[100] = 1 << 20
	page := pforRoundTrip(t, values)
	width, numExc := pforVector[int32](page, 0)
	assert.Zero(t, width)
	assert.Equal(t, 1, numExc)
}

func TestPFORPartialReadsAndDiscard(t *testing.T) {
	values := make([]int64, 3000)
	for i := range values {
		values[i] = int64(i*i) - 4000
	}
	page := pforEncodePage(t, values)

	dec := newPFORDecoder[int64](format.Encoding_PFOR, nil)
	require.NoError(t, dec.SetData(len(values), page))
	var got []int64
	buf := make([]int64, 333)
	for len(got) < 1500 {
		n, err := dec.Decode(buf)
		require.NoError(t, err)
		got = append(got, buf[:n]...)
	}
	skipped, err := dec.Discard(1100)
	require.NoError(t, err)
	require.Equal(t, 1100, skipped)
	rest := make([]int64, dec.ValuesLeft())
	n, err := dec.Decode(rest)
	require.NoError(t, err)
	got = append(got, rest[:n]...)

	want := append(slices.Clone(values[:len(got)-n]), values[len(got)-n+1100:]...)
	require.Equal(t, want, got)
}

func TestPFORSpaced(t *testing.T) {
	values := []int32{10, 0, 12, 0, 14, 15}
	validBits := []byte{0b110101}
	enc := newPFOREncoder[int32](format.Encoding_PFOR, nil, nil)
	defer enc.Release()
	enc.PutSpaced(values, validBits, 0)
	buf, err := enc.FlushValues()
	require.NoError(t, err)
	defer buf.Release()

	dec := newPFORDecoder[int32](format.Encoding_PFOR, nil)
	require.NoError(t, dec.SetData(len(values), buf.Bytes()))
	out := make([]int32, len(values))
	n, err := dec.DecodeSpaced(out, 2, validBits, 0)
	require.NoError(t, err)
	require.Equal(t, len(values), n)
	for i, v := range values {
		if validBits[0]>>i&1 == 1 {
			require.Equal(t, v, out[i])
		}
	}
}

func TestPFOREncoderStartsANewPageAfterFlush(t *testing.T) {
	enc := newPFOREncoder[int32](format.Encoding_PFOR, nil, nil)
	defer enc.Release()
	for page := range 3 {
		values := make([]int32, 1500+page)
		for i := range values {
			values[i] = int32(page*1000 + i)
		}
		enc.Put(values)
		buf, err := enc.FlushValues()
		require.NoError(t, err)
		require.Equal(t, values, pforDecodePage[int32](t, buf.Bytes(), len(values)))
		buf.Release()
	}
	enc.Put([]int32{1, 2, 3})
	enc.Reset()
	enc.Put([]int32{4})
	buf, err := enc.FlushValues()
	require.NoError(t, err)
	defer buf.Release()
	require.Equal(t, []int32{4}, pforDecodePage[int32](t, buf.Bytes(), 1))
}

func TestPFOREstimateIsAnUpperBound(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	enc := newPFOREncoder[int64](format.Encoding_PFOR, nil, nil)
	defer enc.Release()
	values := make([]int64, 2500)
	for i := range values {
		values[i] = rng.Int64()
	}
	enc.Put(values)
	estimate := enc.EstimatedDataEncodedSize()
	buf, err := enc.FlushValues()
	require.NoError(t, err)
	defer buf.Release()
	require.LessOrEqual(t, int64(buf.Len()), estimate+pforHeaderSize)
}

func TestPFORDecoderRejectsMalformedPages(t *testing.T) {
	values := make([]int32, 1100)
	for i := range values {
		values[i] = int32(i % 50)
	}
	values[7] = 1 << 25
	good := pforEncodePage(t, values)
	vec0 := pforHeaderSize + 2*pforOffsetSize
	vec1 := pforHeaderSize + int(binary.LittleEndian.Uint32(good[pforHeaderSize+pforOffsetSize:]))

	for _, tc := range []struct {
		name   string
		nvals  int
		mutate func(p []byte) []byte
		errMsg string
	}{
		{"short header", 1100, func(p []byte) []byte { return p[:5] }, "too short for header"},
		{"packing mode", 1100, func(p []byte) []byte { p[0] = 2; return p }, "packing mode"},
		{"byte width", 1100, func(p []byte) []byte { p[2] = 8; return p }, "byte width"},
		{"log vector size low", 1100, func(p []byte) []byte { p[1] = 2; return p }, "log vector size"},
		{"log vector size high", 1100, func(p []byte) []byte { p[1] = 16; return p }, "log vector size"},
		{"negative count", 1100, func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[3:], math.MaxUint32)
			return p
		}, "element count"},
		{"count above page", 1000, func(p []byte) []byte { return p }, "at most"},
		{"truncated offsets", 1100, func(p []byte) []byte { return p[:pforHeaderSize+5] }, "offset array"},
		{"first offset", 1100, func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[pforHeaderSize:], 4)
			return p
		}, "vector 0 offset"},
		{"offsets out of order", 1100, func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[pforHeaderSize+pforOffsetSize:], 8)
			return p
		}, "does not follow"},
		{"offset past end", 1100, func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[pforHeaderSize+pforOffsetSize:], 1<<20)
			return p
		}, "past the end"},
		{"width too wide", 1100, func(p []byte) []byte { p[vec0+4] = 33; return p }, "bit width"},
		{"too many exceptions", 1100, func(p []byte) []byte {
			binary.LittleEndian.PutUint16(p[vec1+5:], 77)
			return p
		}, "exceptions but only"},
		{"vector runs off the page", 1100, func(p []byte) []byte { return p[:len(p)-1] }, "needs"},
		{"exception position", 1100, func(p []byte) []byte {
			_, numExc := pforVector[int32](p, 0)
			require.Equal(t, 1, numExc)
			width := int(p[vec0+4])
			at := vec0 + pforInfoSize[int32]() + (1024*width+7)/8
			binary.LittleEndian.PutUint16(p[at:], 1024)
			return p
		}, "outside a vector"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page := tc.mutate(slices.Clone(good))
			dec := newPFORDecoder[int32](format.Encoding_PFOR, nil)
			err := dec.SetData(tc.nvals, page)
			if err == nil {
				_, err = dec.Decode(make([]int32, len(values)))
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.errMsg)
		})
	}
}

func TestPFORDecodeReportsMissingValues(t *testing.T) {
	page := pforEncodePage(t, []int32{1, 2, 3})
	dec := newPFORDecoder[int32](format.Encoding_PFOR, nil)
	require.NoError(t, dec.SetData(5, page))
	n, err := dec.Decode(make([]int32, 5))
	require.Equal(t, 3, n)
	require.ErrorContains(t, err, "more were requested")
}

func TestPFORFailedSetDataLeavesNoValues(t *testing.T) {
	// The header promises 10 values, but the page ends before the offset array.
	dec := newPFORDecoder[int32](format.Encoding_PFOR, nil)
	require.Error(t, dec.SetData(10, []byte{0, 10, 4, 10, 0, 0, 0}))
	n, err := dec.Decode(make([]int32, 10))
	require.NoError(t, err)
	require.Zero(t, n)

	values := make([]int32, 2048)
	for i := range values {
		values[i] = int32(i)
	}
	page := pforEncodePage(t, values)
	require.NoError(t, dec.SetData(len(values), page))
	_, err = dec.Decode(make([]int32, 100))
	require.NoError(t, err)
	bad := slices.Clone(page)
	binary.LittleEndian.PutUint32(bad[pforHeaderSize+pforOffsetSize:], 8)
	require.ErrorContains(t, dec.SetData(len(values), bad), "does not follow")
	n, err = dec.Decode(make([]int32, len(values)))
	require.NoError(t, err)
	require.Zero(t, n)
	n, err = dec.Discard(len(values))
	require.NoError(t, err)
	require.Zero(t, n)
}

func TestPFORDiscardRejectsNegativeCount(t *testing.T) {
	values := []int32{1, 2, 3}
	dec := newPFORDecoder[int32](format.Encoding_PFOR, nil)
	require.NoError(t, dec.SetData(len(values), pforEncodePage(t, values)))
	n, err := dec.Discard(-1)
	require.Error(t, err)
	require.Zero(t, n)
	out := make([]int32, len(values))
	n, err = dec.Decode(out)
	require.NoError(t, err)
	require.Equal(t, len(values), n)
	require.Equal(t, values, out)
}

// decodeAnyPage reads a page the way a column reader does: SetData, then the
// whole page in partial reads with a Discard between them. Any error is fine; a
// panic, a hang or an out-of-range access is not.
func decodeAnyPage[T pforInt](page []byte, n int) {
	dec := newPFORDecoder[T](format.Encoding_PFOR, nil)
	if dec.SetData(n, page) != nil {
		return
	}
	out := make([]T, 100)
	for {
		got, err := dec.Decode(out)
		if err != nil || got == 0 {
			return
		}
		if _, err := dec.Discard(7); err != nil {
			return
		}
	}
}

func TestPFORDecoderSurvivesEveryTruncation(t *testing.T) {
	values := make([]int32, 2300)
	for i := range values {
		values[i] = int32(i*3 + i%7)
	}
	values[5] = 1 << 28
	page := pforEncodePage(t, values)
	for n := 0; n <= len(page); n++ {
		decodeAnyPage[int32](page[:n], len(values))
	}
}

// Writers store exception positions in increasing order. The decoder accepts
// positions that are not, and patches them in stored order, so a repeated
// position takes the last value.
func TestPFORExceptionsPatchInStoredOrder(t *testing.T) {
	values := slices.Repeat([]int32{3}, 16)
	values[2], values[9] = 1<<20, 1<<21
	page := pforEncodePage(t, values)
	_, numExc := pforVector[int32](page, 0)
	require.Equal(t, 2, numExc)
	positions := len(page) - numExc*(2+4)
	vals := positions + 2*numExc

	decreasing := slices.Clone(page)
	binary.LittleEndian.PutUint16(decreasing[positions:], 9)
	binary.LittleEndian.PutUint16(decreasing[positions+2:], 2)
	binary.LittleEndian.PutUint32(decreasing[vals:], 1<<21)
	binary.LittleEndian.PutUint32(decreasing[vals+4:], 1<<20)
	require.Equal(t, values, pforDecodePage[int32](t, decreasing, len(values)))

	repeated := slices.Clone(page)
	binary.LittleEndian.PutUint16(repeated[positions+2:], 2)
	got := pforDecodePage[int32](t, repeated, len(values))
	require.Equal(t, int32(1<<21), got[2], "the later exception wins")
}

// plannedSize is the size in bytes of the vector the planner chooses: the
// fixed part plus the planner's cost in bits, which covers everything else the
// vector stores. The offset table entry is the same for every plan and is not
// counted.
func plannedSize[T pforInt](enc *pforEncoder[T], values []T) int {
	plan := pforChooseVectorPlan(values, make([]T, len(values)), enc.planOptions(len(values)))
	return pforInfoSize[T]() + int((plan.cost+7)/8)
}

func checkPlannedSize[T pforInt](t *testing.T, name string, values []T, configure func(*pforEncoder[T])) {
	t.Helper()
	enc := newPFOREncoder[T](0, nil, nil)
	defer enc.Release()
	configure(enc)
	want := plannedSize(enc, values)
	enc.Put(values)
	buf, err := enc.FlushValues()
	require.NoError(t, err)
	defer buf.Release()
	require.Equal(t, want, buf.Len()-pforHeaderSize-pforOffsetSize, name)
}

func plannerColumns[T pforInt]() map[string][]T {
	rng := rand.New(rand.NewPCG(11, 12))
	cols := map[string][]T{}
	cluster := make([]T, 1024)
	for i := range cluster {
		cluster[i] = T(5000 + rng.IntN(40))
	}
	cluster[3], cluster[1020], cluster[500] = -90000, 900000, 4000000
	cols["outliers on both sides"] = cluster
	random := make([]T, 1024)
	for i := range random {
		random[i] = T(rng.IntN(1 << 10))
	}
	cols["raw"] = random
	cols["raw at width 0"] = slices.Repeat([]T{42}, 1024)
	cols["short tail"] = random[:300]
	cols["one value"] = random[:1]
	full := make([]T, 1024)
	for i := range full {
		full[i] = T(rng.Uint64())
	}
	full[0], full[1] = T(math.MinInt32), T(math.MaxInt32)
	if pforByteWidth[T]() == 8 {
		lo, hi := int64(math.MinInt64), int64(math.MaxInt64)
		full[0], full[1] = T(lo), T(hi)
	}
	cols["width at the type's maximum"] = full
	smooth := make([]T, 1024)
	for i := range smooth {
		smooth[i] = T(1_000_000 + 5*i + rng.IntN(5))
	}
	cols["delta"] = smooth
	steps := make([]T, 1024)
	for i := range steps {
		steps[i] = T(11 * i)
	}
	cols["delta at width 0"] = steps
	return cols
}

func TestPFORPlannedSizeMatchesEncodedSize(t *testing.T) {
	for name, values := range plannerColumns[int32]() {
		checkPlannedSize(t, "int32 "+name, values, func(*pforEncoder[int32]) {})
		checkPlannedSize(t, "int32 delta off, "+name, values, func(e *pforEncoder[int32]) { require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaDisabled)) })
	}
	for name, values := range plannerColumns[int64]() {
		checkPlannedSize(t, "int64 "+name, values, func(*pforEncoder[int64]) {})
		checkPlannedSize(t, "int64 delta off, "+name, values, func(e *pforEncoder[int64]) { require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaDisabled)) })
	}
}
