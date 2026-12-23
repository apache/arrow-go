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
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/utils/fastlanes"
	"github.com/stretchr/testify/require"
)

func pforFastLanesPage[T pforInt](t *testing.T, values []T, forceDelta bool) []byte {
	t.Helper()
	return pforEncodePageWith(t, values, func(e *pforEncoder[T]) {
		require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaFastLanes))
		e.plan.forceDelta = forceDelta
	})
}

// fastLanesColumns are int32 columns whose vectors take the delta form.
func fastLanesColumns(n int) map[string][]int32 {
	rng := rand.New(rand.NewPCG(7, 8))
	cols := map[string][]int32{}
	smooth := make([]int32, n)
	x := int32(1000)
	for i := range smooth {
		x += int32(rng.IntN(7))
		smooth[i] = x
	}
	cols["smooth"] = smooth

	// Spikes in the first and last row of a lane and at the vector's ends put
	// exceptions at the edges of the FL_ORDER grid.
	spiky := make([]int32, n)
	x = 1 << 20
	for i := range spiky {
		x += int32(rng.IntN(5)) - 2
		spiky[i] = x
	}
	for _, i := range []int{0, 31, 32, 63, 1023} {
		if i < n {
			spiky[i] = int32(-9000000 + 13*i)
		}
	}
	cols["spiky"] = spiky

	steps := make([]int32, n)
	for i := range steps {
		steps[i] = int32(7 * i)
	}
	cols["constant_step"] = steps

	down := make([]int32, n)
	for i := range down {
		down[i] = int32(100000 - 3*i)
	}
	cols["descending"] = down

	wide := make([]int32, n)
	for i := range wide {
		wide[i] = int32(rng.Uint32())
	}
	cols["random_full_range"] = wide
	cols["constant"] = make([]int32, n)
	return cols
}

func TestPFORFastLanesRoundTripsAndAddsTheLaneBases(t *testing.T) {
	for _, n := range []int{1024, 2048, 1024 + 300, 1023, 1} {
		for name, values := range fastLanesColumns(n) {
			for _, force := range []bool{false, true} {
				page := pforFastLanesPage(t, values, force)
				require.Equal(t, byte(pforPackingModeFastLanesDelta), page[0], "%s n=%d", name, n)
				require.Equal(t, values, pforDecodePage[int32](t, page, n), "%s n=%d force=%v", name, n, force)
			}
		}
	}

	// With every vector forced to delta, the page is the sequential page plus
	// the lane bases of each full vector, and the tail vector is the same bytes.
	values := fastLanesColumns(2*1024 + 300)["smooth"]
	seq := pforEncodePageWith(t, values, func(e *pforEncoder[int32]) { e.plan.forceDelta = true })
	fastLanes := pforFastLanesPage(t, values, true)
	require.Equal(t, len(seq)+2*pforStoredLaneBases*4, len(fastLanes))
	tail := func(page []byte) []byte {
		return page[pforHeaderSize+int(binary.LittleEndian.Uint32(page[pforHeaderSize+2*pforOffsetSize:])):]
	}
	require.Equal(t, tail(seq), tail(fastLanes))
}

// The payload of a vector in FL_ORDER is its differences, moved to their
// FL_ORDER positions, framed and packed in the container, as little-endian
// words.
func TestPFORFastLanesPayloadMatchesTheLayoutDefinition(t *testing.T) {
	values := fastLanesColumns(1024)["smooth"]
	page := pforFastLanesPage(t, values, true)
	width, numExc := pforVector[int32](page, 0)
	require.Zero(t, numExc)
	bitWidth := int(width & pforBitWidthMask)
	require.Positive(t, bitWidth)
	at := pforHeaderSize + pforOffsetSize
	frame := uint32(binary.LittleEndian.Uint32(page[at:]))

	diffs := make([]uint32, 1024)
	for i := 1; i < len(values); i++ {
		diffs[i] = uint32(values[i] - values[i-1])
	}
	grid := make([]uint32, 1024)
	fastlanes.Transpose(diffs, grid)
	for i := range grid {
		grid[i] -= frame
	}
	words := make([]uint32, bitWidth*fastlanes.Lanes)
	fastlanes.PackBlock(bitWidth, grid, words)
	want := make([]byte, 0, 4*len(words))
	for _, w := range words {
		want = binary.LittleEndian.AppendUint32(want, w)
	}
	payload := at + pforInfoSize[int32]() + 4 + pforStoredLaneBases*4
	require.Equal(t, want, page[payload:payload+len(want)])
}

// A spike at the first and last value of a lane's run puts exceptions in the
// first and last row of the block, which the decoder patches before the sums.
func TestPFORFastLanesExceptionsInTheFirstAndLastRowOfALane(t *testing.T) {
	values := fastLanesColumns(1024)["spiky"]
	page := pforFastLanesPage(t, values, true)
	_, numExc := pforVector[int32](page, 0)
	require.Positive(t, numExc)
	positions := page[len(page)-numExc*(2+4):]
	rows := map[int]bool{}
	for i := 0; i < numExc; i++ {
		rows[int(binary.LittleEndian.Uint16(positions[2*i:]))/fastlanes.Lanes] = true
	}
	require.True(t, rows[0], "an exception in the first row")
	require.True(t, rows[31], "an exception in the last row")
	require.Equal(t, values, pforDecodePage[int32](t, page, len(values)))
}

// A width-0 delta vector in FL_ORDER can carry any frame, as a sequential one
// can: every difference is the frame, so step k of lane l decodes to the lane's
// base plus k+1 frames.
func TestPFORFastLanesWidthZeroWithANonzeroFrame(t *testing.T) {
	page := pforFastLanesPage(t, slices.Repeat([]int32{5}, 1024), true)
	width, _ := pforVector[int32](page, 0)
	require.Equal(t, byte(pforDeltaFlag), width, "a delta vector at width 0")
	binary.LittleEndian.PutUint32(page[pforHeaderSize+pforOffsetSize:], 3)

	want := make([]int32, 1024)
	for lane := 0; lane < fastlanes.Lanes; lane++ {
		for k := 0; k < 32; k++ {
			want[fastlanes.RunStart(lane)+k] = 5 + int32(k+1)*3
		}
	}
	require.Equal(t, want, pforDecodePage[int32](t, page, 1024))
}

// With delta disabled a page stays in packing mode 0.
func TestPFORFastLanesWithDeltaOffThePageIsSequential(t *testing.T) {
	values := fastLanesColumns(3000)["constant_step"]
	page := pforEncodePageWith(t, values, func(e *pforEncoder[int32]) {
		require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaDisabled))
	})
	require.Equal(t, byte(pforPackingModeForBitPack), page[0])
	require.Equal(t, values, pforDecodePage[int32](t, page, len(values)))
}

// With the delta mode on, the page declares packing mode 1 whether or not a
// vector in it is in FL_ORDER.
func TestPFORFastLanesWithDeltaOnThePageDeclaresTheMode(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	random := make([]int32, 2048)
	for i := range random {
		random[i] = int32(rng.IntN(100))
	}
	for name, values := range map[string][]int32{
		"no full vector": fastLanesColumns(100)["smooth"],
		"no delta":       random,
	} {
		page := pforFastLanesPage(t, values, false)
		require.Equal(t, byte(pforPackingModeFastLanesDelta), page[0], name)
		require.Equal(t, values, pforDecodePage[int32](t, page, len(values)), name)
	}
}

// Packing mode 1 needs INT32 values and 1024-value vectors; any other page stays
// in packing mode 0.
func TestPFORFastLanesUnsupportedPagesStaySequential(t *testing.T) {
	t.Run("int64", func(t *testing.T) {
		values := make([]int64, 2048)
		for i := range values {
			values[i] = int64(i) * 1000003
		}
		page := pforFastLanesPage(t, values, true)
		require.Equal(t, byte(pforPackingModeForBitPack), page[0])
		require.Equal(t, values, pforDecodePage[int64](t, page, len(values)))
	})
	t.Run("vector size 512", func(t *testing.T) {
		values := fastLanesColumns(2048)["smooth"]
		page := pforEncodePageWith(t, values, func(e *pforEncoder[int32]) {
			e.vectorSize = 512
			e.vectorBuf = make([]int32, 512)
			require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaFastLanes))
		})
		require.Equal(t, byte(pforPackingModeForBitPack), page[0])
		require.Equal(t, values, pforDecodePage[int32](t, page, len(values)))
	})
}

// Inside a page in packing mode 1, a raw vector and the short tail are the
// same bytes as in the sequential page.
func TestPFORFastLanesRawVectorsAndTheTailStaySequential(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	values := make([]int32, 2*1024+300)
	for i := range values[:1024] {
		values[i] = int32(rng.Uint32())
	}
	copy(values[1024:], fastLanesColumns(1024 + 300)["smooth"])
	seq := pforEncodePage(t, values)
	fastLanes := pforFastLanesPage(t, values, false)
	require.Equal(t, byte(pforPackingModeFastLanesDelta), fastLanes[0])
	require.False(t, pforIsDelta[int32](fastLanes, 0), "vector 0 is raw")
	require.True(t, pforIsDelta[int32](fastLanes, 1), "vector 1 is in FL_ORDER")
	vector := func(page []byte, v int) []byte {
		from := binary.LittleEndian.Uint32(page[pforHeaderSize+v*pforOffsetSize:])
		if v == 2 {
			return page[pforHeaderSize+int(from):]
		}
		to := binary.LittleEndian.Uint32(page[pforHeaderSize+(v+1)*pforOffsetSize:])
		return page[pforHeaderSize+int(from) : pforHeaderSize+int(to)]
	}
	require.Equal(t, vector(seq, 0), vector(fastLanes, 0))
	require.Equal(t, vector(seq, 2), vector(fastLanes, 2))
	require.Equal(t, values, pforDecodePage[int32](t, fastLanes, len(values)))
}

// A vector whose differences beat its values by fewer bits than 31 more bases
// cost: the sequential page takes the delta form, and in packing mode 1 the
// planner takes the raw form while the page still declares mode 1. The values
// step by less than 4 and wrap at 32, which saves fewer than 992 bits as
// differences.
func TestPFORFastLanesPlannerChargesTheLaneBases(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	values := make([]int32, 1024)
	x := int32(0)
	for i := range values {
		x = (x + int32(rng.IntN(4))) & 31
		values[i] = x
	}
	require.True(t, pforIsDelta[int32](pforEncodePage(t, values), 0))
	page := pforFastLanesPage(t, values, false)
	require.Equal(t, byte(pforPackingModeFastLanesDelta), page[0])
	require.False(t, pforIsDelta[int32](page, 0))
	require.Equal(t, values, pforDecodePage[int32](t, page, len(values)))
}

func TestPFORFastLanesDecoderRejectsBadPages(t *testing.T) {
	values := fastLanesColumns(1024)["smooth"]
	good := pforFastLanesPage(t, values, true)
	decode := func(page []byte) error {
		dec := newPFORDecoder[int32](0, nil)
		if err := dec.SetData(len(values), page); err != nil {
			return err
		}
		_, err := dec.Decode(make([]int32, len(values)))
		return err
	}
	require.NoError(t, decode(good))

	// The start value and 10 of the 31 lane bases.
	const truncatedMetadata = 4 + 10*4
	spiky := pforFastLanesPage(t, fastLanesColumns(1024)["spiky"], true)
	_, numExc := pforVector[int32](spiky, 0)
	require.Positive(t, numExc)

	for _, tc := range []struct {
		name   string
		decode func() error
		errMsg string
	}{
		{"rejects mode 1 with 8-byte values", func() error {
			page := pforEncodePage(t, make([]int64, 1024))
			page[0] = pforPackingModeFastLanesDelta
			return newPFORDecoder[int64](0, nil).SetData(1024, page)
		}, "FastLanes packing mode"},
		{"rejects mode 1 with another vector size", func() error {
			page := slices.Clone(good)
			page[1] = 9
			return decode(page)
		}, "FastLanes packing mode"},
		{"rejects mode 1 with an invalid log vector size", func() error {
			page := slices.Clone(good)
			page[1] = 200
			return decode(page)
		}, "log vector size"},
		{"rejects truncated lane bases", func() error {
			return decode(good[:pforHeaderSize+pforOffsetSize+pforInfoSize[int32]()+truncatedMetadata])
		}, "metadata"},
		{"rejects an exception position outside the block", func() error {
			page := slices.Clone(spiky)
			positions := len(page) - numExc*(2+4)
			binary.LittleEndian.PutUint16(page[positions:], 1024)
			return decode(page)
		}, "exception position"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, tc.decode(), tc.errMsg)
		})
	}
}

// The packing mode of a page is fixed before values are buffered, so changing
// the delta mode mid-page fails; changing it after FlushValues applies to the
// next page.
func TestPFORFastLanesDeltaModeRejectedMidPage(t *testing.T) {
	values := make([]int32, 2048)
	for i := range values {
		values[i] = int32(3 * i)
	}
	enc := newPFOREncoder[int32](format.Encoding_PFOR, nil, nil)
	defer enc.Release()
	enc.plan.forceDelta = true
	enc.Put(values[:1024])
	require.ErrorContains(t, enc.SetDeltaMode(parquet.PFORDeltaFastLanes), "cannot change once values are buffered")
	enc.Put(values[1024:])
	first, err := enc.FlushValues()
	require.NoError(t, err)
	defer first.Release()
	require.Equal(t, byte(pforPackingModeForBitPack), first.Bytes()[0])
	require.Equal(t, values, pforDecodePage[int32](t, slices.Clone(first.Bytes()), len(values)))

	require.NoError(t, enc.SetDeltaMode(parquet.PFORDeltaFastLanes))
	enc.Put(values)
	second, err := enc.FlushValues()
	require.NoError(t, err)
	defer second.Release()
	require.Equal(t, byte(pforPackingModeFastLanesDelta), second.Bytes()[0])
	require.Equal(t, values, pforDecodePage[int32](t, slices.Clone(second.Bytes()), len(values)))
}

func TestPFORFastLanesPlannedSizeMatchesEncodedSize(t *testing.T) {
	for _, n := range []int{1024, 300} {
		for name, values := range fastLanesColumns(n) {
			checkPlannedSize(t, name, values, func(e *pforEncoder[int32]) {
				require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaFastLanes))
			})
			checkPlannedSize(t, name+", forced delta", values, func(e *pforEncoder[int32]) {
				require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaFastLanes))
				e.plan.forceDelta = true
			})
		}
	}
}
