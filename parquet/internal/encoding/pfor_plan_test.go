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
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pforMinFrameCost is the cost of a vector framed at its minimum, which the
// search must never do worse than.
func pforMinFrameCost[T pforInt](values []T) int64 {
	var histogram [65]int32
	pforWidthHistogram(values, slices.Min(values), &histogram)
	_, cost := pforBestWidth[T](&histogram, len(values))
	return cost
}

func TestPFORFrameSearchCoversTheCluster(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 10))
	values := make([]int32, 1024)
	for i := range values {
		values[i] = 1_000_000 + int32(rng.IntN(16))
	}
	values[3], values[700] = -5, 1
	choice := pforChooseRawFrame(values)
	assert.GreaterOrEqual(t, choice.frame, int32(1_000_000), "the frame sits on the cluster")
	assert.EqualValues(t, 4, choice.width)
	assert.Less(t, choice.cost, pforMinFrameCost(values))

	page := pforRoundTrip(t, values)
	width, numExc := pforVector[int32](page, 0)
	assert.EqualValues(t, 4, width)
	assert.Equal(t, 2, numExc, "both values below the frame are patched")
}

func TestPFORFrameSearchPatchesBothSides(t *testing.T) {
	values := make([]int64, 1024)
	for i := range values {
		values[i] = 1 << 40
	}
	values[1], values[2] = math.MinInt64, math.MaxInt64
	page := pforRoundTrip(t, values)
	width, numExc := pforVector[int64](page, 0)
	assert.Zero(t, width)
	assert.Equal(t, 2, numExc)
}

// The search costs the minimum exactly and keeps it unless an exact second
// pass finds a cheaper frame, so it can never lose to the minimum.
func TestPFORFrameSearchNeverLosesToTheMinimum(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 14))
	for trial := range 200 {
		values := make([]int64, 1+rng.IntN(1500))
		spread := int64(1) << rng.IntN(62)
		for i := range values {
			values[i] = rng.Int64N(spread)
			if rng.IntN(20) == 0 {
				values[i] = rng.Int64()
			}
		}
		choice := pforChooseRawFrame(values)
		require.LessOrEqual(t, choice.cost, pforMinFrameCost(values), "trial %d", trial)
		pforRoundTrip(t, values)
	}
}

func pforIsDelta[T pforInt](page []byte, v int) bool {
	width, _ := pforVector[T](page, v)
	return width&pforDeltaFlag != 0
}

func TestPFORDeltaRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewPCG(15, 16))
	sorted32 := make([]int32, 3000)
	descending64 := make([]int64, 3000)
	wraps32 := make([]int32, 2000)
	for i := range sorted32 {
		sorted32[i] = int32(i*13 + rng.IntN(5))
		descending64[i] = 1<<50 - int64(i)*1001 - int64(rng.IntN(3))
	}
	// Differences that cross the type's range must wrap the same way on both
	// sides.
	x := int32(math.MaxInt32 - 5000)
	for i := range wraps32 {
		wraps32[i] = x
		x += int32(3 + rng.IntN(4))
	}
	for _, page := range [][]byte{pforRoundTrip(t, sorted32), pforRoundTrip(t, wraps32)} {
		for v := range 2 {
			assert.True(t, pforIsDelta[int32](page, v), "vector %d", v)
		}
	}
	page := pforRoundTrip(t, descending64)
	assert.True(t, pforIsDelta[int64](page, 0))
}

// A delta vector's exceptions are differences, patched in before the sum. If
// the decoder summed first, every value after a patched slot would be off.
func TestPFORDeltaPatchesBeforeSum(t *testing.T) {
	values := make([]int32, 1024)
	for i := range values {
		values[i] = int32(i * 3)
		if i >= 500 {
			values[i] += 1 << 24
		}
	}
	page := pforRoundTrip(t, values)
	require.True(t, pforIsDelta[int32](page, 0))
	_, numExc := pforVector[int32](page, 0)
	require.Equal(t, 1, numExc, "the jump at 500 is the one exception")
}

func TestPFORDeltaConstantStepAtWidthZero(t *testing.T) {
	values := make([]int64, 1024)
	for i := range values {
		values[i] = -int64(i) * 9
	}
	page := pforRoundTrip(t, values)
	width, _ := pforVector[int64](page, 0)
	assert.Equal(t, byte(pforDeltaFlag), width, "a delta vector at width 0")
}

// 600 zeros then 424 copies of 1<<30 are width 0 at the minimum with 424
// exceptions, while their differences need one exception.
func TestPFORDeltaBeatsWidthZeroWithExceptions(t *testing.T) {
	values := make([]int32, 1024)
	for i := 600; i < len(values); i++ {
		values[i] = 1 << 30
	}
	page := pforRoundTrip(t, values)
	require.True(t, pforIsDelta[int32](page, 0))
	_, numExc := pforVector[int32](page, 0)
	require.Equal(t, 1, numExc)
}

// A writer leaves slot 0 of a delta vector at zero, so an exception-free width-0
// delta vector has a frame of zero. A reader still has to accept any frame
// there: every difference is the frame, so value i is start + (i+1)*frame.
func TestPFORDeltaWidthZeroWithNonzeroFrame(t *testing.T) {
	page := pforEncodePageWith(t, slices.Repeat([]int32{5}, 8),
		func(e *pforEncoder[int32]) { e.plan.forceDelta = true })
	width, _ := pforVector[int32](page, 0)
	require.Equal(t, byte(pforDeltaFlag), width, "a delta vector at width 0")
	binary.LittleEndian.PutUint32(page[pforHeaderSize+pforOffsetSize:], 3)
	assert.Equal(t, []int32{8, 11, 14, 17, 20, 23, 26, 29}, pforDecodePage[int32](t, page, 8))
}

func TestPFORDeltaDeclinedWhenItCostsMore(t *testing.T) {
	rng := rand.New(rand.NewPCG(17, 18))
	values := make([]int32, 2048)
	for i := range values {
		values[i] = int32(rng.IntN(1 << 12))
	}
	page := pforRoundTrip(t, values)
	assert.False(t, pforIsDelta[int32](page, 0))
	assert.False(t, pforIsDelta[int32](page, 1))
}

func TestPFORDeltaDisabled(t *testing.T) {
	values := make([]int32, 2048)
	for i := range values {
		values[i] = int32(i)
	}
	page := pforEncodePageWith(t, values, func(e *pforEncoder[int32]) { require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaDisabled)) })
	require.Equal(t, values, pforDecodePage[int32](t, page, len(values)))
	assert.False(t, pforIsDelta[int32](page, 0))
	assert.False(t, pforIsDelta[int32](page, 1))
}

// Bit 7 marks a delta vector, so a reader has to honor it: setting it on a
// raw vector moves the residuals behind a start value that is not there. The
// decoder must either reject the page or return different values.
func TestPFORDeltaFlagChangesTheLayout(t *testing.T) {
	values := []int32{100, 7, 300, 40, 5, 600, 70, 8}
	page := pforEncodePage(t, values)
	require.False(t, pforIsDelta[int32](page, 0))
	page[pforHeaderSize+pforOffsetSize+4] |= pforDeltaFlag

	dec := newPFORDecoder[int32](format.Encoding_PFOR, nil)
	require.NoError(t, dec.SetData(len(values), page))
	out := make([]int32, len(values))
	_, err := dec.Decode(out)
	assert.True(t, err != nil || !slices.Equal(values, out), "the flag has no effect on decoding")
}

func TestPFORDeltaRejectsMissingStartValue(t *testing.T) {
	page := pforEncodePage(t, slices.Repeat([]int32{5}, 16))
	at := pforHeaderSize + pforOffsetSize
	page[at+4] = pforDeltaFlag // width 0, delta, with no start value after it
	page = append(page[:at+pforInfoSize[int32]()], 0, 0)
	dec := newPFORDecoder[int32](format.Encoding_PFOR, nil)
	require.NoError(t, dec.SetData(16, page))
	_, err := dec.Decode(make([]int32, 16))
	require.ErrorContains(t, err, "metadata")
}
