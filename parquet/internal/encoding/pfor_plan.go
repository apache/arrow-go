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
	"math/bits"
	"slices"
)

const (
	pforFrameSearchBits    = 8
	pforFrameSearchBuckets = 1 << pforFrameSearchBits
)

type pforFrameChoice[T pforInt] struct {
	frame T
	width int
	cost  int64
}

// pforChooseFrame costs the minimum as the frame, then looks for a frame above
// it that covers a dense cluster and patches outliers on both sides. Candidates
// are windows of consecutive buckets partitioning the residual range into at
// most 2^pforFrameSearchBits buckets. Their exception counts are upper bounds,
// so the scan can miss a useful frame but never picks one whose cost it
// underestimates. A candidate is moved down to the smallest value in its window
// and costed exactly; it replaces the minimum only if cheaper.
func pforChooseFrame[T pforInt](values []T, lo, hi T) pforFrameChoice[T] {
	n := len(values)
	maxBits := pforMaxBitWidth[T]()
	excCost := pforExceptionBits[T]()

	rng := pforResidual(hi, lo)
	if rng == 0 {
		return pforFrameChoice[T]{frame: lo}
	}
	shift := max(bits.Len64(rng)-pforFrameSearchBits, 0)

	var histogram [65]int32
	var h [4][65]int32
	var counts [pforFrameSearchBuckets]int32
	for i, v := range values {
		r := pforResidual(v, lo)
		h[i&3][bits.Len64(r)]++
		counts[r>>shift]++
	}
	pforMergeCounters(&h, &histogram)
	width, cost := pforBestWidth[T](&histogram, n)
	best := pforFrameChoice[T]{frame: lo, width: width, cost: cost}

	numBuckets := int(rng>>shift) + 1
	var prefix [pforFrameSearchBuckets + 1]int32
	for b := 0; b < numBuckets; b++ {
		prefix[b+1] = prefix[b] + counts[b]
	}

	bestStart, bestEnd := -1, 0
	scanCost := best.cost
	for w := shift; w <= maxBits; w++ {
		k := int(min(int64(1)<<(w-shift), int64(numBuckets)))
		for s := 0; s < numBuckets; s++ {
			end := min(s+k, numBuckets)
			exceptions := int64(n) - int64(prefix[end]-prefix[s])
			if c := int64(n)*int64(w) + exceptions*excCost; c < scanCost {
				scanCost, bestStart, bestEnd = c, s, end
			}
		}
		if k >= numBuckets {
			break // one window already spans the data
		}
	}
	if bestStart < 0 {
		return best
	}

	windowLo := uint64(bestStart) << shift
	// A window that reaches the last bucket has no upper edge to test against.
	boundedAbove := bestEnd < numBuckets
	windowHi := uint64(bestEnd) << shift
	var frameOffset uint64
	covers := false
	for _, v := range values {
		r := pforResidual(v, lo)
		if r < windowLo || (boundedAbove && r >= windowHi) {
			continue
		}
		if !covers || r < frameOffset {
			frameOffset, covers = r, true
		}
	}
	if !covers {
		return best
	}
	frame := lo + T(frameOffset)
	if frame == lo {
		return best
	}

	pforWidthHistogram(values, frame, &histogram)
	if width, cost := pforBestWidth[T](&histogram, n); cost < best.cost {
		best = pforFrameChoice[T]{frame: frame, width: width, cost: cost}
	}
	return best
}

func pforChooseRawFrame[T pforInt](values []T) pforFrameChoice[T] {
	return pforChooseFrame(values, slices.Min(values), slices.Max(values))
}

type pforVectorPlan[T pforInt] struct {
	delta bool
	frame T
	width int
	// start is the first value, stored only with delta so that the vector
	// decodes without its predecessor.
	start T
	cost  int64
}

// pforZigZag is used by the delta estimate only; nothing on the wire is
// zigzagged.
func pforZigZag[T pforInt](v T) uint64 {
	width := pforMaxBitWidth[T]()
	mask := pforLowMask(width)
	u := uint64(v) & mask
	sign := 0 - (u >> (width - 1))
	return ((u << 1) ^ sign) & mask
}

// pforComputeDeltas sets deltas[0] to zero: the first value travels as the
// start value.
func pforComputeDeltas[T pforInt](values, deltas []T) (lo, hi T) {
	deltas[0] = 0
	for i := 1; i < len(values); i++ {
		d := values[i] - values[i-1]
		deltas[i] = d
		lo, hi = min(lo, d), max(hi, d)
	}
	return lo, hi
}

// pforEstimateDeltaCost samples about 128 differences, so that a vector that
// does not difference well is declined before every difference is taken.
func pforEstimateDeltaCost[T pforInt](values []T) int64 {
	const sampleTarget = 128
	n := len(values)
	stride := max(1, n/sampleTarget)
	var h [4][65]int32
	sampled := 0
	for i := stride; i < n; i += stride {
		h[sampled&3][bits.Len64(pforZigZag(values[i]-values[i-1]))]++
		sampled++
	}
	if sampled == 0 {
		return 0
	}
	var histogram [65]int32
	pforMergeCounters(&h, &histogram)
	_, cost := pforBestWidth[T](&histogram, sampled)
	return cost * int64(n) / int64(sampled)
}

type pforPlanOptions struct {
	delta bool
	// forceDelta is for tests; no writer sets it.
	forceDelta bool
	// extraDeltaBits is side data of the delta form besides the start value,
	// such as lane bases. It is charged to the delta form.
	extraDeltaBits int64
}

// pforChooseVectorPlan costs the raw and the delta form with the same model and
// takes the cheaper. The delta form also pays for the start value and
// opts.extraDeltaBits. deltas holds the differences when the plan is delta.
func pforChooseVectorPlan[T pforInt](values, deltas []T, opts pforPlanOptions) pforVectorPlan[T] {
	force := opts.forceDelta && len(values) > 1
	raw := pforChooseRawFrame(values)
	plan := pforVectorPlan[T]{frame: raw.frame, width: raw.width, cost: raw.cost}

	// One value has no difference to take, and a zero-cost plan cannot be
	// improved on. Width 0 alone is not enough: its exceptions can cost more
	// than a delta vector.
	if !opts.delta || (!force && (len(values) < 2 || raw.cost == 0)) {
		return plan
	}
	startBits := int64(pforMaxBitWidth[T]()) + opts.extraDeltaBits
	if !force && pforEstimateDeltaCost(values)+startBits >= plan.cost {
		return plan
	}

	lo, hi := pforComputeDeltas(values, deltas[:len(values)])
	d := pforChooseFrame(deltas[:len(values)], lo, hi)
	if cost := d.cost + startBits; force || cost < plan.cost {
		plan = pforVectorPlan[T]{delta: true, frame: d.frame, width: d.width, start: values[0], cost: cost}
	}
	return plan
}
