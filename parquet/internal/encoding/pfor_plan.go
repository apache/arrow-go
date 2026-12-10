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

type pforFrameChoice[T pforInt] struct {
	frame T
	width int
	cost  int64
}

// pforChooseFrame frames values at their minimum lo and chooses the bit width
// that costs least there.
func pforChooseFrame[T pforInt](values []T, lo T) pforFrameChoice[T] {
	var histogram [65]int32
	pforWidthHistogram(values, lo, &histogram)
	width, cost := pforBestWidth[T](&histogram, len(values))
	return pforFrameChoice[T]{frame: lo, width: width, cost: cost}
}

func pforChooseRawFrame[T pforInt](values []T) pforFrameChoice[T] {
	return pforChooseFrame(values, slices.Min(values))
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
func pforComputeDeltas[T pforInt](values, deltas []T) (lo T) {
	deltas[0] = 0
	for i := 1; i < len(values); i++ {
		d := values[i] - values[i-1]
		deltas[i] = d
		lo = min(lo, d)
	}
	return lo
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
}

// pforChooseVectorPlan costs the raw and the delta form with the same model and
// takes the cheaper. The delta form also pays for the start value. deltas holds
// the differences when the plan is delta.
func pforChooseVectorPlan[T pforInt](values, deltas []T, opts pforPlanOptions) pforVectorPlan[T] {
	raw := pforChooseRawFrame(values)
	plan := pforVectorPlan[T]{frame: raw.frame, width: raw.width, cost: raw.cost}

	// One value has no difference to take, and a zero-cost plan cannot be
	// improved on. Width 0 alone is not enough: its exceptions can cost more
	// than a delta vector.
	if !opts.delta || len(values) < 2 || raw.cost == 0 {
		return plan
	}
	startBits := int64(pforMaxBitWidth[T]())
	if pforEstimateDeltaCost(values)+startBits >= plan.cost {
		return plan
	}

	lo := pforComputeDeltas(values, deltas[:len(values)])
	d := pforChooseFrame(deltas[:len(values)], lo)
	if cost := d.cost + startBits; cost < plan.cost {
		plan = pforVectorPlan[T]{delta: true, frame: d.frame, width: d.width, start: values[0], cost: cost}
	}
	return plan
}
