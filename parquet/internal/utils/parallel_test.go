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

package utils_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/stretchr/testify/require"
)

func TestRunBoundedEdgeCases(t *testing.T) {
	called := false
	require.NoError(t, utils.RunBounded(4, 0, func(_, _ int) error {
		called = true
		return nil
	}))
	require.False(t, called)

	var seen []int
	require.NoError(t, utils.RunBounded(0, 3, func(w, idx int) error {
		require.Equal(t, 0, w)
		seen = append(seen, idx)
		return nil
	}))
	require.Equal(t, []int{0, 1, 2}, seen)
}

func TestRunBoundedConcurrencyBound(t *testing.T) {
	for _, k := range []int{2, 4} {
		numJobs := k * 4
		var active atomic.Int64
		var peak atomic.Int64
		workerBusy := make([]atomic.Bool, k)
		seen := make([]atomic.Int64, numJobs)

		allReady := make(chan struct{})
		var arrived atomic.Int64

		err := utils.RunBounded(k, numJobs, func(workerIdx, jobIdx int) error {
			require.GreaterOrEqual(t, workerIdx, 0)
			require.Less(t, workerIdx, k)
			require.False(t, workerBusy[workerIdx].Swap(true), "worker %d reused concurrently", workerIdx)
			defer workerBusy[workerIdx].Store(false)

			cur := active.Add(1)
			for {
				prev := peak.Load()
				if cur <= prev || peak.CompareAndSwap(prev, cur) {
					break
				}
			}
			if arrived.Add(1) == int64(k) {
				close(allReady)
			}
			<-allReady

			seen[jobIdx].Add(1)
			active.Add(-1)
			return nil
		})
		require.NoError(t, err)
		require.Equal(t, int64(k), peak.Load())
		for i := range numJobs {
			require.Equal(t, int64(1), seen[i].Load(), "job %d should run once", i)
		}
	}
}

func TestRunBoundedErrorStopsDispatch(t *testing.T) {
	sentinel := errors.New("job failed")
	err := utils.RunBounded(4, 16, func(_, idx int) error {
		if idx == 1 {
			return sentinel
		}
		return nil
	})
	require.ErrorIs(t, err, sentinel)
}

func TestRunBoundedPanicJoinsWorkersBeforeRepanic(t *testing.T) {
	const boom = "worker boom"
	var active atomic.Int64
	workerStarted := make(chan struct{})
	releaseOther := make(chan struct{})

	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		_ = utils.RunBounded(2, 4, func(_, jobIdx int) error {
			active.Add(1)
			defer active.Add(-1)
			if jobIdx == 0 {
				close(workerStarted)
				<-releaseOther
				return nil
			}
			if jobIdx == 1 {
				<-workerStarted
				close(releaseOther)
				panic(boom)
			}
			return nil
		})
	}()

	require.Equal(t, boom, recovered)
	require.Equal(t, int64(0), active.Load(), "all workers must have exited before caller recovers")
}
