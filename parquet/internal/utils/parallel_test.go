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
	"runtime"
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
	const numJobs = 64
	job0Started := make(chan struct{})
	job1Returning := make(chan struct{})
	var executed atomic.Int64

	err := utils.RunBounded(2, numJobs, func(_, idx int) error {
		executed.Add(1)
		switch idx {
		case 0:
			close(job0Started)
			<-job1Returning
			runtime.Gosched()
			return nil
		case 1:
			<-job0Started
			close(job1Returning)
			return sentinel
		default:
			runtime.Gosched()
			return nil
		}
	})
	require.ErrorIs(t, err, sentinel)
	require.Less(t, executed.Load(), int64(numJobs), "dispatch should stop after first error")
}

func TestRunBoundedErrorDeterministicOrder(t *testing.T) {
	err0 := errors.New("job 0 failed")
	err1 := errors.New("job 1 failed")
	job1Failed := make(chan struct{})

	err := utils.RunBounded(2, 4, func(_, idx int) error {
		switch idx {
		case 0:
			<-job1Failed
			return err0
		case 1:
			close(job1Failed)
			return err1
		default:
			return nil
		}
	})
	require.ErrorIs(t, err, err0)
}

func TestRunBoundedPanicJoinsWorkersBeforeRepanic(t *testing.T) {
	t.Run("string_panic_includes_worker_stack", func(t *testing.T) {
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

		err, ok := recovered.(error)
		require.True(t, ok, "expected recovered panic to implement error, got %T", recovered)
		require.Contains(t, err.Error(), boom)
		require.Contains(t, err.Error(), "worker stack:")
		require.Contains(t, err.Error(), "TestRunBoundedPanicJoinsWorkersBeforeRepanic")
		require.Equal(t, int64(0), active.Load(), "all workers must have exited before caller recovers")
	})

	t.Run("error_panic_preserves_unwrap", func(t *testing.T) {
		sentinel := errors.New("sentinel panic")
		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_ = utils.RunBounded(2, 2, func(_, jobIdx int) error {
				if jobIdx == 1 {
					panic(sentinel)
				}
				return nil
			})
		}()

		err, ok := recovered.(error)
		require.True(t, ok, "expected recovered panic to implement error, got %T", recovered)
		require.ErrorIs(t, err, sentinel)
		require.Contains(t, err.Error(), "worker stack:")
		require.Contains(t, err.Error(), "TestRunBoundedPanicJoinsWorkersBeforeRepanic")
	})

	t.Run("sequential_preserves_original_value", func(t *testing.T) {
		const boom = "sequential boom"
		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_ = utils.RunBounded(1, 2, func(_, jobIdx int) error {
				if jobIdx == 1 {
					panic(boom)
				}
				return nil
			})
		}()

		require.Equal(t, boom, recovered)
	})
}
