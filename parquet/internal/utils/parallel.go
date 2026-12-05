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

package utils

import (
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

type panicError struct {
	value any
	stack []byte
}

func (p *panicError) Error() string {
	return fmt.Sprintf("%v\n\nworker stack:\n%s", p.value, p.stack)
}

func (p *panicError) Unwrap() error {
	err, _ := p.value.(error)
	return err
}

// RunBounded executes fn for jobIdx in [0, numJobs) across at most workers
// goroutines, passing each worker's stable index in [0, min(workers, numJobs)).
//
// When clamped to 1 worker, jobs run inline on the calling goroutine with no
// goroutine overhead. When running concurrently, any non-nil error or worker
// panic stops dispatch of remaining jobs, waits for all active workers to exit,
// and then re-panics with the worker stack (if any worker panicked) or returns
// the error from the lowest jobIdx.
func RunBounded(workers, numJobs int, fn func(workerIdx, jobIdx int) error) error {
	if numJobs <= 0 {
		return nil
	}
	if workers < 1 {
		workers = 1
	}
	workers = min(workers, numJobs)
	if workers == 1 {
		for i := range numJobs {
			if err := fn(0, i); err != nil {
				return err
			}
		}
		return nil
	}

	var (
		next        atomic.Int64
		stop        atomic.Bool
		wg          sync.WaitGroup
		errMu       sync.Mutex
		firstErr    error
		firstErrIdx = numJobs
		panicOnce   sync.Once
		panicVal    any
	)

	wg.Add(workers)
	for w := range workers {
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					stop.Store(true)
					panicOnce.Do(func() {
						panicVal = &panicError{value: r, stack: debug.Stack()}
					})
				}
			}()
			for {
				if stop.Load() {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= numJobs {
					return
				}
				if err := fn(w, idx); err != nil {
					stop.Store(true)
					errMu.Lock()
					if idx < firstErrIdx {
						firstErrIdx = idx
						firstErr = err
					}
					errMu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	if panicVal != nil {
		panic(panicVal)
	}
	return firstErr
}
