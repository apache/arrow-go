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

//go:build !go1.24

package metadata

import (
	"runtime"
	"sync"
)

type bloomCleanup struct {
	active bool
}

func addCleanup(bf *blockSplitBloomFilter, bufferPool *sync.Pool) {
	if bufferPool != nil {
		bf.pooled = true
	}
	runtime.SetFinalizer(bf, func(f *blockSplitBloomFilter) {
		if bufferPool != nil {
			f.data.ResizeNoShrink(0)
			bufferPool.Put(f.data)
		} else {
			releaseBuffer(f.data)
		}
	})
	bf.cleanup.active = true
}

func addTrackedCleanup(bf *blockSplitBloomFilter, state *bloomBufferPoolState) {
	bf.pooled = true
	runtime.SetFinalizer(bf, func(f *blockSplitBloomFilter) {
		state.put(f.data)
	})
	bf.cleanup.active = true
}

func stopCleanup(bf *blockSplitBloomFilter) {
	if bf.cleanup.active {
		runtime.SetFinalizer(bf, nil)
		bf.cleanup.active = false
	}
}

func addPoolCleanup(p *bloomBufferPool) {
	runtime.SetFinalizer(p, func(pool *bloomBufferPool) {
		pool.state.close()
	})
	p.cleanup.active = true
}

func stopPoolCleanup(p *bloomBufferPool) {
	if p.cleanup.active {
		runtime.SetFinalizer(p, nil)
		p.cleanup.active = false
	}
}
