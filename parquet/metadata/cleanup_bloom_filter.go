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

//go:build go1.24

package metadata

import (
	"runtime"
	"sync"

	"github.com/apache/arrow-go/v18/arrow/memory"
)

type bloomCleanup struct {
	cleanup runtime.Cleanup
}

func (c *bloomCleanup) stop() {
	c.cleanup.Stop()
	c.cleanup = runtime.Cleanup{}
}

func addCleanup(bf *blockSplitBloomFilter, bufferPool *sync.Pool) {
	if bufferPool != nil {
		bf.pooled = true
	}
	bf.cleanup.cleanup = runtime.AddCleanup(bf, func(data *memory.Buffer) {
		if bufferPool != nil {
			data.ResizeNoShrink(0)
			bufferPool.Put(data)
		} else {
			releaseBuffer(data)
		}
	}, bf.data)
}

func addTrackedCleanup(bf *blockSplitBloomFilter, state *bloomBufferPoolState) {
	bf.pooled = true
	bf.cleanup.cleanup = runtime.AddCleanup(bf, func(data *memory.Buffer) {
		state.put(data)
	}, bf.data)
}

func stopCleanup(bf *blockSplitBloomFilter) {
	bf.cleanup.stop()
}

func addPoolCleanup(p *bloomBufferPool) {
	p.cleanup.cleanup = runtime.AddCleanup(p, func(state *bloomBufferPoolState) {
		state.close()
	}, p.state)
}

func stopPoolCleanup(p *bloomBufferPool) {
	p.cleanup.stop()
}
