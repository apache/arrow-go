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

package parquet

const (
	// DefaultPreBufferHoleSizeLimit is the default maximum gap in bytes between
	// two projected column chunks that may be merged into a single read.
	DefaultPreBufferHoleSizeLimit int64 = 1 << 20 // 1 MiB
	// DefaultPreBufferRangeSizeLimit is the default maximum size in bytes of a
	// merged read request.
	DefaultPreBufferRangeSizeLimit int64 = 32 << 20 // 32 MiB
	// DefaultPreBufferMaxConcurrency is the default maximum number of
	// concurrent merged range reads for a row group.
	DefaultPreBufferMaxConcurrency int = 8
)

// CacheOptions controls coalesced column-chunk range reads in PreBuffer.
type CacheOptions struct {
	// HoleSizeLimit is the maximum gap in bytes between two projected column
	// chunks that may be merged into a single read. Zero uses
	// DefaultPreBufferHoleSizeLimit; negative values are rejected.
	HoleSizeLimit int64
	// RangeSizeLimit is the maximum size in bytes of a merged read request.
	// A single column chunk larger than RangeSizeLimit is read in its own
	// request. Zero uses DefaultPreBufferRangeSizeLimit; negative values are
	// rejected.
	RangeSizeLimit int64
	// MaxConcurrency caps concurrent merged range reads for a row group.
	// Zero uses DefaultPreBufferMaxConcurrency; negative values are rejected.
	MaxConcurrency int
}

// DefaultCacheOptions returns CacheOptions populated with the default limits.
func DefaultCacheOptions() CacheOptions {
	return CacheOptions{
		HoleSizeLimit:  DefaultPreBufferHoleSizeLimit,
		RangeSizeLimit: DefaultPreBufferRangeSizeLimit,
		MaxConcurrency: DefaultPreBufferMaxConcurrency,
	}
}
