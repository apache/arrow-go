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

// Package zstdscope lets parquet/file own the state of the built-in zstd codec.
// Zstd encoders and decoders hold channels, and a channel made inside a
// testing/synctest bubble must not be used outside it, so files used in bubbles
// can opt in to isolated state.
package zstdscope

// Binder binds codecs to file-local state.
type Binder interface {
	// Bind returns the built-in zstd codec bound to this state, and any other
	// codec unchanged. It takes and returns a compress.Codec, which cannot be
	// named here without an import cycle.
	Bind(codec any) any
}

// Scope is the zstd state of one file.Reader or file.Writer.
type Scope struct{ Binder }

// New returns an empty Scope that lazily allocates state. It is set by parquet/compress.
var New func() *Scope
