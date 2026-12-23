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

package compress

// IsNoCodec reports whether c is the built-in uncompressed passthrough codec.
// Wired by parquet/compress during init.
var IsNoCodec func(any) bool

// PreservesDecodeSrc reports whether c is a built-in codec whose Decode and
// DecodeWithError methods never mutate src. Any future built-in codec that
// decodes in place must be excluded. Wired by parquet/compress during init.
var PreservesDecodeSrc func(any) bool
