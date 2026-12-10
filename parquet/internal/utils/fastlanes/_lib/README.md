<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# FastLanes SIMD kernels

`fastlanes_neon.c` holds the NEON forms of the delta kernels at 32-bit lanes.
It is compiled to Go assembly, which is checked in next to the Go file that
declares it:

| source | generated file | converter |
|---|---|---|
| `fastlanes_neon.c` | `../fastlanes_neon_arm64.s` | `../../_lib/neon2goasm.py` |

`make assembly` in the parent directory regenerates it. `make check-assembly`
regenerates it in a temporary directory and fails if it differs from the
checked-in file, so run it after changing the C file. It needs `clang` and
`llvm-objdump` on the path. The checked-in file was generated with clang and
llvm-objdump 21.1.8, and other versions can schedule instructions differently,
so the check is only meaningful with that version. A compiler wrapper that adds
flags of its own changes the output too.

The kernels take the bit width at run time, through the per-width table
`stepTable` builds in `../vector.go`, so one kernel serves every width.
