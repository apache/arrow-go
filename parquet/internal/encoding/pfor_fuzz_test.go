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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// FuzzPFORDecode feeds mutated pages to the decoder at both value widths, seeded
// with every golden page in parquet-testing.
func FuzzPFORDecode(f *testing.F) {
	dir := pforGoldenDir(f)
	pages, err := filepath.Glob(filepath.Join(dir, "*.page"))
	require.NoError(f, err)
	require.NotEmpty(f, pages)
	for _, path := range pages {
		page, err := os.ReadFile(path)
		require.NoError(f, err)
		base := filepath.Base(path)
		wide := strings.Contains(base, ".i64.")
		size, suffix := 4, ".values"
		if wide {
			size, suffix = 8, ".i64.values"
		}
		values, err := os.ReadFile(filepath.Join(dir, base[:strings.Index(base, ".")]+suffix))
		require.NoError(f, err)
		f.Add(wide, uint16(len(values)/size), page)
	}
	f.Fuzz(func(t *testing.T, wide bool, n uint16, page []byte) {
		if wide {
			decodeAnyPage[int64](page, int(n))
		} else {
			decodeAnyPage[int32](page, int(n))
		}
	})
}
