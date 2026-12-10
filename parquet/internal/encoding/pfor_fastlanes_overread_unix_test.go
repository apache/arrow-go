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

//go:build unix

package encoding

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A page in packing mode 1 decodes without reading past its last byte, with and
// without exceptions, whether a FastLanes vector or the tail ends the page.
func TestPFORFastLanesDecoderStaysInsideThePage(t *testing.T) {
	for _, n := range []int{1024, 2048, 2048 + 100} {
		for name, values := range fastLanesColumns(n) {
			page := guardedPage(t, pforFastLanesPage(t, values, true))
			require.Equal(t, values, pforDecodePage[int32](t, page, len(values)), "%s, %d values", name, n)
		}
	}
}
