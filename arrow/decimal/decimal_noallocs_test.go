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

//go:build !asan

package decimal_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/stretchr/testify/assert"
)

// TestDecimalFromFloat64NoAllocs checks that converting float64 values to
// Decimal128 and Decimal256 does not allocate.
//
// AddressSanitizer builds heap-allocate any variable whose address is
// converted to unsafe.Pointer, which includes the argument of the inlined
// math.Float64bits and math.Float64frombits calls used by the conversions.
// Those allocations only exist under -asan, so the zero-allocation check
// would fail there; the asan build tag is set automatically by -asan.
func TestDecimalFromFloat64NoAllocs(t *testing.T) {
	vals := []float64{0.1, 1.0 / 3, 0.987654321, 0x1p-60, 5e-324}
	for scale := int32(0); scale <= 38; scale++ {
		allocs := testing.AllocsPerRun(10, func() {
			for _, v := range vals {
				if _, err := decimal.Decimal128FromFloat(v, 38, scale); err != nil {
					panic(err)
				}
				if _, err := decimal.Decimal256FromFloat(v, 76, scale); err != nil {
					panic(err)
				}
			}
		})
		assert.Zero(t, allocs, "scale %d", scale)
	}
}
