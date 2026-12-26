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
	"errors"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow/float16"
)

// ParseFloat16 converts s to a float16. Values too large for float16 become
// +/-Inf, including those that are too large for float64. s is parsed as a
// float64 first, so a string with 15 or more significant digits can still
// round twice when it is extremely close to halfway between two float16 values.
func ParseFloat16(s string) (float16.Num, error) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return float16.Num{}, err
	}
	// ParseFloat returns +/-Inf along with ErrRange
	return float16.FromFloat64(v), nil
}
