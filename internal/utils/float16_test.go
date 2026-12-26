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

package utils_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/stretchr/testify/assert"
)

func TestParseFloat16(t *testing.T) {
	for _, tc := range []struct {
		s    string
		want uint16
	}{
		{"1.5", 0x3e00},
		{"-0", 0x8000},
		{"1.0004882812509095", 0x3c01},
		{"65519.99", 0x7bff},
		{"65520", 0x7c00},
		{"1e39", 0x7c00},
		{"1e400", 0x7c00},
		{"-1e400", 0xfc00},
		{"1e-400", 0x0000},
		{"Inf", 0x7c00},
	} {
		got, err := utils.ParseFloat16(tc.s)
		assert.NoError(t, err, tc.s)
		assert.Equalf(t, tc.want, got.Uint16(), "ParseFloat16(%q)", tc.s)
	}
	for _, s := range []string{"", "abc", "1.5x"} {
		_, err := utils.ParseFloat16(s)
		assert.Error(t, err, s)
	}
}
