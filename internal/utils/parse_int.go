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

import "strings"

// IntBase returns the base to pass to strconv.ParseInt or strconv.ParseUint
// when converting a string to an integer: 0 for hex with an optional sign and a
// "0x" or "0X" prefix, and 10 for everything else. Unlike always using base 0, a
// leading zero does not mean octal, and the other Go literal forms ("0b", "0o"
// and underscores) are rejected.
func IntBase(s string) int {
	digits := s
	if len(digits) > 0 && (digits[0] == '-' || digits[0] == '+') {
		digits = digits[1:]
	}

	if len(digits) > 2 && digits[0] == '0' && (digits[1] == 'x' || digits[1] == 'X') &&
		strings.IndexByte(digits, '_') < 0 {
		return 0
	}
	return 10
}
