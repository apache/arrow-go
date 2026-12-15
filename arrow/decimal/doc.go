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

// Package decimal implements the Arrow decimal types [Decimal32], [Decimal64],
// [Decimal128] and [Decimal256]. A value holds only the integer coefficient:
// functions and methods take the precision and scale as arguments.
//
// The decimal128 and decimal256 packages provide the Decimal128 and Decimal256
// APIs under their original names, such as decimal128.Num, decimal128.FromString,
// decimal256.Num and decimal256.FromString, as aliases of and forwarders to this
// package.
package decimal
