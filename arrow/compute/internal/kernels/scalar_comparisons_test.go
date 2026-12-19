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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//go:build go1.18

package kernels

import (
	"bytes"
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
)

func TestPrimitiveComparisonsWithOutputOffset(t *testing.T) {
	const maxLength = 65

	left := make([]int32, maxLength)
	right := make([]int32, maxLength)
	for i := range left {
		left[i] = int32((i*7 + 1) % 11)
		right[i] = int32((i*5 + 3) % 11)
	}

	type operation struct {
		op   CompareOperator
		eval func(int32, int32) bool
	}
	operations := []operation{
		{CmpEQ, func(l, r int32) bool { return l == r }},
		{CmpNE, func(l, r int32) bool { return l != r }},
		{CmpGT, func(l, r int32) bool { return l > r }},
		{CmpGE, func(l, r int32) bool { return l >= r }},
	}
	// The assembly wrappers require non-empty slices to obtain data pointers.
	implementations := []struct {
		name       string
		minLength  int
		makeKernel func(CompareOperator) *CompareData
	}{
		{"pure_go", 0, func(op CompareOperator) *CompareData {
			return genGoCompareKernel(getCmpOp[int32](op))
		}},
		{"dispatch", 1, func(op CompareOperator) *CompareData {
			return genCompareKernel[int32](op)
		}},
	}

	leftBytes := arrow.Int32Traits.CastToBytes(left)
	rightBytes := arrow.Int32Traits.CastToBytes(right)
	leftScalar := int32(6)
	rightScalar := int32(4)
	leftScalarBytes := arrow.Int32Traits.CastToBytes([]int32{leftScalar})
	rightScalarBytes := arrow.Int32Traits.CastToBytes([]int32{rightScalar})

	for _, implementation := range implementations {
		t.Run(implementation.name, func(t *testing.T) {
			for _, operation := range operations {
				t.Run(operation.op.String(), func(t *testing.T) {
					cmp := implementation.makeKernel(operation.op)
					for _, shape := range []string{"array_array", "array_scalar", "scalar_array"} {
						t.Run(shape, func(t *testing.T) {
							for offset := 0; offset < 8; offset++ {
								t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
									for length := implementation.minLength; length <= maxLength; length++ {
										out := bytes.Repeat([]byte{0xa5}, int(bitutil.BytesForBits(int64(offset+length))))
										expected := append([]byte(nil), out...)

										for i := 0; i < length; i++ {
											var result bool
											switch shape {
											case "array_array":
												result = operation.eval(left[i], right[i])
											case "array_scalar":
												result = operation.eval(left[i], rightScalar)
											case "scalar_array":
												result = operation.eval(leftScalar, right[i])
											}
											bitutil.SetBitTo(expected, offset+i, result)
										}

										switch shape {
										case "array_array":
											cmp.funcAA(leftBytes[:length*4], rightBytes[:length*4], out, offset)
										case "array_scalar":
											cmp.funcAS(leftBytes[:length*4], rightScalarBytes, out, offset)
										case "scalar_array":
											cmp.funcSA(leftScalarBytes, rightBytes[:length*4], out, offset)
										}

										if !bytes.Equal(expected, out) {
											t.Fatalf("length %d: expected %08b, got %08b", length, expected, out)
										}
									}
								})
							}
						})
					}
				})
			}
		})
	}
}

func testScalarArrayComparison[T arrow.NumericType](t *testing.T, scalar T, values ...T) {
	t.Helper()

	// Long enough for the vector loops and a remainder.
	right := make([]T, 131)
	for i := range right {
		right[i] = values[i%len(values)]
	}
	leftBytes, rightBytes := arrow.GetBytes([]T{scalar}), arrow.GetBytes(right)

	for _, op := range []CompareOperator{CmpEQ, CmpNE, CmpGT, CmpGE} {
		t.Run(fmt.Sprintf("%s/%s", arrow.GetDataType[T](), op), func(t *testing.T) {
			kernel, pureGo := genCompareKernel[T](op), genGoCompareKernel(getCmpOp[T](op))
			for offset := 0; offset < 8; offset++ {
				got, want := bytes.Repeat([]byte{0xa5}, 18), bytes.Repeat([]byte{0xa5}, 18)
				kernel.funcSA(leftBytes, rightBytes, got, offset)
				pureGo.funcSA(leftBytes, rightBytes, want, offset)
				if !bytes.Equal(want, got) {
					t.Fatalf("offset %d: expected %08b, got %08b", offset, want, got)
				}
			}
		})
	}
}

func TestScalarArrayComparisonAllTypes(t *testing.T) {
	testScalarArrayComparison[int8](t, -1, -1, 1, math.MinInt8, math.MaxInt8, 0)
	testScalarArrayComparison[uint8](t, 255, 255, 127, 128, 0, 1)
	testScalarArrayComparison[int16](t, -1, -1, 255, math.MinInt16, math.MaxInt16, 0)
	testScalarArrayComparison[uint16](t, math.MaxUint16, math.MaxUint16, 255, 1<<15, 0, 1)
	testScalarArrayComparison[int32](t, -1, -1, 1<<16-1, math.MinInt32, math.MaxInt32, 0)
	testScalarArrayComparison[uint32](t, math.MaxUint32, math.MaxUint32, 1<<16-1, 1<<31, 0, 1)
	testScalarArrayComparison[int64](t, -1, -1, 1<<32-1, math.MinInt64, math.MaxInt64, 0)
	testScalarArrayComparison[uint64](t, math.MaxUint64, math.MaxUint64, 1<<32-1, 1<<63, 0, 1)

	nan, inf, negZero := math.NaN(), math.Inf(1), math.Copysign(0, -1)
	for _, scalar := range []float64{nan, inf, negZero, 1.5} {
		testScalarArrayComparison(t, scalar, nan, inf, -inf, 0, negZero, 1.5)
		testScalarArrayComparison(t, float32(scalar), float32(nan), float32(inf), float32(-inf), 0, float32(negZero), 1.5)
	}
}
