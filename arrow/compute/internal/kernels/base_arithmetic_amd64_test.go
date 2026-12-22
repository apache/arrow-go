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

//go:build go1.18 && amd64 && !noasm && !appengine

package kernels

import (
	"fmt"
	"math"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"golang.org/x/sys/cpu"
)

type amd64Kernels struct {
	name      string
	binary    func(typ arrow.Type, op ArithmeticOp, left, right, out []byte, len int)
	arrScalar func(typ arrow.Type, op ArithmeticOp, left []byte, right unsafe.Pointer, out []byte, len int)
	scalarArr func(typ arrow.Type, op ArithmeticOp, left unsafe.Pointer, right, out []byte, len int)
	unary     func(typ arrow.Type, op ArithmeticOp, input, out []byte, len int)
	unaryDiff func(ityp, otyp arrow.Type, op ArithmeticOp, input, output []byte, len int)
	cast      func(ityp, otyp arrow.Type, in, out []byte, len int)
}

func amd64Backends(t *testing.T) (out []amd64Kernels) {
	if cpu.X86.HasAVX2 {
		out = append(out, amd64Kernels{"avx2", arithmeticAvx2, arithmeticArrScalarAvx2,
			arithmeticScalarArrAvx2, arithmeticUnaryAvx2, arithmeticUnaryDiffTypesAvx2, castNumericAvx2})
	}
	if cpu.X86.HasSSE42 {
		out = append(out, amd64Kernels{"sse4", arithmeticSSE4, arithmeticArrScalarSSE4,
			arithmeticScalarArrSSE4, arithmeticUnarySSE4, arithmeticUnaryDiffTypesSSE4, castNumericSSE4})
	}
	if len(out) == 0 {
		t.Skip("neither AVX2 nor SSE4.2 is available")
	}
	return out
}

var amd64TestLengths = []int{1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 129}

var (
	amd64Int8Edges   = []int8{math.MinInt8, math.MinInt8 + 1, -64, -1, 0, 1, 2, math.MaxInt8 - 1, math.MaxInt8}
	amd64Uint8Edges  = []uint8{0, 1, 2, 127, 128, 129, math.MaxUint8 - 1, math.MaxUint8}
	amd64Int16Edges  = []int16{math.MinInt16, math.MinInt16 + 1, -256, -1, 0, 1, 2, 255, 256, math.MaxInt16 - 1, math.MaxInt16}
	amd64Uint16Edges = []uint16{0, 1, 2, 255, 256, 32767, 32768, math.MaxUint16 - 1, math.MaxUint16}
	amd64Int32Edges  = []int32{math.MinInt32, math.MinInt32 + 1, -65536, -1, 0, 1, 2, 65535, 65536, math.MaxInt32 - 1, math.MaxInt32}
	amd64Uint32Edges = []uint32{0, 1, 2, 65535, 65536, 1<<31 - 1, 1 << 31, math.MaxUint32 - 1, math.MaxUint32}
	amd64Int64Edges  = []int64{math.MinInt64, math.MinInt64 + 1, -1 << 32, -1, 0, 1, 2, 1<<32 - 1, 1 << 32, math.MaxInt64 - 1, math.MaxInt64}
	amd64Uint64Edges = []uint64{0, 1, 2, 1<<32 - 1, 1 << 32, 1<<63 - 1, 1 << 63, math.MaxUint64 - 1, math.MaxUint64}

	amd64Float32Edges = []float32{0, float32(math.Copysign(0, -1)), float32(math.Inf(-1)), -math.MaxFloat32, -1,
		-math.SmallestNonzeroFloat32, math.SmallestNonzeroFloat32, 1, 0.5, math.MaxFloat32, float32(math.Inf(1)), float32(math.NaN())}
	amd64Float64Edges = []float64{0, math.Copysign(0, -1), math.Inf(-1), -math.MaxFloat64, -1,
		-math.SmallestNonzeroFloat64, math.SmallestNonzeroFloat64, 0.5, 1, math.MaxFloat64, math.Inf(1), math.NaN()}
	// Non-negative inputs without NaN, for Sign with an unsigned integer output.
	amd64Float32UnsignedSignEdges = []float32{0, float32(math.Copysign(0, -1)), math.SmallestNonzeroFloat32, 0.5, 1, math.MaxFloat32, float32(math.Inf(1))}
	amd64Float64UnsignedSignEdges = []float64{0, math.Copysign(0, -1), math.SmallestNonzeroFloat64, 0.5, 1, math.MaxFloat64, math.Inf(1)}
	// Values in range for every integer cast target.
	amd64Float32IntCastEdges = []float32{0, 0.25, 1, 2.75, 42, 127}
	amd64Float64IntCastEdges = []float64{0, 0.25, 1, 2.75, 42, 127}
	amd64Float32CastEdges    = []float32{0, float32(math.Copysign(0, -1)), 1, -1, 0.5, -0.5, 127, -127, 2.75, -2.75, 1e-30, 1e30,
		math.SmallestNonzeroFloat32, math.MaxFloat32, -math.MaxFloat32}
	amd64Float64CastEdges = []float64{0, math.Copysign(0, -1), 1, -1, 0.5, -0.5, 127, -127, 2.75, -2.75, 1e-30, 1e30,
		math.SmallestNonzeroFloat64, math.MaxFloat32, -math.MaxFloat32}
)

// numKind returns 0 for floats, 1 for signed integers and 2 for unsigned.
func numKind[T arrow.NumericType]() int {
	var zero T
	switch any(zero).(type) {
	case float32, float64:
		return 0
	case int8, int16, int32, int64:
		return 1
	}
	return 2
}

func numFloat[T arrow.NumericType](v T) float64 {
	switch x := any(v).(type) {
	case float32:
		return float64(x)
	case float64:
		return x
	}
	return 0
}

func numNaN[T arrow.NumericType](v T) bool { return math.IsNaN(numFloat(v)) }

func numEq[T arrow.NumericType](got, want T) bool {
	switch g := any(got).(type) {
	case float32:
		w := any(want).(float32)
		return math.Float32bits(g) == math.Float32bits(w) || numNaN(g) && numNaN(w)
	case float64:
		w := any(want).(float64)
		return math.Float64bits(g) == math.Float64bits(w) || numNaN(g) && numNaN(w)
	}
	return got == want
}

func refBinary[T arrow.NumericType](a, b T, op ArithmeticOp) T {
	switch op {
	case OpAdd, OpAddChecked:
		return a + b
	case OpSub, OpSubChecked:
		return a - b
	case OpMul, OpMulChecked:
		return a * b
	}
	panic(fmt.Sprintf("unexpected binary op %d", op))
}

func signAs[T arrow.NumericType](s int64) T { return T(s) }

func refUnary[T arrow.NumericType](v T, op ArithmeticOp) T {
	kind := numKind[T]()
	switch op {
	case OpAbsoluteValue, OpAbsoluteValueChecked:
		if kind == 0 {
			return T(math.Abs(numFloat(v)))
		}
		if kind == 1 && v < 0 {
			return -v
		}
		return v
	case OpNegate:
		return -v
	case OpNegateChecked:
		if kind == 2 {
			return signAs[T](0)
		}
		return -v
	case OpSign:
		if kind == 0 {
			if numNaN(v) {
				return v
			}
			if v == 0 {
				return signAs[T](0)
			}
			if math.Signbit(numFloat(v)) {
				return signAs[T](-1)
			}
			return signAs[T](1)
		}
		if v > 0 {
			return signAs[T](1)
		}
		if v < 0 && kind == 1 {
			return signAs[T](-1)
		}
		return signAs[T](0)
	}
	panic(fmt.Sprintf("unexpected unary op %d", op))
}

func refSignDiff[InT, OutT arrow.NumericType](v InT) OutT {
	if numKind[InT]() == 0 && numKind[OutT]() == 0 && numNaN(v) {
		return OutT(numFloat(v))
	}
	s := int64(0)
	if v > 0 {
		s = 1
	} else if v < 0 {
		s = -1
	}
	return signAs[OutT](s)
}

func amd64Check[T arrow.NumericType](t *testing.T, label string, got, want []T) {
	t.Helper()
	for i := range got {
		if !numEq(got[i], want[i]) {
			t.Fatalf("%s [%d]: got %v, want %v", label, i, got[i], want[i])
		}
	}
}

func amd64Fill[T arrow.NumericType](edges []T, n int) []T {
	s := make([]T, n)
	for i := range s {
		s[i] = edges[i%len(edges)]
	}
	return s
}

func testAMD64BinaryType[T arrow.NumericType](t *testing.T, be amd64Kernels, typ arrow.Type, edges []T) {
	t.Helper()
	for _, n := range amd64TestLengths {
		left := amd64Fill(edges, n)
		right := make([]T, n)
		got, want := make([]T, n), make([]T, n)
		for i := range right {
			right[i] = edges[(i*3+1)%len(edges)]
		}
		for _, op := range []ArithmeticOp{OpAdd, OpAddChecked, OpSub, OpSubChecked, OpMul, OpMulChecked} {
			be.binary(typ, op, arrow.GetBytes(left), arrow.GetBytes(right), arrow.GetBytes(got), n)
			for i := range want {
				want[i] = refBinary(left[i], right[i], op)
			}
			amd64Check(t, fmt.Sprintf("%s %v %v len=%d arr-arr", be.name, typ, op, n), got, want)
			for _, si := range []int{0, 1, len(edges) / 2, len(edges) - 1} {
				s := edges[si]
				be.arrScalar(typ, op, arrow.GetBytes(left), unsafe.Pointer(&s), arrow.GetBytes(got), n)
				for i := range want {
					want[i] = refBinary(left[i], s, op)
				}
				amd64Check(t, fmt.Sprintf("%s %v %v len=%d arr-scalar", be.name, typ, op, n), got, want)
				be.scalarArr(typ, op, unsafe.Pointer(&s), arrow.GetBytes(right), arrow.GetBytes(got), n)
				for i := range want {
					want[i] = refBinary(s, right[i], op)
				}
				amd64Check(t, fmt.Sprintf("%s %v %v len=%d scalar-arr", be.name, typ, op, n), got, want)
			}
		}
	}
}

func testAMD64UnaryType[T arrow.NumericType](t *testing.T, be amd64Kernels, typ arrow.Type, edges []T) {
	t.Helper()
	for _, n := range amd64TestLengths {
		input := amd64Fill(edges, n)
		got, want := make([]T, n), make([]T, n)
		for _, op := range []ArithmeticOp{OpAbsoluteValue, OpAbsoluteValueChecked, OpNegate, OpNegateChecked, OpSign} {
			be.unary(typ, op, arrow.GetBytes(input), arrow.GetBytes(got), n)
			for i := range want {
				want[i] = refUnary(input[i], op)
			}
			amd64Check(t, fmt.Sprintf("%s %v %v len=%d", be.name, typ, op, n), got, want)
		}
	}
}

func checkAMD64SignDiff[InT, OutT arrow.NumericType](t *testing.T, be amd64Kernels, ityp, otyp arrow.Type, edges, unsignedEdges []InT) {
	t.Helper()
	srcEdges := edges
	if numKind[InT]() == 0 {
		switch numKind[OutT]() {
		case 1: // NaN to integer conversion is undefined in C++.
			srcEdges = nil
			for _, v := range edges {
				if !numNaN(v) {
					srcEdges = append(srcEdges, v)
				}
			}
		case 2: // A negative float to unsigned integer conversion is undefined in C++.
			srcEdges = unsignedEdges
		}
	}
	for _, n := range amd64TestLengths {
		input := amd64Fill(srcEdges, n)
		got, want := make([]OutT, n), make([]OutT, n)
		be.unaryDiff(ityp, otyp, OpSign, arrow.GetBytes(input), arrow.GetBytes(got), n)
		for i := range want {
			want[i] = refSignDiff[InT, OutT](input[i])
		}
		amd64Check(t, fmt.Sprintf("%s sign %v->%v len=%d", be.name, ityp, otyp, n), got, want)
	}
}

func testAMD64SignDiffInput[T arrow.NumericType](t *testing.T, be amd64Kernels, ityp arrow.Type, edges, unsignedEdges []T) {
	t.Helper()
	checkAMD64SignDiff[T, int8](t, be, ityp, arrow.INT8, edges, unsignedEdges)
	checkAMD64SignDiff[T, uint8](t, be, ityp, arrow.UINT8, edges, unsignedEdges)
	checkAMD64SignDiff[T, int16](t, be, ityp, arrow.INT16, edges, unsignedEdges)
	checkAMD64SignDiff[T, uint16](t, be, ityp, arrow.UINT16, edges, unsignedEdges)
	checkAMD64SignDiff[T, int32](t, be, ityp, arrow.INT32, edges, unsignedEdges)
	checkAMD64SignDiff[T, uint32](t, be, ityp, arrow.UINT32, edges, unsignedEdges)
	checkAMD64SignDiff[T, int64](t, be, ityp, arrow.INT64, edges, unsignedEdges)
	checkAMD64SignDiff[T, uint64](t, be, ityp, arrow.UINT64, edges, unsignedEdges)
	checkAMD64SignDiff[T, float32](t, be, ityp, arrow.FLOAT32, edges, unsignedEdges)
	checkAMD64SignDiff[T, float64](t, be, ityp, arrow.FLOAT64, edges, unsignedEdges)
}

func checkAMD64Cast[InT, OutT arrow.NumericType](t *testing.T, be amd64Kernels, ityp, otyp arrow.Type, edges, intEdges []InT) {
	t.Helper()
	srcEdges := edges
	if numKind[InT]() == 0 && numKind[OutT]() != 0 {
		srcEdges = intEdges
	}
	for _, n := range amd64TestLengths {
		input := amd64Fill(srcEdges, n)
		got, want := make([]OutT, n), make([]OutT, n)
		be.cast(ityp, otyp, arrow.GetBytes(input), arrow.GetBytes(got), n)
		castNumericGo(ityp, otyp, arrow.GetBytes(input), arrow.GetBytes(want), n)
		amd64Check(t, fmt.Sprintf("%s cast %v->%v len=%d", be.name, ityp, otyp, n), got, want)
	}
}

func testAMD64CastInput[T arrow.NumericType](t *testing.T, be amd64Kernels, ityp arrow.Type, edges, intEdges []T) {
	t.Helper()
	checkAMD64Cast[T, int8](t, be, ityp, arrow.INT8, edges, intEdges)
	checkAMD64Cast[T, uint8](t, be, ityp, arrow.UINT8, edges, intEdges)
	checkAMD64Cast[T, int16](t, be, ityp, arrow.INT16, edges, intEdges)
	checkAMD64Cast[T, uint16](t, be, ityp, arrow.UINT16, edges, intEdges)
	checkAMD64Cast[T, int32](t, be, ityp, arrow.INT32, edges, intEdges)
	checkAMD64Cast[T, uint32](t, be, ityp, arrow.UINT32, edges, intEdges)
	checkAMD64Cast[T, int64](t, be, ityp, arrow.INT64, edges, intEdges)
	checkAMD64Cast[T, uint64](t, be, ityp, arrow.UINT64, edges, intEdges)
	checkAMD64Cast[T, float32](t, be, ityp, arrow.FLOAT32, edges, intEdges)
	checkAMD64Cast[T, float64](t, be, ityp, arrow.FLOAT64, edges, intEdges)
}

func testAMD64Type[T arrow.NumericType](t *testing.T, be amd64Kernels, typ arrow.Type, edges, unsigned, intEdges []T) {
	testAMD64BinaryType(t, be, typ, edges)
	testAMD64UnaryType(t, be, typ, edges)
	testAMD64SignDiffInput(t, be, typ, edges, unsigned)
	testAMD64CastInput(t, be, typ, edges, intEdges)
}

func TestAMD64Kernels(t *testing.T) {
	for _, be := range amd64Backends(t) {
		be := be
		t.Run(be.name, func(t *testing.T) {
			testAMD64Type(t, be, arrow.INT8, amd64Int8Edges, nil, nil)
			testAMD64Type(t, be, arrow.UINT8, amd64Uint8Edges, nil, nil)
			testAMD64Type(t, be, arrow.INT16, amd64Int16Edges, nil, nil)
			testAMD64Type(t, be, arrow.UINT16, amd64Uint16Edges, nil, nil)
			testAMD64Type(t, be, arrow.INT32, amd64Int32Edges, nil, nil)
			testAMD64Type(t, be, arrow.UINT32, amd64Uint32Edges, nil, nil)
			testAMD64Type(t, be, arrow.INT64, amd64Int64Edges, nil, nil)
			testAMD64Type(t, be, arrow.UINT64, amd64Uint64Edges, nil, nil)
			testAMD64Type(t, be, arrow.FLOAT32, amd64Float32Edges, amd64Float32UnsignedSignEdges, amd64Float32IntCastEdges)
			testAMD64Type(t, be, arrow.FLOAT64, amd64Float64Edges, amd64Float64UnsignedSignEdges, amd64Float64IntCastEdges)
		})
	}
}
