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

//go:build go1.18

package compute_test

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/compute/internal/kernels"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/apache/arrow-go/v18/internal/testing/gen"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type CompareSuite struct {
	BinaryFuncTestSuite
}

func (c *CompareSuite) validateCompareDatum(op kernels.CompareOperator, lhs, rhs, expected compute.Datum) {
	result, err := compute.CallFunction(c.ctx, op.String(), nil, lhs, rhs)
	c.Require().NoError(err)
	defer result.Release()

	assertDatumsEqual(c.T(), expected, result, nil, nil)
}

func (c *CompareSuite) validateCompare(op kernels.CompareOperator, dt arrow.DataType, lhsStr, rhsStr, expStr string) {
	lhs, _, err := array.FromJSON(c.mem, dt, strings.NewReader(lhsStr))
	c.Require().NoError(err)
	rhs, _, err := array.FromJSON(c.mem, dt, strings.NewReader(rhsStr))
	c.Require().NoError(err)
	exp, _, err := array.FromJSON(c.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(expStr))
	c.Require().NoError(err)
	defer func() {
		lhs.Release()
		rhs.Release()
		exp.Release()
	}()
	c.validateCompareDatum(op, &compute.ArrayDatum{Value: lhs.Data()}, &compute.ArrayDatum{Value: rhs.Data()}, &compute.ArrayDatum{Value: exp.Data()})
}

func (c *CompareSuite) validateCompareArrScalar(op kernels.CompareOperator, dt arrow.DataType, lhsStr string, rhs compute.Datum, expStr string) {
	lhs, _, err := array.FromJSON(c.mem, dt, strings.NewReader(lhsStr))
	c.Require().NoError(err)
	exp, _, err := array.FromJSON(c.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(expStr))
	c.Require().NoError(err)
	defer func() {
		lhs.Release()
		exp.Release()
	}()
	c.validateCompareDatum(op, &compute.ArrayDatum{Value: lhs.Data()}, rhs, &compute.ArrayDatum{Value: exp.Data()})
}

func (c *CompareSuite) validateCompareScalarArr(op kernels.CompareOperator, dt arrow.DataType, lhs compute.Datum, rhsStr string, expStr string) {
	rhs, _, err := array.FromJSON(c.mem, dt, strings.NewReader(rhsStr))
	c.Require().NoError(err)
	exp, _, err := array.FromJSON(c.mem, arrow.FixedWidthTypes.Boolean, strings.NewReader(expStr))
	c.Require().NoError(err)
	defer func() {
		rhs.Release()
		exp.Release()
	}()
	c.validateCompareDatum(op, lhs, &compute.ArrayDatum{Value: rhs.Data()}, &compute.ArrayDatum{Value: exp.Data()})
}

func slowCompare[T arrow.NumericType | string](op kernels.CompareOperator, lhs, rhs T) bool {
	switch op {
	case kernels.CmpEQ:
		return lhs == rhs
	case kernels.CmpNE:
		return lhs != rhs
	case kernels.CmpLT:
		return lhs < rhs
	case kernels.CmpLE:
		return lhs <= rhs
	case kernels.CmpGT:
		return lhs > rhs
	case kernels.CmpGE:
		return lhs >= rhs
	default:
		return false
	}
}

// func simpleScalarArrayCompare[T arrow.NumericType](mem memory.Allocator, op kernels.CompareOperator, lhs, rhs compute.Datum) compute.Datum {
// 	var (
// 		swap  = lhs.Kind() == compute.KindArray
// 		span  exec.ArraySpan
// 		itr   exec.ArrayIter[T]
// 		value T
// 	)

// 	if swap {
// 		span.SetMembers(lhs.(*compute.ArrayDatum).Value)
// 		itr = exec.NewPrimitiveIter[T](&span)
// 		value = kernels.UnboxScalar[T](rhs.(*compute.ScalarDatum).Value.(scalar.PrimitiveScalar))
// 	} else {
// 		span.SetMembers(rhs.(*compute.ArrayDatum).Value)
// 		itr = exec.NewPrimitiveIter[T](&span)
// 		value = kernels.UnboxScalar[T](lhs.(*compute.ScalarDatum).Value.(scalar.PrimitiveScalar))
// 	}

// 	bitmap := make([]bool, span.Len)
// 	for i := 0; i < int(span.Len); i++ {
// 		if swap {
// 			bitmap[i] = slowCompare(op, itr.Next(), value)
// 		} else {
// 			bitmap[i] = slowCompare(op, value, itr.Next())
// 		}
// 	}

// 	var result arrow.Array
// 	if span.Nulls == 0 {
// 		result = exec.ArrayFromSlice(mem, bitmap)
// 	} else {
// 		nullBitmap := make([]bool, span.Len)
// 		rdr := bitutil.NewBitmapReader(span.Buffers[0].Buf, int(span.Offset), int(span.Len))
// 		for i := 0; i < int(span.Len); i++ {
// 			nullBitmap[i] = rdr.Set()
// 			rdr.Next()
// 		}
// 		bldr := array.NewBooleanBuilder(mem)
// 		defer bldr.Release()

// 		bldr.AppendValues(bitmap, nullBitmap)
// 		result = bldr.NewArray()
// 	}

// 	defer result.Release()
// 	return compute.NewDatum(result)
// }

func simpleScalarArrayCompareString(mem memory.Allocator, op kernels.CompareOperator, lhs, rhs compute.Datum) compute.Datum {
	var (
		swap  = lhs.Kind() == compute.KindArray
		value string
		arr   *array.String
	)

	if swap {
		arr = lhs.(*compute.ArrayDatum).MakeArray().(*array.String)
		defer arr.Release()
		value = string(rhs.(*compute.ScalarDatum).Value.(*scalar.String).Data())
	} else {
		arr = rhs.(*compute.ArrayDatum).MakeArray().(*array.String)
		defer arr.Release()
		value = string(lhs.(*compute.ScalarDatum).Value.(*scalar.String).Data())
	}

	bitmap := make([]bool, arr.Len())
	for i := 0; i < arr.Len(); i++ {
		if swap {
			bitmap[i] = slowCompare(op, arr.Value(i), value)
		} else {
			bitmap[i] = slowCompare(op, value, arr.Value(i))
		}
	}

	var result arrow.Array
	if arr.NullN() == 0 {
		result = exec.ArrayFromSlice(mem, bitmap)
	} else {
		nullBitmap := make([]bool, arr.Len())
		rdr := bitutil.NewBitmapReader(arr.NullBitmapBytes(), arr.Offset(), arr.Len())
		for i := 0; i < arr.Len(); i++ {
			nullBitmap[i] = rdr.Set()
			rdr.Next()
		}
		bldr := array.NewBooleanBuilder(mem)
		defer bldr.Release()

		bldr.AppendValues(bitmap, nullBitmap)
		result = bldr.NewArray()
	}

	defer result.Release()
	return compute.NewDatum(result)
}

func nullBitmapFromArrays(lhs, rhs arrow.Array) []bool {
	nullBitmap := make([]bool, lhs.Len())

	left := func(i int) bool {
		if lhs.NullN() == 0 {
			return true
		}
		return lhs.IsValid(i)
	}

	right := func(i int) bool {
		if rhs.NullN() == 0 {
			return true
		}
		return rhs.IsValid(i)
	}

	for i := 0; i < lhs.Len(); i++ {
		nullBitmap[i] = left(i) && right(i)
	}
	return nullBitmap
}

type valuer[T any] interface {
	Value(int) T
}

func simpleArrArrCompare[T arrow.NumericType | string](mem memory.Allocator, op kernels.CompareOperator, lhs, rhs compute.Datum) compute.Datum {
	var (
		lArr   = lhs.(*compute.ArrayDatum).MakeArray()
		rArr   = rhs.(*compute.ArrayDatum).MakeArray()
		length = lArr.Len()
		bitmap = make([]bool, length)

		lvals = lArr.(valuer[T])
		rvals = rArr.(valuer[T])
	)
	defer lArr.Release()
	defer rArr.Release()

	for i := 0; i < length; i++ {
		bitmap[i] = slowCompare(op, lvals.Value(i), rvals.Value(i))
	}

	var result arrow.Array
	if lArr.NullN() == 0 && rArr.NullN() == 0 {
		result = exec.ArrayFromSlice(mem, bitmap)
	} else {
		nullBitmap := nullBitmapFromArrays(lArr, rArr)
		bldr := array.NewBooleanBuilder(mem)
		defer bldr.Release()

		bldr.AppendValues(bitmap, nullBitmap)
		result = bldr.NewArray()
	}

	defer result.Release()
	return compute.NewDatum(result)
}

type BooleanCompareSuite struct {
	CompareSuite
}

func (b *BooleanCompareSuite) TestBooleanBasics() {
	var (
		example1JSON = `[true, false, true, false]`
		example2JSON = `[true, false, false, true]`
	)

	b.validateCompare(kernels.CmpEQ, arrow.FixedWidthTypes.Boolean, example1JSON, example2JSON, `[true, true, false, false]`)
	b.validateCompare(kernels.CmpNE, arrow.FixedWidthTypes.Boolean, example1JSON, example2JSON, `[false, false, true, true]`)
}

type NumericCompareSuite[T arrow.NumericType] struct {
	CompareSuite
}

// func (n *NumericCompareSuite[T]) validateCompareComputed(op kernels.CompareOperator, lhs, rhs compute.Datum) {
// 	var expected compute.Datum

// 	hasScalar := lhs.Kind() == compute.KindScalar || rhs.Kind() == compute.KindScalar
// 	if hasScalar {
// 		expected = simpleScalarArrayCompare[T](n.mem, op, lhs, rhs)
// 	} else {
// 		expected = simpleArrArrCompare[T](n.mem, op, lhs, rhs)
// 	}

// 	defer expected.Release()
// 	n.CompareSuite.validateCompareDatum(op, lhs, rhs, expected)
// }

func (n *NumericCompareSuite[T]) TestSimpleCompareArrayScalar() {
	dt := arrow.GetDataType[T]()
	one := compute.NewDatum(scalar.MakeScalar(T(1)))

	n.Run(dt.String(), func() {
		op := kernels.CmpEQ
		n.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
		n.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
		n.validateCompareArrScalar(op, dt, `[0, 0, 1, 1, 2, 2]`, one,
			`[false, false, true, true, false, false]`)
		n.validateCompareArrScalar(op, dt, `[0, 1, 2, 3, 4, 5]`, one,
			`[false, true, false, false, false, false]`)
		n.validateCompareArrScalar(op, dt, `[5, 4, 3, 2, 1, 0]`, one,
			`[false, false, false, false, true, false]`)
		n.validateCompareArrScalar(op, dt, `[null, 0, 1, 1]`, one,
			`[null, false, true, true]`)

		op = kernels.CmpNE
		n.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
		n.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
		n.validateCompareArrScalar(op, dt, `[0, 0, 1, 1, 2, 2]`, one,
			`[true, true, false, false, true, true]`)
		n.validateCompareArrScalar(op, dt, `[0, 1, 2, 3, 4, 5]`, one,
			`[true, false, true, true, true, true]`)
		n.validateCompareArrScalar(op, dt, `[5, 4, 3, 2, 1, 0]`, one,
			`[true, true, true, true, false, true]`)
		n.validateCompareArrScalar(op, dt, `[null, 0, 1, 1]`, one,
			`[null, true, false, false]`)

		op = kernels.CmpGT
		n.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
		n.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
		n.validateCompareArrScalar(op, dt, `[0, 0, 1, 1, 2, 2]`, one,
			`[false, false, false, false, true, true]`)
		n.validateCompareArrScalar(op, dt, `[0, 1, 2, 3, 4, 5]`, one,
			`[false, false, true, true, true, true]`)
		n.validateCompareArrScalar(op, dt, `[4, 5, 6, 7, 8, 9]`, one,
			`[true, true, true, true, true, true]`)
		n.validateCompareArrScalar(op, dt, `[null, 0, 1, 1]`, one,
			`[null, false, false, false]`)

		op = kernels.CmpGE
		n.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
		n.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
		n.validateCompareArrScalar(op, dt, `[0, 0, 1, 1, 2, 2]`, one,
			`[false, false, true, true, true, true]`)
		n.validateCompareArrScalar(op, dt, `[0, 1, 2, 3, 4, 5]`, one,
			`[false, true, true, true, true, true]`)
		n.validateCompareArrScalar(op, dt, `[4, 5, 6, 7, 8, 9]`, one,
			`[true, true, true, true, true, true]`)
		n.validateCompareArrScalar(op, dt, `[null, 0, 1, 1]`, one,
			`[null, false, true, true]`)

		op = kernels.CmpLT
		n.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
		n.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
		n.validateCompareArrScalar(op, dt, `[0, 0, 1, 1, 2, 2]`, one,
			`[true, true, false, false, false, false]`)
		n.validateCompareArrScalar(op, dt, `[0, 1, 2, 3, 4, 5]`, one,
			`[true, false, false, false, false, false]`)
		n.validateCompareArrScalar(op, dt, `[4, 5, 6, 7, 8, 9]`, one,
			`[false, false, false, false, false, false]`)
		n.validateCompareArrScalar(op, dt, `[null, 0, 1, 1]`, one,
			`[null, true, false, false]`)

		op = kernels.CmpLE
		n.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
		n.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
		n.validateCompareArrScalar(op, dt, `[0, 0, 1, 1, 2, 2]`, one,
			`[true, true, true, true, false, false]`)
		n.validateCompareArrScalar(op, dt, `[0, 1, 2, 3, 4, 5]`, one,
			`[true, true, false, false, false, false]`)
		n.validateCompareArrScalar(op, dt, `[4, 5, 6, 7, 8, 9]`, one,
			`[false, false, false, false, false, false]`)
		n.validateCompareArrScalar(op, dt, `[null, 0, 1, 1]`, one,
			`[null, true, true, true]`)
	})
}

func (n *NumericCompareSuite[T]) TestSimpleCompareScalarArray() {
	dt := arrow.GetDataType[T]()
	one := compute.NewDatum(scalar.MakeScalar(T(1)))

	n.Run(dt.String(), func() {
		op := kernels.CmpEQ
		n.validateCompareScalarArr(op, dt, one, `[]`, `[]`)
		n.validateCompareScalarArr(op, dt, one, `[null]`, `[null]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 0, 1, 1, 2, 2]`,
			`[false, false, true, true, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 1, 2, 3, 4, 5]`,
			`[false, true, false, false, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[5, 4, 3, 2, 1, 0]`,
			`[false, false, false, false, true, false]`)
		n.validateCompareScalarArr(op, dt, one, `[null, 0, 1, 1]`,
			`[null, false, true, true]`)

		op = kernels.CmpNE
		n.validateCompareScalarArr(op, dt, one, `[]`, `[]`)
		n.validateCompareScalarArr(op, dt, one, `[null]`, `[null]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 0, 1, 1, 2, 2]`,
			`[true, true, false, false, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 1, 2, 3, 4, 5]`,
			`[true, false, true, true, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[5, 4, 3, 2, 1, 0]`,
			`[true, true, true, true, false, true]`)
		n.validateCompareScalarArr(op, dt, one, `[null, 0, 1, 1]`,
			`[null, true, false, false]`)

		op = kernels.CmpGT
		n.validateCompareScalarArr(op, dt, one, `[]`, `[]`)
		n.validateCompareScalarArr(op, dt, one, `[null]`, `[null]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 0, 1, 1, 2, 2]`,
			`[true, true, false, false, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 1, 2, 3, 4, 5]`,
			`[true, false, false, false, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[4, 5, 6, 7, 8, 9]`,
			`[false, false, false, false, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[null, 0, 1, 1]`,
			`[null, true, false, false]`)

		op = kernels.CmpGE
		n.validateCompareScalarArr(op, dt, one, `[]`, `[]`)
		n.validateCompareScalarArr(op, dt, one, `[null]`, `[null]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 0, 1, 1, 2, 2]`,
			`[true, true, true, true, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 1, 2, 3, 4, 5]`,
			`[true, true, false, false, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[4, 5, 6, 7, 8, 9]`,
			`[false, false, false, false, false, false]`)
		n.validateCompareScalarArr(op, dt, one, `[null, 0, 1, 1]`,
			`[null, true, true, true]`)

		op = kernels.CmpLT
		n.validateCompareScalarArr(op, dt, one, `[]`, `[]`)
		n.validateCompareScalarArr(op, dt, one, `[null]`, `[null]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 0, 1, 1, 2, 2]`,
			`[false, false, false, false, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 1, 2, 3, 4, 5]`,
			`[false, false, true, true, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[4, 5, 6, 7, 8, 9]`,
			`[true, true, true, true, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[null, 0, 1, 1]`,
			`[null, false, false, false]`)

		op = kernels.CmpLE
		n.validateCompareScalarArr(op, dt, one, `[]`, `[]`)
		n.validateCompareScalarArr(op, dt, one, `[null]`, `[null]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 0, 1, 1, 2, 2]`,
			`[false, false, true, true, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[0, 1, 2, 3, 4, 5]`,
			`[false, true, true, true, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[4, 5, 6, 7, 8, 9]`,
			`[true, true, true, true, true, true]`)
		n.validateCompareScalarArr(op, dt, one, `[null, 0, 1, 1]`,
			`[null, false, true, true]`)
	})
}

func (n *NumericCompareSuite[T]) TestNullScalar() {
	dt := arrow.GetDataType[T]()
	null := compute.NewDatum(scalar.MakeNullScalar(dt))

	n.Run(dt.String(), func() {
		n.validateCompareArrScalar(kernels.CmpEQ, dt, `[]`, null, `[]`)
		n.validateCompareScalarArr(kernels.CmpEQ, dt, null, `[]`, `[]`)
		n.validateCompareArrScalar(kernels.CmpEQ, dt, `[null]`, null, `[null]`)
		n.validateCompareScalarArr(kernels.CmpEQ, dt, null, `[null]`, `[null]`)
		n.validateCompareScalarArr(kernels.CmpEQ, dt, null, `[1, 2, 3]`, `[null, null, null]`)
	})
}

func (n *NumericCompareSuite[T]) TestSimpleCompareArrArr() {
	dt := arrow.GetDataType[T]()

	n.Run(dt.String(), func() {
		n.validateCompare(kernels.CmpEQ, dt, `[]`, `[]`, `[]`)
		n.validateCompare(kernels.CmpEQ, dt, `[null]`, `[null]`, `[null]`)
		n.validateCompare(kernels.CmpEQ, dt, `[1]`, `[1]`, `[true]`)
		n.validateCompare(kernels.CmpEQ, dt, `[1]`, `[2]`, `[false]`)
		n.validateCompare(kernels.CmpEQ, dt, `[null]`, `[1]`, `[null]`)
		n.validateCompare(kernels.CmpEQ, dt, `[1]`, `[null]`, `[null]`)

		n.validateCompare(kernels.CmpLE, dt, `[1, 2, 3, 4, 5]`, `[2, 3, 4, 5, 6]`, `[true, true, true, true, true]`)
	})
}

type CompareTimestampSuite struct {
	CompareSuite
}

func (c *CompareTimestampSuite) TestBasics() {
	var (
		example1JSON = `["1970-01-01", "2000-02-29", "1900-02-28"]`
		example2JSON = `["1970-01-02", "2000-02-01", "1900-02-28"]`
		zoned1JSON   = `["1970-01-01T00:00:00Z", "2000-02-29T00:00:00Z", "1900-02-28T00:00:00Z"]`
		zoned2JSON   = `["1970-01-02T00:00:00Z", "2000-02-01T00:00:00Z", "1900-02-28T00:00:00Z"]`
	)

	checkCase := func(dt arrow.DataType, op kernels.CompareOperator, expected string) {
		input1, input2 := example1JSON, example2JSON
		if dt.(*arrow.TimestampType).TimeZone != "" {
			input1, input2 = zoned1JSON, zoned2JSON
		}
		c.validateCompare(op, dt, input1, input2, expected)
	}

	seconds := arrow.FixedWidthTypes.Timestamp_s
	millis := arrow.FixedWidthTypes.Timestamp_ms
	micro := arrow.FixedWidthTypes.Timestamp_us
	nano := arrow.FixedWidthTypes.Timestamp_ns

	checkCase(seconds, kernels.CmpEQ, `[false, false, true]`)
	checkCase(millis, kernels.CmpEQ, `[false, false, true]`)
	checkCase(micro, kernels.CmpEQ, `[false, false, true]`)
	checkCase(nano, kernels.CmpEQ, `[false, false, true]`)

	checkCase(seconds, kernels.CmpNE, `[true, true, false]`)
	checkCase(millis, kernels.CmpNE, `[true, true, false]`)
	checkCase(micro, kernels.CmpNE, `[true, true, false]`)
	checkCase(nano, kernels.CmpNE, `[true, true, false]`)

	checkCase(seconds, kernels.CmpLT, `[true, false, false]`)
	checkCase(seconds, kernels.CmpLE, `[true, false, true]`)
	checkCase(seconds, kernels.CmpGT, `[false, true, false]`)
	checkCase(seconds, kernels.CmpGE, `[false, true, true]`)

	secondsUTC := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "utc"}
	checkCase(secondsUTC, kernels.CmpEQ, `[false, false, true]`)
}

func (c *CompareTimestampSuite) TestDiffParams() {
	cases := []struct {
		fn  string
		exp string
	}{
		{"equal", `[false, false, true]`},
		{"not_equal", `[true, true, false]`},
		{"less", `[true, false, false]`},
		{"less_equal", `[true, false, true]`},
		{"greater", `[false, true, false]`},
		{"greater_equal", `[false, true, true]`},
	}

	const (
		lhsJSON      = `["1970-01-01", "2000-02-29", "1900-02-28"]`
		rhsJSON      = `["1970-01-02", "2000-02-01", "1900-02-28"]`
		zonedLHSJSON = `["1970-01-01T00:00:00Z", "2000-02-29T00:00:00Z", "1900-02-28T00:00:00Z"]`
		zonedRHSJSON = `["1970-01-02T00:00:00Z", "2000-02-01T00:00:00Z", "1900-02-28T00:00:00Z"]`
	)

	for _, op := range cases {
		c.Run(op.fn, func() {
			exp := c.getArr(arrow.FixedWidthTypes.Boolean, op.exp)
			defer exp.Release()

			expected := &compute.ArrayDatum{Value: exp.Data()}
			c.Run("diff units", func() {
				lhs := c.getArr(&arrow.TimestampType{Unit: arrow.Second}, lhsJSON)
				defer lhs.Release()
				rhs := c.getArr(&arrow.TimestampType{Unit: arrow.Millisecond}, rhsJSON)
				defer rhs.Release()

				checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: lhs.Data()}, &compute.ArrayDatum{Value: rhs.Data()}, expected, nil)
			})
			c.Run("diff time zones", func() {
				lhs := c.getArr(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/New_York"}, zonedLHSJSON)
				defer lhs.Release()
				rhs := c.getArr(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/Phoenix"}, zonedRHSJSON)
				defer rhs.Release()

				checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: lhs.Data()}, &compute.ArrayDatum{Value: rhs.Data()}, expected, nil)
			})
			c.Run("diff time zones and units", func() {
				cases := []struct {
					lhsZone string
					rhsZone string
				}{
					{lhsZone: "America/New_York", rhsZone: "America/Phoenix"},
					{lhsZone: "+02:00", rhsZone: "+02:00"},
				}
				for _, tc := range cases {
					lhs := c.getArr(&arrow.TimestampType{Unit: arrow.Second, TimeZone: tc.lhsZone}, zonedLHSJSON)
					rhs := c.getArr(&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: tc.rhsZone}, zonedRHSJSON)

					checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: lhs.Data()}, &compute.ArrayDatum{Value: rhs.Data()}, expected, nil)
					lhs.Release()
					rhs.Release()
				}
			})
			c.Run("native to zoned", func() {
				lhs := c.getArr(&arrow.TimestampType{Unit: arrow.Second}, lhsJSON)
				defer lhs.Release()
				rhs := c.getArr(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/Phoenix"}, zonedRHSJSON)
				defer rhs.Release()

				_, err := compute.CallFunction(c.ctx, op.fn, nil, &compute.ArrayDatum{Value: lhs.Data()}, &compute.ArrayDatum{Value: rhs.Data()})
				c.ErrorIs(err, arrow.ErrInvalid)
				c.ErrorContains(err, "cannot compare timestamp with timezone to timestamp without timezone")

				lhs = c.getArr(&arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/New_York"}, zonedLHSJSON)
				defer lhs.Release()
				rhs = c.getArr(&arrow.TimestampType{Unit: arrow.Second}, rhsJSON)
				defer rhs.Release()

				_, err = compute.CallFunction(c.ctx, op.fn, nil, &compute.ArrayDatum{Value: lhs.Data()}, &compute.ArrayDatum{Value: rhs.Data()})
				c.ErrorIs(err, arrow.ErrInvalid)
				c.ErrorContains(err, "cannot compare timestamp with timezone to timestamp without timezone")
			})
			c.Run("native to zoned and diff units", func() {
				cases := []struct {
					lhsType  *arrow.TimestampType
					lhsValue string
					rhsType  *arrow.TimestampType
					rhsValue string
				}{
					{
						lhsType:  &arrow.TimestampType{Unit: arrow.Second},
						lhsValue: lhsJSON,
						rhsType:  &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"},
						rhsValue: zonedRHSJSON,
					},
					{
						lhsType:  &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"},
						lhsValue: zonedLHSJSON,
						rhsType:  &arrow.TimestampType{Unit: arrow.Millisecond},
						rhsValue: rhsJSON,
					},
				}
				for _, tc := range cases {
					lhs := c.getArr(tc.lhsType, tc.lhsValue)
					rhs := c.getArr(tc.rhsType, tc.rhsValue)
					_, err := compute.CallFunction(c.ctx, op.fn, nil, &compute.ArrayDatum{Value: lhs.Data()}, &compute.ArrayDatum{Value: rhs.Data()})
					lhs.Release()
					rhs.Release()

					c.ErrorIs(err, arrow.ErrInvalid)
					c.ErrorContains(err, "cannot compare timestamp with timezone to timestamp without timezone")
				}
			})
		})
	}
}

func (c *CompareTimestampSuite) TestScalarArray() {
	const (
		scalarStr      = "1970-01-02"
		scalarZonedStr = "1970-01-02T00:00:00Z"
		arrayJSON      = `["1970-01-02", "2000-02-01", null, "1900-02-28"]`
		arrayZonedJSON = `["1970-01-02T00:00:00Z", "2000-02-01T00:00:00Z", null, "1900-02-28T00:00:00Z"]`
	)

	checkArrCase := func(scType, arrayType arrow.DataType, op kernels.CompareOperator, expectedJSON, flipExpectedJSON string) {
		scalarValue := scalarStr
		arrayValue := arrayJSON
		if scType.(*arrow.TimestampType).TimeZone != "" {
			scalarValue = scalarZonedStr
		}
		if arrayType.(*arrow.TimestampType).TimeZone != "" {
			arrayValue = arrayZonedJSON
		}
		scalarSide, err := scalar.MakeScalarParam(scalarValue, scType)
		c.Require().NoError(err)
		arraySide := c.getArr(arrayType, arrayValue)
		defer arraySide.Release()

		expected := c.getArr(arrow.FixedWidthTypes.Boolean, expectedJSON)
		defer expected.Release()
		flipExpected := c.getArr(arrow.FixedWidthTypes.Boolean, flipExpectedJSON)
		defer flipExpected.Release()

		cases := []struct{ side1, side2, expected compute.Datum }{
			{compute.NewDatum(scalarSide), &compute.ArrayDatum{Value: arraySide.Data()}, &compute.ArrayDatum{Value: expected.Data()}},
			{&compute.ArrayDatum{Value: arraySide.Data()}, compute.NewDatum(scalarSide), &compute.ArrayDatum{Value: flipExpected.Data()}},
		}

		for _, arrCase := range cases {
			lhs, rhs := arrCase.side1, arrCase.side2
			if arrow.TypeEqual(scType, arrayType) {
				c.validateCompareDatum(op, lhs, rhs, arrCase.expected)
			} else {
				_, err := compute.CallFunction(c.ctx, op.String(), nil, lhs, rhs)
				c.ErrorIs(err, arrow.ErrInvalid)
				c.ErrorContains(err, "cannot compare timestamp with timezone to timestamp without timezone")
			}
		}
	}

	for _, unit := range arrow.TimeUnitValues {
		c.Run(unit.String(), func() {
			tests := []struct{ t0, t1 arrow.DataType }{
				{&arrow.TimestampType{Unit: unit}, &arrow.TimestampType{Unit: unit}},
				{&arrow.TimestampType{Unit: unit}, &arrow.TimestampType{Unit: unit, TimeZone: "utc"}},
				{&arrow.TimestampType{Unit: unit, TimeZone: "utc"}, &arrow.TimestampType{Unit: unit}},
				{&arrow.TimestampType{Unit: unit, TimeZone: "utc"}, &arrow.TimestampType{Unit: unit, TimeZone: "utc"}},
			}
			for _, tt := range tests {
				checkArrCase(tt.t0, tt.t1, kernels.CmpEQ, `[true, false, null, false]`, `[true, false, null, false]`)
				checkArrCase(tt.t0, tt.t1, kernels.CmpNE, `[false, true, null, true]`, `[false, true, null, true]`)
				checkArrCase(tt.t0, tt.t1, kernels.CmpLT, `[false, true, null, false]`, `[false, false, null, true]`)
				checkArrCase(tt.t0, tt.t1, kernels.CmpLE, `[true, true, null, false]`, `[true, false, null, true]`)
				checkArrCase(tt.t0, tt.t1, kernels.CmpGT, `[false, false, null, true]`, `[false, true, null, false]`)
				checkArrCase(tt.t0, tt.t1, kernels.CmpGE, `[true, false, null, true]`, `[true, true, null, false]`)
			}
		})
	}
}

type CompareDecimalSuite struct {
	CompareSuite
}

func (c *CompareDecimalSuite) TestArrayScalar() {
	cases := []struct{ fn, exp string }{
		{"equal", `[true, false, false, null]`},
		{"not_equal", `[false, true, true, null]`},
		{"less", `[false, false, true, null]`},
		{"less_equal", `[true, false, true, null]`},
		{"greater", `[false, true, false, null]`},
		{"greater_equal", `[true, true, false, null]`},
	}

	for _, id := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256} {
		c.Run(id.String(), func() {
			ty, _ := arrow.NewDecimalType(id, 3, 2)

			lhsArr := c.getArr(ty, `["1.23", "2.34", "-1.23", null]`)
			lhsFloatArr := c.getArr(arrow.PrimitiveTypes.Float64, `[1.23, 2.34, -1.23, null]`)
			lhsIntLikeArr := c.getArr(ty, `["1.00", "2.00", "-1.00", null]`)
			defer func() {
				lhsArr.Release()
				lhsFloatArr.Release()
				lhsIntLikeArr.Release()
			}()

			lhs := &compute.ArrayDatum{Value: lhsArr.Data()}
			lhsFloat := &compute.ArrayDatum{Value: lhsFloatArr.Data()}
			lhsIntLike := &compute.ArrayDatum{Value: lhsIntLikeArr.Data()}

			rhs, _ := scalar.MakeScalarParam("1.23", ty)
			rhsFloat := scalar.MakeScalar(float64(1.23))
			rhsInt := scalar.MakeScalar(int64(1))
			for _, tc := range cases {
				c.Run(tc.fn, func() {
					exp := c.getArr(arrow.FixedWidthTypes.Boolean, tc.exp)
					defer exp.Release()
					expected := &compute.ArrayDatum{Value: exp.Data()}

					checkScalarBinary(c.T(), tc.fn, lhs, compute.NewDatum(rhs), expected, nil)
					checkScalarBinary(c.T(), tc.fn, lhsFloat, compute.NewDatum(rhs), expected, nil)
					checkScalarBinary(c.T(), tc.fn, lhs, compute.NewDatum(rhsFloat), expected, nil)
					checkScalarBinary(c.T(), tc.fn, lhsIntLike, compute.NewDatum(rhsInt), expected, nil)
				})
			}
		})
	}
}

func (c *CompareDecimalSuite) TestScalarArray() {
	cases := []struct{ fn, exp string }{
		{"equal", `[true, false, false, null]`},
		{"not_equal", `[false, true, true, null]`},
		{"less", `[false, true, false, null]`},
		{"less_equal", `[true, true, false, null]`},
		{"greater", `[false, false, true, null]`},
		{"greater_equal", `[true, false, true, null]`},
	}

	for _, id := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256} {
		c.Run(id.String(), func() {
			ty, _ := arrow.NewDecimalType(id, 3, 2)

			rhsArr := c.getArr(ty, `["1.23", "2.34", "-1.23", null]`)
			rhsFloatArr := c.getArr(arrow.PrimitiveTypes.Float64, `[1.23, 2.34, -1.23, null]`)
			rhsIntLikeArr := c.getArr(ty, `["1.00", "2.00", "-1.00", null]`)
			defer func() {
				rhsArr.Release()
				rhsFloatArr.Release()
				rhsIntLikeArr.Release()
			}()

			rhs := &compute.ArrayDatum{Value: rhsArr.Data()}
			rhsFloat := &compute.ArrayDatum{Value: rhsFloatArr.Data()}
			rhsIntLike := &compute.ArrayDatum{Value: rhsIntLikeArr.Data()}

			lhs, _ := scalar.MakeScalarParam("1.23", ty)
			lhsFloat := scalar.MakeScalar(float64(1.23))
			lhsInt := scalar.MakeScalar(int64(1))
			for _, tc := range cases {
				c.Run(tc.fn, func() {
					exp := c.getArr(arrow.FixedWidthTypes.Boolean, tc.exp)
					defer exp.Release()
					expected := &compute.ArrayDatum{Value: exp.Data()}

					checkScalarBinary(c.T(), tc.fn, compute.NewDatum(lhs), rhs, expected, nil)
					checkScalarBinary(c.T(), tc.fn, compute.NewDatum(lhs), rhsFloat, expected, nil)
					checkScalarBinary(c.T(), tc.fn, compute.NewDatum(lhsFloat), rhs, expected, nil)
					checkScalarBinary(c.T(), tc.fn, compute.NewDatum(lhsInt), rhsIntLike, expected, nil)
				})
			}
		})
	}
}

func (c *CompareDecimalSuite) TestArrayArray() {
	cases := []struct{ fn, exp string }{
		{"equal", `[true, false, false, true, false, false, null, null]`},
		{"not_equal", `[false, true, true, false, true, true, null, null]`},
		{"less", `[false, true, false, false, true, false, null, null]`},
		{"less_equal", `[true, true, false, true, true, false, null, null]`},
		{"greater", `[false, false, true, false, false, true, null, null]`},
		{"greater_equal", `[true, false, true, true, false, true, null, null]`},
	}

	for _, id := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256} {
		c.Run(id.String(), func() {
			ty, _ := arrow.NewDecimalType(id, 3, 2)

			lhsArr := c.getArr(ty, `["1.23", "1.23", "2.34", "-1.23", "-1.23", "1.23", "1.23", null]`)
			lhsFloatArr := c.getArr(arrow.PrimitiveTypes.Float64, `[1.23, 1.23, 2.34, -1.23, -1.23, 1.23, 1.23, null]`)
			lhsIntLikeArr := c.getArr(ty, `["1.00", "1.00", "2.00", "-1.00", "-1.00", "1.00", "1.00", null]`)
			defer func() {
				lhsArr.Release()
				lhsFloatArr.Release()
				lhsIntLikeArr.Release()
			}()

			lhs := &compute.ArrayDatum{Value: lhsArr.Data()}
			lhsFloat := &compute.ArrayDatum{Value: lhsFloatArr.Data()}
			lhsIntLike := &compute.ArrayDatum{Value: lhsIntLikeArr.Data()}

			rhsArr := c.getArr(ty, `["1.23", "2.34", "1.23", "-1.23", "1.23", "-1.23", null, "1.23"]`)
			rhsFloatArr := c.getArr(arrow.PrimitiveTypes.Float64, `[1.23, 2.34, 1.23, -1.23, 1.23, -1.23, null, 1.23]`)
			rhsIntArr := c.getArr(arrow.PrimitiveTypes.Int64, `[1, 2, 1, -1, 1, -1, null, 1]`)
			defer func() {
				rhsArr.Release()
				rhsFloatArr.Release()
				rhsIntArr.Release()
			}()

			rhs := &compute.ArrayDatum{Value: rhsArr.Data()}
			rhsFloat := &compute.ArrayDatum{Value: rhsFloatArr.Data()}
			rhsInt := &compute.ArrayDatum{Value: rhsIntArr.Data()}

			empty := c.getArr(ty, `[]`)
			emptyExp := c.getArr(arrow.FixedWidthTypes.Boolean, `[]`)
			null := c.getArr(ty, `[null]`)
			nullExp := c.getArr(arrow.FixedWidthTypes.Boolean, `[null]`)
			defer func() {
				empty.Release()
				emptyExp.Release()
				null.Release()
				nullExp.Release()
			}()

			for _, tc := range cases {
				c.Run(tc.fn, func() {
					exp := c.getArr(arrow.FixedWidthTypes.Boolean, tc.exp)
					defer exp.Release()
					expected := &compute.ArrayDatum{Value: exp.Data()}

					checkScalarBinary(c.T(), tc.fn, &compute.ArrayDatum{Value: empty.Data()},
						&compute.ArrayDatum{Value: empty.Data()}, &compute.ArrayDatum{Value: emptyExp.Data()}, nil)
					checkScalarBinary(c.T(), tc.fn, &compute.ArrayDatum{Value: null.Data()},
						&compute.ArrayDatum{Value: null.Data()}, &compute.ArrayDatum{Value: nullExp.Data()}, nil)
					checkScalarBinary(c.T(), tc.fn, lhs, rhs, expected, nil)
					checkScalarBinary(c.T(), tc.fn, lhsFloat, rhs, expected, nil)
					checkScalarBinary(c.T(), tc.fn, lhs, rhsFloat, expected, nil)
					checkScalarBinary(c.T(), tc.fn, lhsIntLike, rhsInt, expected, nil)
				})
			}
		})
	}
}

func (c *CompareDecimalSuite) TestDiffParams() {
	cases := []struct{ fn, exp string }{
		{"equal", `[true, false, false, true, false, false]`},
		{"not_equal", `[false, true, true, false, true, true]`},
		{"less", `[false, true, false, false, true, false]`},
		{"less_equal", `[true, true, false, true, true, false]`},
		{"greater", `[false, false, true, false, false, true]`},
		{"greater_equal", `[true, false, true, true, false, true]`},
	}

	for _, id := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256} {
		c.Run(id.String(), func() {
			ty1, _ := arrow.NewDecimalType(id, 3, 2)
			ty2, _ := arrow.NewDecimalType(id, 4, 3)

			lhsArr := c.getArr(ty1, `["1.23", "1.23", "2.34", "-1.23", "-1.23", "1.23"]`)
			rhsArr := c.getArr(ty2, `["1.230", "2.340", "1.230", "-1.230", "1.230", "-1.230"]`)
			defer func() {
				lhsArr.Release()
				rhsArr.Release()
			}()

			lhs := &compute.ArrayDatum{Value: lhsArr.Data()}
			rhs := &compute.ArrayDatum{Value: rhsArr.Data()}

			for _, tc := range cases {
				c.Run(tc.fn, func() {
					exp := c.getArr(arrow.FixedWidthTypes.Boolean, tc.exp)
					defer exp.Release()
					expected := &compute.ArrayDatum{Value: exp.Data()}

					checkScalarBinary(c.T(), tc.fn, lhs, rhs, expected, nil)
				})
			}
		})
	}
}

func (c *CompareDecimalSuite) TestNarrowDecimalSIMD() {
	const (
		n      = 131 // exercises multiple SIMD vector groups plus an unaligned tail
		offset = 3   // exercises non-zero slice offsets
		total  = n + offset
		scVal  = int64(-42)
	)

	ops := []struct {
		fn  string
		cmp func(a, b int64) bool
	}{
		{"equal", func(a, b int64) bool { return a == b }},
		{"not_equal", func(a, b int64) bool { return a != b }},
		{"less", func(a, b int64) bool { return a < b }},
		{"less_equal", func(a, b int64) bool { return a <= b }},
		{"greater", func(a, b int64) bool { return a > b }},
		{"greater_equal", func(a, b int64) bool { return a >= b }},
	}

	buildBool := func(vals []int64, valid []bool, other func(i int) (int64, bool), cmp func(a, b int64) bool) arrow.Array {
		b := array.NewBooleanBuilder(c.mem)
		defer b.Release()
		for i := range vals {
			ov, ovalid := other(i)
			if !valid[i] || !ovalid {
				b.AppendNull()
			} else {
				b.Append(cmp(vals[i], ov))
			}
		}
		return b.NewArray()
	}

	for _, id := range []arrow.Type{arrow.DECIMAL32, arrow.DECIMAL64} {
		c.Run(id.String(), func() {
			var (
				dt             arrow.DecimalType
				minVal, maxVal int64
				sc             scalar.Scalar
			)
			if id == arrow.DECIMAL32 {
				dt = &arrow.Decimal32Type{Precision: 9, Scale: 2}
				minVal, maxVal = -999999999, 999999999
				sc = scalar.NewDecimal32Scalar(decimal.Decimal32(scVal), dt)
			} else {
				dt = &arrow.Decimal64Type{Precision: 18, Scale: 4}
				minVal, maxVal = -999999999999999999, 999999999999999999
				sc = scalar.NewDecimal64Scalar(decimal.Decimal64(scVal), dt)
			}

			buildDec := func(vals []int64, valid []bool) arrow.Array {
				if id == arrow.DECIMAL32 {
					b := array.NewDecimal32Builder(c.mem, dt.(*arrow.Decimal32Type))
					defer b.Release()
					for i, v := range vals {
						if !valid[i] {
							b.AppendNull()
						} else {
							b.Append(decimal.Decimal32(v))
						}
					}
					return b.NewArray()
				}
				b := array.NewDecimal64Builder(c.mem, dt.(*arrow.Decimal64Type))
				defer b.Release()
				for i, v := range vals {
					if !valid[i] {
						b.AppendNull()
					} else {
						b.Append(decimal.Decimal64(v))
					}
				}
				return b.NewArray()
			}

			lVals, rVals := make([]int64, total), make([]int64, total)
			lValid, rValid := make([]bool, total), make([]bool, total)
			for i := 0; i < total; i++ {
				lValid[i] = i%11 != 0
				rValid[i] = i%13 != 0
				switch i % 5 {
				case 0:
					lVals[i], rVals[i] = minVal, maxVal
				case 1:
					lVals[i], rVals[i] = maxVal, minVal
				case 2:
					lVals[i], rVals[i] = scVal, scVal
				case 3:
					lVals[i], rVals[i] = int64(-i), int64(i)
				default:
					lVals[i], rVals[i] = int64(i-50), scVal
				}
			}

			lFull, rFull := buildDec(lVals, lValid), buildDec(rVals, rValid)
			lArr := array.NewSlice(lFull, offset, total)
			rArr := array.NewSlice(rFull, offset, total)
			lFull.Release()
			rFull.Release()
			defer lArr.Release()
			defer rArr.Release()

			lDatum := &compute.ArrayDatum{Value: lArr.Data()}
			rDatum := &compute.ArrayDatum{Value: rArr.Data()}
			scDatum := compute.NewDatum(sc)
			lv, rv := lVals[offset:], rVals[offset:]
			lval, rval := lValid[offset:], rValid[offset:]

			for _, op := range ops {
				expAA := buildBool(lv, lval, func(i int) (int64, bool) { return rv[i], rval[i] }, op.cmp)
				checkScalarBinary(c.T(), op.fn, lDatum, rDatum, &compute.ArrayDatum{Value: expAA.Data()}, nil)
				expAA.Release()

				expAS := buildBool(lv, lval, func(int) (int64, bool) { return scVal, true }, op.cmp)
				checkScalarBinary(c.T(), op.fn, lDatum, scDatum, &compute.ArrayDatum{Value: expAS.Data()}, nil)
				expAS.Release()

				expSA := buildBool(rv, rval, func(int) (int64, bool) { return scVal, true }, func(a, b int64) bool { return op.cmp(b, a) })
				checkScalarBinary(c.T(), op.fn, scDatum, rDatum, &compute.ArrayDatum{Value: expSA.Data()}, nil)
				expSA.Release()
			}
		})
	}
}

type CompareFixedSizeBinary struct {
	CompareSuite
}

type fsbCompareCase struct {
	lhsType, rhsType arrow.DataType
	lhs, rhs         string
	// index into cases[...].exp
	resultIdx int
}

func (c *CompareFixedSizeBinary) TestArrayScalar() {
	ty1 := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	ty2 := &arrow.FixedSizeBinaryType{ByteWidth: 1}

	cases := []struct {
		fn  string
		exp []string
	}{
		{"equal", []string{
			`[false, true, false, null]`,
			`[false, false, false, null]`,
			`[false, false, false, null]`}},
		{"not_equal", []string{
			`[true, false, true, null]`,
			`[true, true, true, null]`,
			`[true, true, true, null]`}},
		{"less", []string{
			`[true, false, false, null]`,
			`[true, true, true, null]`,
			`[true, false, false, null]`}},
		{"less_equal", []string{
			`[true, true, false, null]`,
			`[true, true, true, null]`,
			`[true, false, false, null]`}},
		{"greater", []string{
			`[false, false, true, null]`,
			`[false, false, false, null]`,
			`[false, true, true, null]`}},
		{"greater_equal", []string{
			`[false, true, true, null]`,
			`[false, false, false, null]`,
			`[false, true, true, null]`}},
	}

	// base64 encoding
	const (
		valAba = `YWJh`
		valAbc = `YWJj`
		valAbd = `YWJk`
		valA   = `YQ==`
		valB   = `Yg==`
		valC   = `Yw==`
	)

	const (
		lhs1bin = `["` + valAba + `","` + valAbc + `","` + valAbd + `", null]`
		lhs1    = `["aba", "abc", "abd", null]`
		rhs1    = "abc"
		lhs2bin = `["` + valA + `","` + valB + `","` + valC + `", null]`
		rhs2    = "b"
	)

	types := []fsbCompareCase{
		{ty1, ty1, lhs1bin, rhs1, 0},
		{ty2, ty2, lhs2bin, rhs2, 0},
		{ty1, ty2, lhs1bin, rhs2, 1},
		{ty2, ty1, lhs2bin, rhs1, 2},
		{ty1, arrow.BinaryTypes.Binary, lhs1bin, rhs1, 0},
		{arrow.BinaryTypes.Binary, ty1, lhs1bin, rhs1, 0},
		{ty1, arrow.BinaryTypes.LargeBinary, lhs1bin, rhs1, 0},
		{arrow.BinaryTypes.LargeBinary, ty1, lhs1bin, rhs1, 0},
		{ty1, arrow.BinaryTypes.String, lhs1bin, rhs1, 0},
		{arrow.BinaryTypes.String, ty1, lhs1, rhs1, 0},
		{ty1, arrow.BinaryTypes.LargeString, lhs1bin, rhs1, 0},
		{arrow.BinaryTypes.LargeString, ty1, lhs1, rhs1, 0},
	}

	expNull := c.getArr(arrow.FixedWidthTypes.Boolean, `[null]`)
	defer expNull.Release()

	for _, op := range cases {
		c.Run(op.fn, func() {
			for _, tc := range types {
				lhs := c.getArr(tc.lhsType, tc.lhs)
				defer lhs.Release()
				rhs, _ := scalar.MakeScalarParam(tc.rhs, tc.rhsType)
				exp := c.getArr(arrow.FixedWidthTypes.Boolean, op.exp[tc.resultIdx])
				defer exp.Release()

				expected := &compute.ArrayDatum{Value: exp.Data()}

				null := c.getArr(tc.lhsType, `[null]`)
				defer null.Release()
				scNull := scalar.MakeNullScalar(tc.rhsType)

				checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: null.Data()}, compute.NewDatum(scNull),
					&compute.ArrayDatum{Value: expNull.Data()}, nil)
				checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: lhs.Data()},
					compute.NewDatum(rhs), expected, nil)
			}
		})
	}
}

func (c *CompareFixedSizeBinary) TestScalarArray() {
	ty1 := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	ty2 := &arrow.FixedSizeBinaryType{ByteWidth: 1}

	cases := []struct {
		fn  string
		exp []string
	}{
		{"equal", []string{
			`[false, true, false, null]`,
			`[false, false, false, null]`,
			`[false, false, false, null]`}},
		{"not_equal", []string{
			`[true, false, true, null]`,
			`[true, true, true, null]`,
			`[true, true, true, null]`}},
		{"less", []string{
			`[false, false, true, null]`,
			`[false, true, true, null]`,
			`[false, false, false, null]`}},
		{"less_equal", []string{
			`[false, true, true, null]`,
			`[false, true, true, null]`,
			`[false, false, false, null]`}},
		{"greater", []string{
			`[true, false, false, null]`,
			`[true, false, false, null]`,
			`[true, true, true, null]`}},
		{"greater_equal", []string{
			`[true, true, false, null]`,
			`[true, false, false, null]`,
			`[true, true, true, null]`}},
	}

	// base64 encoding
	const (
		valAba = `YWJh`
		valAbc = `YWJj`
		valAbd = `YWJk`
		valA   = `YQ==`
		valB   = `Yg==`
		valC   = `Yw==`
	)

	const (
		lhs1    = "abc"
		rhs1bin = `["` + valAba + `","` + valAbc + `","` + valAbd + `", null]`
		rhs1    = `["aba", "abc", "abd", null]`
		lhs2    = "b"
		rhs2bin = `["` + valA + `","` + valB + `","` + valC + `", null]`
		rhs2    = `["a", "b", "c", null]`
	)

	types := []fsbCompareCase{
		{ty1, ty1, lhs1, rhs1bin, 0},
		{ty2, ty2, lhs2, rhs2bin, 0},
		{ty1, ty2, lhs1, rhs2bin, 1},
		{ty2, ty1, lhs2, rhs1bin, 2},
		{ty1, arrow.BinaryTypes.Binary, lhs1, rhs1bin, 0},
		{arrow.BinaryTypes.Binary, ty1, lhs1, rhs1bin, 0},
		{ty1, arrow.BinaryTypes.LargeBinary, lhs1, rhs1bin, 0},
		{arrow.BinaryTypes.LargeBinary, ty1, lhs1, rhs1bin, 0},
		{ty1, arrow.BinaryTypes.String, lhs1, rhs1, 0},
		{arrow.BinaryTypes.String, ty1, lhs1, rhs1bin, 0},
		{ty1, arrow.BinaryTypes.LargeString, lhs1, rhs1, 0},
		{arrow.BinaryTypes.LargeString, ty1, lhs1, rhs1bin, 0},
	}

	expNull := c.getArr(arrow.FixedWidthTypes.Boolean, `[null]`)
	defer expNull.Release()

	for _, op := range cases {
		c.Run(op.fn, func() {
			for _, tc := range types {
				lhs, _ := scalar.MakeScalarParam(tc.lhs, tc.lhsType)
				rhs := c.getArr(tc.rhsType, tc.rhs)
				defer rhs.Release()
				exp := c.getArr(arrow.FixedWidthTypes.Boolean, op.exp[tc.resultIdx])
				defer exp.Release()

				expected := &compute.ArrayDatum{Value: exp.Data()}

				null := c.getArr(tc.rhsType, `[null]`)
				defer null.Release()
				scNull := scalar.MakeNullScalar(tc.lhsType)

				checkScalarBinary(c.T(), op.fn, compute.NewDatum(scNull), &compute.ArrayDatum{Value: null.Data()},
					&compute.ArrayDatum{Value: expNull.Data()}, nil)
				checkScalarBinary(c.T(), op.fn, compute.NewDatum(lhs),
					&compute.ArrayDatum{Value: rhs.Data()}, expected, nil)
			}
		})
	}
}

func (c *CompareFixedSizeBinary) TestArrayArray() {
	ty1 := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	ty2 := &arrow.FixedSizeBinaryType{ByteWidth: 1}

	cases := []struct {
		fn  string
		exp []string
	}{
		{"equal", []string{
			`[true, false, false, null, null]`,
			`[true, false, false, null, null]`,
			`[true, false, false, null, null]`,
			`[true, false, false, null, null]`,
			`[false, false, false, null, null]`,
			`[false, false, false, null, null]`}},
		{"not_equal", []string{
			`[false, true, true, null, null]`,
			`[false, true, true, null, null]`,
			`[false, true, true, null, null]`,
			`[false, true, true, null, null]`,
			`[true, true, true, null, null]`,
			`[true, true, true, null, null]`}},
		{"less", []string{
			`[false, true, false, null, null]`,
			`[false, false, true, null, null]`,
			`[false, true, false, null, null]`,
			`[false, false, true, null, null]`,
			`[false, true, true, null, null]`,
			`[true, true, false, null, null]`}},
		{"less_equal", []string{
			`[true, true, false, null, null]`,
			`[true, false, true, null, null]`,
			`[true, true, false, null, null]`,
			`[true, false, true, null, null]`,
			`[false, true, true, null, null]`,
			`[true, true, false, null, null]`}},
		{"greater", []string{
			`[false, false, true, null, null]`,
			`[false, true, false, null, null]`,
			`[false, false, true, null, null]`,
			`[false, true, false, null, null]`,
			`[true, false, false, null, null]`,
			`[false, false, true, null, null]`}},
		{"greater_equal", []string{
			`[true, false, true, null, null]`,
			`[true, true, false, null, null]`,
			`[true, false, true, null, null]`,
			`[true, true, false, null, null]`,
			`[true, false, false, null, null]`,
			`[false, false, true, null, null]`}},
	}

	// base64 encoding
	const (
		valAbc = `YWJj`
		valAbd = `YWJk`
		valA   = `YQ==`
		valC   = `Yw==`
		valD   = `ZA==`
	)

	const (
		lhs1bin = `["` + valAbc + `","` + valAbc + `","` + valAbd + `", null, "` + valAbc + `"]`
		rhs1bin = `["` + valAbc + `","` + valAbd + `","` + valAbc + `","` + valAbc + `", null]`
		lhs1    = `["abc", "abc", "abd", null, "abc"]`
		rhs1    = `["abc", "abd", "abc", "abc", null]`
		lhs2bin = `["` + valA + `","` + valA + `","` + valD + `", null, "` + valA + `"]`
		rhs2bin = `["` + valA + `","` + valD + `","` + valC + `","` + valA + `", null]`
	)

	types := []fsbCompareCase{
		{ty1, ty1, lhs1bin, rhs1bin, 0},
		{ty1, ty1, rhs1bin, lhs1bin, 1},
		{ty2, ty2, lhs2bin, rhs2bin, 2},
		{ty2, ty2, rhs2bin, lhs2bin, 3},
		{ty1, ty2, lhs1bin, rhs2bin, 4},
		{ty2, ty1, lhs2bin, rhs1bin, 5},
		{ty1, arrow.BinaryTypes.Binary, lhs1bin, rhs1bin, 0},
		{arrow.BinaryTypes.Binary, ty1, lhs1bin, rhs1bin, 0},
		{ty1, arrow.BinaryTypes.LargeBinary, lhs1bin, rhs1bin, 0},
		{arrow.BinaryTypes.LargeBinary, ty1, lhs1bin, rhs1bin, 0},
		{ty1, arrow.BinaryTypes.String, lhs1bin, rhs1, 0},
		{arrow.BinaryTypes.String, ty1, lhs1, rhs1bin, 0},
		{ty1, arrow.BinaryTypes.LargeString, lhs1bin, rhs1, 0},
		{arrow.BinaryTypes.LargeString, ty1, lhs1, rhs1bin, 0},
	}

	expEmpty := c.getArr(arrow.FixedWidthTypes.Boolean, `[]`)
	defer expEmpty.Release()
	expNull := c.getArr(arrow.FixedWidthTypes.Boolean, `[null]`)
	defer expNull.Release()

	for _, op := range cases {
		c.Run(op.fn, func() {
			for _, tc := range types {
				lhs := c.getArr(tc.lhsType, tc.lhs)
				defer lhs.Release()
				rhs := c.getArr(tc.rhsType, tc.rhs)
				defer rhs.Release()
				exp := c.getArr(arrow.FixedWidthTypes.Boolean, op.exp[tc.resultIdx])
				defer exp.Release()

				expected := &compute.ArrayDatum{Value: exp.Data()}

				lhsEmpty := c.getArr(tc.lhsType, `[]`)
				defer lhsEmpty.Release()
				rhsEmpty := c.getArr(tc.rhsType, `[]`)
				defer rhsEmpty.Release()
				lhsNull := c.getArr(tc.lhsType, `[null]`)
				defer lhsNull.Release()
				rhsNull := c.getArr(tc.rhsType, `[null]`)
				defer rhsNull.Release()

				checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: lhsEmpty.Data()}, &compute.ArrayDatum{Value: rhsEmpty.Data()},
					&compute.ArrayDatum{Value: expEmpty.Data()}, nil)
				checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: lhsNull.Data()}, &compute.ArrayDatum{Value: rhsNull.Data()},
					&compute.ArrayDatum{Value: expNull.Data()}, nil)
				checkScalarBinary(c.T(), op.fn, &compute.ArrayDatum{Value: lhs.Data()},
					&compute.ArrayDatum{Value: rhs.Data()}, expected, nil)
			}
		})
	}
}

// TestSlicedInput compares arrays that don't start at the beginning of their buffers,
// as slices and as the chunks matched up with an array of another chunk layout.
func (c *CompareFixedSizeBinary) TestSlicedInput() {
	ty := &arrow.FixedSizeBinaryType{ByteWidth: 3}
	fromJSON := func(dt arrow.DataType, str string) arrow.Array {
		arr, _, err := array.FromJSON(c.mem, dt, strings.NewReader(str))
		c.Require().NoError(err)
		return arr
	}

	// base64 for ["abd", "aba", "abc", "abd", null] and ["aba", "abd", "abd", "abc", "aba", "abc"]
	lhs := fromJSON(ty, `["YWJk", "YWJh", "YWJj", "YWJk", null]`)
	defer lhs.Release()
	rhs := fromJSON(ty, `["YWJh", "YWJk", "YWJk", "YWJj", "YWJh", "YWJj"]`)
	defer rhs.Release()

	// ["aba", "abc", "abd", null] and ["abd", "abc", "aba", "abc"]
	lhsSlice, rhsSlice := array.NewSlice(lhs, 1, 5), array.NewSlice(rhs, 2, 6)
	defer lhsSlice.Release()
	defer rhsSlice.Release()
	abc, err := scalar.MakeScalarParam([]byte("abc"), ty)
	c.Require().NoError(err)

	// [["aba"], ["abc", "abd", null]]
	chunk0, chunk1 := array.NewSlice(lhs, 1, 2), array.NewSlice(lhs, 2, 5)
	defer chunk0.Release()
	defer chunk1.Release()
	lhsChunked := arrow.NewChunked(ty, []arrow.Array{chunk0, chunk1})
	defer lhsChunked.Release()

	for _, tc := range []struct {
		op                           kernels.CompareOperator
		arrArr, arrScalar, scalarArr string
	}{
		{kernels.CmpEQ, `[false, true, false, null]`, `[false, true, false, null]`, `[false, true, false, true]`},
		{kernels.CmpNE, `[true, false, true, null]`, `[true, false, true, null]`, `[true, false, true, false]`},
		{kernels.CmpLT, `[true, false, false, null]`, `[true, false, false, null]`, `[true, false, false, false]`},
		{kernels.CmpLE, `[true, true, false, null]`, `[true, true, false, null]`, `[true, true, false, true]`},
		{kernels.CmpGT, `[false, false, true, null]`, `[false, false, true, null]`, `[false, false, true, false]`},
		{kernels.CmpGE, `[false, true, true, null]`, `[false, true, true, null]`, `[false, true, true, true]`},
	} {
		c.Run(tc.op.String(), func() {
			lhsDatum := compute.NewDatumWithoutOwning(lhsSlice)
			rhsDatum := compute.NewDatumWithoutOwning(rhsSlice)

			arrArr := fromJSON(arrow.FixedWidthTypes.Boolean, tc.arrArr)
			defer arrArr.Release()
			c.validateCompareDatum(tc.op, lhsDatum, rhsDatum, compute.NewDatumWithoutOwning(arrArr))

			arrScalar := fromJSON(arrow.FixedWidthTypes.Boolean, tc.arrScalar)
			defer arrScalar.Release()
			c.validateCompareDatum(tc.op, lhsDatum, compute.NewDatumWithoutOwning(abc), compute.NewDatumWithoutOwning(arrScalar))

			scalarArr := fromJSON(arrow.FixedWidthTypes.Boolean, tc.scalarArr)
			defer scalarArr.Release()
			c.validateCompareDatum(tc.op, compute.NewDatumWithoutOwning(abc), rhsDatum, compute.NewDatumWithoutOwning(scalarArr))

			chunked := arrow.NewChunked(arrow.FixedWidthTypes.Boolean, []arrow.Array{arrArr})
			defer chunked.Release()
			c.validateCompareDatum(tc.op, compute.NewDatumWithoutOwning(lhsChunked), rhsDatum, compute.NewDatumWithoutOwning(chunked))
		})
	}
}

type CompareStringSuite struct {
	CompareSuite
}

func (c *CompareStringSuite) TestSimpleCompareArrayScalar() {
	one := compute.NewDatum(scalar.MakeScalar("one"))

	dt := arrow.BinaryTypes.String

	op := kernels.CmpEQ
	c.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
	c.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
	c.validateCompareArrScalar(op, dt, `["zero", "zero", "one", "one", "two", "two"]`, one,
		`[false, false, true, true, false, false]`)
	c.validateCompareArrScalar(op, dt, `["zero", "one", "two", "three", "four", "five"]`, one,
		`[false, true, false, false, false, false]`)
	c.validateCompareArrScalar(op, dt, `["five", "four", "three", "two", "one", "zero"]`, one,
		`[false, false, false, false, true, false]`)
	c.validateCompareArrScalar(op, dt, `[null, "zero", "one", "one"]`, one, `[null, false, true, true]`)

	na := compute.NewDatum(scalar.MakeNullScalar(dt))
	c.validateCompareArrScalar(op, dt, `[null, "zero", "one", "one"]`, na, `[null, null, null, null]`)
	c.validateCompareScalarArr(op, dt, na, `[null, "zero", "one", "one"]`, `[null, null, null, null]`)

	op = kernels.CmpNE
	c.validateCompareArrScalar(op, dt, `[]`, one, `[]`)
	c.validateCompareArrScalar(op, dt, `[null]`, one, `[null]`)
	c.validateCompareArrScalar(op, dt, `["zero", "zero", "one", "one", "two", "two"]`, one,
		`[true, true, false, false, true, true]`)
	c.validateCompareArrScalar(op, dt, `["zero", "one", "two", "three", "four", "five"]`, one,
		`[true, false, true, true, true, true]`)
	c.validateCompareArrScalar(op, dt, `["five", "four", "three", "two", "one", "zero"]`, one,
		`[true, true, true, true, false, true]`)
	c.validateCompareArrScalar(op, dt, `[null, "zero", "one", "one"]`, one, `[null, true, false, false]`)
}

func (c *CompareStringSuite) validateCompareComputed(op kernels.CompareOperator, lhs, rhs compute.Datum) {
	var expected compute.Datum

	hasScalar := lhs.Kind() == compute.KindScalar || rhs.Kind() == compute.KindScalar
	if hasScalar {
		expected = simpleScalarArrayCompareString(c.mem, op, lhs, rhs)
	} else {
		expected = simpleArrArrCompare[string](c.mem, op, lhs, rhs)
	}

	defer expected.Release()
	c.validateCompareDatum(op, lhs, rhs, expected)
}

func (c *CompareStringSuite) TestRandomCompareArrayArray() {
	rng := gen.NewRandomArrayGenerator(0x5416447, c.mem)
	for i := 3; i < 5; i++ {
		c.Run(fmt.Sprintf("len=%d", 1<<i), func() {
			for _, nullProb := range []float64{0.0, 0.01, 0.1, 0.25, 0.5, 1.0} {
				c.Run(fmt.Sprintf("nullprob=%0.2f", nullProb), func() {
					for _, op := range []kernels.CompareOperator{kernels.CmpEQ, kernels.CmpNE} {
						c.Run(op.String(), func() {
							length := int64(1 << i)
							lhs := rng.String(length<<i, 0, 16, nullProb)
							defer lhs.Release()
							rhs := rng.String(length<<i, 0, 16, nullProb)
							defer rhs.Release()

							c.validateCompareComputed(op,
								&compute.ArrayDatum{Value: lhs.Data()},
								&compute.ArrayDatum{Value: rhs.Data()})
						})
					}
				})
			}
		})
	}
}

func TestComparisons(t *testing.T) {
	suite.Run(t, new(BooleanCompareSuite))
	suite.Run(t, new(NumericCompareSuite[int8]))
	suite.Run(t, new(NumericCompareSuite[int16]))
	suite.Run(t, new(NumericCompareSuite[int32]))
	suite.Run(t, new(NumericCompareSuite[int64]))
	suite.Run(t, new(NumericCompareSuite[uint8]))
	suite.Run(t, new(NumericCompareSuite[uint16]))
	suite.Run(t, new(NumericCompareSuite[uint32]))
	suite.Run(t, new(NumericCompareSuite[uint64]))
	suite.Run(t, new(NumericCompareSuite[float32]))
	suite.Run(t, new(NumericCompareSuite[float64]))
	suite.Run(t, new(CompareTimestampSuite))
	suite.Run(t, new(CompareDecimalSuite))
	suite.Run(t, new(CompareFixedSizeBinary))
	suite.Run(t, new(CompareStringSuite))
}

func TestCompareKernelsDispatchBest(t *testing.T) {
	tests := []struct {
		origLeft, origRight     arrow.DataType
		expectLeft, expectRight arrow.DataType
	}{
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},
		{arrow.PrimitiveTypes.Int32, arrow.Null, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},
		{arrow.Null, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},

		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64},

		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32},
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64},
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint64, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64},

		{arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint8},
		{arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Uint16},

		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float32},
		{arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float32},
		{arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64},

		{&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Float64}, arrow.PrimitiveTypes.Float64,
			arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64},
		{&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Float64}, arrow.PrimitiveTypes.Int16,
			arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64},

		{arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Date64, arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Timestamp_us},
		{arrow.FixedWidthTypes.Timestamp_ms, arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Timestamp_us},

		{arrow.BinaryTypes.String, arrow.BinaryTypes.Binary, arrow.BinaryTypes.Binary, arrow.BinaryTypes.Binary},
		{arrow.BinaryTypes.LargeString, arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.LargeBinary},
		{arrow.BinaryTypes.LargeString, &arrow.FixedSizeBinaryType{ByteWidth: 2}, arrow.BinaryTypes.LargeBinary, arrow.BinaryTypes.LargeBinary},
		{arrow.BinaryTypes.Binary, &arrow.FixedSizeBinaryType{ByteWidth: 2}, arrow.BinaryTypes.Binary, arrow.BinaryTypes.Binary},
		{&arrow.FixedSizeBinaryType{ByteWidth: 4}, &arrow.FixedSizeBinaryType{ByteWidth: 2},
			&arrow.FixedSizeBinaryType{ByteWidth: 4}, &arrow.FixedSizeBinaryType{ByteWidth: 2}},

		{&arrow.Decimal128Type{Precision: 3, Scale: 2}, &arrow.Decimal128Type{Precision: 6, Scale: 3},
			&arrow.Decimal128Type{Precision: 4, Scale: 3}, &arrow.Decimal128Type{Precision: 6, Scale: 3}},
		{&arrow.Decimal128Type{Precision: 3, Scale: 2}, &arrow.Decimal256Type{Precision: 3, Scale: 2},
			&arrow.Decimal256Type{Precision: 3, Scale: 2}, &arrow.Decimal256Type{Precision: 3, Scale: 2}},
		{&arrow.Decimal128Type{Precision: 3, Scale: 2}, arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64},
		{arrow.PrimitiveTypes.Float64, &arrow.Decimal128Type{Precision: 3, Scale: 2}, arrow.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64},
		{&arrow.Decimal128Type{Precision: 3, Scale: 2}, arrow.PrimitiveTypes.Int64,
			&arrow.Decimal128Type{Precision: 3, Scale: 2}, &arrow.Decimal128Type{Precision: 21, Scale: 2}},
		{arrow.PrimitiveTypes.Int64, &arrow.Decimal128Type{Precision: 3, Scale: 2},
			&arrow.Decimal128Type{Precision: 21, Scale: 2}, &arrow.Decimal128Type{Precision: 3, Scale: 2}},
		{extensions.NewUUIDType(), extensions.NewUUIDType(), &arrow.FixedSizeBinaryType{ByteWidth: 16}, &arrow.FixedSizeBinaryType{ByteWidth: 16}},
	}

	for _, name := range []string{"equal", "not_equal", "less", "less_equal", "greater", "greater_equal"} {
		t.Run(name, func(t *testing.T) {
			for _, tt := range tests {
				CheckDispatchBest(t, name, []arrow.DataType{tt.origLeft, tt.origRight},
					[]arrow.DataType{tt.expectLeft, tt.expectRight})
			}
		})
	}
}

func TestCompareGreaterWithImplicitCasts(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	getArr := func(ty arrow.DataType, str string) arrow.Array {
		arr, _, err := array.FromJSON(mem, ty, strings.NewReader(str))
		require.NoError(t, err)
		return arr
	}

	check := func(ty1 arrow.DataType, str1 string, ty2 arrow.DataType, str2 string, exp string) {
		arr1, arr2 := getArr(ty1, str1), getArr(ty2, str2)
		arrExp := getArr(arrow.FixedWidthTypes.Boolean, exp)

		checkScalarBinary(t, "greater", compute.NewDatumWithoutOwning(arr1),
			compute.NewDatumWithoutOwning(arr2),
			compute.NewDatumWithoutOwning(arrExp), nil)

		arr1.Release()
		arr2.Release()
		arrExp.Release()
	}

	tests := []struct {
		ty1, ty2   arrow.DataType
		str1, str2 string
		exp        string
	}{
		{arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Float64,
			`[0, 1, 2, null]`, `[0.5, 1.0, 1.5, 2.0]`, `[false, false, true, null]`},
		{arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint32,
			`[-16, 0, 16, null]`, `[3, 4, 5, 7]`, `[false, false, true, null]`},
		{arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint8,
			`[-16, 0, 16, null]`, `[255, 254, 1, 0]`, `[false, false, true, null]`},
		{&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int32},
			arrow.PrimitiveTypes.Uint32, `[0, 1, 2, null]`, `[3, 4, 5, 7]`, `[false, false, false, null]`},
		{&arrow.TimestampType{Unit: arrow.Second}, arrow.FixedWidthTypes.Date64,
			`["1970-01-01", "2000-02-29", "1900-02-28"]`, `[86400000, 0, 86400000]`,
			`[false, true, false]`},
		{&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int8},
			arrow.PrimitiveTypes.Uint32, `[3, -3, -28, null]`, `[3, 4, 5, 7]`,
			`[false, false, false, null]`},
	}

	for _, tt := range tests {
		check(tt.ty1, tt.str1, tt.ty2, tt.str2, tt.exp)
	}
}

func TestCompareGreaterWithImplicitCastUint64EdgeCase(t *testing.T) {
	// int64 is as wide as we can promote
	CheckDispatchBest(t, "greater",
		[]arrow.DataType{arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint64},
		[]arrow.DataType{arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64})

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	getArr := func(ty arrow.DataType, str string) arrow.Array {
		arr, _, err := array.FromJSON(mem, ty, strings.NewReader(str))
		require.NoError(t, err)
		return arr
	}

	// this works sometimes
	neg := getArr(arrow.PrimitiveTypes.Int8, `[-1]`)
	defer neg.Release()
	zero := getArr(arrow.PrimitiveTypes.Uint64, `[0]`)
	defer zero.Release()
	res := getArr(arrow.FixedWidthTypes.Boolean, `[false]`)
	defer res.Release()

	checkScalarBinary(t, "greater", compute.NewDatumWithoutOwning(neg),
		compute.NewDatumWithoutOwning(zero), compute.NewDatumWithoutOwning(res), nil)

	// ... but it can result in impossible implicit casts in the presence of uint64
	// since some uint64 values cannot be cast to int64
	neg = getArr(arrow.PrimitiveTypes.Int64, `[-1]`)
	defer neg.Release()
	big := getArr(arrow.PrimitiveTypes.Uint64, `[18446744073709551615]`)
	defer big.Release()

	_, err := compute.CallFunction(context.TODO(), "greater", nil, compute.NewDatumWithoutOwning(neg), compute.NewDatumWithoutOwning(big))
	assert.ErrorIs(t, err, arrow.ErrInvalid)
}

const benchSeed = 0x94378165

func benchArrayScalar(b *testing.B, sz int, nullprob float64, op string, dt arrow.DataType) {
	b.Run(dt.String(), func(b *testing.B) {
		rng := gen.NewRandomArrayGenerator(benchSeed, memory.DefaultAllocator)
		arr := rng.ArrayOf(dt, int64(sz), nullprob)
		defer arr.Release()
		s := rng.ArrayOf(dt, 1, 0)
		defer s.Release()
		sc, _ := scalar.GetScalar(s, 0)

		lhs := compute.NewDatumWithoutOwning(arr)
		rhs := compute.NewDatumWithoutOwning(sc)

		var nbytes int64
		switch dt.ID() {
		case arrow.STRING:
			nbytes = int64(len(arr.(*array.String).ValueBytes()) + sc.(*scalar.String).Value.Len())
		default:
			nbytes = int64(arr.Data().Buffers()[1].Len() + len(sc.(scalar.PrimitiveScalar).Data()))
		}
		ctx := context.Background()
		b.ResetTimer()
		b.SetBytes(nbytes)
		for n := 0; n < b.N; n++ {
			result, err := compute.CallFunction(ctx, op, nil, lhs, rhs)
			if err != nil {
				b.Fatal(err)
			}
			result.Release()
		}
	})
}

type ScalarValiditySuite struct {
	suite.Suite

	mem *memory.CheckedAllocator
	ctx context.Context
}

func (sv *ScalarValiditySuite) SetupTest() {
	sv.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	sv.ctx = compute.WithAllocator(context.TODO(), sv.mem)
}

func (sv *ScalarValiditySuite) TearDownTest() {
	sv.mem.AssertSize(sv.T(), 0)
}

func (sv *ScalarValiditySuite) getArr(dt arrow.DataType, str string) arrow.Array {
	arr, _, err := array.FromJSON(sv.mem, dt, strings.NewReader(str))
	sv.Require().NoError(err)
	return arr
}

func (sv *ScalarValiditySuite) checkScalarUnary(funcName string, input arrow.Array, expected arrow.Array) {
	defer input.Release()
	defer expected.Release()

	checkScalarUnary(sv.T(), funcName, compute.NewDatumWithoutOwning(input), compute.NewDatumWithoutOwning(expected), nil)
}

func (sv *ScalarValiditySuite) TestIsNull() {
	tests := []struct {
		in       string
		expected string
	}{
		{`[]`, `[]`},
		{`[1]`, `[false]`},
		{`[null]`, `[true]`},
		{`[null, 1, 0, null]`, `[true, false, false, true]`},
	}

	for _, typ := range numericTypes {
		for _, tt := range tests {
			sv.checkScalarUnary("is_null", sv.getArr(typ, tt.in),
				sv.getArr(arrow.FixedWidthTypes.Boolean, tt.expected))
		}
	}
}

func (sv *ScalarValiditySuite) TestNotNull() {
	tests := []struct {
		in       string
		expected string
	}{
		{`[]`, `[]`},
		{`[1]`, `[true]`},
		{`[null]`, `[false]`},
		{`[null, 1, 0, null]`, `[false, true, true, false]`},
	}

	for _, typ := range numericTypes {
		for _, tt := range tests {
			sv.checkScalarUnary("is_not_null", sv.getArr(typ, tt.in),
				sv.getArr(arrow.FixedWidthTypes.Boolean, tt.expected))
		}
	}
}

func (sv *ScalarValiditySuite) TestIsNullDictionaryScalar() {
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	input := &compute.ScalarDatum{Value: scalar.MakeNullScalar(dictType)}
	defer input.Release()

	out, err := compute.CallFunction(sv.ctx, "is_null", nil, input)
	sv.Require().NoError(err)
	defer out.Release()
	sv.Equal(scalar.NewBooleanScalar(true), out.(*compute.ScalarDatum).Value)
}

func (sv *ScalarValiditySuite) checkValiditySliced(input arrow.Array, isNull, isNotNull string) {
	for _, tt := range []struct{ fn, expected string }{
		{"is_null", isNull}, {"is_not_null", isNotNull},
	} {
		exp := sv.getArr(arrow.FixedWidthTypes.Boolean, tt.expected)
		res, err := compute.CallFunction(sv.ctx, tt.fn, nil, compute.NewDatumWithoutOwning(input))
		sv.Require().NoError(err)
		result := res.(*compute.ArrayDatum).MakeArray()
		res.Release()
		sv.Truef(array.Equal(exp, result), "%s(%s): expected %s, got %s", tt.fn, input, exp, result)
		exp.Release()
		result.Release()
	}
}

func (sv *ScalarValiditySuite) TestSlicedInput() {
	withNulls := sv.getArr(arrow.PrimitiveTypes.Int32, `[null, 1, null, 2, 3, 4, null, 5, 6, 7, null, null, 8]`)
	defer withNulls.Release()
	data := array.NewData(arrow.PrimitiveTypes.Int32, withNulls.Len(),
		[]*memory.Buffer{nil, withNulls.Data().Buffers()[1]}, nil, 0, 0)
	noValidity := array.MakeFromData(data)
	data.Release()
	defer noValidity.Release()

	tests := []struct {
		offset    int64
		isNull    string
		isNotNull string
	}{
		{0, `[true, false, true, false]`, `[false, true, false, true]`},
		{1, `[false, true, false, false]`, `[true, false, true, true]`},
		{8, `[false, false, true, true]`, `[true, true, false, false]`},
		{9, `[false, true, true, false]`, `[true, false, false, true]`},
	}
	for _, tt := range tests {
		sv.Run(fmt.Sprintf("validity/offset=%d", tt.offset), func() {
			sliced := array.NewSlice(withNulls, tt.offset, tt.offset+4)
			defer sliced.Release()
			sv.checkValiditySliced(sliced, tt.isNull, tt.isNotNull)
		})
		sv.Run(fmt.Sprintf("no validity/offset=%d", tt.offset), func() {
			sliced := array.NewSlice(noValidity, tt.offset, tt.offset+4)
			defer sliced.Release()
			sv.checkValiditySliced(sliced, `[false, false, false, false]`, `[true, true, true, true]`)
		})
	}
}

func (sv *ScalarValiditySuite) TestDictionaryNullValues() {
	values := sv.getArr(arrow.BinaryTypes.String, `["a", null]`)
	defer values.Release()

	for _, idxType := range []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint64,
	} {
		sv.Run(idxType.String(), func() {
			dt := &arrow.DictionaryType{IndexType: idxType, ValueType: arrow.BinaryTypes.String}
			indices := sv.getArr(idxType, `[0, 1, null]`)
			defer indices.Release()
			check := func(length int, buffers []*memory.Buffer, nulls int, isNull, isNotNull string) {
				data := array.NewData(idxType, length, buffers, nil, nulls, 0)
				defer data.Release()
				idx := array.MakeFromData(data)
				defer idx.Release()
				dict := array.NewDictionaryArray(dt, idx, values)
				defer dict.Release()
				sv.checkValiditySliced(dict, isNull, isNotNull)
			}

			check(3, indices.Data().Buffers(), 1, `[false, true, true]`, `[true, false, false]`)
			check(2, []*memory.Buffer{nil, indices.Data().Buffers()[1]}, 0, `[false, true]`, `[true, false]`)

			// the null slot holds -1, or the maximum for unsigned types
			width := idxType.(arrow.FixedWidthDataType).BitWidth() / 8
			raw := append([]byte(nil), indices.Data().Buffers()[1].Bytes()...)
			copy(raw[2*width:], bytes.Repeat([]byte{0xFF}, width))
			check(3, []*memory.Buffer{indices.Data().Buffers()[0], memory.NewBufferBytes(raw)}, 1,
				`[false, true, true]`, `[true, false, false]`)
		})
	}
}

func (sv *ScalarValiditySuite) TestDictionaryNullValuesSliced() {
	values := sv.getArr(arrow.BinaryTypes.String,
		`["x", "x", "x", "x", "x", "x", "x", "x", "a", null, "b", null]`)
	defer values.Release()
	slicedValues := array.NewSlice(values, 8, 12)
	defer slicedValues.Release()
	indices := sv.getArr(arrow.PrimitiveTypes.Int32,
		`[null, 1, null, 3, 0, null, 2, 1, 0, 1, null, 2, 3, null, 0, 0, 3, 1, null, 2]`)
	defer indices.Release()

	dict := array.NewDictionaryArray(&arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String},
		indices, slicedValues)
	defer dict.Release()
	sliced := array.NewSlice(dict, 8, 19)
	defer sliced.Release()

	sv.checkValiditySliced(sliced,
		`[false, true, true, false, true, true, false, false, true, true, true]`,
		`[true, false, false, true, false, false, true, true, false, false, false]`)
}

func (sv *ScalarValiditySuite) TestDictionaryNullTypeValues() {
	values := array.NewNull(1)
	defer values.Release()
	indices := sv.getArr(arrow.PrimitiveTypes.Int8, `[0, null, 0]`)
	defer indices.Release()
	dict := array.NewDictionaryArray(&arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.Null}, indices, values)
	defer dict.Release()

	sv.checkValiditySliced(dict, `[true, true, true]`, `[false, false, false]`)
	sv.checkValiditySlice(dict, 1, 3, `[true, true]`, `[false, false]`)
}

func (sv *ScalarValiditySuite) TestDictionaryNullValuesScalarAndChunked() {
	values := sv.getArr(arrow.BinaryTypes.String, `["a", null]`)
	defer values.Release()

	for _, tt := range []struct {
		index  scalar.Scalar
		isNull bool
	}{
		{scalar.NewInt32Scalar(0), false},
		{scalar.NewInt32Scalar(1), true},
		{scalar.MakeNullScalar(arrow.PrimitiveTypes.Int32), true},
	} {
		s := scalar.NewDictScalar(tt.index, values)
		for fn, expected := range map[string]bool{"is_null": tt.isNull, "is_not_null": !tt.isNull} {
			res, err := compute.CallFunction(sv.ctx, fn, nil, compute.NewDatumWithoutOwning(s))
			sv.Require().NoError(err)
			got := res.(*compute.ScalarDatum).Value
			sv.Truef(scalar.Equals(scalar.NewBooleanScalar(expected), got), "%s(%s): got %s", fn, s, got)
			res.Release()
		}
		s.Release()
	}

	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	indices := sv.getArr(arrow.PrimitiveTypes.Int32, `[0, 1, null]`)
	defer indices.Release()
	dict := array.NewDictionaryArray(dt, indices, values)
	defer dict.Release()
	tail := array.NewSlice(dict, 1, 3)
	defer tail.Release()
	chunked := arrow.NewChunked(dt, []arrow.Array{dict, tail})
	defer chunked.Release()

	for _, tt := range []struct {
		fn       string
		expected []string
	}{
		{"is_null", []string{`[false, true, true]`, `[true, true]`}},
		{"is_not_null", []string{`[true, false, false]`, `[false, false]`}},
	} {
		res, err := compute.CallFunction(sv.ctx, tt.fn, nil, compute.NewDatumWithoutOwning(chunked))
		sv.Require().NoError(err)
		got := res.(*compute.ChunkedDatum).Value.Chunks()
		sv.Require().Len(got, len(tt.expected))
		for i, expected := range tt.expected {
			exp := sv.getArr(arrow.FixedWidthTypes.Boolean, expected)
			sv.Truef(array.Equal(exp, got[i]), "%s chunk %d: expected %s, got %s", tt.fn, i, exp, got[i])
			exp.Release()
		}
		res.Release()
	}
}

func (sv *ScalarValiditySuite) TestDictionaryNoNullValues() {
	values := sv.getArr(arrow.BinaryTypes.String, `["a", "b"]`)
	defer values.Release()
	indices := sv.getArr(arrow.PrimitiveTypes.Int32, `[0, 1, null]`)
	defer indices.Release()
	dict := array.NewDictionaryArray(&arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}, indices, values)
	defer dict.Release()

	sv.checkValiditySliced(dict, `[false, false, true]`, `[true, true, false]`)

	res, err := compute.CallFunction(sv.ctx, "is_not_null", nil, compute.NewDatumWithoutOwning(dict))
	sv.Require().NoError(err)
	defer res.Release()
	sv.Same(dict.Data().Buffers()[0], res.(*compute.ArrayDatum).Value.Buffers()[1])
}

func (sv *ScalarValiditySuite) checkValiditySlice(input arrow.Array, lo, hi int64, isNull, isNotNull string) {
	sliced := array.NewSlice(input, lo, hi)
	defer sliced.Release()
	sv.checkValiditySliced(sliced, isNull, isNotNull)
}

func (sv *ScalarValiditySuite) TestNullType() {
	arr := array.NewNull(3)
	defer arr.Release()
	sv.checkValiditySliced(arr, `[true, true, true]`, `[false, false, false]`)
	sv.checkValiditySlice(arr, 1, 3, `[true, true]`, `[false, false]`)
}

func (sv *ScalarValiditySuite) TestSparseUnion() {
	typeIDs := sv.getArr(arrow.PrimitiveTypes.Int8, `[5, 2, 5, 2]`)
	defer typeIDs.Release()
	ints := sv.getArr(arrow.PrimitiveTypes.Int32, `[9, 1, null, 3, 4]`)
	defer ints.Release()
	strs := sv.getArr(arrow.BinaryTypes.String, `["z", "a", "b", null, null]`)
	defer strs.Release()
	slicedInts := array.NewSlice(ints, 1, 5)
	defer slicedInts.Release()
	slicedStrs := array.NewSlice(strs, 1, 5)
	defer slicedStrs.Release()
	arr, err := array.NewSparseUnionFromArraysWithFieldCodes(typeIDs,
		[]arrow.Array{slicedInts, slicedStrs}, []string{"i", "s"}, []arrow.UnionTypeCode{2, 5})
	sv.Require().NoError(err)
	defer arr.Release()

	// arr is ["a", null, null, 4]
	sv.checkValiditySliced(arr, `[false, true, true, false]`, `[true, false, false, true]`)
	sv.checkValiditySlice(arr, 2, 4, `[true, false]`, `[false, true]`)
}

func (sv *ScalarValiditySuite) TestDenseUnion() {
	typeIDs := sv.getArr(arrow.PrimitiveTypes.Int8, `[5, 2, 2, 5]`)
	defer typeIDs.Release()
	offsets := sv.getArr(arrow.PrimitiveTypes.Int32, `[1, 1, 0, 0]`)
	defer offsets.Release()
	ints := sv.getArr(arrow.PrimitiveTypes.Int32, `[null, 1]`)
	defer ints.Release()
	strs := sv.getArr(arrow.BinaryTypes.String, `["a", null]`)
	defer strs.Release()
	arr, err := array.NewDenseUnionFromArraysWithFieldCodes(typeIDs, offsets,
		[]arrow.Array{ints, strs}, []string{"i", "s"}, []arrow.UnionTypeCode{2, 5})
	sv.Require().NoError(err)
	defer arr.Release()

	sv.checkValiditySliced(arr, `[true, false, true, false]`, `[false, true, false, true]`)
	sv.checkValiditySlice(arr, 1, 3, `[false, true]`, `[true, false]`)
}

func (sv *ScalarValiditySuite) TestRunEndEncoded() {
	allValues := sv.getArr(arrow.PrimitiveTypes.Int32, `[null, 1, null, 2]`)
	defer allValues.Release()
	values := array.NewSlice(allValues, 1, 4)
	defer values.Release()
	nulls := array.NewNull(2)
	defer nulls.Release()
	unionIDs := sv.getArr(arrow.PrimitiveTypes.Int8, `[0, 0]`)
	defer unionIDs.Release()
	unionInts := sv.getArr(arrow.PrimitiveTypes.Int32, `[1, null]`)
	defer unionInts.Release()
	union, err := array.NewSparseUnionFromArrays(unionIDs, []arrow.Array{unionInts})
	sv.Require().NoError(err)
	defer union.Release()

	for _, runEndType := range []arrow.DataType{
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
	} {
		sv.Run(runEndType.String(), func() {
			allRunEnds := sv.getArr(runEndType, `[1, 2, 3, 5]`)
			defer allRunEnds.Release()
			runEnds := array.NewSlice(allRunEnds, 1, 4)
			defer runEnds.Release()
			arr := array.NewRunEndEncodedArray(runEnds, values, 5, 0)
			defer arr.Release()

			// arr is [1, 1, null, 2, 2]
			sv.checkValiditySliced(arr, `[false, false, true, false, false]`, `[true, true, false, true, true]`)
			sv.checkValiditySlice(arr, 1, 4, `[false, true, false]`, `[true, false, true]`)
			sv.checkValiditySlice(arr, 2, 5, `[true, false, false]`, `[false, true, true]`)

			// As in Arrow C++, only the validity bitmap of the values is checked.
			shortRunEnds := sv.getArr(runEndType, `[2, 3]`)
			defer shortRunEnds.Release()
			for _, v := range []arrow.Array{nulls, union} {
				arr := array.NewRunEndEncodedArray(shortRunEnds, v, 3, 0)
				sv.checkValiditySliced(arr, `[false, false, false]`, `[true, true, true]`)
				arr.Release()
			}
		})
	}
}

func (sv *ScalarValiditySuite) TestNestedUnion() {
	innerIDs := sv.getArr(arrow.PrimitiveTypes.Int8, `[0, 0]`)
	defer innerIDs.Release()
	ints := sv.getArr(arrow.PrimitiveTypes.Int32, `[1, null]`)
	defer ints.Release()
	inner, err := array.NewSparseUnionFromArrays(innerIDs, []arrow.Array{ints})
	sv.Require().NoError(err)
	defer inner.Release()
	nulls := array.NewNull(1)
	defer nulls.Release()
	typeIDs := sv.getArr(arrow.PrimitiveTypes.Int8, `[1, 0, 1]`)
	defer typeIDs.Release()
	offsets := sv.getArr(arrow.PrimitiveTypes.Int32, `[0, 0, 1]`)
	defer offsets.Release()
	arr, err := array.NewDenseUnionFromArrays(typeIDs, offsets, []arrow.Array{nulls, inner})
	sv.Require().NoError(err)
	defer arr.Release()

	sv.checkValiditySliced(arr, `[false, true, true]`, `[true, false, false]`)

	runEnds := sv.getArr(arrow.PrimitiveTypes.Int32, `[1, 2]`)
	defer runEnds.Release()
	ree := array.NewRunEndEncodedArray(runEnds, ints, 2, 0)
	defer ree.Release()
	indices := sv.getArr(arrow.PrimitiveTypes.Int32, `[0, 1]`)
	defer indices.Release()
	strs := sv.getArr(arrow.BinaryTypes.String, `["a", null]`)
	defer strs.Release()
	dict := array.NewDictionaryArray(&arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}, indices, strs)
	defer dict.Release()

	// As in Arrow C++, a run-end encoded child is checked logically and a
	// dictionary child only by its index validity.
	for _, tt := range []struct {
		child             arrow.Array
		isNull, isNotNull string
	}{
		{ree, `[false, true]`, `[true, false]`},
		{dict, `[false, false]`, `[true, true]`},
	} {
		arr, err := array.NewSparseUnionFromArrays(innerIDs, []arrow.Array{tt.child})
		sv.Require().NoError(err)
		sv.checkValiditySliced(arr, tt.isNull, tt.isNotNull)
		arr.Release()
	}
}

func (sv *ScalarValiditySuite) TestLogicalNullScalars() {
	typeIDs := sv.getArr(arrow.PrimitiveTypes.Int8, `[0, 0]`)
	defer typeIDs.Release()
	ints := sv.getArr(arrow.PrimitiveTypes.Int32, `[1, null]`)
	defer ints.Release()
	offsets := sv.getArr(arrow.PrimitiveTypes.Int32, `[0, 1]`)
	defer offsets.Release()
	sparse, err := array.NewSparseUnionFromArrays(typeIDs, []arrow.Array{ints})
	sv.Require().NoError(err)
	defer sparse.Release()
	dense, err := array.NewDenseUnionFromArrays(typeIDs, offsets, []arrow.Array{ints})
	sv.Require().NoError(err)
	defer dense.Release()
	runEnds := sv.getArr(arrow.PrimitiveTypes.Int32, `[1, 2]`)
	defer runEnds.Release()
	ree := array.NewRunEndEncodedArray(runEnds, ints, 2, 0)
	defer ree.Release()

	type testCase struct {
		s      scalar.Scalar
		isNull bool
	}
	tests := []testCase{{scalar.ScalarNull, true}}
	for _, tt := range []struct {
		arr    arrow.Array
		idx    int
		isNull bool
	}{
		{sparse, 1, true}, {dense, 1, true}, {ree, 0, false}, {ree, 1, true},
	} {
		s, err := scalar.GetScalar(tt.arr, tt.idx)
		sv.Require().NoError(err)
		if r, ok := s.(scalar.Releasable); ok {
			defer r.Release()
		}
		tests = append(tests, testCase{s, tt.isNull})
	}

	for _, tt := range tests {
		for fn, expected := range map[string]bool{"is_null": tt.isNull, "is_not_null": !tt.isNull} {
			res, err := compute.CallFunction(sv.ctx, fn, nil, compute.NewDatumWithoutOwning(tt.s))
			sv.Require().NoError(err)
			sv.Truef(scalar.Equals(scalar.NewBooleanScalar(expected), res.(*compute.ScalarDatum).Value),
				"%s(%s): expected %t, got %s", fn, tt.s, expected, res)
			res.Release()
		}
	}
}

func (sv *ScalarValiditySuite) checkIsNull(input arrow.Array, opts compute.FunctionOptions, expected string) {
	exp := sv.getArr(arrow.FixedWidthTypes.Boolean, expected)
	defer exp.Release()

	res, err := compute.CallFunction(sv.ctx, "is_null", opts, compute.NewDatumWithoutOwning(input))
	sv.Require().NoError(err)
	result := res.(*compute.ArrayDatum).MakeArray()
	res.Release()
	defer result.Release()
	sv.Truef(array.Equal(exp, result), "is_null(%s, %v): expected %s, got %s", input, opts, exp, result)

	for i := 0; i < input.Len(); i++ {
		s, err := scalar.GetScalar(input, i)
		sv.Require().NoError(err)
		res, err := compute.CallFunction(sv.ctx, "is_null", opts, compute.NewDatumWithoutOwning(s))
		sv.Require().NoError(err)
		got := res.(*compute.ScalarDatum).Value
		sv.Truef(scalar.Equals(scalar.NewBooleanScalar(exp.(*array.Boolean).Value(i)), got),
			"is_null(%s, %v): got %s", s, opts, got)
		res.Release()
		if r, ok := s.(scalar.Releasable); ok {
			r.Release()
		}
	}
}

func (sv *ScalarValiditySuite) TestIsNullNanIsNull() {
	for _, typ := range []arrow.DataType{
		arrow.FixedWidthTypes.Float16, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64,
	} {
		sv.Run(typ.String(), func() {
			arr := sv.getArr(typ, `[1.5, 0.0, -0.0, null, "Inf", "-Inf", "NaN"]`)
			defer arr.Release()
			sv.checkIsNull(arr, nil, `[false, false, false, true, false, false, false]`)
			sv.checkIsNull(arr, (*compute.NullOptions)(nil), `[false, false, false, true, false, false, false]`)
			sv.checkIsNull(arr, &compute.NullOptions{NanIsNull: true}, `[false, false, false, true, false, false, true]`)
			sv.checkIsNull(arr, compute.NullOptions{NanIsNull: true}, `[false, false, false, true, false, false, true]`)

			long := sv.getArr(typ, `[1, "NaN", null, 2, "NaN", 3, 4, 5, 6, "NaN", null, 7, "NaN"]`)
			defer long.Release()
			sliced := array.NewSlice(long, 9, 13)
			defer sliced.Release()
			sv.checkIsNull(sliced, &compute.NullOptions{NanIsNull: true}, `[true, true, false, true]`)
		})
	}
}

func (sv *ScalarValiditySuite) TestIsNullNanIsNullDictionary() {
	nanIsNull := &compute.NullOptions{NanIsNull: true}
	for _, valueType := range []arrow.DataType{
		arrow.FixedWidthTypes.Float16, arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64,
	} {
		sv.Run(valueType.String(), func() {
			dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valueType}
			makeDict := func(indices, values arrow.Array) arrow.Array {
				defer indices.Release()
				defer values.Release()
				return array.NewDictionaryArray(dictType, indices, values)
			}

			dict := makeDict(sv.getArr(arrow.PrimitiveTypes.Int32, `[0, 1, 2, 3, null, 1]`),
				sv.getArr(valueType, `[1.5, "NaN", -0.0, null]`))
			defer dict.Release()
			sv.checkIsNull(dict, nil, `[false, false, false, true, true, false]`)
			sv.checkIsNull(dict, nanIsNull, `[false, true, false, true, true, true]`)

			withValidity := sv.getArr(valueType, `[1.5, "NaN"]`)
			data := array.NewData(valueType, 2, []*memory.Buffer{nil, withValidity.Data().Buffers()[1]}, nil, 0, 0)
			withValidity.Release()
			noValidity := array.MakeFromData(data)
			data.Release()
			noNullValues := makeDict(sv.getArr(arrow.PrimitiveTypes.Int32, `[0, 1, null]`), noValidity)
			defer noNullValues.Release()
			sv.checkIsNull(noNullValues, nanIsNull, `[false, true, true]`)

			allValues := sv.getArr(valueType, `[1, 2, 3, 4, 5, 6, 7, 8, 9, "NaN", null, 1.5]`)
			defer allValues.Release()
			indices := sv.getArr(arrow.PrimitiveTypes.Int32,
				`[0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, null, 0, 1]`)
			defer indices.Release()
			slicedValues := array.NewSlice(allValues, 9, 12)
			defer slicedValues.Release()
			slicedIndices := array.NewSlice(indices, 9, 14)
			defer slicedIndices.Release()
			sliced := array.NewDictionaryArray(dictType, slicedIndices, slicedValues)
			defer sliced.Release()
			sv.checkIsNull(sliced, nanIsNull, `[true, false, true, true, true]`)
		})
	}
}

func (sv *ScalarValiditySuite) TestIsNullInvalidOptions() {
	arr := sv.getArr(arrow.PrimitiveTypes.Float64, `[1, null]`)
	defer arr.Release()
	res, err := compute.CallFunction(sv.ctx, "is_null", &compute.RoundOptions{}, compute.NewDatumWithoutOwning(arr))
	if res != nil {
		res.Release()
	}
	sv.ErrorIs(err, arrow.ErrInvalid)
}

func (sv *ScalarValiditySuite) TestIsNaN() {
	tests := []struct {
		in       string
		expected string
	}{
		{`[]`, `[]`},
		{`[1]`, `[false]`},
		{`[null]`, `[false]`},
		{`["NaN", 1, 0, null]`, `[true, false, false, false]`},
	}

	for _, typ := range floatingTypes {
		for _, tt := range tests {
			sv.checkScalarUnary("is_nan", sv.getArr(typ, tt.in),
				sv.getArr(arrow.FixedWidthTypes.Boolean, tt.expected))
		}
	}
}

func (sv *ScalarValiditySuite) TestDecimal() {
	tests := []struct {
		funcName string
		typ      arrow.DataType
		expected string
	}{
		{"is_null", &arrow.Decimal128Type{Precision: 10, Scale: 2}, `[false, true, false]`},
		{"is_null", &arrow.Decimal256Type{Precision: 40, Scale: 2}, `[false, true, false]`},
		{"is_not_null", &arrow.Decimal128Type{Precision: 10, Scale: 2}, `[true, false, true]`},
		{"is_not_null", &arrow.Decimal256Type{Precision: 40, Scale: 2}, `[true, false, true]`},
		{"is_nan", &arrow.Decimal128Type{Precision: 10, Scale: 2}, `[false, false, false]`},
		{"is_nan", &arrow.Decimal256Type{Precision: 40, Scale: 2}, `[false, false, false]`},
	}

	for _, tt := range tests {
		sv.Run(tt.funcName+"/"+tt.typ.String(), func() {
			sv.checkScalarUnary(tt.funcName, sv.getArr(tt.typ, `["1.50", null, "2.25"]`),
				sv.getArr(arrow.FixedWidthTypes.Boolean, tt.expected))
		})
	}
}

func (sv *ScalarValiditySuite) TestIsNaNDictionaryNotImplemented() {
	dict := sv.getArr(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Float64},
		`[1.5, "NaN", null]`)
	defer dict.Release()

	res, err := compute.CallFunction(sv.ctx, "is_nan", nil, compute.NewDatumWithoutOwning(dict))
	if res != nil {
		res.Release()
	}
	sv.ErrorIs(err, arrow.ErrNotImplemented)
}

func TestScalarValidity(t *testing.T) {
	suite.Run(t, &ScalarValiditySuite{})
}

func benchArrayArray(b *testing.B, sz int, nullprob float64, op string, dt arrow.DataType) {
	b.Run(dt.String(), func(b *testing.B) {
		rng := gen.NewRandomArrayGenerator(benchSeed, memory.DefaultAllocator)
		lhsArr := rng.ArrayOf(dt, int64(sz), nullprob)
		defer lhsArr.Release()
		rhsArr := rng.ArrayOf(dt, int64(sz), nullprob)
		defer rhsArr.Release()

		lhs, rhs := compute.NewDatumWithoutOwning(lhsArr), compute.NewDatumWithoutOwning(rhsArr)
		var nbytes int64
		switch dt.ID() {
		case arrow.STRING:
			nbytes = int64(len(lhsArr.(*array.String).ValueBytes()) + len(rhsArr.(*array.String).ValueBytes()))
		default:
			nbytes = int64(lhsArr.Data().Buffers()[1].Len() + rhsArr.Data().Buffers()[1].Len())
		}
		ctx := context.Background()
		b.ResetTimer()
		b.SetBytes(nbytes)
		for n := 0; n < b.N; n++ {
			result, err := compute.CallFunction(ctx, op, nil, lhs, rhs)
			if err != nil {
				b.Fatal(err)
			}
			result.Release()
		}
	})
}

func BenchmarkCompare(b *testing.B) {
	var (
		sizes    = []int{CpuCacheSizes[0]}
		nullProb = []float64{0.0001, 0.01, 0.1, 0.5, 1, 0}
	)

	b.Run("GreaterArrayScalar", func(b *testing.B) {
		for _, sz := range sizes {
			b.Run(fmt.Sprintf("size=%d", sz), func(b *testing.B) {
				for _, np := range nullProb {
					b.Run(fmt.Sprintf("nullprob=%f", np), func(b *testing.B) {
						benchArrayScalar(b, sz, np, kernels.CmpGT.String(), arrow.PrimitiveTypes.Int64)
						benchArrayScalar(b, sz, np, kernels.CmpGT.String(), arrow.BinaryTypes.String)
					})
				}
			})
		}
	})

	b.Run("GreaterArrayArray", func(b *testing.B) {
		for _, sz := range sizes {
			b.Run(fmt.Sprintf("size=%d", sz), func(b *testing.B) {
				for _, np := range nullProb {
					b.Run(fmt.Sprintf("nullprob=%f", np), func(b *testing.B) {
						benchArrayArray(b, sz, np, kernels.CmpGT.String(), arrow.PrimitiveTypes.Int64)
						benchArrayArray(b, sz, np, kernels.CmpGT.String(), arrow.BinaryTypes.String)
					})
				}
			})
		}
	})
}

func TestCompareRejectsInvalidTimestampTimezone(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	invalid := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "not/a_timezone"}
	builder := array.NewTimestampBuilder(mem, invalid)
	builder.Append(0)
	values := builder.NewArray()
	builder.Release()
	defer values.Release()

	for _, name := range []string{"equal", "less"} {
		t.Run(name, func(t *testing.T) {
			_, err := compute.CallFunction(context.Background(), name, nil,
				&compute.ArrayDatum{Value: values.Data()}, &compute.ArrayDatum{Value: values.Data()})
			require.ErrorIs(t, err, arrow.ErrInvalid)
			assert.ErrorContains(t, err, "invalid timestamp timezone")
		})
	}
}
