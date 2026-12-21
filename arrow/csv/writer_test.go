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

package csv_test

import (
	"bufio"
	"bytes"
	"context"
	ecsv "encoding/csv"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/csv"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	separator = ';'
	nullVal   = "null"
)

func Example_writer() {
	f := new(bytes.Buffer)

	pool := memory.NewGoAllocator()
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "i64", Type: arrow.PrimitiveTypes.Int64},
			{Name: "f64", Type: arrow.PrimitiveTypes.Float64},
			{Name: "str", Type: arrow.BinaryTypes.String},
		},
		nil,
	)

	b := array.NewRecordBuilder(pool, schema)
	defer b.Release()

	b.Field(0).(*array.Int64Builder).AppendValues([]int64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, nil)
	b.Field(1).(*array.Float64Builder).AppendValues([]float64{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}, nil)
	b.Field(2).(*array.StringBuilder).AppendValues([]string{"str-0", "str-1", "str-2", "str-3", "str-4", "str-5", "str-6", "str-7", "str-8", "str-9"}, nil)

	rec := b.NewRecordBatch()
	defer rec.Release()

	w := csv.NewWriter(f, schema, csv.WithComma(';'))
	err := w.Write(rec)
	if err != nil {
		log.Fatal(err)
	}

	err = w.Flush()
	if err != nil {
		log.Fatal(err)
	}

	err = w.Error()
	if err != nil {
		log.Fatal(err)
	}

	r := csv.NewReader(f, schema, csv.WithComment('#'), csv.WithComma(';'))
	defer r.Release()

	n := 0
	for r.Next() {
		rec := r.RecordBatch()
		for i, col := range rec.Columns() {
			fmt.Printf("rec[%d][%q]: %v\n", n, rec.ColumnName(i), col)
		}
		n++
	}

	// check for reader errors indicating issues converting csv values
	// to the arrow schema types
	err = r.Err()
	if err != nil {
		log.Fatal(err)
	}

	// Output:
	// rec[0]["i64"]: [0]
	// rec[0]["f64"]: [0]
	// rec[0]["str"]: ["str-0"]
	// rec[1]["i64"]: [1]
	// rec[1]["f64"]: [1]
	// rec[1]["str"]: ["str-1"]
	// rec[2]["i64"]: [2]
	// rec[2]["f64"]: [2]
	// rec[2]["str"]: ["str-2"]
	// rec[3]["i64"]: [3]
	// rec[3]["f64"]: [3]
	// rec[3]["str"]: ["str-3"]
	// rec[4]["i64"]: [4]
	// rec[4]["f64"]: [4]
	// rec[4]["str"]: ["str-4"]
	// rec[5]["i64"]: [5]
	// rec[5]["f64"]: [5]
	// rec[5]["str"]: ["str-5"]
	// rec[6]["i64"]: [6]
	// rec[6]["f64"]: [6]
	// rec[6]["str"]: ["str-6"]
	// rec[7]["i64"]: [7]
	// rec[7]["f64"]: [7]
	// rec[7]["str"]: ["str-7"]
	// rec[8]["i64"]: [8]
	// rec[8]["f64"]: [8]
	// rec[8]["str"]: ["str-8"]
	// rec[9]["i64"]: [9]
	// rec[9]["f64"]: [9]
	// rec[9]["str"]: ["str-9"]
}

var (
	fullData = [][]string{
		{"bool", "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "f16", "f32", "f64", "str", "large_str", "ts_s", "d32", "d64", "dec128", "dec256", "list(i64)", "large_list(i64)", "fixed_size_list(i64)", "binary", "large_binary", "fixed_size_binary", "uuid", "null"},
		{"true", "-1", "-1", "-1", "-1", "0", "0", "0", "0", "0", "0", "0", "str-0", "str-0", "2014-07-28 15:04:05Z", "2017-05-18", "2028-04-26", "-123.45", "-123.45", "{1,2,3}", "{1,2,3}", "{1,2,3}", "AAEC", "AAEC", "AAEC", "00000000-0000-0000-0000-000000000001", nullVal},
		{"false", "0", "0", "0", "0", "1", "1", "1", "1", "0.099975586", "0.1", "0.1", "str-1", "str-1", "2016-09-08 15:04:05Z", "2022-11-08", "2031-06-28", "0.00", "0.00", "{4,5,6}", "{4,5,6}", "{4,5,6}", "AwQF", "AwQF", "AwQF", "00000000-0000-0000-0000-000000000002", nullVal},
		{"true", "1", "1", "1", "1", "2", "2", "2", "2", "0.19995117", "0.2", "0.2", "str-2", "str-2", "2021-09-18 15:04:05Z", "2025-08-04", "2034-08-28", "123.45", "123.45", "{7,8,9}", "{7,8,9}", "{7,8,9}", "", "", "AAAA", "00000000-0000-0000-0000-000000000003", nullVal},
		{nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal},
	}
	bananaData = [][]string{
		{"bool", "i8", "i16", "i32", "i64", "u8", "u16", "u32", "u64", "f16", "f32", "f64", "str", "large_str", "ts_s", "d32", "d64", "dec128", "dec256", "list(i64)", "large_list(i64)", "fixed_size_list(i64)", "binary", "large_binary", "fixed_size_binary", "uuid", "null"},
		{"BANANA", "-1", "-1", "-1", "-1", "0", "0", "0", "0", "0", "0", "0", "str-0", "str-0", "2014-07-28 15:04:05Z", "2017-05-18", "2028-04-26", "-123.45", "-123.45", "{1,2,3}", "{1,2,3}", "{1,2,3}", "AAEC", "AAEC", "AAEC", "00000000-0000-0000-0000-000000000001", nullVal},
		{"MANGO", "0", "0", "0", "0", "1", "1", "1", "1", "0.099975586", "0.1", "0.1", "str-1", "str-1", "2016-09-08 15:04:05Z", "2022-11-08", "2031-06-28", "0.00", "0.00", "{4,5,6}", "{4,5,6}", "{4,5,6}", "AwQF", "AwQF", "AwQF", "00000000-0000-0000-0000-000000000002", nullVal},
		{"BANANA", "1", "1", "1", "1", "2", "2", "2", "2", "0.19995117", "0.2", "0.2", "str-2", "str-2", "2021-09-18 15:04:05Z", "2025-08-04", "2034-08-28", "123.45", "123.45", "{7,8,9}", "{7,8,9}", "{7,8,9}", "", "", "AAAA", "00000000-0000-0000-0000-000000000003", nullVal},
		{nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal, nullVal},
	}
)

func TestCSVWriter(t *testing.T) {
	tests := []struct {
		name       string
		header     bool
		boolFormat func(bool) string
		data       [][]string
	}{
		{
			name:   "Noheader",
			header: false,
			data:   fullData[1:],
		},
		{
			name:   "header",
			header: true,
			data:   fullData,
		},
		{
			name:   "Header with bool fmt",
			header: true,
			boolFormat: func(b bool) string {
				if b {
					return "BANANA"
				}
				return "MANGO"
			},
			data: bananaData,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			testCSVWriter(t, test.data, test.header, test.boolFormat)
		})
	}
}

func TestCSVWriterWritesMultipleRecordBatches(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32},
		{Name: "label", Type: arrow.BinaryTypes.String},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()

	ids := builder.Field(0).(*array.Int32Builder)
	labels := builder.Field(1).(*array.StringBuilder)
	ids.AppendValues([]int32{1, 2}, nil)
	labels.AppendValues([]string{"first, row", "line\nbreak"}, nil)
	first := builder.NewRecordBatch()
	defer first.Release()

	ids.Append(3)
	labels.Append("last")
	second := builder.NewRecordBatch()
	defer second.Release()

	var output bytes.Buffer
	writer := csv.NewWriter(&output, schema, csv.WithHeader(true))
	require.NoError(t, writer.Write(first))
	require.NoError(t, writer.Write(second))
	require.NoError(t, writer.Flush())
	require.NoError(t, writer.Error())

	assert.Equal(t, "id,label\n1,\"first, row\"\n2,\"line\nbreak\"\n3,last\n", output.String())
}

func TestCSVWriterSingleEmptyField(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "", Type: arrow.BinaryTypes.String}}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	builder.Field(0).(*array.StringBuilder).AppendValues([]string{"before", "", "after"}, nil)
	record := builder.NewRecordBatch()
	defer record.Release()

	var buf bytes.Buffer
	w := csv.NewWriter(&buf, schema, csv.WithHeader(true), csv.WithCRLF(true))
	require.NoError(t, w.Write(record))
	assert.Equal(t, "\"\"\r\nbefore\r\n\"\"\r\nafter\r\n", buf.String())

	r := csv.NewReader(&buf, schema, csv.WithHeader(true), csv.WithChunk(-1), csv.WithAllocator(mem))
	defer r.Release()
	require.True(t, r.Next())
	require.NoError(t, r.Err())
	assert.Truef(t, array.RecordEqual(record, r.RecordBatch()), "expected %s, got %s", record, r.RecordBatch())
}

func TestCSVWriterChunkedRecord(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	const rows = 2053
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32},
		{Name: "label", Type: arrow.BinaryTypes.String},
		{Name: "values", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32)},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	ids := builder.Field(0).(*array.Int32Builder)
	labels := builder.Field(1).(*array.StringBuilder)
	lists := builder.Field(2).(*array.ListBuilder)
	values := lists.ValueBuilder().(*array.Int32Builder)

	expectedRows := [][]string{{"id", "label", "values"}}
	for i := 0; i < rows+6; i++ {
		ids.Append(int32(i))
		label := fmt.Sprintf("row, %d\n\"quoted\"", i)
		if i%7 == 0 {
			labels.AppendNull()
			label = nullVal
		} else {
			labels.Append(label)
			label = strings.ToUpper(label)
		}
		lists.Append(true)
		values.Append(int32(i))
		values.AppendNull()
		if i >= 3 && i < rows+3 {
			expectedRows = append(expectedRows, []string{fmt.Sprint(i), label, fmt.Sprintf("{%d,%s}", i, nullVal)})
		}
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	sliced := record.NewSlice(3, rows+3)
	defer sliced.Release()
	empty := sliced.NewSlice(0, 0)
	defer empty.Release()
	last := sliced.NewSlice(rows-1, rows)
	defer last.Release()

	var output bytes.Buffer
	writer := csv.NewWriter(&output, schema, csv.WithHeader(true), csv.WithComma(';'),
		csv.WithNullWriter(nullVal), csv.WithStringsReplacer(strings.NewReplacer("row", "ROW", "quoted", "QUOTED")))
	require.NoError(t, writer.Write(sliced))
	require.NoError(t, writer.Write(empty))
	require.NoError(t, writer.Write(last))
	expectedRows = append(expectedRows, expectedRows[len(expectedRows)-1])

	var expected bytes.Buffer
	expectedWriter := ecsv.NewWriter(&expected)
	expectedWriter.Comma = ';'
	require.NoError(t, expectedWriter.WriteAll(expectedRows))
	assert.Equal(t, expected.String(), output.String())
}

func TestCSVWriterCustomTypeConverterReceivesWholeColumns(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	const rows = 2053
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "default", Type: arrow.PrimitiveTypes.Int32},
		{Name: "custom", Type: arrow.PrimitiveTypes.Int32},
		{Name: "reused", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	for j := range schema.Fields() {
		for i := 0; i < rows; i++ {
			builder.Field(j).(*array.Int32Builder).Append(int32(i + j*rows))
		}
	}
	record := builder.NewRecordBatch()
	defer record.Release()

	var calls []int
	result := make([]string, rows)
	var output, expected bytes.Buffer
	writer := csv.NewWriter(&output, schema, csv.WithCustomTypeConverter(func(typ arrow.DataType, col arrow.Array) ([]string, bool) {
		calls = append(calls, col.Len())
		if col.Len() == 0 {
			return nil, true
		}
		arr := col.(*array.Int32)
		if arr.Value(0) == 0 {
			return nil, false
		}
		for i := range result {
			result[i] = fmt.Sprintf("custom-%d", arr.Value(i))
		}
		return result, true
	}))
	require.NoError(t, writer.Write(record))
	assert.Equal(t, []int{rows, rows, rows}, calls)
	for i := 0; i < rows; i++ {
		fmt.Fprintf(&expected, "%d,custom-%d,custom-%d\n", i, i+rows, i+2*rows)
	}
	assert.Equal(t, expected.String(), output.String())

	empty := record.NewSlice(0, 0)
	defer empty.Release()
	require.NoError(t, writer.Write(empty))
	assert.Equal(t, []int{rows, rows, rows, 0, 0, 0}, calls)
	assert.Equal(t, expected.String(), output.String())
}

func TestCSVWriterChunkedUnsupportedType(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "unsupported", Type: arrow.StructOf(arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int32})},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	structs := builder.Field(0).(*array.StructBuilder)
	values := structs.FieldBuilder(0).(*array.Int32Builder)
	for i := 0; i < 1025; i++ {
		structs.Append(true)
		values.Append(int32(i))
	}
	record := builder.NewRecordBatch()
	defer record.Release()

	writer := csv.NewWriter(io.Discard, schema)
	require.Panics(t, func() { _ = writer.Write(record) })
}

func genTimestamps(unit arrow.TimeUnit) []arrow.Timestamp {
	out := []arrow.Timestamp{}
	for _, input := range []string{"2014-07-28 15:04:05", "2016-09-08 15:04:05", "2021-09-18 15:04:05"} {
		ts, err := arrow.TimestampFromString(input, unit)
		if err != nil {
			panic(fmt.Errorf("could not convert %s to arrow.Timestamp err=%s", input, err))
		}
		out = append(out, ts)
	}
	return out
}

func testCSVWriter(t *testing.T, data [][]string, writeHeader bool, fmtr func(bool) string) {
	f := new(bytes.Buffer)

	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "bool", Type: arrow.FixedWidthTypes.Boolean},
			{Name: "i8", Type: arrow.PrimitiveTypes.Int8},
			{Name: "i16", Type: arrow.PrimitiveTypes.Int16},
			{Name: "i32", Type: arrow.PrimitiveTypes.Int32},
			{Name: "i64", Type: arrow.PrimitiveTypes.Int64},
			{Name: "u8", Type: arrow.PrimitiveTypes.Uint8},
			{Name: "u16", Type: arrow.PrimitiveTypes.Uint16},
			{Name: "u32", Type: arrow.PrimitiveTypes.Uint32},
			{Name: "u64", Type: arrow.PrimitiveTypes.Uint64},
			{Name: "f16", Type: arrow.FixedWidthTypes.Float16},
			{Name: "f32", Type: arrow.PrimitiveTypes.Float32},
			{Name: "f64", Type: arrow.PrimitiveTypes.Float64},
			{Name: "str", Type: arrow.BinaryTypes.String},
			{Name: "large_str", Type: arrow.BinaryTypes.LargeString},
			{Name: "ts_s", Type: arrow.FixedWidthTypes.Timestamp_s},
			{Name: "d32", Type: arrow.FixedWidthTypes.Date32},
			{Name: "d64", Type: arrow.FixedWidthTypes.Date64},
			{Name: "dec128", Type: &arrow.Decimal128Type{Precision: 5, Scale: 2}},
			{Name: "dec256", Type: &arrow.Decimal256Type{Precision: 5, Scale: 2}},
			{Name: "list(i64)", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)},
			{Name: "large_list(i64)", Type: arrow.LargeListOf(arrow.PrimitiveTypes.Int64)},
			{Name: "fixed_size_list(i64)", Type: arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Int64)},
			{Name: "binary", Type: arrow.BinaryTypes.Binary},
			{Name: "large_binary", Type: arrow.BinaryTypes.LargeBinary},
			{Name: "fixed_size_binary", Type: &arrow.FixedSizeBinaryType{ByteWidth: 3}},
			{Name: "uuid", Type: extensions.NewUUIDType()},
			{Name: "null", Type: arrow.Null},
		},
		nil,
	)

	b := array.NewRecordBuilder(pool, schema)
	defer b.Release()

	b.Field(0).(*array.BooleanBuilder).AppendValues([]bool{true, false, true}, nil)
	b.Field(1).(*array.Int8Builder).AppendValues([]int8{-1, 0, 1}, nil)
	b.Field(2).(*array.Int16Builder).AppendValues([]int16{-1, 0, 1}, nil)
	b.Field(3).(*array.Int32Builder).AppendValues([]int32{-1, 0, 1}, nil)
	b.Field(4).(*array.Int64Builder).AppendValues([]int64{-1, 0, 1}, nil)
	b.Field(5).(*array.Uint8Builder).AppendValues([]uint8{0, 1, 2}, nil)
	b.Field(6).(*array.Uint16Builder).AppendValues([]uint16{0, 1, 2}, nil)
	b.Field(7).(*array.Uint32Builder).AppendValues([]uint32{0, 1, 2}, nil)
	b.Field(8).(*array.Uint64Builder).AppendValues([]uint64{0, 1, 2}, nil)
	b.Field(9).(*array.Float16Builder).AppendValues([]float16.Num{float16.New(0.0), float16.New(0.1), float16.New(0.2)}, nil)
	b.Field(10).(*array.Float32Builder).AppendValues([]float32{0.0, 0.1, 0.2}, nil)
	b.Field(11).(*array.Float64Builder).AppendValues([]float64{0.0, 0.1, 0.2}, nil)
	b.Field(12).(*array.StringBuilder).AppendValues([]string{"str_0", "str-1", "str-2"}, nil)
	b.Field(13).(*array.LargeStringBuilder).AppendValues([]string{"str_0", "str-1", "str-2"}, nil)
	b.Field(14).(*array.TimestampBuilder).AppendValues(genTimestamps(arrow.Second), nil)
	b.Field(15).(*array.Date32Builder).AppendValues([]arrow.Date32{17304, 19304, 20304}, nil)
	b.Field(16).(*array.Date64Builder).AppendValues([]arrow.Date64{1840400000000, 1940400000000, 2040400000000}, nil)
	b.Field(17).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(-12345), decimal128.FromI64(0), decimal128.FromI64(12345)}, nil)
	b.Field(18).(*array.Decimal256Builder).AppendValues([]decimal256.Num{decimal256.FromI64(-12345), decimal256.FromI64(0), decimal256.FromI64(12345)}, nil)
	listBuilder := b.Field(19).(*array.ListBuilder)
	listBuilderInt64 := listBuilder.ValueBuilder().(*array.Int64Builder)
	listBuilder.Append(true)
	listBuilderInt64.AppendValues([]int64{1, 2, 3}, nil)
	listBuilder.Append(true)
	listBuilderInt64.AppendValues([]int64{4, 5, 6}, nil)
	listBuilder.Append(true)
	listBuilderInt64.AppendValues([]int64{7, 8, 9}, nil)
	largeListBuilder := b.Field(20).(*array.LargeListBuilder)
	largeListBuilderInt64 := largeListBuilder.ValueBuilder().(*array.Int64Builder)
	largeListBuilder.Append(true)
	largeListBuilderInt64.AppendValues([]int64{1, 2, 3}, nil)
	largeListBuilder.Append(true)
	largeListBuilderInt64.AppendValues([]int64{4, 5, 6}, nil)
	largeListBuilder.Append(true)
	largeListBuilderInt64.AppendValues([]int64{7, 8, 9}, nil)
	fixedSizeListBuilder := b.Field(21).(*array.FixedSizeListBuilder)
	fixedSizeListBuilderInt64 := fixedSizeListBuilder.ValueBuilder().(*array.Int64Builder)
	fixedSizeListBuilder.Append(true)
	fixedSizeListBuilderInt64.AppendValues([]int64{1, 2, 3}, nil)
	fixedSizeListBuilder.Append(true)
	fixedSizeListBuilderInt64.AppendValues([]int64{4, 5, 6}, nil)
	fixedSizeListBuilder.Append(true)
	fixedSizeListBuilderInt64.AppendValues([]int64{7, 8, 9}, nil)
	b.Field(22).(*array.BinaryBuilder).AppendValues([][]byte{{0, 1, 2}, {3, 4, 5}, {}}, nil)
	b.Field(23).(*array.BinaryBuilder).AppendValues([][]byte{{0, 1, 2}, {3, 4, 5}, {}}, nil)
	b.Field(24).(*array.FixedSizeBinaryBuilder).AppendValues([][]byte{{0, 1, 2}, {3, 4, 5}, {}}, nil)
	b.Field(25).(*extensions.UUIDBuilder).AppendValues([]uuid.UUID{uuid.MustParse("00000000-0000-0000-0000-000000000001"), uuid.MustParse("00000000-0000-0000-0000-000000000002"), uuid.MustParse("00000000-0000-0000-0000-000000000003")}, nil)
	b.Field(26).(*array.NullBuilder).AppendEmptyValues(3)

	for _, field := range b.Fields() {
		field.AppendNull()
	}

	rec := b.NewRecordBatch()
	defer rec.Release()

	w := csv.NewWriter(f, schema,
		csv.WithComma(separator),
		csv.WithCRLF(false),
		csv.WithHeader(writeHeader),
		csv.WithNullWriter(nullVal),
		csv.WithBoolWriter(fmtr),
		csv.WithStringsReplacer(strings.NewReplacer("_", "-")),
	)
	err := w.Write(rec)
	if err != nil {
		t.Fatal(err)
	}

	err = w.Flush()
	if err != nil {
		t.Fatal(err)
	}

	err = w.Error()
	if err != nil {
		t.Fatal(err)
	}

	bdata, err := expectedOutput(data)
	if err != nil {
		t.Fatal(err)
	}

	if err = matchCSV(bdata.Bytes(), f.Bytes()); err != nil {
		t.Fatal(err)
	}
}

func expectedOutput(data [][]string) (*bytes.Buffer, error) {
	b := bytes.NewBuffer(nil)
	w := ecsv.NewWriter(b)
	w.Comma = separator
	w.UseCRLF = false
	return b, w.WriteAll(data)
}

func matchCSV(expected, test []byte) error {
	expectedScanner := bufio.NewScanner(bytes.NewReader(expected))
	testScanner := bufio.NewScanner(bytes.NewReader(test))
	line := 0
	for expectedScanner.Scan() && testScanner.Scan() {
		if expectedScanner.Text() != testScanner.Text() {
			return fmt.Errorf("expected=%s != test=%s line=%d", expectedScanner.Text(), testScanner.Text(), line)
		}
		line++
	}

	if expectedScanner.Scan() {
		return fmt.Errorf("expected unprocessed:%s", expectedScanner.Text())
	}

	if testScanner.Scan() {
		return fmt.Errorf("test unprocessed:%s", testScanner.Text())
	}

	if err := expectedScanner.Err(); err != nil {
		return err
	}

	return testScanner.Err()
}

func BenchmarkWrite(b *testing.B) {
	benchmarkWrite(b, 1000)
}

func BenchmarkWriteLargeRecord(b *testing.B) {
	benchmarkWrite(b, 1000000)
}

func benchmarkWrite(b *testing.B, rows int) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(b, 0)

	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "bool", Type: arrow.FixedWidthTypes.Boolean},
			{Name: "i8", Type: arrow.PrimitiveTypes.Int8},
			{Name: "i16", Type: arrow.PrimitiveTypes.Int16},
			{Name: "i32", Type: arrow.PrimitiveTypes.Int32},
			{Name: "i64", Type: arrow.PrimitiveTypes.Int64},
			{Name: "u8", Type: arrow.PrimitiveTypes.Uint8},
			{Name: "u16", Type: arrow.PrimitiveTypes.Uint16},
			{Name: "u32", Type: arrow.PrimitiveTypes.Uint32},
			{Name: "u64", Type: arrow.PrimitiveTypes.Uint64},
			{Name: "f16", Type: arrow.FixedWidthTypes.Float16},
			{Name: "f32", Type: arrow.PrimitiveTypes.Float32},
			{Name: "f64", Type: arrow.PrimitiveTypes.Float64},
			{Name: "str", Type: arrow.BinaryTypes.String},
			{Name: "large_str", Type: arrow.BinaryTypes.LargeString},
			{Name: "dec128", Type: &arrow.Decimal128Type{Precision: 4, Scale: 3}},
			{Name: "dec128", Type: &arrow.Decimal256Type{Precision: 4, Scale: 3}},
		},
		nil,
	)

	bldr := array.NewRecordBuilder(pool, schema)
	defer bldr.Release()

	for i := 0; i < rows; i++ {
		bldr.Field(0).(*array.BooleanBuilder).Append(i%10 == 0)
		bldr.Field(1).(*array.Int8Builder).Append(int8(i))
		bldr.Field(2).(*array.Int16Builder).Append(int16(i))
		bldr.Field(3).(*array.Int32Builder).Append(int32(i))
		bldr.Field(4).(*array.Int64Builder).Append(int64(i))
		bldr.Field(5).(*array.Uint8Builder).Append(uint8(i))
		bldr.Field(6).(*array.Uint16Builder).Append(uint16(i))
		bldr.Field(7).(*array.Uint32Builder).Append(uint32(i))
		bldr.Field(8).(*array.Uint64Builder).Append(uint64(i))
		bldr.Field(9).(*array.Float16Builder).Append(float16.New(float32(i)))
		bldr.Field(10).(*array.Float32Builder).Append(float32(i))
		bldr.Field(11).(*array.Float64Builder).Append(float64(i))
		bldr.Field(12).(*array.StringBuilder).Append(fmt.Sprintf("str-%d", i))
		bldr.Field(13).(*array.LargeStringBuilder).Append(fmt.Sprintf("str-%d", i))
		bldr.Field(14).(*array.Decimal128Builder).Append(decimal128.FromI64(int64(i)))
		bldr.Field(15).(*array.Decimal256Builder).Append(decimal256.FromI64(int64(i)))
	}

	rec := bldr.NewRecordBatch()
	defer rec.Release()

	w := csv.NewWriter(io.Discard, schema, csv.WithComma(';'), csv.WithCRLF(false))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := w.Write(rec)
		if err != nil {
			b.Fatal(err)
		}
		err = w.Flush()
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestCSVWriterPreservesDecimalScaleAndPrecision(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	type128 := &arrow.Decimal128Type{Precision: 38, Scale: 10}
	type256 := &arrow.Decimal256Type{Precision: 76, Scale: -10}
	builder := array.NewRecordBuilder(mem, arrow.NewSchema([]arrow.Field{
		{Name: "decimal128", Type: type128},
		{Name: "decimal256", Type: type256},
	}, nil))
	defer builder.Release()

	value128 := decimal128.FromU64(12345678901234567890)
	value256 := decimal256.FromU64(12345678901234567890)
	builder.Field(0).(*array.Decimal128Builder).Append(value128)
	builder.Field(1).(*array.Decimal256Builder).Append(value256)
	record := builder.NewRecordBatch()
	defer record.Release()

	var output bytes.Buffer
	writer := csv.NewWriter(&output, record.Schema())
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Flush())
	assert.Equal(t, value128.ToString(type128.Scale)+","+value256.ToString(type256.Scale)+"\n", output.String())
}

func TestCustomTypeConverterValidatesRowCount(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	builder.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2}, nil)
	record := builder.NewRecordBatch()
	builder.Release()
	defer record.Release()

	for name, result := range map[string][]string{
		"too few":  {"one"},
		"too many": {"one", "two", "three"},
	} {
		t.Run(name, func(t *testing.T) {
			writer := csv.NewWriter(io.Discard, schema, csv.WithCustomTypeConverter(func(arrow.DataType, arrow.Array) ([]string, bool) {
				return result, true
			}))
			require.ErrorIs(t, writer.Write(record), arrow.ErrInvalid)
		})
	}
}

func TestCSVWriterSupportsReusedCustomTypeConverterResult(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "first", Type: arrow.PrimitiveTypes.Int32},
		{Name: "second", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2}, nil)
	builder.Field(1).(*array.Int32Builder).AppendValues([]int32{10, 20}, nil)
	record := builder.NewRecordBatch()
	defer record.Release()

	result := make([]string, 2)
	var output bytes.Buffer
	writer := csv.NewWriter(&output, schema, csv.WithCustomTypeConverter(func(typ arrow.DataType, col arrow.Array) ([]string, bool) {
		if typ.ID() != arrow.INT32 {
			return nil, false
		}

		arr := col.(*array.Int32)
		for i := 0; i < arr.Len(); i++ {
			result[i] = fmt.Sprintf("%d", arr.Value(i))
		}
		return result, true
	}))

	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Flush())
	require.NoError(t, writer.Error())
	assert.Equal(t, "1,10\n2,20\n", output.String())
}

// TestParquetTestingCSVWriter tests that the CSV writer successfully convert arrow/parquet-testing files to CSV
func TestParquetTestingCSVWriter(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	assert.DirExists(t, dir)

	t.Run("alltypes_plain.parquet", func(t *testing.T) {
		testFile, err := os.Open(path.Join(dir, "alltypes_plain.parquet"))
		require.NoError(t, err)
		defer testFile.Close()

		r, err := file.NewParquetReader(testFile)
		require.NoError(t, err)
		defer r.Close()

		alloc := memory.NewGoAllocator()

		arrowReader, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{BatchSize: 1024}, alloc)
		require.NoError(t, err)

		schema, err := arrowReader.Schema()
		require.NoError(t, err)

		buf := &bytes.Buffer{}
		csvWriter := csv.NewWriter(buf, schema, csv.WithHeader(true))

		recordReader, err := arrowReader.GetRecordReader(context.Background(), nil, nil)
		require.NoError(t, err)

		for recordReader.Next() {
			rec := recordReader.RecordBatch()
			err := csvWriter.Write(rec)
			require.NoError(t, err)
		}
		require.NoError(t, csvWriter.Error())
		require.NoError(t, csvWriter.Flush())

		expected := `id,bool_col,tinyint_col,smallint_col,int_col,bigint_col,float_col,double_col,date_string_col,string_col,timestamp_col
4,true,0,0,0,0,0,0,MDMvMDEvMDk=,MA==,2009-03-01 00:00:00Z
5,false,1,1,1,10,1.1,10.1,MDMvMDEvMDk=,MQ==,2009-03-01 00:01:00Z
6,true,0,0,0,0,0,0,MDQvMDEvMDk=,MA==,2009-04-01 00:00:00Z
7,false,1,1,1,10,1.1,10.1,MDQvMDEvMDk=,MQ==,2009-04-01 00:01:00Z
2,true,0,0,0,0,0,0,MDIvMDEvMDk=,MA==,2009-02-01 00:00:00Z
3,false,1,1,1,10,1.1,10.1,MDIvMDEvMDk=,MQ==,2009-02-01 00:01:00Z
0,true,0,0,0,0,0,0,MDEvMDEvMDk=,MA==,2009-01-01 00:00:00Z
1,false,1,1,1,10,1.1,10.1,MDEvMDEvMDk=,MQ==,2009-01-01 00:01:00Z
`

		require.Equal(t, expected, buf.String())
	})
	t.Run("delta_byte_array.parquet", func(t *testing.T) {
		testFile, err := os.Open(path.Join(dir, "delta_byte_array.parquet"))
		require.NoError(t, err)
		defer testFile.Close()

		r, err := file.NewParquetReader(testFile)
		require.NoError(t, err)
		defer r.Close()

		alloc := memory.NewGoAllocator()

		arrowReader, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{BatchSize: 1024}, alloc)
		require.NoError(t, err)

		schema, err := arrowReader.Schema()
		require.NoError(t, err)

		buf := &bytes.Buffer{}
		csvWriter := csv.NewWriter(
			buf,
			schema,
			csv.WithHeader(true),
			csv.WithNullWriter(""),
		)

		recordReader, err := arrowReader.GetRecordReader(context.Background(), nil, nil)
		require.NoError(t, err)

		for recordReader.Next() {
			rec := recordReader.RecordBatch()
			err := csvWriter.Write(rec)
			require.NoError(t, err)
		}
		require.NoError(t, csvWriter.Error())
		require.NoError(t, csvWriter.Flush())

		expected, err := os.Open(path.Join(dir, "delta_byte_array_expect.csv"))
		require.NoError(t, err)
		defer expected.Close()

		// parse expected as CSV
		expectedScanner := ecsv.NewReader(expected)
		expectedLines, err := expectedScanner.ReadAll()
		require.NoError(t, err)

		// parse buf as CSV
		bufLines, err := ecsv.NewReader(buf).ReadAll()
		require.NoError(t, err)

		// compare line by line
		require.Equal(t, len(bufLines), len(expectedLines))

		for i, line := range bufLines {
			require.Equal(t, expectedLines[i], line)
		}
	})
}

// TestParquetTestingCSVWriter tests that the CSV writer successfully convert arrow/parquet-testing files to CSV
func TestCustomTypeConversion(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	assert.DirExists(t, dir)

	testFile, err := os.Open(path.Join(dir, "alltypes_plain.parquet"))
	require.NoError(t, err)
	defer testFile.Close()

	r, err := file.NewParquetReader(testFile)
	require.NoError(t, err)
	defer r.Close()

	alloc := memory.NewGoAllocator()

	arrowReader, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{BatchSize: 1024}, alloc)
	require.NoError(t, err)

	schema, err := arrowReader.Schema()
	require.NoError(t, err)

	buf := &bytes.Buffer{}
	csvWriter := csv.NewWriter(
		buf,
		schema,
		csv.WithHeader(true),
		csv.WithCustomTypeConverter(func(typ arrow.DataType, col arrow.Array) (result []string, handled bool) {
			if typ.ID() == arrow.BINARY {
				result = make([]string, col.Len())
				arr := col.(*array.Binary)
				for i := 0; i < arr.Len(); i++ {
					if !arr.IsValid(i) {
						result[i] = "NULL"
						continue
					}
					result[i] = fmt.Sprintf("\\x%x", arr.Value(i))
				}
				return result, true
			}
			if typ.ID() == arrow.TIMESTAMP {
				result = make([]string, col.Len())
				arr := col.(*array.Timestamp)
				for i := 0; i < arr.Len(); i++ {
					if !arr.IsValid(i) {
						result[i] = "NULL"
						continue
					}
					fn, err := typ.(*arrow.TimestampType).GetToTimeFunc()
					if err != nil {
						result[i] = "NULL"
						continue
					}

					result[i] = fn(arr.Value(i)).Format(time.RFC3339)
				}
				return result, true
			}
			return nil, false
		}),
	)

	recordReader, err := arrowReader.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)

	for recordReader.Next() {
		rec := recordReader.RecordBatch()
		err := csvWriter.Write(rec)
		require.NoError(t, err)
	}
	require.NoError(t, csvWriter.Error())
	require.NoError(t, csvWriter.Flush())

	expected := `id,bool_col,tinyint_col,smallint_col,int_col,bigint_col,float_col,double_col,date_string_col,string_col,timestamp_col
4,true,0,0,0,0,0,0,\x30332f30312f3039,\x30,2009-03-01T00:00:00Z
5,false,1,1,1,10,1.1,10.1,\x30332f30312f3039,\x31,2009-03-01T00:01:00Z
6,true,0,0,0,0,0,0,\x30342f30312f3039,\x30,2009-04-01T00:00:00Z
7,false,1,1,1,10,1.1,10.1,\x30342f30312f3039,\x31,2009-04-01T00:01:00Z
2,true,0,0,0,0,0,0,\x30322f30312f3039,\x30,2009-02-01T00:00:00Z
3,false,1,1,1,10,1.1,10.1,\x30322f30312f3039,\x31,2009-02-01T00:01:00Z
0,true,0,0,0,0,0,0,\x30312f30312f3039,\x30,2009-01-01T00:00:00Z
1,false,1,1,1,10,1.1,10.1,\x30312f30312f3039,\x31,2009-01-01T00:01:00Z
`

	require.Equal(t, expected, buf.String())

}

func TestCSVWriterUsesTimestampTimezone(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	timestampType := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/New_York"}
	builder := array.NewTimestampBuilder(mem, timestampType)
	builder.Append(0)
	values := builder.NewTimestampArray()
	builder.Release()
	defer values.Release()

	schema := arrow.NewSchema([]arrow.Field{{Name: "timestamp", Type: timestampType}}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{values}, 1)
	defer record.Release()

	var output bytes.Buffer
	writer := csv.NewWriter(&output, schema)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Flush())
	assert.Equal(t, "1969-12-31 19:00:00-05:00\n", output.String())
}

func TestCSVWriterReaderTimestampRoundTrip(t *testing.T) {
	tests := []struct {
		name    string
		typ     *arrow.TimestampType
		value   arrow.Timestamp
		wantCSV string
	}{
		{
			name:    "timezone-less",
			typ:     &arrow.TimestampType{Unit: arrow.Second},
			value:   1234,
			wantCSV: "1970-01-01 00:20:34\n",
		},
		{
			name:    "UTC",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"},
			value:   0,
			wantCSV: "1970-01-01 00:00:00Z\n",
		},
		{
			name:    "named timezone",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/New_York"},
			value:   0,
			wantCSV: "1969-12-31 19:00:00-05:00\n",
		},
		{
			name:    "historical positive offset seconds",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
			value:   arrow.Timestamp(time.Date(1800, 1, 1, 0, 0, 0, 0, time.UTC).Unix()),
			wantCSV: "1800-01-01 00:53:28+00:53:28\n",
		},
		{
			name:    "historical negative offset seconds",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "America/New_York"},
			value:   arrow.Timestamp(time.Date(1800, 1, 1, 0, 0, 0, 0, time.UTC).Unix()),
			wantCSV: "1799-12-31 19:03:58-04:56:02\n",
		},
		{
			name:    "minimum seconds without timezone",
			typ:     &arrow.TimestampType{Unit: arrow.Second},
			value:   math.MinInt64,
			wantCSV: "-9223372036854775808\n",
		},
		{
			name:    "minimum seconds with UTC timezone",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"},
			value:   math.MinInt64,
			wantCSV: "-9223372036854775808\n",
		},
		{
			name:    "minimum seconds with fixed timezone",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "+02:00"},
			value:   math.MinInt64,
			wantCSV: "-9223372036854775808\n",
		},
		{
			name:    "minimum seconds with named timezone",
			typ:     &arrow.TimestampType{Unit: arrow.Second, TimeZone: "Europe/Berlin"},
			value:   math.MinInt64,
			wantCSV: "-9223372036854775808\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			builder := array.NewTimestampBuilder(mem, tc.typ)
			builder.Append(tc.value)
			values := builder.NewTimestampArray()
			builder.Release()
			defer values.Release()

			schema := arrow.NewSchema([]arrow.Field{{Name: "timestamp", Type: tc.typ}}, nil)
			record := array.NewRecordBatch(schema, []arrow.Array{values}, 1)
			defer record.Release()

			var output bytes.Buffer
			writer := csv.NewWriter(&output, schema)
			require.NoError(t, writer.Write(record))
			require.NoError(t, writer.Flush())
			assert.Equal(t, tc.wantCSV, output.String())

			reader := csv.NewReader(strings.NewReader(output.String()), schema)
			defer reader.Release()
			require.True(t, reader.Next())
			require.NoError(t, reader.Err())
			got := reader.RecordBatch().Column(0).(*array.Timestamp)
			assert.Equal(t, tc.value, got.Value(0))
		})
	}
}

func TestCSVWriterReaderDecimal32And64RoundTrip(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "decimal32", Type: &arrow.Decimal32Type{Precision: 9, Scale: 2}},
		{Name: "decimal64", Type: &arrow.Decimal64Type{Precision: 18, Scale: 2}},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	for i := 0; i < 12; i++ {
		if i == 2 || i == 10 {
			builder.Field(0).AppendNull()
			builder.Field(1).AppendNull()
			continue
		}
		builder.Field(0).(*array.Decimal32Builder).Append(decimal.Decimal32(i * 123))
		builder.Field(1).(*array.Decimal64Builder).Append(decimal.Decimal64(i * 123456))
	}
	full := builder.NewRecordBatch()
	defer full.Release()

	for _, offset := range []int64{1, 3, 9} {
		t.Run(fmt.Sprintf("offset_%d", offset), func(t *testing.T) {
			want := full.NewSlice(offset, offset+2)
			defer want.Release()

			var output bytes.Buffer
			writer := csv.NewWriter(&output, schema)
			require.NoError(t, writer.Write(want))
			require.NoError(t, writer.Flush())

			reader := csv.NewReader(strings.NewReader(output.String()), schema, csv.WithAllocator(mem), csv.WithChunk(2), csv.WithNullReader(false))
			defer reader.Release()
			require.True(t, reader.Next())
			require.NoError(t, reader.Err())
			assert.Truef(t, array.RecordEqual(want, reader.RecordBatch()), "csv %q, want %s, got %s", output.String(), want, reader.RecordBatch())
		})
	}
}

func TestCSVWriterReaderTime32RoundTrip(t *testing.T) {
	tests := []struct {
		typ     *arrow.Time32Type
		values  []arrow.Time32
		wantCSV string
	}{
		{
			typ:     arrow.FixedWidthTypes.Time32s.(*arrow.Time32Type),
			values:  []arrow.Time32{0, 3723, 86399},
			wantCSV: "00:00:00\n01:02:03\n23:59:59\nNULL\n",
		},
		{
			typ:     arrow.FixedWidthTypes.Time32ms.(*arrow.Time32Type),
			values:  []arrow.Time32{0, 3723004, 86399999},
			wantCSV: "00:00:00.000\n01:02:03.004\n23:59:59.999\nNULL\n",
		},
	}

	for _, tc := range tests {
		t.Run(tc.typ.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			builder := array.NewTime32Builder(mem, tc.typ)
			builder.AppendValues(tc.values, nil)
			builder.AppendNull()
			values := builder.NewArray()
			builder.Release()
			defer values.Release()

			schema := arrow.NewSchema([]arrow.Field{{Name: "time", Type: tc.typ, Nullable: true}}, nil)
			record := array.NewRecordBatch(schema, []arrow.Array{values}, int64(values.Len()))
			defer record.Release()

			var output bytes.Buffer
			writer := csv.NewWriter(&output, schema)
			require.NoError(t, writer.Write(record))
			require.NoError(t, writer.Flush())
			assert.Equal(t, tc.wantCSV, output.String())

			reader := csv.NewReader(strings.NewReader(output.String()), schema,
				csv.WithAllocator(mem), csv.WithChunk(-1), csv.WithNullReader(true, "NULL"))
			defer reader.Release()
			require.True(t, reader.Next())
			require.NoError(t, reader.Err())
			got := reader.RecordBatch().Column(0)
			assert.Truef(t, array.Equal(values, got), "expected %s, got %s", values, got)
		})
	}
}

func TestCSVWriterReaderListOfTime32RoundTrip(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	typ := arrow.ListOf(arrow.FixedWidthTypes.Time32ms)
	input, _, err := array.FromJSON(mem, typ, strings.NewReader(`[[0, 3723004], [null, 86399999], [], null]`))
	require.NoError(t, err)
	defer input.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "times", Type: typ, Nullable: true}}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{input}, int64(input.Len()))
	defer record.Release()

	var output bytes.Buffer
	writer := csv.NewWriter(&output, schema, csv.WithNullWriter("NULL"))
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Flush())
	assert.Equal(t, "\"{00:00:00.000,01:02:03.004}\"\n\"{NULL,23:59:59.999}\"\n{}\nNULL\n", output.String())

	reader := csv.NewReader(strings.NewReader(output.String()), schema,
		csv.WithAllocator(mem), csv.WithChunk(-1), csv.WithNullReader(true, "NULL"))
	defer reader.Release()
	require.True(t, reader.Next())
	require.NoError(t, reader.Err())
	got := reader.RecordBatch().Column(0)
	assert.Truef(t, array.Equal(input, got), "expected %s, got %s", input, got)
}

func TestCSVWriterWritesInferredTime32(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	const input = "time\n12:34:56\n23:59:59\n"
	reader := csv.NewInferringReader(strings.NewReader(input),
		csv.WithAllocator(mem), csv.WithHeader(true), csv.WithChunk(-1))
	defer reader.Release()
	require.True(t, reader.Next())
	require.NoError(t, reader.Err())
	record := reader.RecordBatch()
	require.True(t, arrow.TypeEqual(arrow.FixedWidthTypes.Time32s, record.Schema().Field(0).Type),
		"inferred %s", record.Schema().Field(0).Type)

	var output bytes.Buffer
	writer := csv.NewWriter(&output, record.Schema(), csv.WithHeader(true))
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Flush())
	assert.Equal(t, input, output.String())
}

func TestCSVWriterRejectsInvalidTimestampTimezone(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	timestampType := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "invalid/timezone"}
	builder := array.NewTimestampBuilder(mem, timestampType)
	builder.Append(0)
	values := builder.NewTimestampArray()
	builder.Release()
	defer values.Release()

	schema := arrow.NewSchema([]arrow.Field{{Name: "timestamp", Type: timestampType}}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{values}, 1)
	defer record.Release()

	writer := csv.NewWriter(io.Discard, schema)
	err := writer.Write(record)
	require.Error(t, err)
	assert.ErrorContains(t, err, "invalid timestamp timezone")
}

// Empty items and items containing braces are quoted inside list values: an
// unquoted lone empty item would read back as an empty list, and quoted
// braces survive readers that strip every leading and trailing brace.
func TestCSVWriteListItemsNeedingQuotes(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	typ := arrow.ListOf(arrow.BinaryTypes.String)
	input, _, err := array.FromJSON(mem, typ, strings.NewReader(`[[""], [], ["", ""], ["a"], ["a}"], ["{b", "c"]]`))
	require.NoError(t, err)
	defer input.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: typ}}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{input}, int64(input.Len()))
	defer record.Release()

	var buf bytes.Buffer
	w := csv.NewWriter(&buf, schema)
	require.NoError(t, w.Write(record))
	require.NoError(t, w.Flush())
	assert.Equal(t, `"{""""}"`+"\n"+`{}`+"\n"+`"{"""",""""}"`+"\n"+`{a}`+"\n"+
		`"{""a}""}"`+"\n"+`"{""{b"",c}"`+"\n", buf.String())

	r := csv.NewReader(&buf, schema, csv.WithAllocator(mem), csv.WithChunk(-1))
	defer r.Release()
	require.True(t, r.Next())
	require.NoError(t, r.Err())
	got := r.RecordBatch().Column(0)
	assert.Truef(t, array.Equal(input, got), "expected %s, got %s", input, got)
}

func TestCSVListNullValueStrings(t *testing.T) {
	strList := arrow.ListOf(arrow.BinaryTypes.String)
	tests := []struct {
		name      string
		typ       arrow.DataType
		nullValue string
		data      string
		want      string
	}{
		{"named marker", strList, "null",
			`[["null"], [null], ["null", null, "x"], ["NULL"], null]`,
			"\"{\"\"null\"\"}\"\n{null}\n\"{\"\"null\"\",null,x}\"\n{NULL}\nnull\n"},
		{"empty marker", strList, "",
			`[["", null], [""], ["a", ""], [null, null]]`,
			"\"{\"\"\"\",}\"\n\"{\"\"\"\"}\"\n\"{a,\"\"\"\"}\"\n\"{,}\"\n"},
		{"ints", arrow.ListOf(arrow.PrimitiveTypes.Int64), "null",
			`[[1, null], [null]]`,
			"\"{1,null}\"\n{null}\n"},
		{"nested", arrow.ListOf(strList), "null",
			`[[["null", null]], [null, ["null"]]]`,
			"\"{\"\"{\"\"\"\"null\"\"\"\",null}\"\"}\"\n\"{null,\"\"{\"\"\"\"null\"\"\"\"}\"\"}\"\n"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			input, _, err := array.FromJSON(mem, tc.typ, strings.NewReader(tc.data))
			require.NoError(t, err)
			defer input.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: tc.typ, Nullable: true}}, nil)
			record := array.NewRecordBatch(schema, []arrow.Array{input}, int64(input.Len()))
			defer record.Release()

			var buf bytes.Buffer
			w := csv.NewWriter(&buf, schema, csv.WithNullWriter(tc.nullValue))
			require.NoError(t, w.Write(record))
			require.NoError(t, w.Flush())
			assert.Equal(t, tc.want, buf.String())

			r := csv.NewReader(&buf, schema, csv.WithAllocator(mem), csv.WithChunk(-1),
				csv.WithNullReader(true, tc.nullValue))
			defer r.Release()
			require.True(t, r.Next())
			require.NoError(t, r.Err())
			got := r.RecordBatch().Column(0)
			assert.Truef(t, array.Equal(input, got), "expected %s, got %s", input, got)
		})
	}
}

// List items are always separated by commas, whatever WithComma sets for the
// fields, and an item is quoted by what it contains, not by the field separator.
func TestCSVListWithCustomComma(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	typ := arrow.ListOf(arrow.BinaryTypes.String)
	input, _, err := array.FromJSON(mem, typ, strings.NewReader(`[["a;b"], ["c,d", "e"], ["f", null]]`))
	require.NoError(t, err)
	defer input.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: typ, Nullable: true}}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{input}, int64(input.Len()))
	defer record.Release()

	var buf bytes.Buffer
	w := csv.NewWriter(&buf, schema, csv.WithComma(';'), csv.WithNullWriter("null"))
	require.NoError(t, w.Write(record))
	require.NoError(t, w.Flush())
	assert.Equal(t, `"{a;b}"`+"\n"+`"{""c,d"",e}"`+"\n"+`{f,null}`+"\n", buf.String())

	r := csv.NewReader(&buf, schema, csv.WithAllocator(mem), csv.WithChunk(-1),
		csv.WithComma(';'), csv.WithNullReader(true, "null"))
	defer r.Release()
	require.True(t, r.Next())
	require.NoError(t, r.Err())
	got := r.RecordBatch().Column(0)
	assert.Truef(t, array.Equal(input, got), "expected %s, got %s", input, got)
}

func TestCSVTime64RoundTrip(t *testing.T) {
	for _, tt := range []struct {
		name string
		typ  *arrow.Time64Type
		text string
		last arrow.Time64
	}{
		{"microseconds", &arrow.Time64Type{Unit: arrow.Microsecond}, "23:59:59.999999", 86399999999},
		{"nanoseconds", &arrow.Time64Type{Unit: arrow.Nanosecond}, "23:59:59.999999999", 86399999999999},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			schema := arrow.NewSchema([]arrow.Field{{Name: "time", Type: tt.typ, Nullable: true}}, nil)
			builder := array.NewRecordBuilder(mem, schema)
			defer builder.Release()
			timeBuilder := builder.Field(0).(*array.Time64Builder)
			timeBuilder.Append(tt.last)
			timeBuilder.AppendNull()
			record := builder.NewRecordBatch()
			defer record.Release()

			var buf bytes.Buffer
			w := csv.NewWriter(&buf, schema)
			require.NoError(t, w.Write(record))
			require.Equal(t, tt.text+"\nNULL\n", buf.String())

			r := csv.NewReader(&buf, schema, csv.WithAllocator(mem), csv.WithNullReader(false, "NULL"), csv.WithChunk(-1))
			defer r.Release()
			require.True(t, r.Next(), "%v", r.Err())
			require.True(t, array.RecordEqual(record, r.RecordBatch()))
			require.False(t, r.Next())
			require.NoError(t, r.Err())
		})
	}
}
