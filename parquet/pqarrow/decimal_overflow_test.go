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

package pqarrow_test

import (
	"bytes"
	"context"
	"io"
	"math/big"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func makeDecimalArray(t *testing.T, kind, value string) arrow.Array {
	t.Helper()
	n, ok := new(big.Int).SetString(value, 10)
	require.True(t, ok)

	switch kind {
	case "decimal128":
		builder := array.NewDecimal128Builder(memory.DefaultAllocator, &arrow.Decimal128Type{Precision: 38, Scale: 0})
		defer builder.Release()
		builder.Append(decimal128.FromBigInt(n))
		return builder.NewDecimal128Array()
	case "decimal256":
		builder := array.NewDecimal256Builder(memory.DefaultAllocator, &arrow.Decimal256Type{Precision: 76, Scale: 0})
		defer builder.Release()
		builder.Append(decimal256.FromBigInt(n))
		return builder.NewDecimal256Array()
	default:
		t.Fatalf("unknown decimal kind %q", kind)
		return nil
	}
}

func writeDecimalInteger(arr arrow.Array, physical parquet.Type, precision int32) error {
	_, err := writeDecimalIntegerData(arr, physical, precision, parquet.Repetitions.Required)
	return err
}

func writeDecimalIntegerData(arr arrow.Array, physical parquet.Type, precision int32, repetition parquet.Repetition) ([]byte, error) {
	mem := memory.DefaultAllocator
	// A zero precision selects a plain integer column.
	var logical schema.LogicalType
	if precision != 0 {
		logical = schema.NewDecimalLogicalType(precision, 0)
	}
	primitive := schema.Must(schema.NewPrimitiveNodeLogical(
		"value",
		repetition,
		logical,
		physical,
		-1,
		-1,
	))
	parquetSchema := schema.MustGroup(schema.NewGroupNode(
		"schema",
		parquet.Repetitions.Required,
		schema.FieldList{primitive},
		-1,
	))

	sink := encoding.NewBufferWriter(0, mem)
	defer sink.Release()
	writer := file.NewParquetWriter(sink, parquetSchema)
	defer writer.Close()

	rowGroup, err := writer.AppendRowGroupChecked()
	if err != nil {
		return nil, err
	}
	defer rowGroup.Close()

	column, err := rowGroup.NextColumn()
	if err != nil {
		return nil, err
	}
	defer column.Close()

	var defLevels []int16
	leafFieldNullable := false
	if repetition == parquet.Repetitions.Optional {
		defLevels = make([]int16, arr.Len())
		leafFieldNullable = true
		for i := range defLevels {
			if !arr.IsNull(i) {
				defLevels[i] = 1
			}
		}
	}

	if err := pqarrow.WriteArrowToColumn(
		pqarrow.NewArrowWriteContext(context.Background(), nil),
		column,
		arr,
		defLevels,
		nil,
		leafFieldNullable,
	); err != nil {
		return nil, err
	}
	if err := column.Close(); err != nil {
		return nil, err
	}
	if err := rowGroup.Close(); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return append([]byte(nil), sink.Bytes()...), nil
}

func TestDecimalIntegerOverflow(t *testing.T) {
	tests := []struct {
		name      string
		kind      string
		value     string
		physical  parquet.Type
		precision int32
		wantErr   bool
	}{
		{name: "decimal128 int32 precision max", kind: "decimal128", value: "999999999", physical: parquet.Types.Int32, precision: 9},
		{name: "decimal128 int32 negative precision max", kind: "decimal128", value: "-999999999", physical: parquet.Types.Int32, precision: 9},
		{name: "decimal128 int32 precision overflow", kind: "decimal128", value: "1000000000", physical: parquet.Types.Int32, precision: 9, wantErr: true},
		{name: "decimal128 int32 negative precision overflow", kind: "decimal128", value: "-1000000000", physical: parquet.Types.Int32, precision: 9, wantErr: true},
		{name: "decimal256 int32 precision max", kind: "decimal256", value: "999999999", physical: parquet.Types.Int32, precision: 9},
		{name: "decimal256 int32 negative precision max", kind: "decimal256", value: "-999999999", physical: parquet.Types.Int32, precision: 9},
		{name: "decimal128 int32 overflow", kind: "decimal128", value: "2147483648", physical: parquet.Types.Int32, precision: 9, wantErr: true},
		{name: "decimal256 int32 overflow", kind: "decimal256", value: "-2147483649", physical: parquet.Types.Int32, precision: 9, wantErr: true},
		{name: "decimal128 int64 precision max", kind: "decimal128", value: "999999999999999999", physical: parquet.Types.Int64, precision: 18},
		{name: "decimal128 int64 negative precision max", kind: "decimal128", value: "-999999999999999999", physical: parquet.Types.Int64, precision: 18},
		{name: "decimal128 int64 precision overflow", kind: "decimal128", value: "1000000000000000000", physical: parquet.Types.Int64, precision: 18, wantErr: true},
		{name: "decimal128 int64 negative precision overflow", kind: "decimal128", value: "-1000000000000000000", physical: parquet.Types.Int64, precision: 18, wantErr: true},
		{name: "decimal256 int64 precision max", kind: "decimal256", value: "999999999999999999", physical: parquet.Types.Int64, precision: 18},
		{name: "decimal256 int64 negative precision max", kind: "decimal256", value: "-999999999999999999", physical: parquet.Types.Int64, precision: 18},
		{name: "decimal128 int64 physical max outside precision", kind: "decimal128", value: "9223372036854775807", physical: parquet.Types.Int64, precision: 18, wantErr: true},
		{name: "decimal128 int64 overflow", kind: "decimal128", value: "9223372036854775808", physical: parquet.Types.Int64, precision: 18, wantErr: true},
		{name: "decimal256 int64 overflow", kind: "decimal256", value: "-9223372036854775809", physical: parquet.Types.Int64, precision: 18, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			arr := makeDecimalArray(t, tc.kind, tc.value)
			defer arr.Release()

			err := writeDecimalInteger(arr, tc.physical, tc.precision)
			if tc.wantErr {
				require.ErrorIs(t, err, arrow.ErrInvalid)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func makeNullableDecimalArray(t *testing.T, kind, invalid string) arrow.Array {
	t.Helper()
	invalidValue, ok := new(big.Int).SetString(invalid, 10)
	require.True(t, ok)

	switch kind {
	case "decimal128":
		builder := array.NewDecimal128Builder(memory.DefaultAllocator, &arrow.Decimal128Type{Precision: 38, Scale: 0})
		defer builder.Release()
		builder.AppendNull()
		builder.Append(decimal128.FromI64(42))
		arr := builder.NewDecimal128Array()
		arr.Values()[0] = decimal128.FromBigInt(invalidValue)
		return arr
	case "decimal256":
		builder := array.NewDecimal256Builder(memory.DefaultAllocator, &arrow.Decimal256Type{Precision: 76, Scale: 0})
		defer builder.Release()
		builder.AppendNull()
		builder.Append(decimal256.FromI64(42))
		arr := builder.NewDecimal256Array()
		arr.Values()[0] = decimal256.FromBigInt(invalidValue)
		return arr
	default:
		t.Fatalf("unknown decimal kind %q", kind)
		return nil
	}
}

func TestDecimalIntegerNullBackingValues(t *testing.T) {
	tests := []struct {
		name      string
		kind      string
		physical  parquet.Type
		precision int32
		invalid   string
	}{
		{name: "decimal128 to int32", kind: "decimal128", physical: parquet.Types.Int32, precision: 9, invalid: "2147483648"},
		{name: "decimal256 to int32", kind: "decimal256", physical: parquet.Types.Int32, precision: 9, invalid: "2147483648"},
		{name: "decimal128 to int64", kind: "decimal128", physical: parquet.Types.Int64, precision: 18, invalid: "9223372036854775808"},
		{name: "decimal256 to int64", kind: "decimal256", physical: parquet.Types.Int64, precision: 18, invalid: "9223372036854775808"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			arr := makeNullableDecimalArray(t, tc.kind, tc.invalid)
			defer arr.Release()

			_, err := writeDecimalIntegerData(arr, tc.physical, tc.precision, parquet.Repetitions.Optional)
			require.NoError(t, err)
		})
	}
}

func TestDecimalIntegerNullRoundTrip(t *testing.T) {
	arr := makeNullableDecimalArray(t, "decimal128", "2147483648")
	defer arr.Release()

	data, err := writeDecimalIntegerData(arr, parquet.Types.Int32, 9, parquet.Repetitions.Optional)
	require.NoError(t, err)

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	reader, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer reader.Close()
	arrowReader, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	tbl, err := arrowReader.ReadTable(context.Background())
	require.NoError(t, err)
	defer tbl.Release()

	result, ok := tbl.Column(0).Data().Chunk(0).(*array.Decimal128)
	require.True(t, ok)
	require.Len(t, result.Values(), 2)
	assert.True(t, result.IsNull(0))
	assert.Equal(t, decimal128.FromI64(42), result.Value(1))
}

func TestDecimalIntegerPrecisionSlice(t *testing.T) {
	for _, tc := range []struct {
		dtype     arrow.DataType
		physical  parquet.Type
		precision int32
		values    string
	}{
		{&arrow.Decimal32Type{Precision: 9}, parquet.Types.Int32, 5, `[-100000, 99999, 0, -99999, 100000, -100001]`},
		{&arrow.Decimal64Type{Precision: 18}, parquet.Types.Int64, 12, `[-1000000000000, 999999999999, 0, -999999999999, 1000000000000, -1000000000001]`},
	} {
		t.Run(tc.dtype.Name(), func(t *testing.T) {
			values, _, err := array.FromJSON(memory.DefaultAllocator, tc.dtype, strings.NewReader(tc.values))
			require.NoError(t, err)
			defer values.Release()

			// Both out-of-range neighbors are outside the slice.
			valid := array.NewSlice(values, 1, 4)
			defer valid.Release()
			require.NoError(t, writeDecimalInteger(valid, tc.physical, tc.precision))

			// Check each sign separately. With both extremes out of range,
			// the writer must still report the first invalid index in the slice.
			for _, invalid := range []struct {
				start, end int64
				want       string
			}{
				{0, 4, "index 0 "},
				{1, 5, "index 3 "},
				{1, 6, "index 3 "},
			} {
				slice := array.NewSlice(values, invalid.start, invalid.end)
				err := writeDecimalInteger(slice, tc.physical, tc.precision)
				slice.Release()
				require.ErrorIs(t, err, arrow.ErrInvalid)
				require.ErrorContains(t, err, invalid.want)
			}
		})
	}
}

func TestDecimalIntegerOptionalSlice(t *testing.T) {
	for _, tc := range []struct {
		dtype    arrow.DataType
		physical parquet.Type
	}{
		{&arrow.Decimal32Type{Precision: 9}, parquet.Types.Int32},
		{&arrow.Decimal64Type{Precision: 18}, parquet.Types.Int64},
	} {
		t.Run(tc.dtype.Name(), func(t *testing.T) {
			values, _, err := array.FromJSON(memory.DefaultAllocator, tc.dtype,
				strings.NewReader(`[null,1,2,3,4,5,6,7,8,null,100000,5]`))
			require.NoError(t, err)
			defer values.Release()

			// Use a non-byte-aligned slice with an initially unknown null count.
			for _, end := range []int64{9, 10, 12} {
				arr := array.NewSlice(values, 1, end)
				require.Equal(t, array.UnknownNullCount, arr.Data().NullN())
				_, err := writeDecimalIntegerData(arr, tc.physical, 5, parquet.Repetitions.Optional)
				arr.Release()
				if end == 12 {
					// The first value after the null is out of range.
					require.ErrorIs(t, err, arrow.ErrInvalid)
					require.ErrorContains(t, err, "index 9 ")
				} else {
					require.NoError(t, err)
				}
			}
		})
	}
}

func TestDecimal64NarrowingSlice(t *testing.T) {
	for _, tc := range []struct {
		precision int32
		value     decimal.Decimal64
		want      string
	}{
		{9, 1000000000, "DECIMAL precision 9"},
		{9, -1000000000, "DECIMAL precision 9"},
		{9, 2147483648, "INT32"},
		{9, -2147483649, "INT32"},
		{0, 2147483648, "INT32"},
		{0, -2147483649, "INT32"},
	} {
		builder := array.NewDecimal64Builder(memory.DefaultAllocator, &arrow.Decimal64Type{Precision: 18})
		builder.AppendValues(
			[]decimal.Decimal64{2147483648, -999999999, 1, 2, 3, 4, 5, 6, 999999999, 2147483648, tc.value, 0, -3000000000},
			[]bool{true, true, true, true, true, true, true, true, true, false, true, true, true},
		)
		values := builder.NewArray()
		builder.Release()

		// Exclude the leading overflow and ignore the out-of-range null slot.
		valid := array.NewSlice(values, 1, 10)
		_, err := writeDecimalIntegerData(valid, parquet.Types.Int32, tc.precision, parquet.Repetitions.Optional)
		valid.Release()
		require.NoError(t, err)

		// Pair the bad value with zero so only one extreme is invalid.
		// A later overflow must not change the first error.
		for _, end := range []int64{12, 13} {
			invalid := array.NewSlice(values, 1, end)
			_, err = writeDecimalIntegerData(invalid, parquet.Types.Int32, tc.precision, parquet.Repetitions.Optional)
			invalid.Release()
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.ErrorContains(t, err, "index 9 ")
			require.ErrorContains(t, err, tc.want)
		}
		values.Release()
	}
}

func BenchmarkWriteDecimalInteger(b *testing.B) {
	const n = 64 * 1024
	props := parquet.NewWriterProperties(parquet.WithStoreDecimalAsInteger(true), parquet.WithDictionaryDefault(false))
	for _, tt := range []struct {
		name string
		dt   arrow.DecimalType
	}{
		{"decimal32", &arrow.Decimal32Type{Precision: 9, Scale: 2}},
		{"decimal64", &arrow.Decimal64Type{Precision: 18, Scale: 2}},
		{"decimal64_to_int32", &arrow.Decimal64Type{Precision: 9, Scale: 2}},
	} {
		dt := tt.dt
		for _, tc := range []struct {
			name      string
			nullable  bool
			nullEvery int
		}{
			{"required", false, 0},
			{"optional", true, 0},
			{"one_percent_nulls", true, 100},
			{"alternating_nulls", true, 2},
		} {
			b.Run(tt.name+"/"+tc.name, func(b *testing.B) {
				builder := array.NewBuilder(memory.DefaultAllocator, dt)
				defer builder.Release()
				builder.Reserve(n)
				for i := range n {
					if tc.nullEvery != 0 && i%tc.nullEvery == 0 {
						builder.AppendNull()
						continue
					}
					switch ab := builder.(type) {
					case *array.Decimal32Builder:
						ab.Append(decimal.Decimal32(i - n/2))
					case *array.Decimal64Builder:
						ab.Append(decimal.Decimal64(i - n/2))
					}
				}
				arr := builder.NewArray()
				defer arr.Release()
				sc := arrow.NewSchema([]arrow.Field{{Name: "v", Type: dt, Nullable: tc.nullable}}, nil)
				tbl := array.NewTableFromSlice(sc, [][]arrow.Array{{arr}})
				defer tbl.Release()
				b.ReportAllocs()
				for b.Loop() {
					if err := pqarrow.WriteTable(tbl, io.Discard, n, props, pqarrow.DefaultWriterProps()); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
