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

package pqarrow

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/stretchr/testify/require"
)

type integerTransferRecordReader struct {
	file.RecordReader
	physicalType parquet.Type
	values       []byte
	valuesBuf    *memory.Buffer
	length       int
}

func (r *integerTransferRecordReader) ValuesWritten() int { return r.length }
func (r *integerTransferRecordReader) Type() parquet.Type { return r.physicalType }
func (r *integerTransferRecordReader) Values() []byte     { return r.values }
func (r *integerTransferRecordReader) NullCount() int64   { return 0 }
func (r *integerTransferRecordReader) ReleaseValidBits() *memory.Buffer {
	return nil
}
func (r *integerTransferRecordReader) ReleaseValues() *memory.Buffer {
	buf := r.valuesBuf
	r.valuesBuf = nil
	return buf
}

func requireConvertedValues[Out arrowInteger, In parquetInteger](t *testing.T, got []Out, values []In) {
	t.Helper()
	require.Len(t, got, len(values))
	for i, value := range values {
		require.Equal(t, Out(value), got[i])
	}
}

func requireConvertedBuffer[In parquetInteger](t *testing.T, buf []byte, values []In, dt arrow.DataType) {
	t.Helper()
	switch dt.ID() {
	case arrow.INT8:
		requireConvertedValues(t, arrow.Int8Traits.CastFromBytes(buf), values)
	case arrow.UINT8:
		requireConvertedValues(t, arrow.Uint8Traits.CastFromBytes(buf), values)
	case arrow.INT16:
		requireConvertedValues(t, arrow.Int16Traits.CastFromBytes(buf), values)
	case arrow.UINT16:
		requireConvertedValues(t, arrow.Uint16Traits.CastFromBytes(buf), values)
	case arrow.UINT32:
		requireConvertedValues(t, arrow.Uint32Traits.CastFromBytes(buf), values)
	case arrow.UINT64:
		requireConvertedValues(t, arrow.Uint64Traits.CastFromBytes(buf), values)
	case arrow.DATE32:
		requireConvertedValues(t, arrow.Date32Traits.CastFromBytes(buf), values)
	case arrow.TIME32:
		requireConvertedValues(t, arrow.Time32Traits.CastFromBytes(buf), values)
	case arrow.TIME64:
		requireConvertedValues(t, arrow.Time64Traits.CastFromBytes(buf), values)
	default:
		t.Fatalf("unexpected data type: %v", dt)
	}
}

func requireIntegerTransfer[In parquetInteger](t *testing.T, rdr file.RecordReader, values []In, dt arrow.DataType) {
	t.Helper()
	data := transferInt(rdr, dt)
	defer data.Release()

	requireConvertedBuffer(t, data.Buffers()[1].Bytes(), values, dt)
}

func TestTransferIntegerValues(t *testing.T) {
	types := []arrow.DataType{
		arrow.PrimitiveTypes.Int8,
		arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Uint64,
		arrow.FixedWidthTypes.Date32,
		arrow.FixedWidthTypes.Time32ms,
		arrow.FixedWidthTypes.Time64us,
	}

	t.Run("int32 physical values", func(t *testing.T) {
		values := []int32{-1 << 31, -32769, -1, 0, 1, 255, 1<<31 - 1}
		rdr := &integerTransferRecordReader{
			physicalType: parquet.Types.Int32,
			values:       arrow.Int32Traits.CastToBytes(values),
			length:       len(values),
		}
		for _, dt := range types {
			t.Run(dt.Name(), func(t *testing.T) {
				requireIntegerTransfer(t, rdr, values, dt)
			})
		}
	})

	t.Run("int64 physical values", func(t *testing.T) {
		values := []int64{-1 << 63, -1<<32 - 1, -1, 0, 1, 1<<32 - 1, 1<<63 - 1}
		rdr := &integerTransferRecordReader{
			physicalType: parquet.Types.Int64,
			values:       arrow.Int64Traits.CastToBytes(values),
			length:       len(values),
		}
		for _, dt := range types {
			t.Run(dt.Name(), func(t *testing.T) {
				requireIntegerTransfer(t, rdr, values, dt)
			})
		}
	})
}

func TestTransferDecimalIntegerValues(t *testing.T) {
	t.Run("int32 physical values", func(t *testing.T) {
		values := []int32{-999_999_999, -1, 0, 1, 999_999_999}
		rdr := &integerTransferRecordReader{
			physicalType: parquet.Types.Int32,
			values:       arrow.Int32Traits.CastToBytes(values),
			length:       len(values),
		}

		data128 := transferDecimalInteger(rdr, &arrow.Decimal128Type{Precision: 9})
		defer data128.Release()
		got128 := arrow.Decimal128Traits.CastFromBytes(data128.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal128.FromI64(int64(value)), got128[i])
		}

		data256 := transferDecimalInteger(rdr, &arrow.Decimal256Type{Precision: 9})
		defer data256.Release()
		got256 := arrow.Decimal256Traits.CastFromBytes(data256.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal256.FromI64(int64(value)), got256[i])
		}
	})

	t.Run("int64 physical values", func(t *testing.T) {
		values := []int64{-999_999_999_999_999_999, -1, 0, 1, 999_999_999_999_999_999}
		rdr := &integerTransferRecordReader{
			physicalType: parquet.Types.Int64,
			values:       arrow.Int64Traits.CastToBytes(values),
			length:       len(values),
		}

		data128 := transferDecimalInteger(rdr, &arrow.Decimal128Type{Precision: 18})
		defer data128.Release()
		got128 := arrow.Decimal128Traits.CastFromBytes(data128.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal128.FromI64(value), got128[i])
		}

		data256 := transferDecimalInteger(rdr, &arrow.Decimal256Type{Precision: 18})
		defer data256.Release()
		got256 := arrow.Decimal256Traits.CastFromBytes(data256.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal256.FromI64(value), got256[i])
		}
	})
}

func TestTransferColumnDataSameWidthDispatch(t *testing.T) {
	int32Values := []int32{math.MinInt32, -1, 0, 1, math.MaxInt32}
	int64Values := []int64{math.MinInt64, -1<<32 - 1, -1, 0, 1, 1<<32 - 1, math.MaxInt64}

	cases := []struct {
		name         string
		physicalType parquet.Type
		dt           arrow.DataType
		expectZC     bool
	}{
		{"Int32ToUint32", parquet.Types.Int32, arrow.PrimitiveTypes.Uint32, true},
		{"Int32ToDate32", parquet.Types.Int32, arrow.FixedWidthTypes.Date32, true},
		{"Int32ToTime32ms", parquet.Types.Int32, arrow.FixedWidthTypes.Time32ms, true},
		{"Int64ToUint64", parquet.Types.Int64, arrow.PrimitiveTypes.Uint64, true},
		{"Int64ToTime64us", parquet.Types.Int64, arrow.FixedWidthTypes.Time64us, true},
		{"Int64ToUint32Fallback", parquet.Types.Int64, arrow.PrimitiveTypes.Uint32, false},
		{"Int64ToDate32Fallback", parquet.Types.Int64, arrow.FixedWidthTypes.Date32, false},
		{"Int64ToTime32Fallback", parquet.Types.Int64, arrow.FixedWidthTypes.Time32ms, false},
		{"Int32ToUint64Fallback", parquet.Types.Int32, arrow.PrimitiveTypes.Uint64, false},
		{"Int32ToTime64Fallback", parquet.Types.Int32, arrow.FixedWidthTypes.Time64us, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			var raw []byte
			var length int
			if tc.physicalType == parquet.Types.Int32 {
				raw = arrow.Int32Traits.CastToBytes(int32Values)
				length = len(int32Values)
			} else {
				raw = arrow.Int64Traits.CastToBytes(int64Values)
				length = len(int64Values)
			}

			valuesBuf := memory.NewResizableBuffer(mem)
			valuesBuf.Resize(len(raw))
			copy(valuesBuf.Bytes(), raw)
			origBytes := valuesBuf.Bytes()

			rdr := &integerTransferRecordReader{
				physicalType: tc.physicalType,
				values:       origBytes,
				valuesBuf:    valuesBuf,
				length:       length,
			}
			defer func() {
				if rdr.valuesBuf != nil {
					rdr.valuesBuf.Release()
				}
			}()

			chunked, err := transferColumnData(rdr, tc.dt, nil, mem)
			require.NoError(t, err)
			defer chunked.Release()

			require.Len(t, chunked.Chunks(), 1)
			buf := chunked.Chunk(0).Data().Buffers()[1].Bytes()
			if tc.expectZC {
				require.Nil(t, rdr.valuesBuf)
				require.Same(t, &origBytes[0], &buf[0])
			} else {
				require.NotNil(t, rdr.valuesBuf)
				require.NotSame(t, &origBytes[0], &buf[0])
			}

			if tc.physicalType == parquet.Types.Int32 {
				requireConvertedBuffer(t, buf, int32Values, tc.dt)
			} else {
				requireConvertedBuffer(t, buf, int64Values, tc.dt)
			}
		})
	}
}

func TestReadSameWidthIntAndTemporalColumns(t *testing.T) {
	const numRows, batchSize = 70, 33

	colSpecs := []struct {
		prefix string
		dt     arrow.DataType
	}{
		{"u32", arrow.PrimitiveTypes.Uint32},
		{"u64", arrow.PrimitiveTypes.Uint64},
		{"d32", arrow.FixedWidthTypes.Date32},
		{"t32ms", arrow.FixedWidthTypes.Time32ms},
		{"t64us", arrow.FixedWidthTypes.Time64us},
	}

	u32Seeds := []uint32{0, 1, 1 << 31, math.MaxUint32, 42, 1<<31 - 1, 1<<31 + 1, math.MaxUint32 - 1}
	u64Seeds := []uint64{0, 1, 1 << 31, 1 << 63, math.MaxUint64, 1<<63 - 1, 1<<63 + 1, math.MaxUint64 - 1}
	d32Seeds := []arrow.Date32{math.MinInt32, -1, 0, 1, 19700, -19700, math.MaxInt32 - 100, math.MaxInt32 - 1}

	buildCol := func(dt arrow.DataType, nullable bool) arrow.Array {
		bldr := array.NewBuilder(memory.DefaultAllocator, dt)
		defer bldr.Release()
		for i := range numRows {
			if nullable && i%3 == 1 {
				bldr.AppendNull()
				continue
			}
			switch b := bldr.(type) {
			case *array.Uint32Builder:
				b.Append(u32Seeds[i%len(u32Seeds)] + uint32(i))
			case *array.Uint64Builder:
				b.Append(u64Seeds[i%len(u64Seeds)] + uint64(i))
			case *array.Date32Builder:
				b.Append(d32Seeds[i%len(d32Seeds)])
			case *array.Time32Builder:
				b.Append(arrow.Time32((i * 1000) % 86400000))
			case *array.Time64Builder:
				b.Append(arrow.Time64(int64(i) * 1000))
			default:
				t.Fatalf("unexpected type: %v", dt)
			}
		}
		return bldr.NewArray()
	}

	var fields []arrow.Field
	var cols []arrow.Array
	for _, spec := range colSpecs {
		for _, nullable := range []bool{false, true} {
			suffix := "req"
			if nullable {
				suffix = "opt"
			}
			fields = append(fields, arrow.Field{
				Name:     fmt.Sprintf("%s_%s", spec.prefix, suffix),
				Type:     spec.dt,
				Nullable: nullable,
			})
			cols = append(cols, buildCol(spec.dt, nullable))
		}
	}
	defer releaseArrays(cols)

	sc := arrow.NewSchema(fields, nil)
	rec := array.NewRecordBatch(sc, cols, numRows)
	defer rec.Release()
	tbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, WriteTable(tbl, &buf, tbl.NumRows(), nil, DefaultWriterProps()))

	readMem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer readMem.AssertSize(t, 0)

	var batches []arrow.RecordBatch
	defer func() {
		for _, b := range batches {
			b.Release()
		}
	}()

	pqRdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(readMem)))
	require.NoError(t, err)

	arrRdr, err := NewFileReader(pqRdr, ArrowReadProperties{BatchSize: batchSize}, readMem)
	require.NoError(t, err)

	recRdr, err := arrRdr.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)

	for recRdr.Next() {
		b := recRdr.RecordBatch()
		b.Retain()
		batches = append(batches, b)
	}
	readErr := recRdr.Err()
	recRdr.Release()
	require.NoError(t, pqRdr.Close())
	require.NoError(t, readErr)

	require.GreaterOrEqual(t, len(batches), 2)
	require.Positive(t, readMem.CurrentAlloc())

	for colIdx := range fields {
		b0 := batches[0].Column(colIdx).Data().Buffers()[1].Bytes()
		b1 := batches[1].Column(colIdx).Data().Buffers()[1].Bytes()
		require.NotSame(t, &b0[0], &b1[0], "col %s batches must not share backing buffer", fields[colIdx].Name)
	}

	var offset int64
	for batchIdx, b := range batches {
		end := offset + b.NumRows()
		want := rec.NewSlice(offset, end)
		require.Truef(t, array.RecordEqual(want, b), "batch %d mismatch", batchIdx)
		want.Release()
		offset = end
	}
	require.EqualValues(t, numRows, offset)
}
