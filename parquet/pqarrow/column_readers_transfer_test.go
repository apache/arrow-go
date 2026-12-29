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
	"math/big"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

type integerTransferRecordReader struct {
	file.RecordReader
	physicalType parquet.Type
	values       []byte
	valuesBuf    *memory.Buffer
	validBits    []byte
	nullCount    int64
	length       int
}

func (r *integerTransferRecordReader) ValuesWritten() int { return r.length }
func (r *integerTransferRecordReader) Type() parquet.Type { return r.physicalType }
func (r *integerTransferRecordReader) Values() []byte     { return r.values }
func (r *integerTransferRecordReader) NullCount() int64   { return r.nullCount }
func (r *integerTransferRecordReader) ReleaseValidBits() *memory.Buffer {
	if r.validBits == nil {
		return nil
	}
	return memory.NewBufferBytes(r.validBits)
}
func (r *integerTransferRecordReader) ReleaseValues() *memory.Buffer {
	buf := r.valuesBuf
	r.valuesBuf = nil
	return buf
}

type binaryTransferRecordReader struct {
	file.BinaryRecordReader
	chunks []arrow.Array
}

func (r *binaryTransferRecordReader) GetBuilderChunks() []arrow.Array {
	out := make([]arrow.Array, len(r.chunks))
	for i, c := range r.chunks {
		c.Retain()
		out[i] = c
	}
	return out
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
	case arrow.DECIMAL32:
		requireConvertedValues(t, arrow.Decimal32Traits.CastFromBytes(buf), values)
	case arrow.DECIMAL64:
		requireConvertedValues(t, arrow.Decimal64Traits.CastFromBytes(buf), values)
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

		data128, err := transferDecimalInteger(rdr, &arrow.Decimal128Type{Precision: 9})
		require.NoError(t, err)
		defer data128.Release()
		got128 := arrow.Decimal128Traits.CastFromBytes(data128.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal128.FromI64(int64(value)), got128[i])
		}

		data256, err := transferDecimalInteger(rdr, &arrow.Decimal256Type{Precision: 9})
		require.NoError(t, err)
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

		data128, err := transferDecimalInteger(rdr, &arrow.Decimal128Type{Precision: 18})
		require.NoError(t, err)
		defer data128.Release()
		got128 := arrow.Decimal128Traits.CastFromBytes(data128.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal128.FromI64(value), got128[i])
		}

		data256, err := transferDecimalInteger(rdr, &arrow.Decimal256Type{Precision: 18})
		require.NoError(t, err)
		defer data256.Release()
		got256 := arrow.Decimal256Traits.CastFromBytes(data256.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal256.FromI64(value), got256[i])
		}
	})

	t.Run("int64 to decimal32", func(t *testing.T) {
		values := []int64{math.MinInt32, -1, 0, 1, math.MaxInt32}
		rdr := &integerTransferRecordReader{
			physicalType: parquet.Types.Int64,
			values:       arrow.Int64Traits.CastToBytes(values),
			length:       len(values),
		}

		data, err := transferDecimalInteger(rdr, &arrow.Decimal32Type{Precision: 9})
		require.NoError(t, err)
		defer data.Release()
		got := arrow.Decimal32Traits.CastFromBytes(data.Buffers()[1].Bytes())
		for i, value := range values {
			require.Equal(t, decimal.Decimal32(value), got[i])
		}
	})

	t.Run("int64 to decimal32 overflow", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			val  int64
		}{
			{"above max int32", math.MaxInt32 + 1},
			{"below min int32", math.MinInt32 - 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				values := []int64{0, tc.val}
				rdr := &integerTransferRecordReader{
					physicalType: parquet.Types.Int64,
					values:       arrow.Int64Traits.CastToBytes(values),
					length:       len(values),
				}

				data, err := transferDecimalInteger(rdr, &arrow.Decimal32Type{Precision: 9})
				require.Nil(t, data)
				require.ErrorIs(t, err, arrow.ErrInvalid)
				require.Contains(t, err.Error(), "overflows Decimal32")
			})
		}
	})

	t.Run("int64 to decimal32 ignores null overflow", func(t *testing.T) {
		values := []int64{42, math.MaxInt64}
		rdr := &integerTransferRecordReader{
			physicalType: parquet.Types.Int64,
			values:       arrow.Int64Traits.CastToBytes(values),
			validBits:    []byte{0b00000001},
			nullCount:    1,
			length:       len(values),
		}

		data, err := transferDecimalInteger(rdr, &arrow.Decimal32Type{Precision: 9})
		require.NoError(t, err)
		defer data.Release()
		got := arrow.Decimal32Traits.CastFromBytes(data.Buffers()[1].Bytes())
		require.Equal(t, decimal.Decimal32(42), got[0])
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
		{"Int32ToDecimal32", parquet.Types.Int32, &arrow.Decimal32Type{Precision: 9, Scale: 2}, true},
		{"Int64ToUint64", parquet.Types.Int64, arrow.PrimitiveTypes.Uint64, true},
		{"Int64ToTime64us", parquet.Types.Int64, arrow.FixedWidthTypes.Time64us, true},
		{"Int64ToDecimal64", parquet.Types.Int64, &arrow.Decimal64Type{Precision: 18, Scale: 4}, true},
		{"Int64ToUint32Fallback", parquet.Types.Int64, arrow.PrimitiveTypes.Uint32, false},
		{"Int64ToDate32Fallback", parquet.Types.Int64, arrow.FixedWidthTypes.Date32, false},
		{"Int64ToTime32Fallback", parquet.Types.Int64, arrow.FixedWidthTypes.Time32ms, false},
		{"Int32ToUint64Fallback", parquet.Types.Int32, arrow.PrimitiveTypes.Uint64, false},
		{"Int32ToTime64Fallback", parquet.Types.Int32, arrow.FixedWidthTypes.Time64us, false},
		{"Int32ToDecimal64Fallback", parquet.Types.Int32, &arrow.Decimal64Type{Precision: 18, Scale: 4}, false},
	}

	int32Descr := schema.NewColumn(schema.NewInt32Node("c", parquet.Repetitions.Optional, -1), 1, 0)
	int64Descr := schema.NewColumn(schema.NewInt64Node("c", parquet.Repetitions.Optional, -1), 1, 0)

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			var raw []byte
			var length int
			var descr *schema.Column
			if tc.physicalType == parquet.Types.Int32 {
				raw = arrow.Int32Traits.CastToBytes(int32Values)
				length = len(int32Values)
				descr = int32Descr
			} else {
				raw = arrow.Int64Traits.CastToBytes(int64Values)
				length = len(int64Values)
				descr = int64Descr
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

			chunked, err := transferColumnData(rdr, tc.dt, descr, mem)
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

func bigEndianTwosComplementToBigInt(b []byte) *big.Int {
	v := new(big.Int).SetBytes(b)
	if len(b) > 0 && b[0]&0x80 != 0 {
		mod := new(big.Int).Lsh(big.NewInt(1), uint(len(b)*8))
		v.Sub(v, mod)
	}
	return v
}

func makeWidthTestBytes(width int) [][]byte {
	zero := make([]byte, width)

	one := make([]byte, width)
	one[width-1] = 1

	minusOne := make([]byte, width)
	for i := range minusOne {
		minusOne[i] = 0xff
	}

	maxPos := make([]byte, width)
	maxPos[0] = 0x7f
	for i := 1; i < width; i++ {
		maxPos[i] = 0xff
	}

	minNeg := make([]byte, width)
	minNeg[0] = 0x80

	posPattern := make([]byte, width)
	posPattern[0] = 0x12
	for i := 1; i < width; i++ {
		posPattern[i] = byte(0x30 + i*17)
	}

	negPattern := make([]byte, width)
	negPattern[0] = 0x92
	for i := 1; i < width; i++ {
		negPattern[i] = byte(0xa5 ^ (i * 29))
	}

	signEdgePos := make([]byte, width)
	signEdgePos[0] = 0x7f

	signEdgeNeg := make([]byte, width)
	signEdgeNeg[0] = 0x80
	signEdgeNeg[width-1] = 0x01

	return [][]byte{zero, one, minusOne, maxPos, minNeg, posPattern, negPattern, signEdgePos, signEdgeNeg}
}

func TestTransferDecimalBytes(t *testing.T) {
	dec32Type := &arrow.Decimal32Type{Precision: 9, Scale: 4}
	dec64Type := &arrow.Decimal64Type{Precision: 18, Scale: 4}
	dec128Type := &arrow.Decimal128Type{Precision: 38, Scale: 4}
	dec256Type := &arrow.Decimal256Type{Precision: 76, Scale: 4}

	verifyChunked := func(t *testing.T, dt arrow.DataType, input arrow.Array, raws [][]byte, valid []bool) {
		t.Helper()
		rdr := &binaryTransferRecordReader{chunks: []arrow.Array{input}}
		chunked, err := transferDecimalBytes(rdr, dt)
		require.NoError(t, err)
		defer chunked.Release()

		require.Len(t, chunked.Chunks(), 1)
		got := chunked.Chunk(0)
		require.Equal(t, len(raws), got.Len())

		wantNulls := 0
		for _, v := range valid {
			if !v {
				wantNulls++
			}
		}
		require.Equal(t, wantNulls, got.NullN())

		for i := range raws {
			if !valid[i] {
				require.Truef(t, got.IsNull(i), "row %d expected null", i)
				continue
			}
			require.Falsef(t, got.IsNull(i), "row %d expected valid", i)
			want := bigEndianTwosComplementToBigInt(raws[i])
			switch arr := got.(type) {
			case *array.Decimal32:
				require.Equal(t, want.String(), fmt.Sprint(arr.Value(i)), "row %d raw=%x", i, raws[i])
			case *array.Decimal64:
				require.Equal(t, want.String(), fmt.Sprint(arr.Value(i)), "row %d raw=%x", i, raws[i])
			case *array.Decimal128:
				require.Equal(t, want.String(), arr.Value(i).BigInt().String(), "row %d raw=%x", i, raws[i])
			case *array.Decimal256:
				require.Equal(t, want.String(), arr.Value(i).BigInt().String(), "row %d raw=%x", i, raws[i])
			default:
				t.Fatalf("unexpected output array type %T", got)
			}
		}
	}

	type nullMode struct {
		name   string
		isNull func(i int) bool
	}
	nullModes := []nullMode{
		{"dense", func(int) bool { return false }},
		{"half_null", func(i int) bool { return i%2 == 0 }},
		{"all_null", func(int) bool { return true }},
	}

	decTargets := []struct {
		name     string
		dt       arrow.DataType
		maxWidth int
	}{
		{"Decimal32", dec32Type, 4},
		{"Decimal64", dec64Type, 8},
		{"Decimal128", dec128Type, 16},
		{"Decimal256", dec256Type, 32},
	}

	t.Run("FixedSizeBinary_AllWidths", func(t *testing.T) {
		for _, target := range decTargets {
			t.Run(target.name, func(t *testing.T) {
				for width := 1; width <= target.maxWidth; width++ {
					samples := makeWidthTestBytes(width)
					for _, nm := range nullModes {
						mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
						bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: width})
						valid := make([]bool, len(samples))
						for i, raw := range samples {
							if nm.isNull(i) {
								bldr.AppendNull()
							} else {
								bldr.Append(raw)
								valid[i] = true
							}
						}
						arr := bldr.NewArray()
						bldr.Release()

						verifyChunked(t, target.dt, arr, samples, valid)

						// Sliced with non-zero offset (tests both value and null bitmap offset).
						sliced := array.NewSlice(arr, 3, int64(len(samples)-1))
						verifyChunked(t, target.dt, sliced, samples[3:len(samples)-1], valid[3:len(samples)-1])
						sliced.Release()
						arr.Release()
						mem.AssertSize(t, 0)
					}
				}
			})
		}
	})

	t.Run("BinaryAndLargeBinary", func(t *testing.T) {
		for _, target := range decTargets {
			var samples [][]byte
			for w := 1; w <= target.maxWidth; w++ {
				samples = append(samples, makeWidthTestBytes(w)...)
			}
			for _, binType := range []arrow.BinaryDataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
				for _, nm := range nullModes {
					t.Run(fmt.Sprintf("%s/%s/%s", target.name, binType.Name(), nm.name), func(t *testing.T) {
						mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
						defer mem.AssertSize(t, 0)

						bldr := array.NewBinaryBuilder(mem, binType)
						valid := make([]bool, len(samples))
						for i, raw := range samples {
							if nm.isNull(i) {
								bldr.AppendNull()
							} else {
								bldr.Append(raw)
								valid[i] = true
							}
						}
						arr := bldr.NewArray()
						bldr.Release()
						defer arr.Release()

						verifyChunked(t, target.dt, arr, samples, valid)

						sliced := array.NewSlice(arr, 5, int64(len(samples)-3))
						defer sliced.Release()
						verifyChunked(t, target.dt, sliced, samples[5:len(samples)-3], valid[5:len(samples)-3])
					})
				}
			}
		}
	})

	t.Run("SlicedNullableWithZeroNullsInSlice", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		samples := makeWidthTestBytes(8)
		bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 8})
		bldr.AppendNull() // index 0 is null, rest are valid
		for _, raw := range samples {
			bldr.Append(raw)
		}
		arr := bldr.NewArray()
		bldr.Release()
		defer arr.Release()

		sliced := array.NewSlice(arr, 1, int64(1+len(samples)))
		defer sliced.Release()
		require.Equal(t, 0, sliced.NullN())
		require.NotNil(t, sliced.Data().Buffers()[0])

		allValid := make([]bool, len(samples))
		for i := range allValid {
			allValid[i] = true
		}
		verifyChunked(t, dec64Type, sliced, samples, allValid)
		verifyChunked(t, dec128Type, sliced, samples, allValid)
		verifyChunked(t, dec256Type, sliced, samples, allValid)
	})

	t.Run("EmptyChunk", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		for _, dt := range []arrow.DataType{dec32Type, dec64Type, dec128Type, dec256Type} {
			bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: 16})
			arr := bldr.NewArray()
			bldr.Release()
			verifyChunked(t, dt, arr, nil, nil)
			arr.Release()

			bbldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
			barr := bbldr.NewArray()
			bbldr.Release()
			verifyChunked(t, dt, barr, nil, nil)
			barr.Release()
		}
	})
}

func TestTransferDecimalBytesErrors(t *testing.T) {
	dec32Type := &arrow.Decimal32Type{Precision: 9, Scale: 2}
	dec64Type := &arrow.Decimal64Type{Precision: 18, Scale: 2}
	dec128Type := &arrow.Decimal128Type{Precision: 38, Scale: 2}
	dec256Type := &arrow.Decimal256Type{Precision: 76, Scale: 2}

	t.Run("ZeroLengthByteArray", func(t *testing.T) {
		for _, binType := range []arrow.BinaryDataType{arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary} {
			for _, dt := range []arrow.DataType{dec32Type, dec64Type, dec128Type, dec256Type} {
				for _, withNull := range []bool{false, true} {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					bldr := array.NewBinaryBuilder(mem, binType)
					if withNull {
						bldr.AppendNull()
					}
					bldr.Append([]byte{0x01})
					bldr.Append([]byte{})
					arr := bldr.NewArray()
					bldr.Release()

					rdr := &binaryTransferRecordReader{chunks: []arrow.Array{arr}}
					_, err := transferDecimalBytes(rdr, dt)
					require.ErrorContains(t, err, "invalid BYTEARRAY length")
					arr.Release()
					mem.AssertSize(t, 0)
				}
			}
		}
	})

	t.Run("OversizedByteArray", func(t *testing.T) {
		for _, tc := range []struct {
			dt      arrow.DataType
			badSize int
			isErr   bool
		}{
			{dec32Type, 5, true},
			{dec64Type, 9, true},
			{dec128Type, 17, false},
			{dec256Type, 33, true},
		} {
			for _, withNull := range []bool{false, true} {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
				if withNull {
					bldr.AppendNull()
				}
				bldr.Append(make([]byte, tc.badSize))
				arr := bldr.NewArray()
				bldr.Release()

				rdr := &binaryTransferRecordReader{chunks: []arrow.Array{arr}}
				_, err := transferDecimalBytes(rdr, tc.dt)
				require.Error(t, err)
				if tc.isErr {
					require.ErrorIs(t, err, arrow.ErrInvalid)
				}
				arr.Release()
				mem.AssertSize(t, 0)
			}
		}
	})

	t.Run("InvalidWidthFixedSizeBinary", func(t *testing.T) {
		for _, tc := range []struct {
			dt      arrow.DataType
			badSize int
			isErr   bool
		}{
			{dec32Type, 0, true},
			{dec32Type, 5, true},
			{dec64Type, 0, true},
			{dec64Type, 9, true},
			{dec128Type, 0, false},
			{dec128Type, 17, false},
			{dec256Type, 0, true},
			{dec256Type, 33, true},
		} {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			bldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: tc.badSize})
			bldr.Append(make([]byte, tc.badSize))
			arr := bldr.NewArray()
			bldr.Release()

			rdr := &binaryTransferRecordReader{chunks: []arrow.Array{arr}}
			_, err := transferDecimalBytes(rdr, tc.dt)
			require.Error(t, err)
			if tc.isErr && tc.badSize > 0 {
				require.ErrorIs(t, err, arrow.ErrInvalid)
			}
			arr.Release()

			// All-null invalid-width FixedSizeBinary preserves existing behavior (no error).
			nullBldr := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: tc.badSize})
			nullBldr.AppendNull()
			nullArr := nullBldr.NewArray()
			nullBldr.Release()

			rdrNull := &binaryTransferRecordReader{chunks: []arrow.Array{nullArr}}
			chunked, err := transferDecimalBytes(rdrNull, tc.dt)
			require.NoError(t, err)
			chunked.Release()
			nullArr.Release()
			mem.AssertSize(t, 0)
		}
	})

	t.Run("UnsupportedChunkTypeEvenWhenEmptyOrAllNull", func(t *testing.T) {
		for _, dt := range []arrow.DataType{dec128Type, dec256Type} {
			for _, allNull := range []bool{false, true} {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				bldr := array.NewInt32Builder(mem)
				if allNull {
					bldr.AppendNull()
				}
				arr := bldr.NewArray()
				bldr.Release()

				rdr := &binaryTransferRecordReader{chunks: []arrow.Array{arr}}
				_, err := transferDecimalBytes(rdr, dt)
				require.ErrorIs(t, err, arrow.ErrInvalid)
				arr.Release()
				mem.AssertSize(t, 0)
			}
		}
	})

	t.Run("UnsupportedTargetDataType", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		bldr.Append([]byte{0x01})
		arr := bldr.NewArray()
		bldr.Release()

		rdr := &binaryTransferRecordReader{chunks: []arrow.Array{arr}}
		_, err := transferDecimalBytes(rdr, arrow.PrimitiveTypes.Int64)
		require.ErrorIs(t, err, arrow.ErrNotImplemented)
		arr.Release()
		mem.AssertSize(t, 0)
	})

	t.Run("MultiChunkErrorReleasesAllBuffers", func(t *testing.T) {
		for _, dt := range []arrow.DataType{dec128Type, dec256Type} {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)

			mkBin := func(withNull bool, vals ...[]byte) arrow.Array {
				b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
				defer b.Release()
				if withNull {
					b.AppendNull()
				}
				for _, v := range vals {
					b.Append(v)
				}
				return b.NewArray()
			}

			c0 := mkBin(true, []byte{0x01}, []byte{0xff})
			c1 := mkBin(false, []byte{0x02}, []byte{}) // fails here
			c2 := mkBin(true, []byte{0x03}, []byte{0x04})

			rdr := &binaryTransferRecordReader{chunks: []arrow.Array{c0, c1, c2}}
			_, err := transferDecimalBytes(rdr, dt)
			require.Error(t, err)

			c0.Release()
			c1.Release()
			c2.Release()
			mem.AssertSize(t, 0)
		}
	})
}
