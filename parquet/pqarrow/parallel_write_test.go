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

//go:build !pqarrow_read_only

package pqarrow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/stretchr/testify/require"
)

func buildRichNestedSchema() *arrow.Schema {
	innerStruct := arrow.StructOf(
		arrow.Field{Name: "s_i32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "s_i64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		arrow.Field{Name: "s_f32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		arrow.Field{Name: "s_f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		arrow.Field{Name: "s_str", Type: arrow.BinaryTypes.String, Nullable: true},
		arrow.Field{Name: "s_bool", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
	)
	deepStruct := arrow.StructOf(
		arrow.Field{Name: "a", Type: innerStruct, Nullable: true},
		arrow.Field{Name: "b", Type: innerStruct, Nullable: true},
	)
	listElemStruct := arrow.StructOf(
		arrow.Field{Name: "k", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "v", Type: arrow.BinaryTypes.String, Nullable: true},
	)

	return arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "score", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "flag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "dict_str", Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int32,
			ValueType: arrow.BinaryTypes.String,
		}, Nullable: true},
		{Name: "deep", Type: deepStruct, Nullable: true},
		{Name: "items", Type: arrow.ListOf(listElemStruct), Nullable: true},
		{Name: "vec3", Type: arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Int32), Nullable: true},
		{Name: "attrs", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String), Nullable: true},
	}, nil)
}

func appendInnerStructRow(sb *array.StructBuilder, row int) {
	if row%11 == 0 {
		sb.AppendNull()
		return
	}
	sb.Append(true)
	if row%7 == 0 {
		sb.FieldBuilder(0).(*array.Int32Builder).AppendNull()
	} else {
		sb.FieldBuilder(0).(*array.Int32Builder).Append(int32(row * 3))
	}
	if row%5 == 0 {
		sb.FieldBuilder(1).(*array.Int64Builder).AppendNull()
	} else {
		sb.FieldBuilder(1).(*array.Int64Builder).Append(int64(row * 17))
	}
	sb.FieldBuilder(2).(*array.Float32Builder).Append(float32(row) * 0.25)
	if row%9 == 0 {
		sb.FieldBuilder(3).(*array.Float64Builder).AppendNull()
	} else {
		sb.FieldBuilder(3).(*array.Float64Builder).Append(float64(row) * 1.125)
	}
	if row%6 == 0 {
		sb.FieldBuilder(4).(*array.StringBuilder).AppendNull()
	} else {
		sb.FieldBuilder(4).(*array.StringBuilder).Append(fmt.Sprintf("nested-%d", row%23))
	}
	sb.FieldBuilder(5).(*array.BooleanBuilder).Append(row%2 == 0)
}

func buildRichNestedBatch(mem memory.Allocator, sc *arrow.Schema, startRow, numRows int) arrow.RecordBatch {
	rb := array.NewRecordBuilder(mem, sc)
	defer rb.Release()

	idB := rb.Field(0).(*array.Int64Builder)
	scoreB := rb.Field(1).(*array.Float64Builder)
	flagB := rb.Field(2).(*array.BooleanBuilder)
	labelB := rb.Field(3).(*array.StringBuilder)
	dictB := rb.Field(4).(*array.BinaryDictionaryBuilder)
	deepB := rb.Field(5).(*array.StructBuilder)
	itemsB := rb.Field(6).(*array.ListBuilder)
	itemsElemB := itemsB.ValueBuilder().(*array.StructBuilder)
	vec3B := rb.Field(7).(*array.FixedSizeListBuilder)
	vec3ElemB := vec3B.ValueBuilder().(*array.Int32Builder)
	attrsB := rb.Field(8).(*array.MapBuilder)
	attrsKeyB := attrsB.KeyBuilder().(*array.StringBuilder)
	attrsItemB := attrsB.ItemBuilder().(*array.StringBuilder)

	dictVals := []string{"alpha", "beta", "gamma", "delta", "epsilon"}

	for i := range numRows {
		row := startRow + i
		if row%13 == 0 {
			idB.AppendNull()
		} else {
			idB.Append(int64(row))
		}
		if row%10 == 0 {
			scoreB.AppendNull()
		} else {
			scoreB.Append(float64(row) * 0.5)
		}
		if row%8 == 0 {
			flagB.AppendNull()
		} else {
			flagB.Append(row%3 == 0)
		}
		if row%12 == 0 {
			labelB.AppendNull()
		} else {
			labelB.Append(fmt.Sprintf("row-label-%04d", row%47))
		}
		if row%9 == 0 {
			dictB.AppendNull()
		} else {
			_ = dictB.AppendString(dictVals[row%len(dictVals)])
		}

		if row%15 == 0 {
			deepB.AppendNull()
		} else {
			deepB.Append(true)
			appendInnerStructRow(deepB.FieldBuilder(0).(*array.StructBuilder), row)
			appendInnerStructRow(deepB.FieldBuilder(1).(*array.StructBuilder), row+3)
		}

		switch row % 5 {
		case 0:
			itemsB.AppendNull()
		case 1:
			itemsB.Append(true) // empty list
		default:
			itemsB.Append(true)
			n := (row % 3) + 1
			for j := range n {
				itemsElemB.Append(true)
				itemsElemB.FieldBuilder(0).(*array.Int32Builder).Append(int32(row + j))
				if (row+j)%4 == 0 {
					itemsElemB.FieldBuilder(1).(*array.StringBuilder).AppendNull()
				} else {
					itemsElemB.FieldBuilder(1).(*array.StringBuilder).Append(fmt.Sprintf("item-%d-%d", row, j))
				}
			}
		}

		if row%7 == 0 {
			vec3B.AppendNull()
		} else {
			vec3B.Append(true)
			for j := range 3 {
				if (row+j)%11 == 0 {
					vec3ElemB.AppendNull()
				} else {
					vec3ElemB.Append(int32(row*3 + j))
				}
			}
		}

		if row%6 == 0 {
			attrsB.AppendNull()
		} else {
			attrsB.Append(true)
			n := row % 3
			for j := range n {
				attrsKeyB.Append(fmt.Sprintf("k%d", j))
				if (row+j)%5 == 0 {
					attrsItemB.AppendNull()
				} else {
					attrsItemB.Append(fmt.Sprintf("v-%d-%d", row, j))
				}
			}
		}
	}

	return rb.NewRecordBatch()
}

func writeBatchesBuffered(t *testing.T, mem memory.Allocator, sc *arrow.Schema, batches []arrow.RecordBatch, codec compress.Compression, maxRG int64, maxConc int, extraPQOpts ...parquet.WriterProperty) []byte {
	t.Helper()
	var buf bytes.Buffer
	opts := []parquet.WriterProperty{
		parquet.WithAllocator(mem),
		parquet.WithCompression(codec),
		parquet.WithMaxRowGroupLength(maxRG),
	}
	opts = append(opts, extraPQOpts...)
	pqProps := parquet.NewWriterProperties(opts...)
	arrProps := NewArrowWriterProperties(
		WithAllocator(mem),
		WithStoreSchema(),
		WithMaxConcurrency(maxConc),
	)
	fw, err := NewFileWriter(sc, &buf, pqProps, arrProps)
	require.NoError(t, err)
	for _, b := range batches {
		require.NoError(t, fw.WriteBuffered(b))
	}
	require.NoError(t, fw.Close())
	return buf.Bytes()
}

func readParquetTable(t *testing.T, mem memory.Allocator, data []byte) arrow.Table {
	t.Helper()
	pr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	fr, err := NewFileReader(pr, ArrowReadProperties{}, mem)
	require.NoError(t, err)
	defer fr.ParquetReader().Close()

	tbl, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	return tbl
}

func TestWriteBufferedParallelByteIdentical(t *testing.T) {
	sc := buildRichNestedSchema()
	batchSizes := []int{40, 120, 55} // exercises both single-RG and RG-splitting with maxRG=75

	codecs := []struct {
		name  string
		codec compress.Compression
	}{
		{"uncompressed", compress.Codecs.Uncompressed},
		{"zstd", compress.Codecs.Zstd},
		{"snappy", compress.Codecs.Snappy},
	}

	concurrencies := []int{1, 2, 4, 16, 32}

	for _, tc := range codecs {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			batches := make([]arrow.RecordBatch, len(batchSizes))
			start := 0
			for i, n := range batchSizes {
				batches[i] = buildRichNestedBatch(mem, sc, start, n)
				start += n
			}
			defer func() {
				for _, b := range batches {
					b.Release()
				}
			}()

			serialBytes := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, 0,
				parquet.WithDictionaryDefault(true),
			)
			expectedTbl := readParquetTable(t, mem, serialBytes)
			defer expectedTbl.Release()

			for _, conc := range concurrencies {
				t.Run(fmt.Sprintf("conc_%d", conc), func(t *testing.T) {
					parallelBytes := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, conc,
						parquet.WithDictionaryDefault(true),
					)
					require.True(t, bytes.Equal(serialBytes, parallelBytes),
						"parallel output (maxConcurrency=%d, codec=%s) differs from serial output", conc, tc.name)

					gotTbl := readParquetTable(t, mem, parallelBytes)
					defer gotTbl.Release()
					require.True(t, array.TableEqual(expectedTbl, gotTbl))
				})
			}

			t.Run("page_index_and_dict_fallback", func(t *testing.T) {
				opts := []parquet.WriterProperty{
					parquet.WithDictionaryDefault(true),
					parquet.WithDictionaryPageSizeLimit(64),
					parquet.WithPageIndexEnabled(true),
				}
				serialFallback := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, 0, opts...)
				parallelFallback := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, 4, opts...)
				require.True(t, bytes.Equal(serialFallback, parallelFallback))

				gotTbl := readParquetTable(t, mem, parallelFallback)
				defer gotTbl.Release()
				require.True(t, array.TableEqual(expectedTbl, gotTbl))
			})

			t.Run("bloom_filter", func(t *testing.T) {
				serialBloom := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, 0,
					parquet.WithDictionaryDefault(true),
					parquet.WithBloomFilterEnabled(true),
					parquet.WithMaxBloomFilterBytes(1024),
				)
				parallelBloom := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, 4,
					parquet.WithDictionaryDefault(true),
					parquet.WithBloomFilterEnabled(true),
					parquet.WithMaxBloomFilterBytes(1024),
				)
				require.True(t, bytes.Equal(serialBloom, parallelBloom))
			})

			t.Run("content_defined_chunking", func(t *testing.T) {
				opts := []parquet.WriterProperty{
					parquet.WithDictionaryDefault(true),
					parquet.WithContentDefinedChunking(parquet.DefaultCDCOptions()),
				}
				serialCDC := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, 0, opts...)
				parallelCDC := writeBatchesBuffered(t, mem, sc, batches, tc.codec, 75, 4, opts...)
				require.True(t, bytes.Equal(serialCDC, parallelCDC))

				gotTbl := readParquetTable(t, mem, parallelCDC)
				defer gotTbl.Release()
				require.True(t, array.TableEqual(expectedTbl, gotTbl))
			})
		})
	}
}

func makeUnknownNullCountInt64Array(mem memory.Allocator, n int) arrow.Array {
	b := array.NewInt64Builder(mem)
	defer b.Release()
	for i := range n {
		if i%5 == 0 {
			b.AppendNull()
		} else {
			b.Append(int64(i * 11))
		}
	}
	base := b.NewArray()
	defer base.Release()

	data := array.NewData(
		base.DataType(),
		base.Len(),
		base.Data().Buffers(),
		nil,
		array.UnknownNullCount,
		base.Data().Offset(),
	)
	defer data.Release()
	return array.MakeFromData(data)
}

func makeUnknownNullCountStringArray(mem memory.Allocator, n int) arrow.Array {
	b := array.NewStringBuilder(mem)
	defer b.Release()
	for i := range n {
		if i%4 == 0 {
			b.AppendNull()
		} else {
			b.Append(fmt.Sprintf("val-%d", i%17))
		}
	}
	base := b.NewArray()
	defer base.Release()

	data := array.NewData(
		base.DataType(),
		base.Len(),
		base.Data().Buffers(),
		nil,
		array.UnknownNullCount,
		base.Data().Offset(),
	)
	defer data.Release()
	return array.MakeFromData(data)
}

func makeUnknownNullCountDictArray(mem memory.Allocator, dt *arrow.DictionaryType, n int) arrow.Array {
	b := array.NewDictionaryBuilder(mem, dt).(*array.BinaryDictionaryBuilder)
	defer b.Release()
	for i := range n {
		if i%3 == 0 {
			b.AppendNull()
		} else {
			_ = b.AppendString(fmt.Sprintf("dict-%d", i%7))
		}
	}
	base := b.NewArray()
	defer base.Release()

	data := array.NewData(
		base.DataType(),
		base.Len(),
		base.Data().Buffers(),
		nil,
		array.UnknownNullCount,
		base.Data().Offset(),
	)
	data.SetDictionary(base.Data().Dictionary().(*array.Data))
	defer data.Release()
	return array.NewDictionaryData(data)
}

func buildAliasedBatch(t *testing.T, mem memory.Allocator, sc *arrow.Schema, n int) arrow.RecordBatch {
	t.Helper()
	dictType := sc.Field(4).Type.(*arrow.DictionaryType)
	sharedInt := makeUnknownNullCountInt64Array(mem, n)
	defer sharedInt.Release()
	sharedStr := makeUnknownNullCountStringArray(mem, n)
	defer sharedStr.Release()
	sharedDict := makeUnknownNullCountDictArray(mem, dictType, n)
	defer sharedDict.Release()

	require.Equal(t, array.UnknownNullCount, sharedInt.Data().NullN())
	require.Equal(t, array.UnknownNullCount, sharedStr.Data().NullN())
	require.Equal(t, array.UnknownNullCount, sharedDict.Data().NullN())

	listType := arrow.ListOf(dictType)
	offsetsBuf := memory.NewResizableBuffer(mem)
	defer offsetsBuf.Release()
	offsetsBuf.Resize((n + 1) * arrow.Int32SizeBytes)
	offsets := arrow.Int32Traits.CastFromBytes(offsetsBuf.Bytes())
	for i := range n + 1 {
		offsets[i] = int32(i)
	}
	dictListData := array.NewData(
		listType,
		n,
		[]*memory.Buffer{nil, offsetsBuf},
		[]arrow.ArrayData{sharedDict.Data()},
		0,
		0,
	)
	defer dictListData.Release()

	structType := sc.Field(6).Type.(*arrow.StructType)
	// Reuse sharedInt's null bitmap for the struct validity bitmap so both the
	// struct and its aliased children start with UnknownNullCount.
	structData := array.NewData(
		structType,
		n,
		[]*memory.Buffer{sharedInt.Data().Buffers()[0]},
		[]arrow.ArrayData{sharedInt.Data(), sharedStr.Data(), sharedInt.Data(), sharedDict.Data(), dictListData},
		array.UnknownNullCount,
		0,
	)
	defer structData.Release()
	sharedStruct := array.NewStructData(structData)
	defer sharedStruct.Release()

	return array.NewRecordBatch(sc, []arrow.Array{
		sharedInt,
		sharedInt,
		sharedStr,
		sharedStr,
		sharedDict,
		sharedDict,
		sharedStruct,
		sharedStruct,
	}, int64(n))
}

func TestWriteBufferedParallelAliasedArrays(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.BinaryTypes.String,
	}
	structType := arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
		arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		arrow.Field{Name: "d", Type: dictType, Nullable: true},
		arrow.Field{Name: "dict_list", Type: arrow.ListOf(dictType), Nullable: true},
	)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "i1", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "i2", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "s1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "s2", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "d1", Type: dictType, Nullable: true},
		{Name: "d2", Type: dictType, Nullable: true},
		{Name: "st1", Type: structType, Nullable: true},
		{Name: "st2", Type: structType, Nullable: true},
	}, nil)

	serialBatch := buildAliasedBatch(t, mem, sc, 256)
	defer serialBatch.Release()
	parallelBatch := buildAliasedBatch(t, mem, sc, 256)
	defer parallelBatch.Release()

	serialBytes := writeBatchesBuffered(t, mem, sc, []arrow.RecordBatch{serialBatch}, compress.Codecs.Zstd, 1000, 0)
	parallelBytes := writeBatchesBuffered(t, mem, sc, []arrow.RecordBatch{parallelBatch}, compress.Codecs.Zstd, 1000, 4)

	require.True(t, bytes.Equal(serialBytes, parallelBytes))
}

func TestWriteBufferedParallelRepeatedBatches(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const numCols = 12
	fields := make([]arrow.Field, numCols)
	for i := range numCols {
		if i%2 == 0 {
			fields[i] = arrow.Field{Name: fmt.Sprintf("i%d", i), Type: arrow.PrimitiveTypes.Int64, Nullable: true}
		} else {
			fields[i] = arrow.Field{Name: fmt.Sprintf("s%d", i), Type: arrow.BinaryTypes.String, Nullable: true}
		}
	}
	sc := arrow.NewSchema(fields, nil)

	rb := array.NewRecordBuilder(mem, sc)
	defer rb.Release()
	for r := range 64 {
		for c := range numCols {
			if c%2 == 0 {
				rb.Field(c).(*array.Int64Builder).Append(int64(r*numCols + c))
			} else {
				rb.Field(c).(*array.StringBuilder).Append(fmt.Sprintf("v-%d-%d", r, c))
			}
		}
	}
	batch := rb.NewRecordBatch()
	defer batch.Release()

	var serialBuf, parallelBuf bytes.Buffer
	serialFW, err := NewFileWriter(sc, &serialBuf,
		parquet.NewWriterProperties(parquet.WithAllocator(mem)),
		NewArrowWriterProperties(WithAllocator(mem), WithMaxConcurrency(0)),
	)
	require.NoError(t, err)
	parallelFW, err := NewFileWriter(sc, &parallelBuf,
		parquet.NewWriterProperties(parquet.WithAllocator(mem)),
		NewArrowWriterProperties(WithAllocator(mem), WithMaxConcurrency(4)),
	)
	require.NoError(t, err)

	for range 20 {
		require.NoError(t, serialFW.WriteBuffered(batch))
		require.NoError(t, parallelFW.WriteBuffered(batch))
	}

	require.Equal(t, serialFW.RowGroupEstimatedBufferedBytes(), parallelFW.RowGroupEstimatedBufferedBytes())

	require.NoError(t, serialFW.Close())
	require.NoError(t, parallelFW.Close())
	require.True(t, bytes.Equal(serialBuf.Bytes(), parallelBuf.Bytes()))
}

type failingWriter struct {
	limit   int
	written int
	err     error
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.written+len(p) > w.limit {
		return 0, w.err
	}
	w.written += len(p)
	return len(p), nil
}

func TestWriteBufferedParallelErrorCleanup(t *testing.T) {
	t.Run("encode_error", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		sc := arrow.NewSchema([]arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true},
			{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "c", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		}, nil)

		rb := array.NewRecordBuilder(mem, sc)
		defer rb.Release()
		for i := range 32 {
			rb.Field(0).(*array.Int64Builder).Append(int64(i))
			// Non-multiple of 1e6 nanoseconds triggers truncation error when coercing to ms
			rb.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(i*1_000_000 + 1))
			rb.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("s-%d", i))
			rb.Field(3).(*array.Float64Builder).Append(float64(i))
		}
		batch := rb.NewRecordBatch()
		defer batch.Release()

		var buf bytes.Buffer
		fw, err := NewFileWriter(sc, &buf,
			parquet.NewWriterProperties(parquet.WithAllocator(mem)),
			NewArrowWriterProperties(
				WithAllocator(mem),
				WithCoerceTimestamps(arrow.Millisecond),
				WithTruncatedTimestamps(false),
				WithMaxConcurrency(4),
			),
		)
		require.NoError(t, err)

		err = fw.WriteBuffered(batch)
		require.Error(t, err)
		require.Contains(t, err.Error(), "lose data")

		// Close is idempotent after WriteBuffered's internal cleanup.
		closeErr1 := fw.Close()
		closeErr2 := fw.Close()
		require.Equal(t, closeErr1, closeErr2)
	})

	t.Run("failing_sink_on_flush", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		sc := arrow.NewSchema([]arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "c", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			{Name: "d", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		}, nil)

		rb := array.NewRecordBuilder(mem, sc)
		defer rb.Release()
		for i := range 64 {
			rb.Field(0).(*array.Int64Builder).Append(int64(i))
			rb.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("val-%06d", i))
			rb.Field(2).(*array.Float64Builder).Append(float64(i))
			rb.Field(3).(*array.Int32Builder).Append(int32(i))
		}
		batch := rb.NewRecordBatch()
		defer batch.Release()

		sinkErr := errors.New("disk full")
		sink := &failingWriter{limit: 16, err: sinkErr}
		fw, err := NewFileWriter(sc, sink,
			parquet.NewWriterProperties(parquet.WithAllocator(mem), parquet.WithMaxRowGroupLength(32)),
			NewArrowWriterProperties(WithAllocator(mem), WithMaxConcurrency(4)),
		)
		require.NoError(t, err)

		err = fw.WriteBuffered(batch)
		require.ErrorIs(t, err, sinkErr)

		closeErr1 := fw.Close()
		closeErr2 := fw.Close()
		require.Equal(t, closeErr1, closeErr2)
	})
}

func TestWriteBufferedParallelBoundsObserverOrder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc := buildRichNestedSchema()
	batch1 := buildRichNestedBatch(mem, sc, 0, 60)
	defer batch1.Release()
	batch2 := buildRichNestedBatch(mem, sc, 60, 90)
	defer batch2.Release()
	batches := []arrow.RecordBatch{batch1, batch2}

	collectBounds := func(maxConc int) ([]byte, []parquet.ColumnChunkBounds) {
		var observed []parquet.ColumnChunkBounds
		var inCallback atomic.Bool
		out := writeBatchesBuffered(t, mem, sc, batches, compress.Codecs.Zstd, 75, maxConc,
			parquet.WithDictionaryDefault(true),
			parquet.WithColumnChunkBoundsObserver(func(b parquet.ColumnChunkBounds) {
				require.False(t, inCallback.Swap(true), "observer called concurrently")
				defer inCallback.Store(false)
				observed = append(observed, b)
			}),
		)
		return out, observed
	}

	serialBytes, serialBounds := collectBounds(0)
	parallelBytes, parallelBounds := collectBounds(8)

	require.True(t, bytes.Equal(serialBytes, parallelBytes))
	require.NotEmpty(t, serialBounds)
	require.Equal(t, serialBounds, parallelBounds)

	// Verify strictly increasing column order within each row group.
	for i := 1; i < len(parallelBounds); i++ {
		prev, cur := parallelBounds[i-1], parallelBounds[i]
		if prev.RowGroup == cur.RowGroup {
			require.Less(t, prev.Column, cur.Column, "bounds callbacks out of column order in row group %d", cur.RowGroup)
		} else {
			require.Less(t, prev.RowGroup, cur.RowGroup)
		}
	}
}

func TestWriteBufferedParallelEncrypted(t *testing.T) {
	const (
		footerKey = "0123456789012345"
		colKey1   = "1234567890123450"
		colKey2   = "1234567890123451"
	)

	uniqueSchema := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "c2", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c3", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	dupSchema := arrow.NewSchema([]arrow.Field{
		{Name: "x", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "x", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "x", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "y", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "y", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	buildBatch := func(mem memory.Allocator, sc *arrow.Schema, n int) arrow.RecordBatch {
		rb := array.NewRecordBuilder(mem, sc)
		defer rb.Release()
		for r := range n {
			for c := range sc.NumFields() {
				switch sc.Field(c).Type.ID() {
				case arrow.INT64:
					rb.Field(c).(*array.Int64Builder).Append(int64(r*10 + c))
				case arrow.STRING:
					rb.Field(c).(*array.StringBuilder).Append(fmt.Sprintf("enc-c%d-r%04d", c, r))
				}
			}
		}
		return rb.NewRecordBatch()
	}

	cases := []struct {
		name      string
		sc        *arrow.Schema
		perColumn bool
	}{
		{"unique_uniform", uniqueSchema, false},
		{"unique_per_column", uniqueSchema, true},
		{"duplicate_uniform", dupSchema, false},
		{"duplicate_per_column", dupSchema, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			batch := buildBatch(mem, tc.sc, 256)
			defer batch.Release()

			var encProps *parquet.FileEncryptionProperties
			var decProps *parquet.FileDecryptionProperties
			if tc.perColumn {
				encCols := make(parquet.ColumnPathToEncryptionPropsMap)
				decCols := make(parquet.ColumnPathToDecryptionPropsMap)
				firstCol := tc.sc.Field(0).Name
				lastCol := tc.sc.Field(tc.sc.NumFields() - 1).Name
				encCols[firstCol] = parquet.NewColumnEncryptionProperties(firstCol, parquet.WithKey(colKey1), parquet.WithKeyID("k1"))
				encCols[lastCol] = parquet.NewColumnEncryptionProperties(lastCol, parquet.WithKey(colKey2), parquet.WithKeyID("k2"))
				decCols[firstCol] = parquet.NewColumnDecryptionProperties(firstCol, parquet.WithDecryptKey(colKey1))
				decCols[lastCol] = parquet.NewColumnDecryptionProperties(lastCol, parquet.WithDecryptKey(colKey2))
				encProps = parquet.NewFileEncryptionProperties(footerKey,
					parquet.WithFooterKeyMetadata("kf"),
					parquet.WithEncryptedColumns(encCols),
				)
				decProps = parquet.NewFileDecryptionProperties(
					parquet.WithFooterKey(footerKey),
					parquet.WithColumnKeys(decCols),
				)
			} else {
				encProps = parquet.NewFileEncryptionProperties(footerKey, parquet.WithFooterKeyMetadata("kf"))
				decProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(footerKey))
			}

			data := writeBatchesBuffered(t, mem, tc.sc, []arrow.RecordBatch{batch}, compress.Codecs.Zstd, 100, 4,
				parquet.WithEncryptionProperties(encProps),
			)

			rdProps := parquet.NewReaderProperties(mem)
			rdProps.FileDecryptProps = decProps
			pr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(rdProps))
			require.NoError(t, err)
			fr, err := NewFileReader(pr, ArrowReadProperties{}, mem)
			require.NoError(t, err)
			defer fr.ParquetReader().Close()

			gotTbl, err := fr.ReadTable(context.Background())
			require.NoError(t, err)
			defer gotTbl.Release()

			require.Equal(t, batch.NumRows(), gotTbl.NumRows())
			require.Equal(t, batch.NumCols(), gotTbl.NumCols())
			for c := range int(batch.NumCols()) {
				colChunks := gotTbl.Column(c).Data().Chunks()
				concat, err := array.Concatenate(colChunks, mem)
				require.NoError(t, err)
				require.True(t, array.Equal(batch.Column(c), concat), "column %d mismatch", c)
				concat.Release()
			}
		})
	}

	t.Run("dot_path_collision", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		collidingSchema := arrow.NewSchema([]arrow.Field{
			{Name: "a.b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "a", Type: arrow.StructOf(
				arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			), Nullable: true},
		}, nil)

		rb := array.NewRecordBuilder(mem, collidingSchema)
		defer rb.Release()
		flatB := rb.Field(0).(*array.Int64Builder)
		structB := rb.Field(1).(*array.StructBuilder)
		childB := structB.FieldBuilder(0).(*array.Int64Builder)
		for r := range 512 {
			flatB.Append(int64(r * 3))
			structB.Append(true)
			childB.Append(int64(r*5 + 1))
		}
		batch := rb.NewRecordBatch()
		defer batch.Release()

		encProps := parquet.NewFileEncryptionProperties(footerKey, parquet.WithFooterKeyMetadata("kf"))
		decProps := parquet.NewFileDecryptionProperties(parquet.WithFooterKey(footerKey))

		data := writeBatchesBuffered(t, mem, collidingSchema, []arrow.RecordBatch{batch}, compress.Codecs.Zstd, 512, 4,
			parquet.WithEncryptionProperties(encProps),
			parquet.WithDictionaryDefault(false),
			parquet.WithDataPageSize(64),
		)

		rdProps := parquet.NewReaderProperties(mem)
		rdProps.FileDecryptProps = decProps
		pr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(rdProps))
		require.NoError(t, err)
		fr, err := NewFileReader(pr, ArrowReadProperties{}, mem)
		require.NoError(t, err)
		defer fr.ParquetReader().Close()

		gotTbl, err := fr.ReadTable(context.Background())
		require.NoError(t, err)
		defer gotTbl.Release()

		require.Equal(t, batch.NumRows(), gotTbl.NumRows())
		require.Equal(t, batch.NumCols(), gotTbl.NumCols())
		for c := range int(batch.NumCols()) {
			colChunks := gotTbl.Column(c).Data().Chunks()
			concat, err := array.Concatenate(colChunks, mem)
			require.NoError(t, err)
			require.True(t, array.Equal(batch.Column(c), concat), "column %d mismatch", c)
			concat.Release()
		}
	})
}

type panickingColumnWriter struct {
	file.ColumnChunkWriter
	panicVal any
}

func (p *panickingColumnWriter) LevelInfo() file.LevelInfo {
	panic(p.panicVal)
}

type panickingRowGroupWriter struct {
	file.BufferedRowGroupWriter
	panicCol int
	panicVal any
}

func (p *panickingRowGroupWriter) Column(i int) (file.ColumnChunkWriter, error) {
	cw, err := p.BufferedRowGroupWriter.Column(i)
	if err != nil {
		return nil, err
	}
	if i == p.panicCol {
		return &panickingColumnWriter{ColumnChunkWriter: cw, panicVal: p.panicVal}, nil
	}
	return cw, nil
}

func TestWriteBufferedParallelPanicRecovery(t *testing.T) {
	t.Run("write_buffered_cleanup_zero_leaks", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		sc := arrow.NewSchema([]arrow.Field{
			{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			{Name: "c1", Type: arrow.BinaryTypes.String, Nullable: true},
			{Name: "c2", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			{Name: "c3", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		}, nil)
		rb := array.NewRecordBuilder(mem, sc)
		defer rb.Release()
		for i := range 32 {
			rb.Field(0).(*array.Int64Builder).Append(int64(i))
			rb.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("v-%d", i))
			rb.Field(2).(*array.Float64Builder).Append(float64(i))
			rb.Field(3).(*array.Int32Builder).Append(int32(i))
		}
		batch := rb.NewRecordBatch()
		defer batch.Release()

		var buf bytes.Buffer
		fw, err := NewFileWriter(sc, &buf,
			parquet.NewWriterProperties(parquet.WithAllocator(mem)),
			NewArrowWriterProperties(WithAllocator(mem), WithMaxConcurrency(4)),
		)
		require.NoError(t, err)
		require.NoError(t, fw.NewBufferedRowGroupChecked())

		const boom = "column write panic"
		fw.rgw = &panickingRowGroupWriter{
			BufferedRowGroupWriter: fw.rgw.(file.BufferedRowGroupWriter),
			panicCol:               1,
			panicVal:               boom,
		}

		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_ = fw.WriteBuffered(batch)
		}()

		recoveredErr, ok := recovered.(error)
		require.True(t, ok, "expected recovered panic to implement error, got %T", recovered)
		require.Contains(t, recoveredErr.Error(), boom)
		require.Contains(t, recoveredErr.Error(), "worker stack:")
		require.Contains(t, recoveredErr.Error(), "LevelInfo")
		_ = fw.Close()
	})
}

type trackingWriteCloser struct {
	buf        bytes.Buffer
	closeCount atomic.Int64
}

func (w *trackingWriteCloser) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

func (w *trackingWriteCloser) Close() error {
	w.closeCount.Add(1)
	return nil
}

type panicOnTriggerAllocator struct {
	memory.Allocator
	trigger  atomic.Bool
	panicked atomic.Bool
	panicVal any
}

func (a *panicOnTriggerAllocator) Allocate(size int) []byte {
	if a.trigger.Load() && a.panicked.CompareAndSwap(false, true) {
		panic(a.panicVal)
	}
	return a.Allocator.Allocate(size)
}

func TestWriteBufferedParallelClosePanicCleanup(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "c2", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "c3", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	buildBatch := func(mem memory.Allocator) arrow.RecordBatch {
		rb := array.NewRecordBuilder(mem, sc)
		defer rb.Release()
		for i := range 64 {
			rb.Field(0).(*array.Int64Builder).Append(int64(i))
			rb.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("dict-%d", i%8))
			rb.Field(2).(*array.Float64Builder).Append(float64(i) * 0.5)
			rb.Field(3).(*array.StringBuilder).Append(fmt.Sprintf("val-%d", i%8))
		}
		return rb.NewRecordBatch()
	}

	t.Run("parallel_flush_worker_panic", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		const boom = "flush worker alloc panic"
		alloc := &panicOnTriggerAllocator{Allocator: mem, panicVal: boom}

		batch := buildBatch(mem)
		defer batch.Release()

		sink := &trackingWriteCloser{}
		fw, err := NewFileWriter(sc, sink,
			parquet.NewWriterProperties(
				parquet.WithAllocator(alloc),
				parquet.WithCompression(compress.Codecs.Zstd),
				parquet.WithDictionaryDefault(true),
			),
			NewArrowWriterProperties(WithAllocator(mem), WithMaxConcurrency(4)),
		)
		require.NoError(t, err)
		require.NoError(t, fw.WriteBuffered(batch))

		alloc.trigger.Store(true)
		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_ = fw.Close()
		}()

		recoveredErr, ok := recovered.(error)
		require.True(t, ok, "expected recovered panic to implement error, got %T", recovered)
		require.Contains(t, recoveredErr.Error(), boom)
		require.Contains(t, recoveredErr.Error(), "worker stack:")
		require.Contains(t, recoveredErr.Error(), "flushPagesForClose")
		require.Equal(t, int64(1), sink.closeCount.Load())
		require.Equal(t, []byte("PAR1"), sink.buf.Bytes())

		// Subsequent Close returns non-nil error and does not close sink again.
		require.Error(t, fw.Close())
		require.Equal(t, int64(1), sink.closeCount.Load())
	})

	t.Run("bounds_observer_panic_on_close", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		batch := buildBatch(mem)
		defer batch.Release()

		const boom = "observer panic"
		sink := &trackingWriteCloser{}
		fw, err := NewFileWriter(sc, sink,
			parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithCompression(compress.Codecs.Zstd),
				parquet.WithDictionaryDefault(true),
				parquet.WithColumnChunkBoundsObserver(func(parquet.ColumnChunkBounds) {
					panic(boom)
				}),
			),
			NewArrowWriterProperties(WithAllocator(mem), WithMaxConcurrency(4)),
		)
		require.NoError(t, err)
		require.NoError(t, fw.WriteBuffered(batch))

		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_ = fw.Close()
		}()

		require.Equal(t, boom, recovered)
		require.Equal(t, int64(1), sink.closeCount.Load())
		require.Equal(t, []byte("PAR1"), sink.buf.Bytes())

		require.Error(t, fw.Close())
		require.Equal(t, int64(1), sink.closeCount.Load())
	})
}

func TestWriteBufferedParallelNilDictionary(t *testing.T) {
	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.BinaryTypes.String,
	}

	makeNilDictArray := func(mem memory.Allocator) arrow.Array {
		idxBuf := memory.NewResizableBuffer(mem)
		defer idxBuf.Release()
		data := array.NewData(dictType, 0, []*memory.Buffer{nil, idxBuf}, nil, 0, 0)
		defer data.Release()
		arr := array.NewDictionaryData(data)
		require.Nil(t, arr.Data().Dictionary())
		return arr
	}

	t.Run("zero_row_batch", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		listType := arrow.ListOf(dictType)
		structType := arrow.StructOf(
			arrow.Field{Name: "nested_dict_list", Type: listType, Nullable: true},
		)
		sc := arrow.NewSchema([]arrow.Field{
			{Name: "d", Type: dictType, Nullable: true},
			{Name: "s", Type: structType, Nullable: true},
			{Name: "i", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		}, nil)

		nilDict := makeNilDictArray(mem)
		defer nilDict.Release()
		offsetsBuf := memory.NewResizableBuffer(mem)
		defer offsetsBuf.Release()
		offsetsBuf.Resize(arrow.Int32SizeBytes)
		listData := array.NewData(listType, 0, []*memory.Buffer{nil, offsetsBuf}, []arrow.ArrayData{nilDict.Data()}, 0, 0)
		defer listData.Release()
		structData := array.NewData(structType, 0, []*memory.Buffer{nil}, []arrow.ArrayData{listData}, 0, 0)
		defer structData.Release()
		structArr := array.NewStructData(structData)
		defer structArr.Release()

		ib := array.NewInt64Builder(mem)
		defer ib.Release()
		emptyInt := ib.NewArray()
		defer emptyInt.Release()

		batch := array.NewRecordBatch(sc, []arrow.Array{nilDict, structArr, emptyInt}, 0)
		defer batch.Release()

		serialBytes := writeBatchesBuffered(t, mem, sc, []arrow.RecordBatch{batch}, compress.Codecs.Uncompressed, 100, 0)
		parallelBytes := writeBatchesBuffered(t, mem, sc, []arrow.RecordBatch{batch}, compress.Codecs.Uncompressed, 100, 4)
		require.True(t, bytes.Equal(serialBytes, parallelBytes))
	})
}

func buildWide64LeafBenchBatch(mem memory.Allocator, numRows int) (*arrow.Schema, arrow.RecordBatch, int64) {
	// 16 top-level 4-field structs = 64 leaf columns (int64, float64, string, int32)
	fields := make([]arrow.Field, 16)
	for g := range 16 {
		fields[g] = arrow.Field{
			Name: fmt.Sprintf("grp_%02d", g),
			Type: arrow.StructOf(
				arrow.Field{Name: "i64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
				arrow.Field{Name: "f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
				arrow.Field{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
				arrow.Field{Name: "i32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			),
			Nullable: true,
		}
	}
	sc := arrow.NewSchema(fields, nil)
	rb := array.NewRecordBuilder(mem, sc)
	defer rb.Release()

	var approxBytes int64
	for r := range numRows {
		for g := range 16 {
			sb := rb.Field(g).(*array.StructBuilder)
			sb.Append(true)
			sb.FieldBuilder(0).(*array.Int64Builder).Append(int64(r*16 + g))
			sb.FieldBuilder(1).(*array.Float64Builder).Append(float64(r)*0.125 + float64(g))
			s := fmt.Sprintf("payload-g%02d-r%05d", g, r%1024)
			sb.FieldBuilder(2).(*array.StringBuilder).Append(s)
			sb.FieldBuilder(3).(*array.Int32Builder).Append(int32(r ^ g))
			approxBytes += 8 + 8 + int64(len(s)) + 4
		}
	}
	return sc, rb.NewRecordBatch(), approxBytes
}

func BenchmarkWriteBufferedParallel(b *testing.B) {
	mem := memory.DefaultAllocator
	codecs := []struct {
		name  string
		codec compress.Compression
	}{
		{"uncompressed", compress.Codecs.Uncompressed},
		{"zstd", compress.Codecs.Zstd},
	}

	for _, numRows := range []int{16384, 65536} {
		sc, batch, approxBytes := buildWide64LeafBenchBatch(mem, numRows)
		for _, c := range codecs {
			for _, conc := range []int{1, 2, 4, 8} {
				b.Run(fmt.Sprintf("rows_%d/%s/conc_%d", numRows, c.name, conc), func(b *testing.B) {
					b.SetBytes(approxBytes)
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						fw, err := NewFileWriter(sc, io.Discard,
							parquet.NewWriterProperties(
								parquet.WithAllocator(mem),
								parquet.WithCompression(c.codec),
							),
							NewArrowWriterProperties(
								WithAllocator(mem),
								WithMaxConcurrency(conc),
							),
						)
						if err != nil {
							b.Fatal(err)
						}
						if err := fw.WriteBuffered(batch); err != nil {
							b.Fatal(err)
						}
						if err := fw.Close(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
		batch.Release()
	}
}
