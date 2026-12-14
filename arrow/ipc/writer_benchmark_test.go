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

package ipc

import (
	"fmt"
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func benchmarkRecordBatch(numColumns, numRows int) arrow.RecordBatch {
	fields := make([]arrow.Field, numColumns)
	columns := make([]arrow.Array, numColumns)
	values := make([]int32, numRows)
	for i := range values {
		values[i] = int32(i)
	}

	for i := range fields {
		fields[i] = arrow.Field{Name: fmt.Sprintf("col%d", i), Type: arrow.PrimitiveTypes.Int32}

		builder := array.NewInt32Builder(memory.DefaultAllocator)
		builder.AppendValues(values, nil)
		columns[i] = builder.NewArray()
		builder.Release()
	}

	schema := arrow.NewSchema(fields, nil)
	record := array.NewRecordBatch(schema, columns, int64(numRows))
	for _, column := range columns {
		column.Release()
	}
	return record
}

func BenchmarkWriterRecordEncoderReuse(b *testing.B) {
	for _, numColumns := range []int{1, 16, 64} {
		for _, numRows := range []int{16, 256, 4096} {
			b.Run(fmt.Sprintf("%dcols/%drows", numColumns, numRows), func(b *testing.B) {
				record := benchmarkRecordBatch(numColumns, numRows)
				defer record.Release()

				writer := NewWriter(io.Discard, WithSchema(record.Schema()))
				if err := writer.Write(record); err != nil {
					b.Fatal(err)
				}

				b.ReportAllocs()
				b.SetBytes(int64(numColumns * numRows * arrow.Int32SizeBytes))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := writer.Write(record); err != nil {
						b.Fatal(err)
					}
				}
				b.StopTimer()
				if err := writer.Close(); err != nil {
					b.Fatal(err)
				}
			})
		}
	}
}

// BenchmarkWriterZstd measures a fresh compressed writer per record, as when
// each table or Flight batch gets its own writer, and one writer for a stream.
func BenchmarkWriterZstd(b *testing.B) {
	for _, numRows := range []int{256, 4096} {
		record := benchmarkRecordBatch(1, numRows)
		defer record.Release()

		b.Run(fmt.Sprintf("writer_per_record/%drows", numRows), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(numRows * arrow.Int32SizeBytes))
			for b.Loop() {
				writer := NewWriter(io.Discard, WithSchema(record.Schema()), WithZstd())
				if err := writer.Write(record); err != nil {
					b.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("one_writer/%drows", numRows), func(b *testing.B) {
			writer := NewWriter(io.Discard, WithSchema(record.Schema()), WithZstd())
			defer writer.Close()

			b.ReportAllocs()
			b.SetBytes(int64(numRows * arrow.Int32SizeBytes))
			for b.Loop() {
				if err := writer.Write(record); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkIPCWriteSlicedBitmaps(b *testing.B) {
	const (
		numIntCols  = 4
		numBoolCols = 4
		sliceOffset = 512
		sliceLen    = 65536
		totalRows   = sliceOffset + sliceLen + 512
	)

	mem := memory.DefaultAllocator
	fields := make([]arrow.Field, 0, numIntCols+numBoolCols)
	cols := make([]arrow.Array, 0, numIntCols+numBoolCols)

	for c := range numIntCols {
		fields = append(fields, arrow.Field{Name: fmt.Sprintf("int%d", c), Type: arrow.PrimitiveTypes.Int32, Nullable: true})
		bldr := array.NewInt32Builder(mem)
		for i := range totalRows {
			if i%7 == 0 {
				bldr.AppendNull()
			} else {
				bldr.Append(int32(i))
			}
		}
		cols = append(cols, bldr.NewArray())
		bldr.Release()
	}

	for c := range numBoolCols {
		fields = append(fields, arrow.Field{Name: fmt.Sprintf("bool%d", c), Type: arrow.FixedWidthTypes.Boolean, Nullable: true})
		bldr := array.NewBooleanBuilder(mem)
		for i := range totalRows {
			if i%11 == 0 {
				bldr.AppendNull()
			} else {
				bldr.Append(i%3 != 0)
			}
		}
		cols = append(cols, bldr.NewArray())
		bldr.Release()
	}

	schema := arrow.NewSchema(fields, nil)
	batch := array.NewRecordBatch(schema, cols, totalRows)
	for _, col := range cols {
		col.Release()
	}
	defer batch.Release()

	sliced := batch.NewSlice(sliceOffset, sliceOffset+sliceLen)
	defer sliced.Release()

	writer := NewWriter(io.Discard, WithSchema(sliced.Schema()))
	if err := writer.Write(sliced); err != nil {
		b.Fatal(err)
	}

	// Bitmap bytes: 1 validity per int col + 2 (validity + values) per bool col.
	bitmapBytes := int64((numIntCols + 2*numBoolCols) * (sliceLen / 8))
	b.ReportAllocs()
	b.SetBytes(bitmapBytes)
	for b.Loop() {
		if err := writer.Write(sliced); err != nil {
			b.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		b.Fatal(err)
	}
}
