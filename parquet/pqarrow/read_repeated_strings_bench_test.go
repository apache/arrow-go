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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func benchmarkReadStringColumn(b *testing.B, table arrow.Table, rows, payloadBytes int64, mem memory.Allocator, writerOpts ...parquet.WriterProperty) {
	b.Helper()
	var output bytes.Buffer
	props := parquet.NewWriterProperties(writerOpts...)
	if err := pqarrow.WriteTable(table, &output, rows, props, pqarrow.DefaultWriterProps()); err != nil {
		b.Fatal(err)
	}
	readProps := pqarrow.ArrowReadProperties{BatchSize: 32 * 1024}
	ctx := context.Background()
	b.ReportAllocs()
	b.SetBytes(payloadBytes)
	for b.Loop() {
		f, err := file.NewParquetReader(bytes.NewReader(output.Bytes()))
		if err != nil {
			b.Fatal(err)
		}
		reader, err := pqarrow.NewFileReader(f, readProps, mem)
		if err != nil {
			_ = f.Close()
			b.Fatal(err)
		}
		records, err := reader.GetRecordReader(ctx, []int{1}, nil)
		if err != nil {
			_ = f.Close()
			b.Fatal(err)
		}
		read := int64(0)
		for records.Next() {
			read += records.RecordBatch().NumRows()
		}
		err = records.Err()
		records.Release()
		closeErr := f.Close()
		if err != nil || closeErr != nil || read != rows {
			b.Fatalf("read %d of %d rows: %v, close: %v", read, rows, err, closeErr)
		}
	}
}

func BenchmarkReadRepeatedStrings(b *testing.B) {
	const rows = 1 << 18
	mem := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "value", Type: arrow.BinaryTypes.String},
	}, nil)
	ids := array.NewInt64Builder(mem)
	ids.Reserve(rows)
	builder := array.NewStringBuilder(mem)
	labels := make([]string, 256)
	for i := range labels {
		labels[i] = fmt.Sprintf("region-%03d", i)
	}
	builder.Reserve(rows)
	state := uint32(1)
	for i := range rows {
		state = state*1664525 + 1013904223
		builder.Append(labels[state>>24])
		ids.UnsafeAppend(int64(i))
	}
	values := builder.NewArray()
	builder.Release()
	defer values.Release()
	idValues := ids.NewArray()
	ids.Release()
	defer idValues.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{idValues, values}, rows)
	defer batch.Release()
	table := array.NewTableFromRecords(schema, []arrow.RecordBatch{batch})
	defer table.Release()

	for _, codec := range []compress.Compression{compress.Codecs.Zstd, compress.Codecs.Snappy} {
		b.Run(codec.String(), func(b *testing.B) {
			benchmarkReadStringColumn(b, table, rows, rows*int64(len(labels[0])), mem, parquet.WithCompression(codec))
		})
	}
}

func BenchmarkReadSpacedStrings(b *testing.B) {
	const rows = 1 << 18
	mem := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "value", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	labels := make([]string, 256)
	for i := range labels {
		labels[i] = fmt.Sprintf("region-%03d", i)
	}

	ids := array.NewInt64Builder(mem)
	ids.Reserve(rows)
	for i := range rows {
		ids.UnsafeAppend(int64(i))
	}
	idValues := ids.NewArray()
	ids.Release()
	defer idValues.Release()

	for _, nullPct := range []int{50, 90} {
		builder := array.NewStringBuilder(mem)
		builder.Reserve(rows)
		state := uint32(1)
		var payloadBytes int64
		for range rows {
			state = state*1664525 + 1013904223
			if int((state>>16)%100) < nullPct {
				builder.AppendNull()
			} else {
				val := labels[state>>24]
				builder.Append(val)
				payloadBytes += int64(len(val))
			}
		}
		values := builder.NewArray()
		builder.Release()
		batch := array.NewRecordBatch(schema, []arrow.Array{idValues, values}, rows)
		table := array.NewTableFromRecords(schema, []arrow.RecordBatch{batch})
		values.Release()
		batch.Release()

		for _, enc := range []struct {
			name string
			opts []parquet.WriterProperty
		}{
			{
				name: "dict",
				opts: []parquet.WriterProperty{parquet.WithDictionaryDefault(true)},
			},
			{
				name: "plain",
				opts: []parquet.WriterProperty{
					parquet.WithDictionaryDefault(false),
					parquet.WithEncoding(parquet.Encodings.Plain),
				},
			},
		} {
			for _, codec := range []compress.Compression{compress.Codecs.Zstd, compress.Codecs.Uncompressed} {
				name := fmt.Sprintf("nulls=%d%%/%s/%s", nullPct, enc.name, codec.String())
				b.Run(name, func(b *testing.B) {
					opts := append([]parquet.WriterProperty{parquet.WithCompression(codec)}, enc.opts...)
					benchmarkReadStringColumn(b, table, rows, payloadBytes, mem, opts...)
				})
			}
		}
		table.Release()
	}
}
