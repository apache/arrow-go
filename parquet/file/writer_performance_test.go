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

package file_test

import (
	"bytes"
	"fmt"
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

func BenchmarkWriteDictionaryBloomFilter(b *testing.B) {
	const numValues = 100_000

	tests := []struct {
		name        string
		cardinality int
	}{
		{name: "cardinality=1", cardinality: 1},
		{name: "cardinality=10", cardinality: 10},
		{name: "cardinality=100", cardinality: 100},
		{name: "cardinality=1000", cardinality: 1_000},
		{name: "cardinality=10000", cardinality: 10_000},
	}

	for _, tt := range tests {
		b.Run("int32/"+tt.name, func(b *testing.B) {
			values := make([]int32, numValues)
			for i := range values {
				values[i] = int32(i % tt.cardinality)
			}
			sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
				schema.NewInt32Node("values", parquet.Repetitions.Required, -1),
			}, -1)))
			props := parquet.NewWriterProperties(
				parquet.WithDictionaryDefault(true),
				parquet.WithStats(false),
				parquet.WithBloomFilterEnabledFor("values", true),
				parquet.WithBloomFilterNDVFor("values", int64(tt.cardinality)),
			)

			b.ReportAllocs()
			b.SetBytes(int64(numValues * arrow.Int32SizeBytes))
			for range b.N {
				var output bytes.Buffer
				writer := file.NewParquetWriter(&output, sc.Root(), file.WithWriterProps(props))
				rowGroup := writer.AppendRowGroup()
				column, _ := rowGroup.NextColumn()
				_, _ = column.(*file.Int32ColumnChunkWriter).WriteBatch(values, nil, nil)
				_ = column.Close()
				_ = rowGroup.Close()
				_ = writer.Close()
			}
		})

		b.Run("byte_array/"+tt.name, func(b *testing.B) {
			dictionary := make([]parquet.ByteArray, tt.cardinality)
			for i := range dictionary {
				dictionary[i] = parquet.ByteArray(fmt.Sprintf("value-%08d", i))
			}
			values := make([]parquet.ByteArray, numValues)
			for i := range values {
				values[i] = dictionary[i%tt.cardinality]
			}
			sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
				schema.NewByteArrayNode("values", parquet.Repetitions.Required, -1),
			}, -1)))
			props := parquet.NewWriterProperties(
				parquet.WithDictionaryDefault(true),
				parquet.WithStats(false),
				parquet.WithBloomFilterEnabledFor("values", true),
				parquet.WithBloomFilterNDVFor("values", int64(tt.cardinality)),
			)

			b.ReportAllocs()
			for range b.N {
				var output bytes.Buffer
				writer := file.NewParquetWriter(&output, sc.Root(), file.WithWriterProps(props))
				rowGroup := writer.AppendRowGroup()
				column, _ := rowGroup.NextColumn()
				_, _ = column.(*file.ByteArrayColumnChunkWriter).WriteBatch(values, nil, nil)
				_ = column.Close()
				_ = rowGroup.Close()
				_ = writer.Close()
			}
		})
	}
}

func BenchmarkWriteDataPageV2Eager(b *testing.B) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
	}, -1)))

	const (
		pageSize = 64 * 1024
		numPages = 64
	)
	values := make([]int64, pageSize/arrow.Int64SizeBytes*numPages)
	for i := range values {
		values[i] = int64(i)
	}

	for _, codec := range []compress.Compression{compress.Codecs.Uncompressed, compress.Codecs.Snappy} {
		b.Run(codec.String(), func(b *testing.B) {
			props := parquet.NewWriterProperties(
				parquet.WithStats(false),
				parquet.WithDataPageVersion(parquet.DataPageV2),
				parquet.WithDictionaryDefault(false),
				parquet.WithCompression(codec),
				parquet.WithBatchSize(int64(pageSize/arrow.Int64SizeBytes)),
				parquet.WithDataPageSize(pageSize),
			)

			b.SetBytes(int64(len(values) * arrow.Int64SizeBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				writer := file.NewParquetWriter(io.Discard, sc.Root(), file.WithWriterProps(props))
				rgw := writer.AppendRowGroup()
				colWriter, err := rgw.NextColumn()
				if err != nil {
					b.Fatal(err)
				}
				if _, err := colWriter.(*file.Int64ColumnChunkWriter).WriteBatch(values, nil, nil); err != nil {
					b.Fatal(err)
				}
				if err := colWriter.Close(); err != nil {
					b.Fatal(err)
				}
				if err := rgw.Close(); err != nil {
					b.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkWriteRequiredPages(b *testing.B) {
	const (
		pageSize = 64 * 1024
		numPages = 64
	)

	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
	}, -1)))

	plainVals := make([]int64, pageSize/arrow.Int64SizeBytes*numPages)
	dictVals := make([]int64, len(plainVals))
	for i := range plainVals {
		plainVals[i] = int64(i)
		dictVals[i] = int64(i % 64)
	}

	cases := []struct {
		name    string
		ver     parquet.DataPageVersion
		codec   compress.Compression
		useDict bool
		vals    []int64
	}{
		{"V1/UNCOMPRESSED/Int64", parquet.DataPageV1, compress.Codecs.Uncompressed, false, plainVals},
		{"V1/SNAPPY/Int64", parquet.DataPageV1, compress.Codecs.Snappy, false, plainVals},
		{"V1/SNAPPY/BufferedDict", parquet.DataPageV1, compress.Codecs.Snappy, true, dictVals},
		{"V2/UNCOMPRESSED/Int64", parquet.DataPageV2, compress.Codecs.Uncompressed, false, plainVals},
		{"V2/SNAPPY/Int64", parquet.DataPageV2, compress.Codecs.Snappy, false, plainVals},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			props := parquet.NewWriterProperties(
				parquet.WithStats(false),
				parquet.WithDataPageVersion(tc.ver),
				parquet.WithDictionaryDefault(tc.useDict),
				parquet.WithCompression(tc.codec),
				parquet.WithBatchSize(int64(pageSize/arrow.Int64SizeBytes)),
				parquet.WithDataPageSize(pageSize),
			)

			b.SetBytes(int64(len(tc.vals) * arrow.Int64SizeBytes))
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				writer := file.NewParquetWriter(io.Discard, sc.Root(), file.WithWriterProps(props))
				rgw := writer.AppendRowGroup()
				colWriter, err := rgw.NextColumn()
				if err != nil {
					b.Fatal(err)
				}
				if _, err := colWriter.(*file.Int64ColumnChunkWriter).WriteBatch(tc.vals, nil, nil); err != nil {
					b.Fatal(err)
				}
				if err := colWriter.Close(); err != nil {
					b.Fatal(err)
				}
				if err := rgw.Close(); err != nil {
					b.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Benchmark writing small ByteArray values (typical case)
// This tests the common scenario where values are small (< 1KB)
func BenchmarkWriteSmallByteArrayValues(b *testing.B) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
	}, -1)))

	props := parquet.NewWriterProperties(
		parquet.WithStats(false),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false),
	)

	// Small values: 100 bytes each
	const valueSize = 100
	const numValues = 10000
	value := make([]byte, valueSize)
	for i := range value {
		value[i] = byte(i % 256)
	}

	values := make([]parquet.ByteArray, numValues)
	for i := range values {
		values[i] = value
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		out := &bytes.Buffer{}
		writer := file.NewParquetWriter(out, sc.Root(), file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		colWriter, _ := rgw.NextColumn()
		byteArrayWriter := colWriter.(*file.ByteArrayColumnChunkWriter)
		byteArrayWriter.WriteBatch(values, nil, nil)
		colWriter.Close()
		rgw.Close()
		writer.Close()
	}
}

// Benchmark writing medium ByteArray values (10KB each)
func BenchmarkWriteMediumByteArrayValues(b *testing.B) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
	}, -1)))

	props := parquet.NewWriterProperties(
		parquet.WithStats(false),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false),
	)

	// Medium values: 10KB each
	const valueSize = 10 * 1024
	const numValues = 1000
	value := make([]byte, valueSize)
	for i := range value {
		value[i] = byte(i % 256)
	}

	values := make([]parquet.ByteArray, numValues)
	for i := range values {
		values[i] = value
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		out := &bytes.Buffer{}
		writer := file.NewParquetWriter(out, sc.Root(), file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		colWriter, _ := rgw.NextColumn()
		byteArrayWriter := colWriter.(*file.ByteArrayColumnChunkWriter)
		byteArrayWriter.WriteBatch(values, nil, nil)
		colWriter.Close()
		rgw.Close()
		writer.Close()
	}
}

// Benchmark writing large ByteArray values (1MB each)
func BenchmarkWriteLargeByteArrayValues(b *testing.B) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
	}, -1)))

	props := parquet.NewWriterProperties(
		parquet.WithStats(false),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false),
	)

	// Large values: 1MB each
	const valueSize = 1024 * 1024
	const numValues = 100
	value := make([]byte, valueSize)
	for i := range value {
		value[i] = byte(i % 256)
	}

	values := make([]parquet.ByteArray, numValues)
	for i := range values {
		values[i] = value
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		out := &bytes.Buffer{}
		writer := file.NewParquetWriter(out, sc.Root(), file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		colWriter, _ := rgw.NextColumn()
		byteArrayWriter := colWriter.(*file.ByteArrayColumnChunkWriter)
		byteArrayWriter.WriteBatch(values, nil, nil)
		colWriter.Close()
		rgw.Close()
		writer.Close()
	}
}

// Benchmark writing Int32 values (control - unaffected by fix)
func BenchmarkWriteInt32Values(b *testing.B) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Optional, parquet.Types.Int32, -1, -1)),
	}, -1)))

	props := parquet.NewWriterProperties(
		parquet.WithStats(false),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false),
	)

	const numValues = 10000
	values := make([]int32, numValues)
	for i := range values {
		values[i] = int32(i)
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		out := &bytes.Buffer{}
		writer := file.NewParquetWriter(out, sc.Root(), file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		colWriter, _ := rgw.NextColumn()
		int32Writer := colWriter.(*file.Int32ColumnChunkWriter)
		int32Writer.WriteBatch(values, nil, nil)
		colWriter.Close()
		rgw.Close()
		writer.Close()
	}
}

// Benchmark writing variable-sized ByteArray values (mixed workload)
func BenchmarkWriteMixedByteArrayValues(b *testing.B) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
	}, -1)))

	props := parquet.NewWriterProperties(
		parquet.WithStats(false),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false),
	)

	// Mix of small (100B), medium (10KB), and large (1MB) values
	const numValues = 1000
	values := make([]parquet.ByteArray, numValues)

	for i := range values {
		var size int
		switch i % 10 {
		case 0, 1, 2, 3, 4, 5, 6, 7: // 80% small
			size = 100
		case 8: // 10% medium
			size = 10 * 1024
		case 9: // 10% large
			size = 100 * 1024
		}
		value := make([]byte, size)
		for j := range value {
			value[j] = byte(j % 256)
		}
		values[i] = value
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		out := &bytes.Buffer{}
		writer := file.NewParquetWriter(out, sc.Root(), file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		colWriter, _ := rgw.NextColumn()
		byteArrayWriter := colWriter.(*file.ByteArrayColumnChunkWriter)
		byteArrayWriter.WriteBatch(values, nil, nil)
		colWriter.Close()
		rgw.Close()
		writer.Close()
	}
}

// Benchmark writing tiny ByteArray values (worst case for checking overhead)
// Values are 10 bytes each - this maximizes the ratio of checking overhead to actual work
func BenchmarkWriteTinyByteArrayValues(b *testing.B) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("data", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
	}, -1)))

	props := parquet.NewWriterProperties(
		parquet.WithStats(false),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false),
	)

	// Tiny values: 10 bytes each - worst case for overhead
	const valueSize = 10
	const numValues = 100000
	value := make([]byte, valueSize)
	for i := range value {
		value[i] = byte(i % 256)
	}

	values := make([]parquet.ByteArray, numValues)
	for i := range values {
		values[i] = value
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		out := &bytes.Buffer{}
		writer := file.NewParquetWriter(out, sc.Root(), file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		colWriter, _ := rgw.NextColumn()
		byteArrayWriter := colWriter.(*file.ByteArrayColumnChunkWriter)
		byteArrayWriter.WriteBatch(values, nil, nil)
		colWriter.Close()
		rgw.Close()
		writer.Close()
	}
}
