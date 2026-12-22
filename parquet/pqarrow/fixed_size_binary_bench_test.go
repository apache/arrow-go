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
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func benchmarkFixedSizeBinaryTable(mem memory.Allocator, n, byteWidth, nullPct int, repeatDict bool) (arrow.Table, int64) {
	builder := array.NewFixedSizeBinaryBuilder(mem, &arrow.FixedSizeBinaryType{ByteWidth: byteWidth})
	builder.Reserve(n)
	val := make([]byte, byteWidth)
	for i := range n {
		var isNull bool
		switch nullPct {
		case 0:
			isNull = false
		case 10:
			isNull = i%10 == 0
		case 50:
			isNull = i%2 == 0
		case 90:
			isNull = i%10 != 0
		}
		if isNull {
			builder.AppendNull()
			continue
		}
		k := i
		if repeatDict {
			k = i % 64
		}
		for j := range byteWidth {
			if j < byteWidth/2 {
				val[j] = byte((k / 16) & 0xff)
			} else {
				val[j] = byte((k*31 + j*7) & 0xff)
			}
		}
		builder.Append(val)
	}
	arr := builder.NewArray()
	builder.Release()

	sch := arrow.NewSchema([]arrow.Field{{
		Name:     "value",
		Type:     &arrow.FixedSizeBinaryType{ByteWidth: byteWidth},
		Nullable: nullPct > 0,
	}}, nil)
	col := arrow.NewColumnFromArr(sch.Field(0), arr)
	arr.Release()
	tbl := array.NewTable(sch, []arrow.Column{col}, int64(n))
	col.Release()
	return tbl, int64(n * byteWidth)
}

func BenchmarkWriteArrowFixedSizeBinary(b *testing.B) {
	const (
		n         = 64 * 1024
		byteWidth = 16
	)
	mem := memory.DefaultAllocator

	for _, nullable := range []bool{false, true} {
		nullPct := 0
		if nullable {
			nullPct = 10
		}
		tbl, inputBytes := benchmarkFixedSizeBinaryTable(mem, n, byteWidth, nullPct, false)
		b.Run("nullable="+strconv.FormatBool(nullable), func(b *testing.B) {
			defer tbl.Release()
			for _, stats := range []bool{false, true} {
				b.Run("stats="+strconv.FormatBool(stats), func(b *testing.B) {
					props := parquet.NewWriterProperties(
						parquet.WithDictionaryDefault(false),
						parquet.WithStats(stats),
						parquet.WithCompression(compress.Codecs.Uncompressed),
					)
					b.SetBytes(inputBytes)
					b.ReportAllocs()
					for b.Loop() {
						var buf bytes.Buffer
						if err := pqarrow.WriteTable(tbl, &buf, int64(n), props, pqarrow.DefaultWriterProps()); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}

func benchmarkFLBAParquetData(b *testing.B, n, byteWidth, nullPct int, enc parquet.Encoding, useDict bool) ([]byte, int64) {
	b.Helper()
	tbl, outputBytes := benchmarkFixedSizeBinaryTable(memory.DefaultAllocator, n, byteWidth, nullPct, useDict)
	defer tbl.Release()

	opts := []parquet.WriterProperty{
		parquet.WithCompression(compress.Codecs.Uncompressed),
		parquet.WithDictionaryDefault(useDict),
	}
	if !useDict {
		opts = append(opts, parquet.WithEncodingFor("value", enc))
	}
	return writeParquetTable(b, tbl, int64(n), parquet.NewWriterProperties(opts...)), outputBytes
}

func BenchmarkReadArrowFixedSizeBinary(b *testing.B) {
	const n = 64 * 1024

	cases := []struct {
		name      string
		enc       parquet.Encoding
		useDict   bool
		byteWidth int
		nullPct   int
	}{
		{"Plain/width=16/nulls=0%", parquet.Encodings.Plain, false, 16, 0},
		{"Plain/width=16/nulls=10%", parquet.Encodings.Plain, false, 16, 10},
		{"Dict/width=16/nulls=0%", parquet.Encodings.Plain, true, 16, 0},
		{"Dict/width=16/nulls=50%", parquet.Encodings.Plain, true, 16, 50},
		{"Dict/width=16/nulls=90%", parquet.Encodings.Plain, true, 16, 90},
		{"ByteStreamSplit/width=2/nulls=0%", parquet.Encodings.ByteStreamSplit, false, 2, 0},
		{"ByteStreamSplit/width=2/nulls=10%", parquet.Encodings.ByteStreamSplit, false, 2, 10},
		{"ByteStreamSplit/width=8/nulls=0%", parquet.Encodings.ByteStreamSplit, false, 8, 0},
		{"ByteStreamSplit/width=8/nulls=10%", parquet.Encodings.ByteStreamSplit, false, 8, 10},
		{"ByteStreamSplit/width=16/nulls=0%", parquet.Encodings.ByteStreamSplit, false, 16, 0},
		{"ByteStreamSplit/width=16/nulls=10%", parquet.Encodings.ByteStreamSplit, false, 16, 10},
		{"DeltaByteArray/width=16/nulls=0%", parquet.Encodings.DeltaByteArray, false, 16, 0},
		{"DeltaByteArray/width=16/nulls=10%", parquet.Encodings.DeltaByteArray, false, 16, 10},
	}

	mem := memory.DefaultAllocator
	ctx := b.Context()

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			data, outputBytes := benchmarkFLBAParquetData(b, n, tc.byteWidth, tc.nullPct, tc.enc, tc.useDict)
			b.SetBytes(outputBytes)
			b.ReportAllocs()
			for b.Loop() {
				pr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(parquet.NewReaderProperties(mem)))
				if err != nil {
					b.Fatal(err)
				}
				fr, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{}, mem)
				if err != nil {
					_ = pr.Close()
					b.Fatal(err)
				}
				tbl, err := fr.ReadTable(ctx)
				if err != nil {
					_ = pr.Close()
					b.Fatal(err)
				}
				if tbl.NumRows() != n {
					tbl.Release()
					_ = pr.Close()
					b.Fatalf("got %d rows, want %d", tbl.NumRows(), n)
				}
				tbl.Release()
				if err := pr.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
