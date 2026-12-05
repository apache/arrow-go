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
	"github.com/stretchr/testify/require"
)

func TestNestedSparseStructAndListByteArrayRoundTrip(t *testing.T) {
	itemStruct := arrow.StructOf(
		arrow.Field{Name: "tag", Type: arrow.BinaryTypes.String, Nullable: true},
		arrow.Field{Name: "payload", Type: arrow.BinaryTypes.LargeBinary, Nullable: true},
	)
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "meta",
			Type:     arrow.StructOf(arrow.Field{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true}),
			Nullable: true,
		},
		{
			Name:     "events",
			Type:     arrow.ListOf(itemStruct),
			Nullable: true,
		},
	}, nil)

	configs := []struct {
		name      string
		streaming bool
		opts      []parquet.WriterProperty
	}{
		{
			name: "dict",
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(true),
				parquet.WithCompression(compress.Codecs.Zstd),
			},
		},
		{
			name: "plain",
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.Plain),
			},
		},
		{
			name:      "plain-streaming",
			streaming: true,
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.Plain),
				parquet.WithCompression(compress.Codecs.Zstd),
			},
		},
		{
			name: "delta-length",
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.DeltaLengthByteArray),
			},
		},
	}

	const numRows = 600
	for _, cfg := range configs {
		t.Run(cfg.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			rb := array.NewRecordBuilder(mem, schema)
			defer rb.Release()

			metaBldr := rb.Field(0).(*array.StructBuilder)
			regionBldr := metaBldr.FieldBuilder(0).(*array.StringBuilder)

			eventsBldr := rb.Field(1).(*array.ListBuilder)
			itemBldr := eventsBldr.ValueBuilder().(*array.StructBuilder)
			tagBldr := itemBldr.FieldBuilder(0).(*array.StringBuilder)
			payloadBldr := itemBldr.FieldBuilder(1).(*array.BinaryBuilder)

			for i := range numRows {
				switch i % 10 {
				case 0, 1, 2, 3:
					metaBldr.AppendNull()
				case 4, 5, 6:
					metaBldr.Append(true)
					regionBldr.AppendNull()
				case 7:
					metaBldr.Append(true)
					regionBldr.Append("") // valid empty string
				default:
					metaBldr.Append(true)
					regionBldr.Append(fmt.Sprintf("us-east-%d", i%4))
				}

				if i%5 == 0 {
					eventsBldr.AppendNull()
					continue
				}
				eventsBldr.Append(true)
				listLen := i % 4
				for j := range listLen {
					if (i+j)%6 == 0 {
						itemBldr.AppendNull()
						continue
					}
					itemBldr.Append(true)
					if (i+j)%3 == 0 {
						tagBldr.AppendNull()
					} else if (i+j)%7 == 0 {
						tagBldr.Append("")
					} else {
						tagBldr.Append(fmt.Sprintf("tag-%d", (i+j)%8))
					}
					if (i+j)%4 == 0 {
						payloadBldr.AppendNull()
					} else if (i+j)%5 == 0 {
						payloadBldr.Append([]byte{})
					} else {
						payloadBldr.Append([]byte(fmt.Sprintf("payload-%03d-%d", i, j)))
					}
				}
			}

			rec := rb.NewRecordBatch()
			defer rec.Release()
			tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec})
			defer tbl.Release()

			var buf bytes.Buffer
			writerProps := parquet.NewWriterProperties(cfg.opts...)
			arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema())
			require.NoError(t, pqarrow.WriteTable(tbl, &buf, numRows, writerProps, arrowProps))

			readProps := parquet.NewReaderProperties(mem)
			readProps.PageStreamingEnabled = cfg.streaming
			pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(readProps))
			require.NoError(t, err)
			defer pf.Close()

			fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 73}, mem)
			require.NoError(t, err)

			gotTbl, err := fr.ReadTable(context.Background())
			require.NoError(t, err)
			defer gotTbl.Release()

			require.Equal(t, tbl.NumRows(), gotTbl.NumRows())
			require.Equal(t, tbl.NumCols(), gotTbl.NumCols())
			for c := range int(tbl.NumCols()) {
				wantCol := tbl.Column(c).Data()
				gotCol := gotTbl.Column(c).Data()
				gotCombined, err := array.Concatenate(gotCol.Chunks(), mem)
				require.NoError(t, err)
				defer gotCombined.Release()
				require.Truef(t, array.Equal(wantCol.Chunk(0), gotCombined), "column %d mismatch", c)
			}
		})
	}
}
