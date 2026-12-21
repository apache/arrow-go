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

package pqarrow_test

import (
	"bytes"
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// Scan the ID column first so only matching payloads appear in the Arrow
// batches. Parquet may still read pages containing other rows.
func ExampleFileReader_GetRecordReaderWithRowRanges() {
	check := func(err error) {
		if err != nil {
			panic(err)
		}
	}

	// Write a small in-memory Parquet file with two row groups.
	mem := memory.DefaultAllocator
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "payload", Type: arrow.BinaryTypes.String},
	}, nil)
	table, err := array.TableFromJSON(mem, schema, []string{`[
		{"id": 10, "payload": "a"}, {"id": 42, "payload": "b"},
		{"id": 20, "payload": "c"}, {"id": 30, "payload": "d"},
		{"id": 42, "payload": "e"}
	]`})
	check(err)
	var buf bytes.Buffer
	err = pqarrow.WriteTable(table, &buf, 3, nil, pqarrow.DefaultWriterProps())
	table.Release()
	check(err)

	props := parquet.NewReaderProperties(mem)
	props.BufferedStreamEnabled = true
	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(props))
	check(err)
	defer pf.Close()
	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 2}, mem)
	check(err)

	ctx := context.Background()
	printPayloads := func(id int64) {
		// Read only IDs. Count rows across batches and row groups.
		ids, err := reader.GetRecordReader(ctx, []int{0}, nil)
		check(err)
		ranges := []pqarrow.RowRange{} // A nil slice would select all rows.
		var row int64
		for ids.Next() {
			for _, value := range ids.RecordBatch().Column(0).(*array.Int64).Int64Values() {
				if value == id {
					ranges = append(ranges, pqarrow.RowRange{Start: row, End: row + 1})
				}
				row++
			}
		}
		err = ids.Err()
		ids.Release()
		check(err)

		// Use the same row group order. The projected payload is now column 0.
		payloads, err := reader.GetRecordReaderWithRowRanges(ctx, []int{1}, nil, ranges)
		check(err)
		defer payloads.Release()
		for payloads.Next() {
			values := payloads.RecordBatch().Column(0).(*array.String)
			for i := 0; i < values.Len(); i++ {
				fmt.Println(id, values.Value(i))
			}
		}
		check(payloads.Err())
	}

	printPayloads(42)
	printPayloads(99) // No matches.
	// Output:
	// 42 b
	// 42 e
}
