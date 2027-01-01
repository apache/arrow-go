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
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// For a timestamp with a named time zone, WithStoreSchema lets the Arrow
// reader recover the zone name from the ARROW:schema metadata. The instant
// is the same in both files.
func ExampleWithStoreSchema() {
	check := func(err error) {
		if err != nil {
			panic(err)
		}
	}

	mem := memory.DefaultAllocator
	tsType := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "America/New_York"}
	schema := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: tsType}}, nil)

	builder := array.NewTimestampBuilder(mem, tsType)
	builder.Append(1700000000123456)
	values := builder.NewTimestampArray()
	builder.Release()
	table := array.NewTableFromSlice(schema, [][]arrow.Array{{values}})
	values.Release()
	defer table.Release()

	roundTrip := func(props pqarrow.ArrowWriterProperties) {
		var buf bytes.Buffer
		check(pqarrow.WriteTable(table, &buf, 1, nil, props))
		r := bytes.NewReader(buf.Bytes())
		tbl, err := pqarrow.ReadTable(context.Background(), r, nil, pqarrow.ArrowReadProperties{}, mem)
		check(err)
		defer tbl.Release()

		readType := tbl.Schema().Field(0).Type.(*arrow.TimestampType)
		ts := tbl.Column(0).Data().Chunk(0).(*array.Timestamp)
		fmt.Println(readType.TimeZone, readType.Unit, ts.Value(0))
	}

	roundTrip(pqarrow.DefaultWriterProps())
	roundTrip(pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
	// Output:
	// UTC us 1700000000123456
	// America/New_York us 1700000000123456
}
