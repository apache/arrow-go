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

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func BenchmarkRecordReaderSeekManyRowGroups(b *testing.B) {
	for _, groups := range []int{100, 400, 1600} {
		b.Run(fmt.Sprintf("rowgroups=%d", groups), func(b *testing.B) {
			mem := memory.NewGoAllocator()
			sizes := make([]int, groups)
			for i := range sizes {
				sizes[i] = 1
			}
			data := writeSeekRowGroupFile(b, mem, sizes)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pf, err := file.NewParquetReader(bytes.NewReader(data),
					file.WithReadProps(parquet.NewReaderProperties(mem)))
				if err != nil {
					b.Fatal(err)
				}
				fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 1}, mem)
				if err != nil {
					b.Fatal(err)
				}
				rr, err := fr.GetRecordReader(context.Background(), []int{0}, nil)
				if err != nil {
					b.Fatal(err)
				}
				for row := 0; row < groups; row++ {
					if err := rr.SeekToRow(int64(row)); err != nil {
						b.Fatal(err)
					}
					rec, err := rr.Read()
					if err != nil {
						b.Fatal(err)
					}
					if rec.NumRows() != 1 {
						b.Fatalf("got %d rows", rec.NumRows())
					}
				}
				rr.Release()
				if err := pf.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
