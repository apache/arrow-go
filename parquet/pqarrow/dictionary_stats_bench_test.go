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
	"fmt"
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// BenchmarkWriteDictionaryBatches writes record batches whose string column is
// already dictionary encoded and shares one dictionary, as streaming producers
// often emit. With statistics enabled, every batch updates page statistics from
// the values its indices reference.
func BenchmarkWriteDictionaryBatches(b *testing.B) {
	const (
		batches = 64
		rows    = 8192
		dictLen = 10000
	)
	mem := memory.DefaultAllocator
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	sc := arrow.NewSchema([]arrow.Field{{Name: "s", Type: dictType}}, nil)

	dictVals := make([]string, dictLen)
	for i := range dictVals {
		dictVals[i] = fmt.Sprintf("value-%019d", i)
	}
	dictB := array.NewStringBuilder(mem)
	dictB.AppendValues(dictVals, nil)
	dictArr := dictB.NewArray()
	dictB.Release()
	defer dictArr.Release()

	idxB := array.NewInt32Builder(mem)
	idxB.Reserve(batches * rows)
	for i := 0; i < batches*rows; i++ {
		idxB.UnsafeAppend(int32(i % dictLen))
	}
	idxArr := idxB.NewArray()
	idxB.Release()
	defer idxArr.Release()

	payloadBytes := int64(batches * rows * len(dictVals[0]))
	for _, mode := range []string{"buffered", "write"} {
		for _, stats := range []bool{true, false} {
			b.Run(fmt.Sprintf("%s/stats=%v", mode, stats), func(b *testing.B) {
				props := parquet.NewWriterProperties(
					parquet.WithDictionaryPageSizeLimit(64<<20),
					parquet.WithDictionaryCostFallbackFor("s", false),
					parquet.WithStats(stats),
					parquet.WithCompression(compress.Codecs.Uncompressed),
				)
				records := make([]arrow.RecordBatch, batches)
				for k := 0; k < batches; k++ {
					sl := array.NewSlice(idxArr, int64(k*rows), int64((k+1)*rows))
					da := array.NewDictionaryArray(dictType, sl, dictArr)
					sl.Release()
					records[k] = array.NewRecordBatch(sc, []arrow.Array{da}, rows)
					da.Release()
				}
				defer func() {
					for _, rec := range records {
						rec.Release()
					}
				}()

				b.ReportAllocs()
				b.SetBytes(payloadBytes)
				b.ResetTimer()
				for b.Loop() {
					fw, err := pqarrow.NewFileWriter(sc, io.Discard, props, pqarrow.DefaultWriterProps())
					if err != nil {
						b.Fatal(err)
					}
					for _, rec := range records {
						if mode == "buffered" {
							if err := fw.WriteBuffered(rec); err != nil {
								b.Fatal(err)
							}
						} else {
							if err := fw.Write(rec); err != nil {
								b.Fatal(err)
							}
						}
					}
					if err := fw.Close(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
