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
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

func BenchmarkWriteFiniteVector(b *testing.B) {
	const rows, size = 20000, 768
	vector := arrow.FixedSizeListOf(size, arrow.PrimitiveTypes.Float32)
	for _, tc := range []struct {
		name   string
		nested bool
	}{{"flat", false}, {"list", true}} {
		b.Run(tc.name, func(b *testing.B) {
			var typ arrow.DataType = vector
			if tc.nested {
				typ = arrow.ListOf(vector)
			}
			sc := arrow.NewSchema([]arrow.Field{{Name: "v", Type: typ, Nullable: true}}, nil)
			builder := array.NewRecordBuilder(memory.DefaultAllocator, sc)
			defer builder.Release()
			var lists *array.ListBuilder
			var vectors *array.FixedSizeListBuilder
			if tc.nested {
				lists = builder.Field(0).(*array.ListBuilder)
				vectors = lists.ValueBuilder().(*array.FixedSizeListBuilder)
			} else {
				vectors = builder.Field(0).(*array.FixedSizeListBuilder)
			}
			values := vectors.ValueBuilder().(*array.Float32Builder)
			for i := range rows {
				if tc.nested {
					lists.Append(true)
				}
				if i%10 == 0 {
					vectors.AppendNull()
					continue
				}
				vectors.Append(true)
				for j := range size {
					values.Append(float32(i + j))
				}
			}
			rec := builder.NewRecordBatch()
			defer rec.Release()

			b.SetBytes(rows * size * 4)
			b.ReportAllocs()
			for b.Loop() {
				w, err := pqarrow.NewFileWriter(sc, io.Discard, parquet.NewWriterProperties(parquet.WithDictionaryDefault(false)),
					pqarrow.NewArrowWriterProperties(pqarrow.WithFiniteVectorLogicalType()))
				require.NoError(b, err)
				require.NoError(b, w.Write(rec))
				require.NoError(b, w.Close())
			}
		})
	}
}
