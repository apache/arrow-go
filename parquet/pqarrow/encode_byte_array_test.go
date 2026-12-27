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
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

func TestWriteAllNullAndPopulatedStringColumnsRoundTrip(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "all_null", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "mixed", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "all_null_large", Type: arrow.BinaryTypes.LargeString, Nullable: true},
	}, nil)

	rb := array.NewRecordBuilder(mem, sc)
	defer rb.Release()
	for i := range 64 {
		rb.Field(0).AppendNull()
		if i%2 == 0 {
			rb.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("v-%d", i))
		} else {
			rb.Field(1).AppendNull()
		}
		rb.Field(2).AppendNull()
	}
	rec := rb.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithAllocator(mem), parquet.WithDictionaryDefault(true))
	fw, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	require.NoError(t, fw.WriteBuffered(rec))
	require.NoError(t, fw.Close())

	pr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer pr.Close()

	ar, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	tbl, err := ar.ReadTable(context.Background())
	require.NoError(t, err)
	defer tbl.Release()

	require.Equal(t, int64(64), tbl.NumRows())
	require.Equal(t, 64, tbl.Column(0).NullN())
	require.Equal(t, 32, tbl.Column(1).NullN())
	require.Equal(t, 64, tbl.Column(2).NullN())
}
