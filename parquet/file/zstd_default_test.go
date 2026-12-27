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

package file

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestZstdDefaultUsesSharedState(t *testing.T) {
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, -1)}, -1)
	require.NoError(t, err)
	shared, err := compress.GetCodec(compress.Codecs.Zstd)
	require.NoError(t, err)
	for _, buffered := range []bool{false, true} {
		t.Run(map[bool]string{false: "serial", true: "buffered"}[buffered], func(t *testing.T) {
			var buf bytes.Buffer
			w := NewParquetWriter(&buf, sc, WithWriterProps(parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd))))
			require.Nil(t, w.zstd)
			var rg RowGroupWriter
			var col ColumnChunkWriter
			if buffered {
				group := w.AppendBufferedRowGroup()
				rg = group
				col, err = group.Column(0)
			} else {
				group := w.AppendRowGroup()
				rg = group
				col, err = group.NextColumn()
			}
			require.NoError(t, err)
			pager := col.(*Int32ColumnChunkWriter).pager
			if buffered {
				pager = pager.(*bufferedPageWriter).pager
			}
			require.Equal(t, shared, pager.(*serializedPageWriter).compressor)
			_, err = col.(*Int32ColumnChunkWriter).WriteBatch([]int32{1}, nil, nil)
			require.NoError(t, err)
			require.NoError(t, col.Close())
			require.NoError(t, rg.Close())
			require.NoError(t, w.Close())
			r, err := NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer r.Close()
			require.Nil(t, r.zstd)
			pages, err := r.RowGroup(0).GetColumnPageReader(0)
			require.NoError(t, err)
			require.Equal(t, shared, pages.(*serializedPageReader).codec)
			require.NoError(t, pages.Close())
			reader, err := r.RowGroup(0).Column(0)
			require.NoError(t, err)
			defer reader.Close()
			values := make([]int32, 1)
			total, n, err := reader.(*Int32ColumnChunkReader).ReadBatch(1, values, nil, nil)
			require.NoError(t, err)
			require.EqualValues(t, 1, total)
			require.Equal(t, 1, n)
			require.Equal(t, []int32{1}, values)
		})
	}
}

func BenchmarkZstdSmallFile(b *testing.B) {
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, -1)}, -1)
	if err != nil {
		b.Fatal(err)
	}
	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd))
	values := make([]int32, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var buf bytes.Buffer
		w := NewParquetWriter(&buf, sc, WithWriterProps(props))
		rg := w.AppendRowGroup()
		col, err := rg.NextColumn()
		if err != nil {
			b.Fatal(err)
		}
		if _, err = col.(*Int32ColumnChunkWriter).WriteBatch(values, nil, nil); err != nil {
			b.Fatal(err)
		}
		if err = col.Close(); err != nil {
			b.Fatal(err)
		}
		if err = rg.Close(); err != nil {
			b.Fatal(err)
		}
		if err = w.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
