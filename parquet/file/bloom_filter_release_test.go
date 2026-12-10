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
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func bloomTestSchema() *schema.GroupNode {
	return schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("a", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
		schema.Must(schema.NewPrimitiveNode("b", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
	}, -1))
}

func writeInt64RowGroup(t *testing.T, w *file.Writer, colA, colB []int64) {
	t.Helper()
	rgw := w.AppendRowGroup()

	cw0, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw0.(*file.Int64ColumnChunkWriter).WriteBatch(colA, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw0.Close())

	cw1, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw1.(*file.Int64ColumnChunkWriter).WriteBatch(colB, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw1.Close())

	require.NoError(t, rgw.Close())
}

func TestWriterCloseReleasesBloomFilters(t *testing.T) {
	tests := []struct {
		name string
		opts []parquet.WriterProperty
	}{
		{
			name: "fixed NDV and FPP",
			opts: []parquet.WriterProperty{
				parquet.WithBloomFilterNDVFor("a", 100),
			},
		},
		{
			name: "fixed max bytes",
			opts: []parquet.WriterProperty{
				parquet.WithAdaptiveBloomFilterEnabledFor("a", false),
				parquet.WithMaxBloomFilterBytes(1024),
			},
		},
		{
			name: "adaptive",
			opts: []parquet.WriterProperty{
				parquet.WithAdaptiveBloomFilterEnabledFor("a", true),
				parquet.WithMaxBloomFilterBytes(1024),
			},
		},
	}

	sc := bloomTestSchema()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			opts := append([]parquet.WriterProperty{
				parquet.WithAllocator(mem),
				parquet.WithBloomFilterEnabledFor("a", true),
			}, tc.opts...)
			var buf bytes.Buffer
			w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(parquet.NewWriterProperties(opts...)))
			writeInt64RowGroup(t, w, []int64{10, 20, 30}, []int64{100, 200, 300})
			require.NoError(t, w.Close())
			mem.AssertSize(t, 0)
		})
	}
}

func TestWriterFlushWithFooterAndBloomFilters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithBloomFilterEnabledFor("a", true),
		parquet.WithBloomFilterNDVFor("a", 100),
	)

	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, bloomTestSchema(), file.WithWriterProps(props))

	writeInt64RowGroup(t, w, []int64{1, 2, 3}, []int64{10, 20, 30})
	require.NoError(t, w.FlushWithFooter())
	require.Greater(t, mem.CurrentAlloc(), 0)

	writeInt64RowGroup(t, w, []int64{4, 5, 6}, []int64{40, 50, 60})
	require.NoError(t, w.Close())
	mem.AssertSize(t, 0)

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer rdr.Close()
	require.Equal(t, 2, rdr.NumRowGroups())

	for rgIdx, want := range []int64{2, 5} {
		bfr, err := rdr.GetBloomFilterReader().RowGroup(rgIdx)
		require.NoError(t, err)
		require.NoError(t, bfr.VisitColumnBloomFilter(0, func(bf metadata.BloomFilter) error {
			require.NotNil(t, bf)
			assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), want)))
			return nil
		}))
	}
}

func TestWriterDiscardInvalidRowGroupReleasesBloomFilters(t *testing.T) {
	sc := bloomTestSchema()

	for _, buffered := range []bool{true, false} {
		name := "serial row mismatch"
		if buffered {
			name = "buffered row mismatch"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithBloomFilterEnabledFor("a", true),
				parquet.WithBloomFilterNDVFor("a", 100),
				parquet.WithBloomFilterEnabledFor("b", true),
				parquet.WithAdaptiveBloomFilterEnabledFor("b", true),
				parquet.WithMaxBloomFilterBytes(1024),
			)

			var buf bytes.Buffer
			w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))

			var (
				closeRG func() error
				c0, c1  file.ColumnChunkWriter
				err     error
			)
			if buffered {
				rgw := w.AppendBufferedRowGroup()
				c0, err = rgw.Column(0)
				require.NoError(t, err)
				c1, err = rgw.Column(1)
				require.NoError(t, err)
				closeRG = rgw.Close
			} else {
				rgw := w.AppendRowGroup()
				c0, err = rgw.NextColumn()
				require.NoError(t, err)
				_, err = c0.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
				require.NoError(t, err)
				c1, err = rgw.NextColumn()
				require.NoError(t, err)
				c0 = nil
				closeRG = rgw.Close
			}
			if c0 != nil {
				_, err = c0.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
				require.NoError(t, err)
			}
			_, err = c1.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1}, nil, nil)
			require.NoError(t, err)

			require.Error(t, closeRG())
			mem.AssertSize(t, 0)
			require.Error(t, w.Close())
			mem.AssertSize(t, 0)
		})
	}

	t.Run("partial buffered row group init error", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		props := parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithBloomFilterEnabledFor("a", true),
			parquet.WithBloomFilterNDVFor("a", 100),
			parquet.WithCompressionFor("b", compress.Codecs.Lzo),
		)

		var buf bytes.Buffer
		w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))
		_, err := w.AppendBufferedRowGroupChecked()
		require.Error(t, err)
		mem.AssertSize(t, 0)
		require.Error(t, w.Close())
		mem.AssertSize(t, 0)
	})
}

type failOnFlagWriter struct {
	fail bool
	err  error
}

func (f *failOnFlagWriter) Write(p []byte) (int, error) {
	if f.fail {
		return 0, f.err
	}
	return len(p), nil
}

func TestWriterSinkErrorReleasesBloomFilters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithBloomFilterEnabledFor("a", true),
		parquet.WithBloomFilterNDVFor("a", 100),
	)

	sink := &failOnFlagWriter{err: errors.New("injected sink write error")}
	w := file.NewParquetWriter(sink, bloomTestSchema(), file.WithWriterProps(props))
	writeInt64RowGroup(t, w, []int64{1, 2, 3}, []int64{10, 20, 30})

	sink.fail = true

	require.ErrorIs(t, w.Close(), sink.err)
	mem.AssertSize(t, 0)
}
