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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestFixedLenByteArraySupportsArrowValuesBatchLimit(t *testing.T) {
	for _, tc := range []struct {
		byteWidth int32
		limit     int64
	}{
		{byteWidth: 3, limit: 153391689},
		{byteWidth: 1 << 20, limit: 1023},
		{byteWidth: 1 << 30, limit: 1},
	} {
		byteWidth, limit := tc.byteWidth, tc.limit
		for _, batchSize := range []int64{-1, 0, limit, limit + 1} {
			t.Run(fmt.Sprintf("width-%d/batch-%d", byteWidth, batchSize), func(t *testing.T) {
				node, err := schema.NewPrimitiveNode("value", parquet.Repetitions.Required, parquet.Types.FixedLenByteArray, -1, byteWidth)
				require.NoError(t, err)
				descr := schema.NewColumn(node, 0, 0)
				enc := encoding.NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, false, descr, memory.DefaultAllocator)
				defer enc.Release()
				writer := &FixedLenByteArrayColumnChunkWriter{columnWriter: columnWriter{
					descr:          descr,
					props:          parquet.NewWriterProperties(parquet.WithBatchSize(batchSize)),
					currentEncoder: enc,
				}}
				require.Equal(t, batchSize == limit, writer.SupportsArrowValues())
				if batchSize != limit {
					_, err := writer.WriteBatchArrow(nil, nil, nil)
					require.ErrorContains(t, err, "does not support Arrow values")
					_, err = writer.WriteBatchSpacedArrow(nil, nil, nil, nil, 0)
					require.ErrorContains(t, err, "does not support Arrow values")
				}
			})
		}
	}
}

func TestFixedLenByteArrayWriteBatchArrowBoundsAndNullBatch(t *testing.T) {
	open := func(batchSize int64) (*bytes.Buffer, *Writer, *FixedLenByteArrayColumnChunkWriter) {
		node, err := schema.NewPrimitiveNode("v", parquet.Repetitions.Optional, parquet.Types.FixedLenByteArray, -1, 4)
		require.NoError(t, err)
		root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{node}, -1)
		require.NoError(t, err)
		var buf bytes.Buffer
		pw := NewParquetWriter(&buf, root, WithWriterProps(parquet.NewWriterProperties(
			parquet.WithDictionaryDefault(false), parquet.WithBatchSize(batchSize))))
		rgw, err := pw.AppendRowGroupChecked()
		require.NoError(t, err)
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		return &buf, pw, cw.(*FixedLenByteArrayColumnChunkWriter)
	}

	raw := []byte("aaaabbbbccccdddd")
	for _, tc := range []struct {
		fn   func(*FixedLenByteArrayColumnChunkWriter) error
		want string
	}{
		{func(w *FixedLenByteArrayColumnChunkWriter) error {
			_, err := w.WriteBatchArrow(raw[:4], []int16{1, 1}, nil)
			return err
		}, "value buffer too short"},
		{func(w *FixedLenByteArrayColumnChunkWriter) error {
			_, err := w.WriteBatchSpacedArrow(raw[:4], []int16{1, 1}, nil, []byte{0b11}, 0)
			return err
		}, "value buffer too short"},
		{func(w *FixedLenByteArrayColumnChunkWriter) error {
			_, err := w.WriteBatchSpacedArrow(raw[:4], []int16{0, 0}, nil, []byte{0}, 0)
			return err
		}, "value buffer too short"},
		{func(w *FixedLenByteArrayColumnChunkWriter) error {
			_, err := w.WriteBatchSpacedArrow(raw[:8], []int16{1, 0}, nil, nil, 0)
			return err
		}, "missing validity bitmap"},
	} {
		_, pw, w := open(8)
		require.ErrorContains(t, tc.fn(w), tc.want)
		_ = pw.Close()
	}

	buf, pw, w := open(2)
	off, err := w.WriteBatchSpacedArrow(raw, []int16{0, 0, 1, 1}, nil, []byte{0b1100}, 0)
	require.NoError(t, err)
	require.Equal(t, int64(4), off)
	require.NoError(t, pw.Close())

	pf, err := NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer pf.Close()
	cc, err := pf.MetaData().RowGroup(0).ColumnChunk(0)
	require.NoError(t, err)
	st, err := cc.Statistics()
	require.NoError(t, err)
	require.Equal(t, int64(2), st.NullCount())
	colRdr, err := pf.RowGroup(0).Column(0)
	require.NoError(t, err)
	got, defs := make([]parquet.FixedLenByteArray, 4), make([]int16, 4)
	total, read, err := colRdr.(*FixedLenByteArrayColumnChunkReader).ReadBatch(4, got, defs, nil)
	require.NoError(t, err)
	require.Equal(t, int64(4), total)
	require.Equal(t, []parquet.FixedLenByteArray{[]byte("cccc"), []byte("dddd")}, got[:read])
}
