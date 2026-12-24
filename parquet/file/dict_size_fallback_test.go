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
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestDictionarySizeFallback(t *testing.T) {
	leaf := schema.NewInt32Node("value", parquet.Repetitions.Required, -1)
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{leaf}, -1)
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		prefill bool
		version parquet.Version
		optIn   bool
		want    parquet.Encoding
	}{
		{"early", false, parquet.V2_LATEST, true, parquet.Encodings.DeltaBinaryPacked},
		{"mixed", true, parquet.V2_LATEST, true, parquet.Encodings.DeltaBinaryPacked},
		{"default_v2", false, parquet.V2_LATEST, false, parquet.Encodings.Plain},
		{"default_v1", false, parquet.V1_0, false, parquet.Encodings.Plain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var pageSize int64 = 4096
			if tc.prefill {
				pageSize = 48
			}
			opts := []parquet.WriterProperty{parquet.WithVersion(tc.version), parquet.WithEncoding(parquet.Encodings.DeltaBinaryPacked), parquet.WithDictionaryPageSizeLimit(32), parquet.WithDataPageSize(pageSize), parquet.WithBatchSize(64)}
			if tc.optIn {
				opts = append(opts, parquet.WithDictionarySizeFallbackFor("value", parquet.Encodings.DeltaBinaryPacked))
			}
			props := parquet.NewWriterProperties(opts...)
			var buf bytes.Buffer
			w := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
			rg := w.AppendRowGroup()
			col, err := rg.NextColumn()
			require.NoError(t, err)
			cw := col.(*file.Int32ColumnChunkWriter)
			want := make([]int32, 0, 4096)
			if tc.prefill {
				prefix := make([]int32, 2048)
				for i := range prefix {
					prefix[i] = int32(i % 4)
				}
				_, err := cw.WriteBatch(prefix, nil, nil)
				require.NoError(t, err)
				want = append(want, prefix...)
			}
			suffix := make([]int32, 1024)
			for i := range suffix {
				suffix[i] = int32(1000 + i)
			}
			_, err = cw.WriteBatch(suffix, nil, nil)
			require.NoError(t, err)
			want = append(want, suffix...)
			require.NoError(t, w.Close())
			r, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer r.Close()
			chunk, err := r.MetaData().RowGroup(0).ColumnChunk(0)
			require.NoError(t, err)
			require.Equal(t, tc.prefill, chunk.HasDictionaryPage())
			require.Contains(t, chunk.Encodings(), tc.want)
			var encodings []parquet.Encoding
			for _, stat := range chunk.EncodingStats() {
				encodings = append(encodings, stat.Encoding)
			}
			require.Contains(t, encodings, tc.want)
			if tc.prefill {
				require.Contains(t, encodings, parquet.Encodings.RLEDict)
			}
			cr, err := r.RowGroup(0).Column(0)
			require.NoError(t, err)
			got := make([]int32, len(want))
			total, read, err := cr.(*file.Int32ColumnChunkReader).ReadBatch(int64(len(got)), got, nil, nil)
			require.NoError(t, err)
			require.EqualValues(t, len(want), total)
			require.Equal(t, len(want), read)
			require.Equal(t, want, got)
		})
	}
}

func TestDictionarySizeFallbackInt64ColumnScope(t *testing.T) {
	const selected, other = "selected", "other"
	var out bytes.Buffer
	fields := schema.FieldList{
		schema.NewInt64Node(selected, parquet.Repetitions.Required, -1),
		schema.NewInt64Node(other, parquet.Repetitions.Required, -1),
	}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)
	props := parquet.NewWriterProperties(
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDictionaryPageSizeLimit(32),
		parquet.WithDictionarySizeFallbackPath(parquet.ColumnPath{selected}, parquet.Encodings.DeltaBinaryPacked),
	)
	w := file.NewParquetWriter(&out, root, file.WithWriterProps(props))
	rg := w.AppendRowGroup()
	values := make([]int64, 128)
	for i := range values {
		values[i] = 1<<40 + int64(i)
	}
	for range fields {
		col, err := rg.NextColumn()
		require.NoError(t, err)
		_, err = col.(*file.Int64ColumnChunkWriter).WriteBatch(values, nil, nil)
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	r, err := file.NewParquetReader(bytes.NewReader(out.Bytes()))
	require.NoError(t, err)
	defer r.Close()
	for i, enc := range []parquet.Encoding{parquet.Encodings.DeltaBinaryPacked, parquet.Encodings.Plain} {
		chunk, err := r.MetaData().RowGroup(0).ColumnChunk(i)
		require.NoError(t, err)
		require.False(t, chunk.HasDictionaryPage())
		require.Contains(t, chunk.Encodings(), enc)
		if i == 1 {
			require.NotContains(t, chunk.Encodings(), parquet.Encodings.DeltaBinaryPacked)
		}
		col, err := r.RowGroup(0).Column(i)
		require.NoError(t, err)
		got := make([]int64, len(values))
		total, read, err := col.(*file.Int64ColumnChunkReader).ReadBatch(int64(len(got)), got, nil, nil)
		require.NoError(t, err)
		require.EqualValues(t, len(values), total)
		require.Equal(t, len(values), read)
		require.Equal(t, values, got)
	}
}

func TestDictionarySizeFallbackRejectsUnsupportedConfiguration(t *testing.T) {
	require.PanicsWithValue(t, "parquet: unsupported dictionary size fallback encoding", func() {
		parquet.NewWriterProperties(parquet.WithDictionarySizeFallbackFor("value", parquet.Encodings.RLEDict))
	})
	for _, tc := range []struct {
		enc      parquet.Encoding
		required string
	}{
		{parquet.Encodings.DeltaBinaryPacked, "INT32 or INT64"},
		{parquet.Encodings.DeltaByteArray, "BYTE_ARRAY"},
		{parquet.Encodings.DeltaLengthByteArray, "BYTE_ARRAY"},
	} {
		t.Run(tc.enc.String(), func(t *testing.T) {
			testInvalidDictionarySizeFallback(t, tc.enc, tc.required)
		})
	}
}

func testInvalidDictionarySizeFallback(t *testing.T, enc parquet.Encoding, required string) {
	opt := parquet.WithDictionarySizeFallbackFor("value", enc)
	require.PanicsWithValue(t, "parquet: "+enc.String()+" dictionary fallback requires Parquet version 2", func() {
		parquet.NewWriterProperties(opt, parquet.WithVersion(parquet.V1_0))
	})

	leaf := schema.NewFloat64Node("value", parquet.Repetitions.Required, -1)
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{leaf}, -1)
	require.NoError(t, err)
	var out bytes.Buffer
	w := file.NewParquetWriter(&out, root, file.WithWriterProps(parquet.NewWriterProperties(opt, parquet.WithVersion(parquet.V2_LATEST))))
	rg := w.AppendRowGroup()
	for range 2 {
		col, err := rg.NextColumn()
		require.ErrorContains(t, err, enc.String()+" dictionary fallback requires "+required)
		require.Nil(t, col)
		require.Equal(t, -1, rg.CurrentColumn())
	}
}
