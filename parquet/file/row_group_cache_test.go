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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func buildTestParquetBytes(tb testing.TB, numCols int, opts ...parquet.WriterProperty) []byte {
	tb.Helper()
	fields := make(schema.FieldList, numCols)
	for i := range numCols {
		fields[i] = schema.NewInt64Node(fmt.Sprintf("c%d", i), parquet.Repetitions.Required, -1)
	}
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Repeated, fields, -1)
	require.NoError(tb, err)

	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root, file.WithWriterProps(parquet.NewWriterProperties(opts...)))
	rgw := w.AppendRowGroup()
	vals := []int64{1, 2, 3, 4}
	for range numCols {
		cw, err := rgw.NextColumn()
		require.NoError(tb, err)
		_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
		require.NoError(tb, err)
		require.NoError(tb, cw.Close())
	}
	require.NoError(tb, rgw.Close())
	require.NoError(tb, w.Close())
	return buf.Bytes()
}

func TestReaderRowGroupReusesCachedMetaData(t *testing.T) {
	data := buildTestParquetBytes(t, 4)

	r1, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer r1.Close()

	rgMeta1 := r1.RowGroup(0).MetaData()
	assert.Same(t, r1.MetaData().RowGroup(0), rgMeta1)
	cc1, err := rgMeta1.ColumnChunk(0)
	require.NoError(t, err)

	r2, err := file.NewParquetReader(bytes.NewReader(data), file.WithMetadata(r1.MetaData()))
	require.NoError(t, err)
	defer r2.Close()

	rgMeta2 := r2.RowGroup(0).MetaData()
	assert.Same(t, rgMeta1, rgMeta2)
	cc2, err := rgMeta2.ColumnChunk(0)
	require.NoError(t, err)
	assert.Same(t, cc1, cc2)
}

func TestReaderRowGroupCacheEncryptedFiles(t *testing.T) {
	const footerKey = "0123456789012345"
	const colKey = "1234567890123450"

	for _, tc := range []struct {
		name            string
		plaintextFooter bool
	}{
		{name: "encrypted_footer", plaintextFooter: false},
		{name: "plaintext_footer", plaintextFooter: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encOpts := []parquet.EncryptOption{
				parquet.WithEncryptedColumns(parquet.ColumnPathToEncryptionPropsMap{
					"c0": parquet.NewColumnEncryptionProperties("c0", parquet.WithKey(colKey)),
				}),
			}
			if tc.plaintextFooter {
				encOpts = append(encOpts, parquet.WithPlaintextFooter())
			}
			encProps := parquet.NewFileEncryptionProperties(footerKey, encOpts...)
			data := buildTestParquetBytes(t, 2, parquet.WithEncryptionProperties(encProps))

			decProps := parquet.NewFileDecryptionProperties(
				parquet.WithFooterKey(footerKey),
				parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{
					"c0": parquet.NewColumnDecryptionProperties("c0", parquet.WithDecryptKey(colKey)),
				}),
			)
			readProps := parquet.NewReaderProperties(memory.DefaultAllocator)
			readProps.FileDecryptProps = decProps

			r, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(readProps))
			require.NoError(t, err)
			defer r.Close()

			rgMeta1 := r.RowGroup(0).MetaData()
			rgMeta2 := r.RowGroup(0).MetaData()
			assert.NotSame(t, rgMeta1, rgMeta2)
			assert.NotSame(t, r.MetaData().RowGroup(0), rgMeta1)

			cc0, err := rgMeta1.ColumnChunk(0)
			require.NoError(t, err)
			cc0Again, err := rgMeta1.ColumnChunk(0)
			require.NoError(t, err)
			assert.NotSame(t, cc0, cc0Again)

			// Verify encrypted column data still reads cleanly.
			colRdr, err := r.RowGroup(0).Column(0)
			require.NoError(t, err)
			got := make([]int64, 4)
			total, read, err := colRdr.(*file.Int64ColumnChunkReader).ReadBatch(4, got, nil, nil)
			require.NoError(t, err)
			assert.Equal(t, int64(4), total)
			assert.Equal(t, 4, read)
			assert.Equal(t, []int64{1, 2, 3, 4}, got)
		})
	}
}

func BenchmarkRowGroupMetaDataScan(b *testing.B) {
	data := buildTestParquetBytes(b, 16)
	base, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(b, err)
	meta := base.MetaData()
	require.NoError(b, base.Close())

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r, err := file.NewParquetReader(bytes.NewReader(data), file.WithMetadata(meta))
		if err != nil {
			b.Fatal(err)
		}
		rg := r.RowGroup(0)
		rgMeta := rg.MetaData()
		for j := range 16 {
			if _, err := rgMeta.ColumnChunk(j); err != nil {
				b.Fatal(err)
			}
			pr, err := rg.GetColumnPageReader(j)
			if err != nil {
				b.Fatal(err)
			}
			if err := pr.Close(); err != nil {
				b.Fatal(err)
			}
		}
		if err := r.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
