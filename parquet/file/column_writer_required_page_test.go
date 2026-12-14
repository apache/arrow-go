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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package file_test

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const requiredPageTestKey = "0123456789012345"

// writeRequiredInt64File writes one row group with vals in one required int64 column.
func writeRequiredInt64File(t *testing.T, sc *schema.Schema, props *parquet.WriterProperties, buffered bool, vals []int64) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, sc.Root(), file.WithWriterProps(props))
	var rg file.RowGroupWriter
	var col file.ColumnChunkWriter
	var err error
	if buffered {
		brg := w.AppendBufferedRowGroup()
		rg = brg
		col, err = brg.Column(0)
	} else {
		srg := w.AppendRowGroup()
		rg = srg
		col, err = srg.NextColumn()
	}
	require.NoError(t, err)
	written, err := col.(*file.Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int64(len(vals)), written)
	require.NoError(t, col.Close())
	require.NoError(t, rg.Close())
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func readInt64File(t *testing.T, data []byte, mem memory.Allocator, encrypted bool) *file.Reader {
	t.Helper()
	readProps := parquet.NewReaderProperties(mem)
	if encrypted {
		readProps.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(requiredPageTestKey))
	}
	rdr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(readProps))
	require.NoError(t, err)
	t.Cleanup(func() { rdr.Close() })
	return rdr
}

func readAllInt64(t *testing.T, rdr *file.Reader, colIdx, numRows int) []int64 {
	t.Helper()
	col, err := rdr.RowGroup(0).Column(colIdx)
	require.NoError(t, err)
	defer col.Close()
	rdr64 := col.(*file.Int64ColumnChunkReader)
	got := make([]int64, numRows)
	for read := 0; read < numRows; {
		n, _, err := rdr64.ReadBatch(int64(numRows-read), got[read:], nil, nil)
		require.NoError(t, err)
		require.Positive(t, n)
		read += int(n)
	}
	return got
}

func TestRequiredColumnPageAssemblyRoundTrip(t *testing.T) {
	const (
		batchSize = 128
		pageSize  = 1024 // 128 int64s per page -> forces multiple pages
		numRows   = 1024
	)

	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt64Node("col", parquet.Repetitions.Required, -1),
	}, -1)))

	modes := []struct {
		name                     string
		dict, fallback, enc, buf bool
	}{
		{name: "Plain"},
		{name: "PlainBufferedRG", buf: true},
		{name: "BufferedDict", dict: true},
		{name: "DictFallback", dict: true, fallback: true},
		{name: "EncryptedPlain", enc: true},
	}

	for _, ver := range []struct {
		name string
		ver  parquet.DataPageVersion
	}{{"V1", parquet.DataPageV1}, {"V2", parquet.DataPageV2}} {
		for _, codec := range []compress.Compression{compress.Codecs.Uncompressed, compress.Codecs.Snappy} {
			for _, mode := range modes {
				t.Run(fmt.Sprintf("%s/%s/%s", ver.name, codec.String(), mode.name), func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					vals := make([]int64, numRows)
					for i := range vals {
						if mode.dict && !mode.fallback {
							// Low cardinality keeps pages dict-encoded; the per-page offset distinguishes them.
							vals[i] = int64(i/batchSize)*10 + int64(i%7)
						} else {
							vals[i] = int64(i)*17 - 5000
						}
					}

					opts := []parquet.WriterProperty{
						parquet.WithAllocator(mem),
						parquet.WithDataPageVersion(ver.ver),
						parquet.WithCompression(codec),
						parquet.WithDictionaryDefault(mode.dict),
						parquet.WithDictionaryCostFallbackFor("col", false),
						parquet.WithBatchSize(batchSize),
						parquet.WithDataPageSize(pageSize),
						parquet.WithStats(true),
						parquet.WithPageIndexEnabled(true),
					}
					if mode.fallback {
						// A small limit triggers fallback after the first dict pages.
						opts = append(opts, parquet.WithDictionaryPageSizeLimit(2048))
					}
					if mode.enc {
						opts = append(opts, parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(requiredPageTestKey)))
					}

					data := writeRequiredInt64File(t, sc, parquet.NewWriterProperties(opts...), mode.buf, vals)
					rdr := readInt64File(t, data, mem, mode.enc)
					require.Equal(t, int64(numRows), rdr.NumRows())
					require.Equal(t, 1, rdr.NumRowGroups())

					idxRdr := rdr.GetPageIndexReader()
					require.NotNil(t, idxRdr)
					rgIdx, err := idxRdr.RowGroup(0)
					require.NoError(t, err)
					offsetIdx, err := rgIdx.GetOffsetIndex(0)
					require.NoError(t, err)
					require.Greater(t, len(offsetIdx.GetPageLocations()), 1, "expected multiple pages")
					colIdx, err := rgIdx.GetColumnIndex(0)
					require.NoError(t, err)
					require.Equal(t, len(offsetIdx.GetPageLocations()), len(colIdx.GetMinValues()))

					colMeta, err := rdr.MetaData().RowGroup(0).ColumnChunk(0)
					require.NoError(t, err)
					var dictPages, plainPages bool
					for _, stat := range colMeta.EncodingStats() {
						if stat.PageType != format.PageType_DATA_PAGE && stat.PageType != format.PageType_DATA_PAGE_V2 {
							continue
						}
						switch stat.Encoding {
						case parquet.Encodings.RLEDict, parquet.Encodings.PlainDict:
							dictPages = true
						case parquet.Encodings.Plain:
							plainPages = true
						}
					}
					assert.Equal(t, mode.dict, colMeta.HasDictionaryPage())
					assert.Equal(t, mode.dict, dictPages)
					assert.Equal(t, !mode.dict || mode.fallback, plainPages)

					stats, err := colMeta.Statistics()
					require.NoError(t, err)
					intStats := stats.(*metadata.Int64Statistics)
					assert.Equal(t, slices.Min(vals), intStats.Min())
					assert.Equal(t, slices.Max(vals), intStats.Max())

					assert.Equal(t, vals, readAllInt64(t, rdr, 0, numRows))
				})
			}
		}
	}
}
