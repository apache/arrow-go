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

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/stretchr/testify/require"
)

// cyclicStrings repeats distinct fixed-width values in order, so every value
// first appears within the first `distinct` rows. A write batch drawn from
// the start is therefore all first occurrences, while a page holding
// `distinct`/ratio rows repeats each one.
func cyclicStrings(n, distinct, width int) []parquet.ByteArray {
	out := make([]parquet.ByteArray, n)
	for i := range out {
		out[i] = parquet.ByteArray(fmt.Sprintf("%0*d", width, i%distinct))
	}
	return out
}

func readByteArrayColumn(t *testing.T, raw []byte) []parquet.ByteArray {
	t.Helper()
	r, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	defer r.Close()

	n := r.NumRows()
	cr, err := r.RowGroup(0).Column(0)
	require.NoError(t, err)
	out := make([]parquet.ByteArray, n)
	total, read := int64(0), 0
	for total < n {
		var got int64
		got, read, err = cr.(*file.ByteArrayColumnChunkReader).ReadBatch(n-total, out[total:], nil, nil)
		require.NoError(t, err)
		require.EqualValues(t, got, read)
		require.NotZero(t, got)
		total += got
	}
	return out
}

func dictDataPages(c *chunkSummary) (dict, plain int) {
	for _, p := range c.pages {
		if p.pageType != format.PageType_DATA_PAGE && p.pageType != format.PageType_DATA_PAGE_V2 {
			continue
		}
		switch p.encoding {
		case parquet.Encodings.PlainDict, parquet.Encodings.RLEDict:
			dict++
		case parquet.Encodings.Plain:
			plain++
		}
	}
	return dict, plain
}

// TestDictCostFallbackJudgesTheFirstPage pins parquet-mr's rule: the
// cost-based fallback is decided once, over the whole first page
// (FallbackValuesWriter.getBytes), not after each write batch. About 30% of
// the first page's values are distinct here, so the dictionary plus indices
// is well under half the raw size and parquet-mr keeps the dictionary. Every
// write batch before the first page is cut is all first occurrences, which
// judged on its own looks no cheaper than PLAIN.
func TestDictCostFallbackJudgesTheFirstPage(t *testing.T) {
	const (
		width        = 16
		dataPageSize = 128 * 1024
		// raw bytes per value are width + a 4-byte length
		rowsPerPage = dataPageSize / (width + 4)
		distinct    = rowsPerPage * 3 / 10
		numRows     = rowsPerPage * 3
	)
	values := cyclicStrings(numRows, distinct, width)

	for _, tc := range []struct {
		name    string
		version parquet.Version
		codec   compress.Compression
		force   bool
	}{
		{"v1/uncompressed", parquet.V1_0, compress.Codecs.Uncompressed, false},
		{"v2/uncompressed", parquet.V2_LATEST, compress.Codecs.Uncompressed, false},
		{"v1/snappy forced", parquet.V1_0, compress.Codecs.Snappy, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, chunk := writeByteArrayColumn(t, values, tc.version, writerKnobs{
				dictEnabled:       true,
				dataPageSize:      dataPageSize,
				codec:             tc.codec,
				forceCostFallback: tc.force,
			})
			require.True(t, chunk.hasDictionaryPage,
				"a ~30%%-distinct first page keeps its dictionary in parquet-mr; encodings=%v", chunk.encodings)
			dict, plain := dictDataPages(chunk)
			require.Greater(t, dict, 1, "expected several dictionary-encoded data pages")
			require.Zero(t, plain, "no PLAIN page expected")
			require.Equal(t, values, readByteArrayColumn(t, raw))
		})
	}
}

// TestDictCostFallbackDecidedAtClose covers a chunk whose only page is cut
// by Close: the decision must still be made, before the dictionary page is
// written, so a near-unique column does not keep a dictionary.
func TestDictCostFallbackDecidedAtClose(t *testing.T) {
	values := highCardinalityStrings(500, 32)

	raw, chunk := writeByteArrayColumn(t, values, parquet.V1_0, writerKnobs{
		dictEnabled: true,
		codec:       compress.Codecs.Uncompressed,
	})
	require.False(t, chunk.hasDictionaryPage, "encodings=%v", chunk.encodings)
	require.NotContains(t, chunk.encodings, parquet.Encodings.PlainDict)
	require.NotContains(t, chunk.encodings, parquet.Encodings.RLEDict)
	dict, plain := dictDataPages(chunk)
	require.Zero(t, dict)
	require.Equal(t, 1, plain)
	require.Equal(t, values, readByteArrayColumn(t, raw))
}

// TestDictCostFallbackIsNotReconsideredAfterTheFirstPage: once the first
// page has been judged worth a dictionary, a later page that would not be is
// not judged again, as parquet-mr asks only on its first page. Only the
// dictionary size limit can still fall back.
func TestDictCostFallbackIsNotReconsideredAfterTheFirstPage(t *testing.T) {
	const (
		width        = 16
		dataPageSize = 32 * 1024
		rowsPerPage  = dataPageSize / (width + 4)
	)
	values := append(cyclicStrings(rowsPerPage*2, 16, width),
		highCardinalityStrings(rowsPerPage*2, width)...)

	raw, chunk := writeByteArrayColumn(t, values, parquet.V1_0, writerKnobs{
		dictEnabled:       true,
		dictPageSizeLimit: 1 << 20,
		dataPageSize:      dataPageSize,
		codec:             compress.Codecs.Uncompressed,
	})
	require.True(t, chunk.hasDictionaryPage)
	dict, plain := dictDataPages(chunk)
	require.Greater(t, dict, 2, "the high-cardinality pages stay dictionary-encoded")
	require.Zero(t, plain)
	require.Equal(t, values, readByteArrayColumn(t, raw))
}
