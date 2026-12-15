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

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func cloneEncodedStats(enc metadata.EncodedStatistics) metadata.EncodedStatistics {
	enc.Min = bytes.Clone(enc.Min)
	enc.Max = bytes.Clone(enc.Max)
	return enc
}

func readAllPageAndChunkStats(t *testing.T, buf []byte) ([]metadata.EncodedStatistics, metadata.EncodedStatistics) {
	t.Helper()
	rdr, err := file.NewParquetReader(bytes.NewReader(buf))
	require.NoError(t, err)
	defer rdr.Close()

	rgMeta := rdr.MetaData().RowGroup(0)
	colChunk, err := rgMeta.ColumnChunk(0)
	require.NoError(t, err)
	chunkStats, err := colChunk.Statistics()
	require.NoError(t, err)
	var chunkEnc metadata.EncodedStatistics
	if chunkStats != nil {
		enc, err := chunkStats.Encode()
		require.NoError(t, err)
		chunkEnc = cloneEncodedStats(enc)
	}

	pageRdr, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	var pages []metadata.EncodedStatistics
	for pageRdr.Next() {
		if dp, ok := pageRdr.Page().(file.DataPage); ok {
			pages = append(pages, cloneEncodedStats(dp.Statistics()))
		}
	}
	require.NoError(t, pageRdr.Err())
	return pages, chunkEnc
}

type arrowBatchSpec struct {
	values          [][]byte // len == len(valid). Nil entry means null when spaced.
	valid           []bool   // nil means all non-null
	validBitsOffset int64
	spaced          bool
	flushPage       bool
}

func buildArrowBuffers(vals [][]byte) ([]byte, []int32, []int64) {
	var data []byte
	offsets32 := make([]int32, len(vals)+1)
	offsets64 := make([]int64, len(vals)+1)
	for i, v := range vals {
		data = append(data, v...)
		offsets32[i+1] = int32(len(data))
		offsets64[i+1] = int64(len(data))
	}
	return data, offsets32, offsets64
}

func writeArrowByteArrayFile(
	t *testing.T,
	node schema.Node,
	batches []arrowBatchSpec,
	use64 bool,
	buffered bool,
	opts ...parquet.WriterProperty,
) []byte {
	t.Helper()
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{node}, -1)))
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(opts...)
	fw := file.NewParquetWriter(&buf, sc.Root(), file.WithWriterProps(props))
	var (
		cw  file.ColumnChunkWriter
		err error
	)
	if buffered {
		rgw := fw.AppendBufferedRowGroup()
		cw, err = rgw.Column(0)
		require.NoError(t, err)
		writeArrowBatches(t, cw.(*file.ByteArrayColumnChunkWriter), node.RepetitionType() == parquet.Repetitions.Optional, batches, use64)
		require.NoError(t, rgw.Close())
	} else {
		rgw := fw.AppendRowGroup()
		cw, err = rgw.NextColumn()
		require.NoError(t, err)
		writeArrowBatches(t, cw.(*file.ByteArrayColumnChunkWriter), node.RepetitionType() == parquet.Repetitions.Optional, batches, use64)
		require.NoError(t, cw.Close())
		require.NoError(t, rgw.Close())
	}
	require.NoError(t, fw.Close())
	return buf.Bytes()
}

func writeArrowBatches(t *testing.T, bw *file.ByteArrayColumnChunkWriter, optional bool, batches []arrowBatchSpec, use64 bool) {
	t.Helper()
	for _, b := range batches {
		var defLevels []int16
		var validBits []byte
		if optional {
			defLevels = make([]int16, len(b.values))
			if b.valid == nil {
				for i := range defLevels {
					defLevels[i] = 1
				}
			} else {
				for i, ok := range b.valid {
					if ok {
						defLevels[i] = 1
					}
				}
			}
		}

		var err error
		if b.spaced {
			data, off32, off64 := buildArrowBuffers(b.values)
			if b.valid != nil {
				validBits = make([]byte, bitutil.BytesForBits(int64(len(b.valid))+b.validBitsOffset))
				for i, ok := range b.valid {
					if ok {
						bitutil.SetBit(validBits, int(b.validBitsOffset)+i)
					}
				}
			}
			if use64 {
				_, err = bw.WriteBatchSpacedArrow64(data, off64, defLevels, nil, validBits, b.validBitsOffset)
			} else {
				_, err = bw.WriteBatchSpacedArrow(data, off32, defLevels, nil, validBits, b.validBitsOffset)
			}
		} else {
			nonNull := make([][]byte, 0, len(b.values))
			for i, v := range b.values {
				if b.valid == nil || b.valid[i] {
					nonNull = append(nonNull, v)
				}
			}
			data, off32, off64 := buildArrowBuffers(nonNull)
			if use64 {
				_, err = bw.WriteBatchArrow64(data, off64, defLevels, nil)
			} else {
				_, err = bw.WriteBatchArrow(data, off32, defLevels, nil)
			}
		}
		require.NoError(t, err)
		if b.flushPage {
			require.NoError(t, bw.FlushCurrentPage())
		}
	}
}

func TestByteArrayArrowDictStatsMatchPlain(t *testing.T) {
	strNode, err := schema.NewPrimitiveNodeLogical("v", parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	binNode := schema.NewByteArrayNode("v", parquet.Repetitions.Optional, -1)
	decNode, err := schema.NewPrimitiveNodeLogical("v", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(10, 2), parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)

	repeat := func(n int, vals ...[]byte) [][]byte {
		out := make([][]byte, n)
		for i := range out {
			out[i] = vals[i%len(vals)]
		}
		return out
	}
	allFalse := func(n int) []bool { return make([]bool, n) }
	everyOther := func(n int) []bool {
		out := make([]bool, n)
		for i := 0; i < n; i += 2 {
			out[i] = true
		}
		return out
	}

	// Build a multi-batch fallback dataset (> 256 bytes of distinct dictionary entries).
	uniqueVals := make([][]byte, 80)
	for i := range uniqueVals {
		uniqueVals[i] = []byte(fmt.Sprintf("unique-fallback-value-%04d", i))
	}

	cases := []struct {
		name      string
		node      schema.Node
		batches   []arrowBatchSpec
		buffered  bool
		extraOpts []parquet.WriterProperty
	}{
		{
			name: "single_page_low_cardinality",
			node: strNode,
			batches: []arrowBatchSpec{
				{values: repeat(64, []byte("mango"), []byte("apple"), []byte("zebra"))},
				{values: repeat(64, []byte("apple"), []byte("mango"))},
				{values: repeat(64, []byte("cherry"), []byte("zebra"))},
			},
		},
		{
			name: "multi_page_disjoint_dict_subsets",
			node: strNode,
			batches: []arrowBatchSpec{
				// Page 1: min="aaa", max="zzz"
				{values: repeat(40, []byte("aaa"), []byte("zzz"), []byte("mmm")), flushPage: true},
				// Page 2: ONLY "mmm" and "nnn" (must NOT inherit "aaa" or "zzz" from Page 1)
				{values: repeat(30, []byte("nnn"), []byte("mmm"))},
				{values: repeat(30, []byte("mmm")), flushPage: true},
				// Page 3: ONLY "kkk" (newly added on Page 3) and "mmm" (from Page 1)
				{values: repeat(30, []byte("mmm"), []byte("kkk")), flushPage: true},
			},
		},
		{
			name: "all_nulls_and_mixed_pages",
			node: binNode,
			batches: []arrowBatchSpec{
				// Page 1: all nulls
				{values: make([][]byte, 20), valid: allFalse(20), flushPage: true},
				// Page 2: non-nulls
				{values: repeat(20, []byte("beta"), []byte("alpha")), flushPage: true},
				// Page 3: all nulls spaced
				{values: repeat(20, []byte("ignored")), valid: allFalse(20), spaced: true, validBitsOffset: 3, flushPage: true},
			},
			// DataPageV2 with Zstd asserts CompressBound(0) on all-null PLAIN pages under -tags assert.
			extraOpts: []parquet.WriterProperty{
				parquet.WithCompression(compress.Codecs.Uncompressed),
			},
		},
		{
			name: "empty_strings_and_nil_buffer",
			node: strNode,
			batches: []arrowBatchSpec{
				// Page 1: only empty strings (nil data buffer)
				{values: repeat(16, []byte{}), flushPage: true},
				// Page 2: empty string mixed with non-empty
				{values: repeat(16, []byte("b"), []byte{}, []byte("a")), flushPage: true},
				// Page 3: only non-empty (must NOT inherit "" from Page 1/2)
				{values: repeat(16, []byte("d"), []byte("c")), flushPage: true},
			},
		},
		{
			name: "spaced_nulls_with_offset",
			node: binNode,
			batches: []arrowBatchSpec{
				{values: repeat(32, []byte("delta"), []byte("alpha"), []byte("omega"), []byte("beta")), valid: everyOther(32), spaced: true, validBitsOffset: 5, flushPage: true},
				{values: repeat(32, []byte("gamma"), []byte("alpha"), []byte("theta"), []byte("beta")), valid: everyOther(32), spaced: true, validBitsOffset: 7, flushPage: true},
			},
		},
		{
			name: "signed_decimal_multi_page",
			node: decNode,
			batches: []arrowBatchSpec{
				// Page 1: 0x80 (-128), 0x7f (+127), 0x01 (+1)
				{values: repeat(24, []byte{0x01}, []byte{0x80}, []byte{0x7f}), flushPage: true},
				// Page 2: only 0x01 (+1) and 0x05 (+5), must not inherit -128 or +127
				{values: repeat(24, []byte{0x05}, []byte{0x01}), flushPage: true},
				// Page 3: negative sign-extended 0xff01 (-255) and empty []byte{}
				{values: repeat(24, []byte{0xff, 0x01}, []byte{}, []byte{0xfe}), flushPage: true},
			},
		},
		{
			name: "fallback_to_plain_first_page",
			node: strNode,
			batches: []arrowBatchSpec{
				{values: uniqueVals[:40]},
				{values: uniqueVals[40:]},
			},
			extraOpts: []parquet.WriterProperty{
				parquet.WithDictionaryPageSizeLimit(256),
			},
		},
		{
			name: "fallback_to_plain_after_dict_page",
			node: strNode,
			batches: []arrowBatchSpec{
				// Page 1 fits in dictionary (256B limit)
				{values: repeat(16, []byte("dict-a"), []byte("dict-z")), flushPage: true},
				// Page 2 overflows dictionary mid-page and falls back to PLAIN
				{values: uniqueVals[:40]},
				{values: uniqueVals[40:]},
			},
			extraOpts: []parquet.WriterProperty{
				parquet.WithDictionaryPageSizeLimit(256),
			},
		},
		{
			name:     "buffered_row_group_multi_page",
			node:     strNode,
			buffered: true,
			batches: []arrowBatchSpec{
				{values: repeat(32, []byte("aaa"), []byte("zzz")), flushPage: true},
				{values: repeat(32, []byte("mmm"), []byte("nnn")), flushPage: true},
			},
		},
		{
			name: "auto_page_flush_via_data_page_size",
			node: strNode,
			batches: []arrowBatchSpec{
				{values: repeat(64, []byte("aaa-page-payload"), []byte("zzz-page-payload"))},
				{values: repeat(64, []byte("mmm-page-payload"), []byte("nnn-page-payload"))},
				{values: repeat(64, []byte("kkk-page-payload"), []byte("mmm-page-payload"))},
			},
			extraOpts: []parquet.WriterProperty{
				parquet.WithDataPageSize(512),
			},
		},
	}

	for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		for _, use64 := range []bool{false, true} {
			for _, tc := range cases {
				name := fmt.Sprintf("v%d/off64=%v/%s", version+1, use64, tc.name)
				t.Run(name, func(t *testing.T) {
					baseOpts := []parquet.WriterProperty{
						parquet.WithDataPageVersion(version),
						parquet.WithCompression(compress.Codecs.Zstd),
						parquet.WithStats(true),
						parquet.WithBatchSize(16),
					}
					dictOpts := append(append([]parquet.WriterProperty{}, baseOpts...), parquet.WithDictionaryDefault(true))
					dictOpts = append(dictOpts, tc.extraOpts...)
					plainOpts := append(append([]parquet.WriterProperty{}, baseOpts...), parquet.WithDictionaryDefault(false))
					plainOpts = append(plainOpts, tc.extraOpts...)

					dictBuf := writeArrowByteArrayFile(t, tc.node, tc.batches, use64, tc.buffered, dictOpts...)
					plainBuf := writeArrowByteArrayFile(t, tc.node, tc.batches, use64, tc.buffered, plainOpts...)

					dictPages, dictChunk := readAllPageAndChunkStats(t, dictBuf)
					plainPages, plainChunk := readAllPageAndChunkStats(t, plainBuf)

					if tc.name == "auto_page_flush_via_data_page_size" {
						require.Greater(t, len(dictPages), 1, "expected automatic page splits")
					} else {
						require.Equal(t, len(plainPages), len(dictPages), "page count mismatch")
						for i := range plainPages {
							require.Equal(t, plainPages[i], dictPages[i], "page %d stats mismatch", i)
						}
					}
					require.Equal(t, plainChunk, dictChunk, "chunk stats mismatch")
				})
			}
		}
	}
}

func TestByteArrayArrowDictStatsMixedWriteBatchWithNilAndEmpty(t *testing.T) {
	strNode, err := schema.NewPrimitiveNodeLogical("v", parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{strNode}, -1)))

	writeMixed := func(useDict bool) []byte {
		var buf bytes.Buffer
		props := parquet.NewWriterProperties(
			parquet.WithDictionaryDefault(useDict),
			parquet.WithStats(true),
		)
		fw := file.NewParquetWriter(&buf, sc.Root(), file.WithWriterProps(props))
		rgw := fw.AppendRowGroup()
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		bw := cw.(*file.ByteArrayColumnChunkWriter)

		// Batch 1 via WriteBatch: inserts nil (encoded as empty bytes in dict, skipped by ByteArrayStatistics.Update)
		// and "zzz" so dict already contains "" while stats.Min() is "zzz".
		_, err = bw.WriteBatch([]parquet.ByteArray{nil, []byte("zzz")}, []int16{1, 1}, nil)
		require.NoError(t, err)

		// Batch 2 via WriteBatchArrow: writes "" which hits the existing dict entry for "".
		// Page stats must now record "" as Min (not stay "zzz").
		_, err = bw.WriteBatchArrow(nil, []int32{0, 0}, []int16{1}, nil)
		require.NoError(t, err)

		require.NoError(t, bw.Close())
		require.NoError(t, rgw.Close())
		require.NoError(t, fw.Close())
		return buf.Bytes()
	}

	dictPages, dictChunk := readAllPageAndChunkStats(t, writeMixed(true))
	plainPages, plainChunk := readAllPageAndChunkStats(t, writeMixed(false))

	require.Equal(t, plainPages, dictPages)
	require.Equal(t, plainChunk, dictChunk)
	require.True(t, dictChunk.HasMin)
	require.Equal(t, []byte{}, dictChunk.Min)
	require.Equal(t, []byte("zzz"), dictChunk.Max)
}

func TestByteArrayArrowDictStatsRepeatedWithAncestorNulls(t *testing.T) {
	// list<string> schema: maxDef=3 (0=null list, 1=empty list, 2=null elem, 3=non-null elem), maxRep=1.
	elemNode, err := schema.NewPrimitiveNodeLogical("element", parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	listNode, err := schema.ListOf(elemNode, parquet.Repetitions.Optional, -1)
	require.NoError(t, err)
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{listNode}, -1)))

	// 4 rows:
	// Row 0: ["beta", null, "alpha"] -> def=[3, 2, 3], rep=[0, 1, 1]
	// Row 1: null list               -> def=[0],       rep=[0]
	// Row 2: empty list              -> def=[1],       rep=[0]
	// Row 3: ["gamma"]               -> def=[3],       rep=[0]
	// Total levels (numValues) = 6, leaf slots (numSpaced) = 4, non-null values (numRead) = 3.
	defLevels := []int16{3, 2, 3, 0, 1, 3}
	repLevels := []int16{0, 1, 1, 0, 0, 0}
	spacedVals := [][]byte{[]byte("beta"), []byte("ignored"), []byte("alpha"), []byte("gamma")}
	validBits := []byte{0b1101}
	data, off32, off64 := buildArrowBuffers(spacedVals)

	for _, use64 := range []bool{false, true} {
		t.Run(fmt.Sprintf("off64=%v", use64), func(t *testing.T) {
			writeFile := func(useDict bool) []byte {
				var buf bytes.Buffer
				props := parquet.NewWriterProperties(
					parquet.WithDictionaryDefault(useDict),
					parquet.WithStats(true),
				)
				fw := file.NewParquetWriter(&buf, sc.Root(), file.WithWriterProps(props))
				rgw := fw.AppendRowGroup()
				cw, err := rgw.NextColumn()
				require.NoError(t, err)
				bw := cw.(*file.ByteArrayColumnChunkWriter)
				if use64 {
					_, err = bw.WriteBatchSpacedArrow64(data, off64, defLevels, repLevels, validBits, 0)
				} else {
					_, err = bw.WriteBatchSpacedArrow(data, off32, defLevels, repLevels, validBits, 0)
				}
				require.NoError(t, err)
				require.NoError(t, bw.Close())
				require.NoError(t, rgw.Close())
				require.NoError(t, fw.Close())
				return buf.Bytes()
			}

			dictPages, dictChunk := readAllPageAndChunkStats(t, writeFile(true))
			plainPages, plainChunk := readAllPageAndChunkStats(t, writeFile(false))

			require.Equal(t, plainPages, dictPages)
			require.Equal(t, plainChunk, dictChunk)
			require.True(t, dictChunk.HasMin)
			require.Equal(t, []byte("alpha"), dictChunk.Min)
			require.Equal(t, []byte("gamma"), dictChunk.Max)
			require.Equal(t, int64(3), dictChunk.NullCount)
		})
	}
}

func TestByteArrayArrowDictStatsMultiWordPageReset(t *testing.T) {
	binNode := schema.NewByteArrayNode("u", parquet.Repetitions.Optional, -1)
	decNode, err := schema.NewPrimitiveNodeLogical("s", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(10, 2), parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)

	// 130 distinct values span 3 uint64 bitmap words (word 0: 0..63, word 1: 64..127, word 2: 128..129).
	dictVals := make([][]byte, 130)
	for i := range dictVals {
		dictVals[i] = []byte(fmt.Sprintf("val-%03d", i))
	}
	dictVals[0] = []byte{}
	dictVals[129] = []byte{0x80, 0x01}

	p1Vals := make([][]byte, 0, len(dictVals)+2)
	p1Valid := make([]bool, 0, len(dictVals)+2)
	for _, v := range dictVals {
		p1Vals = append(p1Vals, v)
		p1Valid = append(p1Valid, true)
	}
	p1Vals = append(p1Vals, nil, nil)
	p1Valid = append(p1Valid, false, false)

	// Page 2 reuses only dictionary entries already seen in Page 1 across words 0, 1, and 2.
	p2Vals := [][]byte{dictVals[80], nil, dictVals[0], dictVals[127], nil, dictVals[129], dictVals[80], nil}
	p2Valid := []bool{true, false, true, true, false, true, true, false}

	// Page 3 is all nulls.
	p3Vals := make([][]byte, 5)
	p3Valid := make([]bool, 5)

	// Page 4 mixes extrema from Page 1 (words 0, 1, and 2) with a new interior value
	// so partial bitmap clears produce wrong bounds even when HasMin/HasMax remain true.
	unseenInterior := []byte("val-09a")
	p4Vals := [][]byte{unseenInterior, dictVals[1], nil, dictVals[127], dictVals[129]}
	p4Valid := []bool{true, true, false, true, true}

	batches := []arrowBatchSpec{
		{values: p1Vals, valid: p1Valid, flushPage: true},
		{values: p2Vals, valid: p2Valid, flushPage: true},
		{values: p3Vals, valid: p3Valid, flushPage: true},
		{values: p4Vals, valid: p4Valid, flushPage: true},
	}

	type pageExpect struct {
		hasMinMax bool
		min, max  []byte
		nullCount int64
	}
	cases := []struct {
		name  string
		node  schema.Node
		pages []pageExpect
	}{
		{
			name: "unsigned",
			node: binNode,
			pages: []pageExpect{
				{hasMinMax: true, min: []byte{}, max: []byte{0x80, 0x01}, nullCount: 2},
				{hasMinMax: true, min: []byte{}, max: []byte{0x80, 0x01}, nullCount: 3},
				{hasMinMax: false, nullCount: 5},
				{hasMinMax: true, min: []byte("val-001"), max: []byte{0x80, 0x01}, nullCount: 1},
			},
		},
		{
			name: "signed_decimal",
			node: decNode,
			pages: []pageExpect{
				{hasMinMax: true, min: []byte{}, max: []byte("val-128"), nullCount: 2},
				{hasMinMax: true, min: []byte{}, max: []byte("val-127"), nullCount: 3},
				{hasMinMax: false, nullCount: 5},
				{hasMinMax: true, min: []byte{0x80, 0x01}, max: []byte("val-127"), nullCount: 1},
			},
		},
	}

	for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		for _, tc := range cases {
			t.Run(fmt.Sprintf("v%d/%s", version+1, tc.name), func(t *testing.T) {
				buf := writeArrowByteArrayFile(t, tc.node, batches, false, false,
					parquet.WithDataPageVersion(version),
					parquet.WithCompression(compress.Codecs.Uncompressed),
					parquet.WithStats(true),
					parquet.WithDictionaryDefault(true),
					parquet.WithDictionaryCostFallbackFor(tc.node.Name(), false),
					parquet.WithDictionaryPageSizeLimit(1<<20),
					parquet.WithBatchSize(64),
				)

				rdr, err := file.NewParquetReader(bytes.NewReader(buf))
				require.NoError(t, err)
				colChunk, err := rdr.MetaData().RowGroup(0).ColumnChunk(0)
				require.NoError(t, err)
				require.True(t, colChunk.HasDictionaryPage(), "expected dictionary encoding to remain active")
				require.NoError(t, rdr.Close())

				pages, _ := readAllPageAndChunkStats(t, buf)
				require.Len(t, pages, len(tc.pages))
				for i, want := range tc.pages {
					got := pages[i]
					require.Equal(t, want.hasMinMax, got.HasMin, "page %d HasMin", i)
					require.Equal(t, want.hasMinMax, got.HasMax, "page %d HasMax", i)
					require.True(t, got.HasNullCount, "page %d HasNullCount", i)
					require.Equal(t, want.nullCount, got.NullCount, "page %d NullCount", i)
					if want.hasMinMax {
						require.Equal(t, want.min, got.Min, "page %d Min", i)
						require.Equal(t, want.max, got.Max, "page %d Max", i)
					}
				}
			})
		}
	}
}
