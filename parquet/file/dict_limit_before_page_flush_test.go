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
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeSingleColumn(
	t *testing.T,
	mem memory.Allocator,
	node schema.Node,
	props *parquet.WriterProperties,
	buffered bool,
	writeFn func(file.ColumnChunkWriter) error,
) (*file.Reader, *metadata.ColumnChunkMetaData) {
	t.Helper()

	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{node}, -1)
	require.NoError(t, err)
	sink := encoding.NewBufferWriter(0, mem)
	writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))

	var rgw file.RowGroupWriter
	var cw file.ColumnChunkWriter
	if buffered {
		brg := writer.AppendBufferedRowGroup()
		rgw = brg
		cw, err = brg.Column(0)
	} else {
		srg := writer.AppendRowGroup()
		rgw = srg
		cw, err = srg.NextColumn()
	}
	require.NoError(t, err)
	require.NoError(t, writeFn(cw))
	if !buffered {
		require.NoError(t, cw.Close())
	}
	require.NoError(t, rgw.Close())
	require.NoError(t, writer.Close())

	buf := sink.Finish()
	t.Cleanup(buf.Release)

	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { rdr.Close() })

	chunk, err := rdr.RowGroup(0).MetaData().ColumnChunk(0)
	require.NoError(t, err)
	return rdr, chunk
}

func assertColumnValues[T int64 | parquet.ByteArray | parquet.FixedLenByteArray](
	t *testing.T,
	rdr *file.Reader,
	expected []T,
	expectedDefs []int16,
) {
	t.Helper()

	colRdr, err := rdr.RowGroup(0).Column(0)
	require.NoError(t, err)

	n := int64(len(expected))
	var gotDefs []int16
	if expectedDefs != nil {
		n = int64(len(expectedDefs))
		gotDefs = make([]int16, len(expectedDefs))
	}
	got := make([]T, len(expected))

	var total int64
	var read int
	switch r := colRdr.(type) {
	case *file.Int64ColumnChunkReader:
		total, read, err = r.ReadBatch(n, any(got).([]int64), gotDefs, nil)
	case *file.ByteArrayColumnChunkReader:
		total, read, err = r.ReadBatch(n, any(got).([]parquet.ByteArray), gotDefs, nil)
	case *file.FixedLenByteArrayColumnChunkReader:
		total, read, err = r.ReadBatch(n, any(got).([]parquet.FixedLenByteArray), gotDefs, nil)
	default:
		t.Fatalf("unsupported reader type %T", colRdr)
	}
	require.NoError(t, err)
	assert.Equal(t, n, total)
	assert.Equal(t, len(expected), read)
	if expectedDefs != nil {
		assert.Equal(t, expectedDefs, gotDefs)
	}
	assert.Equal(t, expected, got)
}

func assertBloomContains[T parquet.ColumnTypes](t *testing.T, rdr *file.Reader, vals []T, indices ...int) {
	t.Helper()

	rgBloom, err := rdr.GetBloomFilterReader().RowGroup(0)
	require.NoError(t, err)
	require.NoError(t, rgBloom.VisitColumnBloomFilter(0, func(bf metadata.BloomFilter) error {
		tf := metadata.TypedBloomFilter[T]{BloomFilter: bf}
		for _, idx := range indices {
			assert.True(t, tf.Check(vals[idx]), "bloom filter missing index %d", idx)
		}
		return nil
	}))
}

func collectDataPageEncodings(t *testing.T, rdr *file.Reader) []parquet.Encoding {
	t.Helper()

	pr, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	var encs []parquet.Encoding
	for pr.Next() {
		page := pr.Page()
		switch page.Type() {
		case format.PageType_DATA_PAGE, format.PageType_DATA_PAGE_V2:
			encs = append(encs, parquet.Encoding(page.Encoding()))
		}
	}
	require.NoError(t, pr.Err())
	return encs
}

func makeUniqueByteArrays(n, width int) ([]parquet.ByteArray, []byte, []int32) {
	vals := make([]parquet.ByteArray, n)
	buf := make([]byte, n*width)
	offsets := make([]int32, n+1)
	for i := range n {
		start := i * width
		for j := range width {
			buf[start+j] = byte('a' + (i+j*13)%26)
		}
		binary.LittleEndian.PutUint64(buf[start:start+8], uint64(i)*0x9e3779b97f4a7c15+1)
		vals[i] = parquet.ByteArray(buf[start : start+width])
		offsets[i+1] = int32(start + width)
	}
	return vals, buf, offsets
}

func makeUniqueFLBAs(n, width int) ([]parquet.FixedLenByteArray, []byte) {
	vals := make([]parquet.FixedLenByteArray, n)
	buf := make([]byte, n*width)
	for i := range n {
		start := i * width
		binary.LittleEndian.PutUint64(buf[start:start+8], uint64(i)*0x9e3779b97f4a7c15+3)
		binary.LittleEndian.PutUint64(buf[start+8:start+16], uint64(i)*0xbf58476d1ce4e5b9+5)
		vals[i] = parquet.FixedLenByteArray(buf[start : start+width])
	}
	return vals, buf
}

func makeSpacedValidity(n int) (defLevels []int16, validBits []byte, nonNullCount int) {
	defLevels = make([]int16, n)
	validBits = make([]byte, bitutil.BytesForBits(int64(n)))
	for i := range n {
		if i%4 != 0 {
			defLevels[i] = 1
			bitutil.SetBit(validBits, i)
			nonNullCount++
		}
	}
	return defLevels, validBits, nonNullCount
}

func TestDictLimitBeforePageFlushUniqueColumns(t *testing.T) {
	const limit = 64 * 1024

	makeProps := func(mem memory.Allocator, dictEnabled bool) *parquet.WriterProperties {
		return parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithDictionaryDefault(dictEnabled),
			parquet.WithDictionaryPageSizeLimit(limit),
			parquet.WithDataPageSize(limit),
			parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithBloomFilterEnabledFor("col", true),
		)
	}

	t.Run("Int64", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { mem.AssertSize(t, 0) })

		const n = 20000
		vals := make([]int64, n)
		for i := range vals {
			vals[i] = int64(i)*1_000_003 - 500_000
		}

		node := schema.NewInt64Node("col", parquet.Repetitions.Required, -1)
		writeFn := func(cw file.ColumnChunkWriter) error {
			_, err := cw.(*file.Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
			return err
		}
		rdr, chunk := writeSingleColumn(t, mem, node, makeProps(mem, true), false, writeFn)
		_, offChunk := writeSingleColumn(t, mem, node, makeProps(mem, false), false, writeFn)

		assert.False(t, chunk.HasDictionaryPage())
		assert.NotContains(t, chunk.Encodings(), parquet.Encodings.PlainDict)
		assert.NotContains(t, chunk.Encodings(), parquet.Encodings.RLEDict)
		assert.LessOrEqual(t, chunk.TotalCompressedSize(), offChunk.TotalCompressedSize()+4096)

		stats, err := chunk.Statistics()
		require.NoError(t, err)
		i64Stats := stats.(*metadata.Int64Statistics)
		assert.Equal(t, vals[0], i64Stats.Min())
		assert.Equal(t, vals[n-1], i64Stats.Max())
		assert.EqualValues(t, 0, i64Stats.NullCount())

		assertColumnValues(t, rdr, vals, nil)
		assertBloomContains(t, rdr, vals, 0, 1024, n/2, n-1)
	})

	for _, useArrow := range []bool{false, true} {
		name := "ByteArray/WriteBatch"
		if useArrow {
			name = "ByteArray/WriteBatchArrow"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			t.Cleanup(func() { mem.AssertSize(t, 0) })

			const n, width = 8000, 16
			vals, rawBuf, offsets := makeUniqueByteArrays(n, width)
			node := schema.NewByteArrayNode("col", parquet.Repetitions.Required, -1)
			rdr, chunk := writeSingleColumn(t, mem, node, makeProps(mem, true), false, func(cw file.ColumnChunkWriter) error {
				bcw := cw.(*file.ByteArrayColumnChunkWriter)
				if useArrow {
					_, err := bcw.WriteBatchArrow(rawBuf, offsets, nil, nil)
					return err
				}
				_, err := bcw.WriteBatch(vals, nil, nil)
				return err
			})

			assert.False(t, chunk.HasDictionaryPage())
			assertColumnValues(t, rdr, vals, nil)
			assertBloomContains(t, rdr, vals, 0, 1024, n/2, n-1)
		})
	}

	for _, useArrow := range []bool{false, true} {
		name := "FixedLenByteArray/WriteBatch"
		if useArrow {
			name = "FixedLenByteArray/WriteBatchArrow"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			t.Cleanup(func() { mem.AssertSize(t, 0) })

			const n, width = 10000, 16
			vals, rawBuf := makeUniqueFLBAs(n, width)
			node := schema.NewFixedLenByteArrayNode("col", parquet.Repetitions.Required, width, -1)
			// DictFixedLenByteArrayEncoder does not implement PutArrow, so the Arrow
			// path runs on the PLAIN encoder through commitWriteAndCheckLimits.
			rdr, chunk := writeSingleColumn(t, mem, node, makeProps(mem, !useArrow), false, func(cw file.ColumnChunkWriter) error {
				fcw := cw.(*file.FixedLenByteArrayColumnChunkWriter)
				if useArrow {
					_, err := fcw.WriteBatchArrow(rawBuf, nil, nil)
					return err
				}
				_, err := fcw.WriteBatch(vals, nil, nil)
				return err
			})

			assert.False(t, chunk.HasDictionaryPage())
			assertColumnValues(t, rdr, vals, nil)
			assertBloomContains(t, rdr, vals, 0, 1024, n/2, n-1)
		})
	}
}

func TestDictLimitBeforePageFlushMultiPageKeepsDict(t *testing.T) {
	const (
		lowCardCount  = 8000
		highCardCount = 16000
		totalCount    = lowCardCount + highCardCount
	)
	vals := make([]int64, totalCount)
	for i := range lowCardCount {
		vals[i] = int64(i%16) * 10
	}
	for i := range highCardCount {
		vals[lowCardCount+i] = 1_000_000 + int64(i)*7
	}

	for _, buffered := range []bool{false, true} {
		for _, dpVer := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
			for _, fallbackEnc := range []parquet.Encoding{parquet.Encodings.Plain, parquet.Encodings.DeltaBinaryPacked} {
				mode := "Serial"
				if buffered {
					mode = "Buffered"
				}
				verName := "V1"
				if dpVer == parquet.DataPageV2 {
					verName = "V2"
				}
				t.Run(fmt.Sprintf("%s/%s/%s", mode, verName, fallbackEnc), func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					t.Cleanup(func() { mem.AssertSize(t, 0) })

					opts := []parquet.WriterProperty{
						parquet.WithAllocator(mem),
						parquet.WithVersion(parquet.V2_LATEST),
						parquet.WithDataPageVersion(dpVer),
						parquet.WithDictionaryDefault(true),
						parquet.WithDataPageSize(32 * 1024),
						parquet.WithDictionaryPageSizeLimit(64 * 1024),
						parquet.WithCompression(compress.Codecs.Zstd),
						parquet.WithBloomFilterEnabledFor("col", true),
					}
					if fallbackEnc != parquet.Encodings.Plain {
						opts = append(opts, parquet.WithDictionarySizeFallbackFor("col", fallbackEnc))
					}

					node := schema.NewInt64Node("col", parquet.Repetitions.Required, -1)
					rdr, chunk := writeSingleColumn(t, mem, node, parquet.NewWriterProperties(opts...), buffered, func(cw file.ColumnChunkWriter) error {
						_, err := cw.(*file.Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
						return err
					})

					assert.True(t, chunk.HasDictionaryPage())

					var dictPages, fallbackPages int
					sawFallback := false
					for _, enc := range collectDataPageEncodings(t, rdr) {
						switch enc {
						case parquet.Encodings.PlainDict, parquet.Encodings.RLEDict:
							assert.False(t, sawFallback, "dict page must precede fallback pages")
							dictPages++
						case fallbackEnc:
							sawFallback = true
							fallbackPages++
						default:
							t.Fatalf("unexpected page encoding %s", enc)
						}
					}
					assert.Greater(t, dictPages, 0)
					assert.Greater(t, fallbackPages, 0)

					stats, err := chunk.Statistics()
					require.NoError(t, err)
					i64Stats := stats.(*metadata.Int64Statistics)
					assert.EqualValues(t, 0, i64Stats.Min())
					assert.Equal(t, vals[totalCount-1], i64Stats.Max())

					assertColumnValues(t, rdr, vals, nil)
					assertBloomContains(t, rdr, vals, 0, 15, lowCardCount, lowCardCount+8192, totalCount-1)
				})
			}
		}
	}
}

func TestDictLimitBeforePageFlushCustomFallbackEncoding(t *testing.T) {
	const limit = 64 * 1024
	const n = 20000

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	vals := make([]int64, n)
	for i := range vals {
		vals[i] = 1_700_000_000_000 + int64(i)*1000
	}

	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDictionaryDefault(true),
		parquet.WithDictionaryPageSizeLimit(limit),
		parquet.WithDataPageSize(limit),
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDictionarySizeFallbackFor("col", parquet.Encodings.DeltaBinaryPacked),
	)

	node := schema.NewInt64Node("col", parquet.Repetitions.Required, -1)
	rdr, chunk := writeSingleColumn(t, mem, node, props, false, func(cw file.ColumnChunkWriter) error {
		_, err := cw.(*file.Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
		return err
	})

	assert.False(t, chunk.HasDictionaryPage())
	pageEncs := collectDataPageEncodings(t, rdr)
	require.NotEmpty(t, pageEncs)
	for _, enc := range pageEncs {
		assert.Equal(t, parquet.Encodings.DeltaBinaryPacked, enc)
	}
	assertColumnValues(t, rdr, vals, nil)
}

func TestDictLimitBeforePageFlushSpaced(t *testing.T) {
	const limit = 64 * 1024

	makeProps := func(mem memory.Allocator, dictEnabled bool) *parquet.WriterProperties {
		return parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithDictionaryDefault(dictEnabled),
			parquet.WithDictionaryPageSizeLimit(limit),
			parquet.WithDataPageSize(limit),
			parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithBloomFilterEnabledFor("col", true),
		)
	}

	t.Run("Int64/WriteBatchSpaced", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { mem.AssertSize(t, 0) })

		const n = 24000
		defLevels, validBits, nonNullCount := makeSpacedValidity(n)
		spacedVals := make([]int64, n)
		expected := make([]int64, 0, nonNullCount)
		for i := range n {
			spacedVals[i] = int64(i)*97 + 11
			if defLevels[i] == 1 {
				expected = append(expected, spacedVals[i])
			}
		}

		node := schema.NewInt64Node("col", parquet.Repetitions.Optional, -1)
		rdr, chunk := writeSingleColumn(t, mem, node, makeProps(mem, true), false, func(cw file.ColumnChunkWriter) error {
			_, err := cw.(*file.Int64ColumnChunkWriter).WriteBatchSpacedWithError(spacedVals, defLevels, nil, validBits, 0)
			return err
		})

		assert.False(t, chunk.HasDictionaryPage())
		stats, err := chunk.Statistics()
		require.NoError(t, err)
		i64Stats := stats.(*metadata.Int64Statistics)
		assert.EqualValues(t, n-nonNullCount, i64Stats.NullCount())
		assert.Equal(t, expected[0], i64Stats.Min())
		assert.Equal(t, expected[len(expected)-1], i64Stats.Max())

		assertColumnValues(t, rdr, expected, defLevels)
		assertBloomContains(t, rdr, expected, 0, len(expected)/2, len(expected)-1)
	})

	for _, useArrow := range []bool{false, true} {
		name := "ByteArray/WriteBatchSpaced"
		if useArrow {
			name = "ByteArray/WriteBatchSpacedArrow"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			t.Cleanup(func() { mem.AssertSize(t, 0) })

			const n, width = 10000, 16
			defLevels, validBits, nonNullCount := makeSpacedValidity(n)
			spacedVals, rawBuf, offsets := makeUniqueByteArrays(n, width)
			expected := make([]parquet.ByteArray, 0, nonNullCount)
			for i := range n {
				if defLevels[i] == 1 {
					expected = append(expected, spacedVals[i])
				}
			}

			node := schema.NewByteArrayNode("col", parquet.Repetitions.Optional, -1)
			rdr, chunk := writeSingleColumn(t, mem, node, makeProps(mem, true), false, func(cw file.ColumnChunkWriter) error {
				bcw := cw.(*file.ByteArrayColumnChunkWriter)
				if useArrow {
					_, err := bcw.WriteBatchSpacedArrow(rawBuf, offsets, defLevels, nil, validBits, 0)
					return err
				}
				_, err := bcw.WriteBatchSpacedWithError(spacedVals, defLevels, nil, validBits, 0)
				return err
			})

			assert.False(t, chunk.HasDictionaryPage())
			assertColumnValues(t, rdr, expected, defLevels)
			assertBloomContains(t, rdr, expected, 0, len(expected)/2, len(expected)-1)
		})
	}

	for _, useArrow := range []bool{false, true} {
		name := "FixedLenByteArray/WriteBatchSpaced"
		if useArrow {
			name = "FixedLenByteArray/WriteBatchSpacedArrow"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			t.Cleanup(func() { mem.AssertSize(t, 0) })

			const n, width = 12000, 16
			defLevels, validBits, nonNullCount := makeSpacedValidity(n)
			spacedVals, rawBuf := makeUniqueFLBAs(n, width)
			expected := make([]parquet.FixedLenByteArray, 0, nonNullCount)
			for i := range n {
				if defLevels[i] == 1 {
					expected = append(expected, spacedVals[i])
				}
			}

			node := schema.NewFixedLenByteArrayNode("col", parquet.Repetitions.Optional, width, -1)
			rdr, chunk := writeSingleColumn(t, mem, node, makeProps(mem, !useArrow), false, func(cw file.ColumnChunkWriter) error {
				fcw := cw.(*file.FixedLenByteArrayColumnChunkWriter)
				if useArrow {
					_, err := fcw.WriteBatchSpacedArrow(rawBuf, defLevels, nil, validBits, 0)
					return err
				}
				_, err := fcw.WriteBatchSpacedWithError(spacedVals, defLevels, nil, validBits, 0)
				return err
			})

			assert.False(t, chunk.HasDictionaryPage())
			assertColumnValues(t, rdr, expected, defLevels)
			assertBloomContains(t, rdr, expected, 0, len(expected)/2, len(expected)-1)
		})
	}
}

func TestDictLimitBeforePageFlushDefaultProperties(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })

	vals := make([]int64, 200_000)
	for i := range vals {
		vals[i] = int64(i)*1_000_003 + 7
	}

	// Default DataPageSize == DictionaryPageSizeLimit == 1 MiB without overrides.
	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithCompression(compress.Codecs.Zstd),
	)
	node := schema.NewInt64Node("col", parquet.Repetitions.Required, -1)
	_, chunk := writeSingleColumn(t, mem, node, props, false, func(cw file.ColumnChunkWriter) error {
		_, err := cw.(*file.Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
		return err
	})

	assert.False(t, chunk.HasDictionaryPage())
	assert.NotContains(t, chunk.Encodings(), parquet.Encodings.PlainDict)
	assert.NotContains(t, chunk.Encodings(), parquet.Encodings.RLEDict)
}
