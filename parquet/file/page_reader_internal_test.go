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
	"context"
	"encoding/binary"
	"io"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/thrift"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestPageReaderScratchCacheLimit(t *testing.T) {
	const limit = 1 << 20
	tests := []struct {
		name           string
		decompressSize int
		dataSize       int
		cachedPairs    int
	}{
		{"at the limit", limit, limit, 1},
		{"lazy data buffer only", 0, limit, 1},
		{"oversized decompress buffer", limit + 1, limit, 0},
		{"oversized data buffer", limit, limit + 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := make(chan pageReaderBuffers, 1)
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			p := &serializedPageReader{mem: mem, bufferPool: pool}
			if tt.decompressSize > 0 {
				p.resizeScratch(&p.decompressBuffer, tt.decompressSize)
			}
			if tt.dataSize > 0 {
				p.resizeScratch(&p.dataPageBuffer, tt.dataSize)
			}

			require.NoError(t, p.Close())
			require.Len(t, pool, tt.cachedPairs)

			if tt.cachedPairs > 0 {
				// Verify a second reader reuses the pooled pair (including partial/nil pairs) cleanly.
				p2 := &serializedPageReader{mem: mem, bufferPool: pool}
				if tt.dataSize > 0 {
					buf := p2.resizeScratch(&p2.dataPageBuffer, 64)
					require.Len(t, buf, 64)
					require.GreaterOrEqual(t, p2.dataPageBuffer.Cap(), tt.dataSize)
				}
				if tt.decompressSize > 0 {
					buf := p2.resizeScratch(&p2.decompressBuffer, 64)
					require.Len(t, buf, 64)
					require.GreaterOrEqual(t, p2.decompressBuffer.Cap(), tt.decompressSize)
				} else {
					require.Nil(t, p2.decompressBuffer)
				}
				// Clear bufferPool so Close releases the buffers back to mem.
				p2.bufferPool = nil
				require.NoError(t, p2.Close())
			}
		})
	}
}

func TestPageReaderRejectsOversizedPages(t *testing.T) {
	p := &serializedPageReader{
		maxCompressedPageSize:   64,
		maxUncompressedPageSize: 128,
	}

	tests := []struct {
		name         string
		compressed   int32
		uncompressed int32
		match        string
	}{
		{"compressed", 65, 128, "compressed page size 65 exceeds configured limit 64"},
		{"uncompressed", 1, 129, "uncompressed page size 129 exceeds configured limit 128"},
		{"maximum int32", math.MaxInt32, math.MaxInt32, "exceeds configured limit"},
		{"negative", -1, 1, "negative page size"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			hdr := format.NewPageHeader()
			hdr.CompressedPageSize = tt.compressed
			hdr.UncompressedPageSize = tt.uncompressed

			_, _, err := p.validatePageSizes(hdr)
			require.ErrorContains(t, err, tt.match)
		})
	}
}

func TestReadLevelDataRLELengthBound(t *testing.T) {
	p := &serializedPageReader{maxDefLevel: 1, mem: memory.DefaultAllocator}

	// a complete 8-byte RLE level region, so the reject below is the bound, not EOF
	data := make([]byte, 4+8)
	binary.LittleEndian.PutUint32(data[:4], 8)

	_, err := p.readLevelData(bytes.NewReader(data), format.Encoding_RLE, format.Encoding_RLE, 4, 8)
	require.Error(t, err)

	out, err := p.readLevelData(bytes.NewReader(data), format.Encoding_RLE, format.Encoding_RLE, 4, 1024)
	require.NoError(t, err)
	require.Equal(t, 12, out.Len())
	out.Release()
}

func TestReadLevelDataBitPacked(t *testing.T) {
	p := &serializedPageReader{maxDefLevel: 1, mem: memory.DefaultAllocator}

	// maxDef 1 -> bitWidth 1; 8 values -> BytesForBits(8) = 1 byte, no length prefix
	data := []byte{0b10110100}
	out, err := p.readLevelData(bytes.NewReader(data), format.Encoding_RLE, format.Encoding_BIT_PACKED, 8, 1024)
	require.NoError(t, err)
	require.Equal(t, data, out.Bytes())
	out.Release()
}

func TestCountRowsV1ReusesDecoderAcrossEncodings(t *testing.T) {
	p := &serializedPageReader{maxRepLevel: 1}

	// maxRep 1 -> bitWidth 1. The same reader counts records from RLE and
	// bit-packed level regions in turn; each SetData has to reset the
	// decoder the previous page left behind.
	tests := []struct {
		name string
		enc  format.Encoding
		data []byte
		rows int64
	}{
		// RLE runs carry a 4-byte length prefix; the run header is
		// len<<1: [0,0,0,0,1,1,1,1]
		{"rle", format.Encoding_RLE, []byte{4, 0, 0, 0, 8, 0, 8, 1}, 4},
		// bit-packed has no prefix; all-zero levels are 8 record starts
		{"bit-packed", format.Encoding_BIT_PACKED, []byte{0b00000000}, 8},
		// [1,1,1,1,1,1,1,0]: one record, the tail of the previous one
		{"rle again", format.Encoding_RLE, []byte{4, 0, 0, 0, 14, 1, 2, 0}, 1},
	}
	for _, tt := range tests {
		rows, err := p.countRowsV1(tt.data, tt.enc, 8)
		require.NoError(t, err, tt.name)
		require.Equal(t, tt.rows, rows, tt.name)
	}
}

// parquet-mr zero-pads every encrypted thrift module out to its buffer size, so a
// decrypted page header is the thrift struct followed by zero bytes. The reader has
// to move past the whole encrypted module, not just the thrift it parsed.
func TestReadEncryptedPageHeaderWithTrailingPadding(t *testing.T) {
	const key = "0123456789012345"
	encProps := parquet.NewFileEncryptionProperties(key)
	enc := encryption.NewFileEncryptor(encProps, memory.DefaultAllocator).GetFooterEncryptor()
	enc.UpdateAad(encryption.CreateModuleAad(encProps.FileAad(), encryption.DictPageHeaderModule, 0, 0, -1))

	hdr := format.NewPageHeader()
	hdr.Type = format.PageType_DICTIONARY_PAGE
	hdr.CompressedPageSize, hdr.UncompressedPageSize = 10, 10
	hdr.DictionaryPageHeader = format.NewDictionaryPageHeader()
	thriftBytes, err := thrift.NewThriftSerializer().Write(context.Background(), hdr)
	require.NoError(t, err)

	// parquet-mr serializes each encrypted module into a TMemoryBuffer that starts at
	// INIT_MEM_ALLOC_ENCR_BUFFER (100) bytes and encrypts the whole backing array, so a
	// small header is followed by zeros up to 100 bytes. Pad the same way.
	const parquetMrInitBuffer = 100
	padding := make([]byte, parquetMrInitBuffer-len(thriftBytes))

	var stream bytes.Buffer
	enc.Encrypt(&stream, append(thriftBytes, padding...))
	stream.WriteString("page data!")

	dec := encryption.NewFileDecryptor(parquet.NewFileDecryptionProperties(parquet.WithFooterKey(key)),
		encProps.FileAad(), parquet.AesGcm, "", memory.DefaultAllocator).GetFooterDecryptor()
	rd, err := parquet.NewReaderProperties(memory.DefaultAllocator).
		GetStream(bytes.NewReader(stream.Bytes()), 0, int64(stream.Len()))
	require.NoError(t, err)

	p := &serializedPageReader{
		maxPageHeaderSize: defaultMaxPageHeaderSize,
		cryptoCtx:         CryptoContext{StartDecryptWithDictionaryPage: true, MetaDecryptor: dec},
	}
	got := format.NewPageHeader()
	require.NoError(t, p.readPageHeader(rd, got))
	require.Equal(t, format.PageType_DICTIONARY_PAGE, got.Type)

	rest, err := io.ReadAll(rd)
	require.NoError(t, err)
	require.Equal(t, "page data!", string(rest))
}

type pageSpec struct {
	hdr  *format.PageHeader
	body []byte
}

// encryptedChunk encrypts pages with the AADs a writer uses, numbering data
// pages from 0, and returns a page reader over them.
func encryptedChunk(t *testing.T, startWithDictionaryPage bool, nrows int64, pages ...pageSpec) *serializedPageReader {
	t.Helper()
	const key = "0123456789012345"
	encProps := parquet.NewFileEncryptionProperties(key)
	enc := encryption.NewFileEncryptor(encProps, memory.DefaultAllocator).GetFooterEncryptor()

	var stream bytes.Buffer
	var ord int16
	for _, pg := range pages {
		hdrModule, bodyModule, pageOrd := encryption.DataPageHeaderModule, encryption.DataPageModule, ord
		if pg.hdr.Type == format.PageType_DICTIONARY_PAGE {
			hdrModule, bodyModule, pageOrd = encryption.DictPageHeaderModule, encryption.DictPageModule, -1
		} else {
			ord++
		}

		var body bytes.Buffer
		enc.UpdateAad(encryption.CreateModuleAad(encProps.FileAad(), bodyModule, 0, 0, pageOrd))
		enc.Encrypt(&body, pg.body)
		pg.hdr.CompressedPageSize, pg.hdr.UncompressedPageSize = int32(body.Len()), int32(len(pg.body))
		hdrBytes, err := thrift.NewThriftSerializer().Write(context.Background(), pg.hdr)
		require.NoError(t, err)

		enc.UpdateAad(encryption.CreateModuleAad(encProps.FileAad(), hdrModule, 0, 0, pageOrd))
		enc.Encrypt(&stream, hdrBytes)
		stream.Write(body.Bytes())
	}

	fdec := encryption.NewFileDecryptor(parquet.NewFileDecryptionProperties(parquet.WithFooterKey(key)),
		encProps.FileAad(), parquet.AesGcm, "", memory.DefaultAllocator)
	rd, err := parquet.NewReaderProperties(memory.DefaultAllocator).
		GetStream(bytes.NewReader(stream.Bytes()), 0, int64(stream.Len()))
	require.NoError(t, err)

	p, err := NewPageReader(rd, nrows, compress.Codecs.Uncompressed, memory.DefaultAllocator, &CryptoContext{
		StartDecryptWithDictionaryPage: startWithDictionaryPage,
		MetaDecryptor:                  fdec.GetFooterDecryptorForColumnMeta(""),
		DataDecryptor:                  fdec.GetFooterDecryptorForColumnData(""),
	})
	require.NoError(t, err)
	return p.(*serializedPageReader)
}

func dictPageSpec(values ...int32) pageSpec {
	hdr := format.NewPageHeader()
	hdr.Type = format.PageType_DICTIONARY_PAGE
	hdr.DictionaryPageHeader = format.NewDictionaryPageHeader()
	hdr.DictionaryPageHeader.NumValues = int32(len(values))
	hdr.DictionaryPageHeader.Encoding = format.Encoding_PLAIN
	body := make([]byte, 4*len(values))
	for i, v := range values {
		binary.LittleEndian.PutUint32(body[4*i:], uint32(v))
	}
	return pageSpec{hdr, body}
}

func dataPageSpec(numValues int32, enc format.Encoding, body []byte) pageSpec {
	hdr := format.NewPageHeader()
	hdr.Type = format.PageType_DATA_PAGE
	hdr.DataPageHeader = format.NewDataPageHeader()
	hdr.DataPageHeader.NumValues = numValues
	hdr.DataPageHeader.Encoding = enc
	return pageSpec{hdr, body}
}

func requiredInt32Column(t *testing.T, p PageReader) *Int32ColumnChunkReader {
	t.Helper()
	sc := schema.NewColumn(schema.NewInt32Node("a", parquet.Repetitions.Required, -1), 0, 0)
	return NewColumnReader(sc, p, memory.DefaultAllocator, nil).(*Int32ColumnChunkReader)
}

// Pages of an encrypted chunk are decrypted with AADs that name their ordinal,
// so a probe of the first page after other pages were read would fail to
// authenticate.
func TestEncryptedChunkWithoutDictionaryIsNotProbed(t *testing.T) {
	p := encryptedChunk(t, false, 3, dataPageSpec(3, format.Encoding_PLAIN, []byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0}))
	cr := requiredInt32Column(t, p)

	vals := make([]int32, 3)
	_, n, err := cr.ReadBatch(3, vals, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int32{1, 2, 3}, vals[:n])

	dict, err := p.GetDictionaryPage()
	require.NoError(t, err)
	require.Nil(t, dict)
}

// A seek to row 0 of an encrypted chunk with no dictionary page offset still
// loads the dictionary before decoding the first data page.
func TestSeekToRowZeroOnEncryptedChunkStartingWithDictionaryPage(t *testing.T) {
	// RLE_DICTIONARY indices 0,1,1,0,0,0,1,0 at bit width 1
	indices := []byte{1, 3, 0x46}
	p := encryptedChunk(t, true, 8, dictPageSpec(10, 20), dataPageSpec(8, format.Encoding_RLE_DICTIONARY, indices))
	cr := requiredInt32Column(t, p)

	require.NoError(t, cr.SeekToRow(0))
	vals := make([]int32, 8)
	_, n, err := cr.ReadBatch(8, vals, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int32{10, 20, 20, 10, 10, 10, 20, 10}, vals[:n])
}

// A seek goes back to the dictionary page, whose header takes the dictionary AAD
// again, whether or not the chunk records a dictionary page offset.
func TestReseekOnEncryptedChunkWithSharedPageOffset(t *testing.T) {
	// RLE_DICTIONARY indices 0,1,1,0,0,0,1,0 at bit width 1
	indices := []byte{1, 3, 0x46}
	want := []int32{10, 20, 20, 10, 10, 10, 20, 10}

	for _, tc := range []struct {
		name                               string
		baseOffset, dataOffset, dictOffset int64
	}{
		{"SharedPageOffset", 1, 1, 1},
		{"NoDictionaryOffset", 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := encryptedChunk(t, true, 8, dictPageSpec(10, 20), dataPageSpec(8, format.Encoding_RLE_DICTIONARY, indices))
			p.baseOffset, p.dataOffset, p.dictOffset = tc.baseOffset, tc.dataOffset, tc.dictOffset
			cr := requiredInt32Column(t, p)
			t.Cleanup(func() { require.NoError(t, cr.Close()) })

			vals := make([]int32, 8)
			_, n, err := cr.ReadBatch(8, vals, nil, nil)
			require.NoError(t, err)
			require.Equal(t, want, vals[:n])

			require.NoError(t, cr.SeekToRow(0))
			_, n, err = cr.ReadBatch(8, vals, nil, nil)
			require.NoError(t, err)
			require.Equal(t, want, vals[:n])
		})
	}
}

// A seek to row 0 that receives the dictionary page of an encrypted chunk has no
// probe to fall back on, so a chunk without a data page ends the seek.
func TestSeekToRowZeroOnEncryptedChunkWithoutDataPage(t *testing.T) {
	// an RLE run of 8 int32 zeros, which the int32 decoder does not support
	rleValues := []byte{16, 0, 0, 0, 0}
	tests := []struct {
		name    string
		pages   []pageSpec
		want    string
		notWant string
	}{
		{"chunk ends after the dictionary page",
			[]pageSpec{dictPageSpec(10, 20)},
			"seek found no data page for row index 0", ""},
		{"data page fails to decode",
			[]pageSpec{dictPageSpec(10, 20), dataPageSpec(8, format.Encoding_RLE, rleValues)},
			"RLE encoding only supports BOOLEAN, got INT32", "seek found no data page"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cr := requiredInt32Column(t, encryptedChunk(t, true, 8, tt.pages...))

			err := cr.SeekToRow(0)
			require.ErrorContains(t, err, tt.want)
			require.NotErrorIs(t, err, errSeekRowOutOfRange)
			if tt.notWant != "" {
				require.NotContains(t, err.Error(), tt.notWant)
			}
			require.False(t, cr.HasNext())

			total, _, err2 := cr.ReadBatch(8, make([]int32, 8), nil, nil)
			require.Zero(t, total)
			require.Equal(t, err, err2)
		})
	}
}

type countingReader struct {
	utils.Reader
	read *int
}

func (c countingReader) ReadAt(b []byte, off int64) (int, error) {
	n, err := c.Reader.ReadAt(b, off)
	*c.read += n
	return n, err
}

type countingBufferedReader struct {
	parquet.BufferedReader
	outer countingReader
}

func (c countingBufferedReader) Outer() utils.Reader { return c.outer }

func unencryptedChunkReader(t *testing.T, nrows int64, chunk []byte) (*serializedPageReader, *int) {
	t.Helper()
	return unencryptedChunkReaderAlloc(t, nrows, chunk, memory.DefaultAllocator)
}

// unencryptedChunkReaderAlloc is unencryptedChunkReader with the allocator the
// reader allocates from, so a test can check that allocator for leaks.
func unencryptedChunkReaderAlloc(t *testing.T, nrows int64, chunk []byte, mem memory.Allocator) (*serializedPageReader, *int) {
	t.Helper()
	read := new(int)
	br := utils.NewByteReader(chunk)
	p, err := NewPageReader(countingBufferedReader{br, countingReader{br, read}}, nrows,
		compress.Codecs.Uncompressed, mem, nil)
	require.NoError(t, err)
	return p.(*serializedPageReader), read
}

func serializePage(t *testing.T, pg pageSpec) []byte {
	return serializePageWithSizes(t, pg, int32(len(pg.body)), int32(len(pg.body)))
}

// serializePageWithSizes writes a page whose header declares sizes that need not
// match its body, as a corrupt file may.
func serializePageWithSizes(t *testing.T, pg pageSpec, compressed, uncompressed int32) []byte {
	t.Helper()
	pg.hdr.CompressedPageSize, pg.hdr.UncompressedPageSize = compressed, uncompressed
	hdrBytes, err := thrift.NewThriftSerializer().Write(context.Background(), pg.hdr)
	require.NoError(t, err)
	return append(hdrBytes, pg.body...)
}

func TestGetDictionaryPageWithoutRecordedOffset(t *testing.T) {
	malformed := dataPageSpec(1, format.Encoding_PLAIN, make([]byte, 8))
	malformed.hdr.DictionaryPageHeader = format.NewDictionaryPageHeader()
	malformed.hdr.DictionaryPageHeader.NumValues = 2
	malformed.hdr.DictionaryPageHeader.Encoding = format.Encoding_PLAIN

	tests := []struct {
		name  string
		chunk []byte
	}{
		{"empty chunk", nil},
		{"first page is a data page", serializePage(t, dataPageSpec(1, format.Encoding_PLAIN, make([]byte, 4)))},
		{"data page carrying a dictionary header", serializePage(t, malformed)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, _ := unencryptedChunkReader(t, 1, tt.chunk)
			dict, err := p.GetDictionaryPage()
			require.NoError(t, err)
			require.Nil(t, dict)
		})
	}
}

// The probe must not buffer the chunk, since the stream of a default reader
// holds the whole chunk and a buffer that large is allocated and filled per seek.
func TestGetDictionaryPageWithoutRecordedOffsetReadsOnlyTheDictionary(t *testing.T) {
	const dictValues, bodyBytes = 16 * 1024, 1 << 20
	values := make([]int32, dictValues)
	for i := range values {
		values[i] = int32(i)
	}
	dict := serializePage(t, dictPageSpec(values...))
	chunk := append(dict, serializePage(t, dataPageSpec(1, format.Encoding_PLAIN, make([]byte, bodyBytes)))...)

	p, read := unencryptedChunkReader(t, 1, chunk)
	got, err := p.GetDictionaryPage()
	require.NoError(t, err)
	require.NotNil(t, got)
	require.EqualValues(t, dictValues, got.NumValues())
	require.Less(t, *read, 2*len(dict), "read %d of %d chunk bytes for a %d byte dictionary page", *read, len(chunk), len(dict))
}

func TestSeekToRowDictionaryAtDataPageOffsetReadsDictionaryOnce(t *testing.T) {
	// RLE_DICTIONARY indices 0,1,1,0,0,0,1,0 at bit width 1
	indices := []byte{1, 3, 0x46}
	chunk := append(
		serializePage(t, dictPageSpec(10, 20)),
		serializePage(t, dataPageSpec(8, format.Encoding_RLE_DICTIONARY, indices))...,
	)

	p, outerRead := unencryptedChunkReader(t, 8, chunk)
	cr := requiredInt32Column(t, p)
	t.Cleanup(func() { require.NoError(t, cr.Close()) })

	require.NoError(t, cr.SeekToRow(0))
	vals := make([]int32, 8)
	_, n, err := cr.ReadBatch(8, vals, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int32{10, 20, 20, 10, 10, 10, 20, 10}, vals[:n])
	require.Zero(t, *outerRead, "dictionary page was re-read from the chunk stream after seek already decoded it")
}

// A dictionary page that fails to decode must invalidate the cached dictionary,
// or a later GetDictionaryPage reports the resized dictionary buffer under the
// header of the page that did decode.
func TestNextFailedDictionaryPageInvalidatesCachedDictionary(t *testing.T) {
	first := serializePage(t, dictPageSpec(10, 20))
	// The second page claims 16 uncompressed bytes but carries 8, which the reader
	// rejects after resizing and partly overwriting the dictionary buffer.
	second := dictPageSpec(4, 5)
	chunk := append(first, serializePageWithSizes(t, second, int32(len(second.body)), 16)...)

	p, _ := unencryptedChunkReader(t, 8, chunk)
	require.True(t, p.Next())

	require.False(t, p.Next())
	require.ErrorContains(t, p.err, "uncompressed dictionary page")

	// The cache is repopulated by re-reading the chunk, not from the buffer that the
	// failed page resized.
	dict, err := p.GetDictionaryPage()
	require.NoError(t, err)
	require.EqualValues(t, 2, dict.NumValues())
	require.Equal(t, []byte{10, 0, 0, 0, 20, 0, 0, 0}, dict.Data())
}

// Close releases the dictionary buffer and clears the cache, so a closed reader
// returns errPageReaderClosed from GetDictionaryPage and Next instead of a page
// that no longer carries its values.
func TestCloseInvalidatesCachedDictionary(t *testing.T) {
	indices := []byte{1, 3, 0x46}
	chunk := append(
		serializePage(t, dictPageSpec(10, 20)),
		serializePage(t, dataPageSpec(8, format.Encoding_RLE_DICTIONARY, indices))...,
	)

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	p, _ := unencryptedChunkReaderAlloc(t, 8, chunk, mem)
	require.True(t, p.Next())
	dict, err := p.GetDictionaryPage()
	require.NoError(t, err)
	require.Equal(t, []byte{10, 0, 0, 0, 20, 0, 0, 0}, dict.Data())

	require.NoError(t, p.Close())
	dict, err = p.GetDictionaryPage()
	require.ErrorIs(t, err, errPageReaderClosed)
	require.Nil(t, dict)
	require.False(t, p.Next())
	require.ErrorIs(t, p.Err(), errPageReaderClosed)
}

// A second Close must not release the buffers again, which the assert build
// reports as too many releases.
func TestCloseTwiceReleasesBuffersOnce(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	p, _ := unencryptedChunkReaderAlloc(t, 0, nil, mem)

	require.NoError(t, p.Close())
	require.NoError(t, p.Close())
}

// Reset re-creates the buffers Close released, so a closed reader reads again.
func TestResetReusesClosedPageReader(t *testing.T) {
	indices := []byte{1, 3, 0x46}
	chunk := append(
		serializePage(t, dictPageSpec(10, 20)),
		serializePage(t, dataPageSpec(8, format.Encoding_RLE_DICTIONARY, indices))...,
	)

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	p, _ := unencryptedChunkReaderAlloc(t, 8, chunk, mem)
	require.NoError(t, p.Close())

	p.Reset(utils.NewByteReader(chunk), 8, compress.Codecs.Uncompressed, nil)
	require.True(t, p.Next())
	dict, err := p.GetDictionaryPage()
	require.NoError(t, err)
	require.Equal(t, []byte{10, 0, 0, 0, 20, 0, 0, 0}, dict.Data())
	require.NoError(t, p.Close())
}
