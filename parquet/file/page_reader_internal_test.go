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
	"fmt"
	"io"
	"math"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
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
	t.Run("scratchBucket invariants", func(t *testing.T) {
		for _, size := range []int{math.MinInt, -1, 0, maxPooledScratchSize + 1, math.MaxInt} {
			idx, bucketCap, ok := scratchBucket(size)
			require.False(t, ok, "size=%d", size)
			require.Zero(t, idx, "size=%d", size)
			require.Zero(t, bucketCap, "size=%d", size)
		}
		for _, size := range []int{1, 4096, 4097, 65536, maxPooledScratchSize} {
			idx, bucketCap, ok := scratchBucket(size)
			require.True(t, ok, "size=%d", size)
			require.GreaterOrEqual(t, idx, 0, "size=%d", size)
			require.Less(t, idx, numScratchBuckets, "size=%d", size)
			require.GreaterOrEqual(t, bucketCap, size, "size=%d", size)
			rtIdx, rtCap, rtOK := scratchBucket(bucketCap)
			require.True(t, rtOK, "size=%d", size)
			require.Equal(t, idx, rtIdx, "size=%d", size)
			require.Equal(t, bucketCap, rtCap, "size=%d", size)
		}
	})

	t.Run("pooled slots clip capacity grow buckets and reject oversized", func(t *testing.T) {
		pr, err := NewPageReader(utils.NewByteReader(nil), 0, compress.Codecs.Uncompressed, memory.NewGoAllocator(), nil)
		require.NoError(t, err)
		p := pr.(*serializedPageReader)
		require.True(t, p.poolScratch)

		b := p.resizeScratch(&p.dataPageBuffer, 100)
		require.Len(t, b, 100)
		require.Equal(t, 100, cap(b))
		require.Equal(t, minPooledScratchSize, p.dataPageBuffer.Cap())

		// Grow across buckets: 4 KiB -> 64 KiB.
		b = p.resizeScratch(&p.dataPageBuffer, 50000)
		require.Len(t, b, 50000)
		require.Equal(t, 50000, cap(b))
		require.Equal(t, 65536, p.dataPageBuffer.Cap())

		// Oversized (> 1 MiB) falls back to unpooled allocation.
		const oversized = maxPooledScratchSize + 1
		b = p.resizeScratch(&p.dataPageBuffer, oversized)
		require.Len(t, b, oversized)
		require.Equal(t, oversized, cap(b))
		require.GreaterOrEqual(t, p.dataPageBuffer.Cap(), oversized)

		_ = p.resizeScratch(&p.decompressBuffer, 128)
		_ = p.resizeScratch(&p.dictPageBuffer, 128)

		require.NoError(t, p.Close())
		require.Nil(t, p.decompressBuffer)
		require.Nil(t, p.dataPageBuffer)
		require.Nil(t, p.dictPageBuffer)

		// putPooledScratch releases a non-bucket-sized buffer rather than pooling it.
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)
		oddBuf := memory.NewResizableBuffer(mem)
		oddBuf.Reserve(minPooledScratchSize + 64)
		putPooledScratch(oddBuf)
	})

	t.Run("CheckedAllocator disables pooling and releases all slots", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		defer mem.AssertSize(t, 0)

		pr, err := NewPageReader(utils.NewByteReader(nil), 0, compress.Codecs.Uncompressed, mem, nil)
		require.NoError(t, err)
		p := pr.(*serializedPageReader)
		require.False(t, p.poolScratch)

		for _, slot := range []**memory.Buffer{&p.decompressBuffer, &p.dataPageBuffer, &p.dictPageBuffer} {
			b := p.resizeScratch(slot, 8192)
			require.Len(t, b, 8192)
			require.Equal(t, 8192, cap(b))
		}
		require.NoError(t, p.Close())
	})

	t.Run("encrypted NewPageReader and Reset disable pooling", func(t *testing.T) {
		const key = "0123456789012345"
		encProps := parquet.NewFileEncryptionProperties(key)
		fdec := encryption.NewFileDecryptor(parquet.NewFileDecryptionProperties(parquet.WithFooterKey(key)),
			encProps.FileAad(), parquet.AesGcm, "", memory.NewGoAllocator())
		ctx := &CryptoContext{
			MetaDecryptor: fdec.GetFooterDecryptorForColumnMeta(""),
			DataDecryptor: fdec.GetFooterDecryptorForColumnData(""),
		}

		pr, err := NewPageReader(utils.NewByteReader(nil), 0, compress.Codecs.Uncompressed, memory.NewGoAllocator(), ctx)
		require.NoError(t, err)
		p := pr.(*serializedPageReader)
		require.False(t, p.poolScratch)
		_ = p.resizeScratch(&p.dataPageBuffer, 4096)

		// Transitioning from encrypted back to unencrypted must release plaintext
		// scratch and keep pooling disabled.
		p.Reset(utils.NewByteReader(nil), 0, compress.Codecs.Uncompressed, nil)
		require.False(t, p.poolScratch)
		require.Nil(t, p.dataPageBuffer)
		require.NoError(t, p.Close())

		pr2, err := NewPageReader(utils.NewByteReader(nil), 0, compress.Codecs.Uncompressed, memory.NewGoAllocator(), nil)
		require.NoError(t, err)
		p2 := pr2.(*serializedPageReader)
		require.True(t, p2.poolScratch)
		_ = p2.resizeScratch(&p2.dataPageBuffer, 4096)
		p2.Reset(utils.NewByteReader(nil), 0, compress.Codecs.Uncompressed, ctx)
		require.False(t, p2.poolScratch)
		require.Nil(t, p2.dataPageBuffer)
		require.NoError(t, p2.Close())
	})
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

func TestColumnChunkReaderPostCloseSafety(t *testing.T) {
	chunk := serializePage(t, dataPageSpec(4, format.Encoding_PLAIN, []byte{
		1, 0, 0, 0,
		2, 0, 0, 0,
		3, 0, 0, 0,
		4, 0, 0, 0,
	}))
	p, _ := unencryptedChunkReader(t, 4, chunk)
	cr := requiredInt32Column(t, p)

	// Read part of the page, then close mid-page.
	vals := make([]int32, 2)
	_, n, err := cr.ReadBatch(2, vals, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int32{1, 2}, vals[:n])

	require.NoError(t, cr.Close())
	require.False(t, cr.HasNext())

	total, read, err := cr.ReadBatch(2, vals, nil, nil)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Zero(t, read)

	total, read, err = cr.ReadBatchInPage(2, vals, nil, nil)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Zero(t, read)

	skipped, err := cr.Skip(2)
	require.NoError(t, err)
	require.Zero(t, skipped)

	require.ErrorIs(t, cr.SeekToRow(0), errPageReaderClosed)
	require.ErrorIs(t, p.SeekToPageWithRow(0), errPageReaderClosed)

	// Installing a fresh page reader after Close restores reading.
	p2, _ := unencryptedChunkReader(t, 4, chunk)
	require.NoError(t, cr.setPageReader(p2))
	_, n, err = cr.ReadBatch(2, vals, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int32{1, 2}, vals[:n])
	require.NoError(t, cr.Close())
}

func TestConcurrentSeekToRowReadBatchPooledScratch(t *testing.T) {
	const (
		numRows    = 2048
		goroutines = 8
		iters      = 32
	)
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("dict_str", parquet.Repetitions.Required, -1),
	}, -1)))
	props := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDictionaryDefault(true),
		parquet.WithDataPageSize(512),
		parquet.WithPageIndexEnabled(true),
	)

	type fileFixture struct {
		bytes []byte
		want  []parquet.ByteArray
	}
	fixtures := make([]fileFixture, goroutines)
	for g := range goroutines {
		want := make([]parquet.ByteArray, numRows)
		for i := range want {
			want[i] = parquet.ByteArray(fmt.Sprintf("g%02d-val-%04d", g, i%64))
		}
		var buf bytes.Buffer
		pw := NewParquetWriter(&buf, sc.Root(), WithWriterProps(props))
		rgw := pw.AppendRowGroup()
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(*ByteArrayColumnChunkWriter).WriteBatch(want, nil, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
		require.NoError(t, rgw.Close())
		require.NoError(t, pw.Close())
		fixtures[g] = fileFixture{bytes: buf.Bytes(), want: want}
	}

	errCh := make(chan error, goroutines)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := range goroutines {
		go func(g int) {
			defer wg.Done()
			fix := fixtures[g]
			metaRdr, err := NewParquetReader(bytes.NewReader(fix.bytes))
			if err != nil {
				errCh <- err
				return
			}
			meta := metaRdr.MetaData()
			if err := metaRdr.Close(); err != nil {
				errCh <- err
				return
			}

			for i := range iters {
				rdr, err := NewParquetReader(bytes.NewReader(fix.bytes), WithMetadata(meta))
				if err != nil {
					errCh <- err
					return
				}
				col, err := rdr.RowGroup(0).Column(0)
				if err != nil {
					_ = rdr.Close()
					errCh <- err
					return
				}
				baCol := col.(*ByteArrayColumnChunkReader)

				row := int64(((g*iters + i) * 37) % (numRows - 16))
				if err := baCol.SeekToRow(row); err != nil {
					_ = baCol.Close()
					_ = rdr.Close()
					errCh <- err
					return
				}
				got := make([]parquet.ByteArray, 16)
				_, n, err := baCol.ReadBatch(16, got, nil, nil)
				if err != nil || n != 16 {
					_ = baCol.Close()
					_ = rdr.Close()
					errCh <- fmt.Errorf("g=%d i=%d: ReadBatch n=%d err=%v", g, i, n, err)
					return
				}

				if err := baCol.Close(); err != nil {
					_ = rdr.Close()
					errCh <- err
					return
				}
				if err := rdr.Close(); err != nil {
					errCh <- err
					return
				}

				for j := range got {
					if !bytes.Equal(fix.want[row+int64(j)], got[j]) {
						errCh <- fmt.Errorf("g=%d i=%d j=%d: got %q want %q", g, i, j, got[j], fix.want[row+int64(j)])
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		require.NoError(t, err)
	}
}

func TestRecordReaderSetPageReaderDiscardsUnreadLevels(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt32Node("opt_i32", parquet.Repetitions.Optional, -1),
	}, -1)))
	props := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Uncompressed),
		parquet.WithDictionaryDefault(false),
		parquet.WithDataPageSize(16),
	)

	const numRows = 32
	vals := make([]int32, numRows)
	defs := make([]int16, numRows)
	for i := range vals {
		vals[i] = int32(i + 1)
		defs[i] = 1
	}

	var buf bytes.Buffer
	pw := NewParquetWriter(&buf, sc.Root(), WithWriterProps(props))
	rgw := pw.AppendRowGroup()
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw.(*Int32ColumnChunkWriter).WriteBatch(vals, defs, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, pw.Close())

	rdr, err := NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rdr.Close()) })

	descr := rdr.MetaData().Schema.Column(0)
	rr := NewRecordReader(descr, LevelInfo{DefLevel: 1}, arrow.PrimitiveTypes.Int32, memory.NewGoAllocator(), nil)
	t.Cleanup(func() { rr.Release() })

	pr1, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	require.NoError(t, rr.(*recordReader).SetPageReaderWithError(pr1))

	// Read fewer records than the page's prefetched levels, then swap page readers.
	n, err := rr.ReadRecords(2)
	require.NoError(t, err)
	require.Equal(t, int64(2), n)

	pr2, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	require.NoError(t, rr.(*recordReader).SetPageReaderWithError(pr2))

	n, err = rr.ReadRecords(4)
	require.NoError(t, err)
	require.Equal(t, int64(4), n)
	got := arrow.Int32Traits.CastFromBytes(rr.Values())[:rr.ValuesWritten()]
	require.Equal(t, []int32{1, 2, 1, 2, 3, 4}, got)
}

func TestByteArrayReadBatchClonesPartialOnError(t *testing.T) {
	// PLAIN ByteArray page claiming 2 values: first is "hello", second has truncated length/body.
	body := []byte{
		5, 0, 0, 0, 'h', 'e', 'l', 'l', 'o',
		10, 0, 0, 0, 'x', 'y',
	}
	chunk := serializePage(t, dataPageSpec(2, format.Encoding_PLAIN, body))
	pr, err := NewPageReader(utils.NewBufferedReader(bytes.NewReader(chunk), 64), 2, compress.Codecs.Uncompressed, memory.NewGoAllocator(), nil)
	require.NoError(t, err)

	sc := schema.NewColumn(schema.NewByteArrayNode("b", parquet.Repetitions.Required, -1), 0, 0)
	cr := NewColumnReader(sc, pr, memory.NewGoAllocator(), nil).(*ByteArrayColumnChunkReader)

	got := make([]parquet.ByteArray, 2)
	_, n, err := cr.ReadBatch(2, got, nil, nil)
	require.Error(t, err)
	require.Equal(t, 1, n)

	// Mutate the page reader's backing dataPageBuffer and close it; cloned value must survive.
	spr := pr.(*serializedPageReader)
	require.NotNil(t, spr.dataPageBuffer)
	clear(spr.dataPageBuffer.Bytes())
	require.NoError(t, cr.Close())

	require.Equal(t, parquet.ByteArray("hello"), got[0])
}

type allocReturningCodec struct {
	compress.Codec
}

func (c allocReturningCodec) Decode(dst, src []byte) []byte {
	out := c.Codec.Decode(nil, src)
	return out
}

func (c allocReturningCodec) DecodeWithError(dst, src []byte) ([]byte, error) {
	return compress.Decode(c.Codec, nil, src)
}

func TestCustomCodecV2NormalizesIntoDataPageBuffer(t *testing.T) {
	orig, err := compress.GetCodec(compress.Codecs.Snappy)
	require.NoError(t, err)
	registerStagingCodec(t, compress.Codecs.Snappy, allocReturningCodec{Codec: orig})

	values := int32Values(8, 100, 1)
	levels := []byte{0x02, 0x01, 0x05, 0x03}
	pg := dataPageV2Spec(8, 8, format.Encoding_PLAIN, true, levels, values)
	chunk := serializePageWithCodec(t, pg, compress.Codecs.Snappy)

	spr := stagingPageReader(t, stagingAlloc(t), utils.NewByteReader(chunk), 8, compress.Codecs.Snappy, nil)
	require.True(t, spr.Next())
	require.Equal(t, pg.body, spr.Page().Data())
}

type trackingBufferedReader struct {
	parquet.BufferedReader
	released int
}

func (t *trackingBufferedReader) Release() { t.released++ }

func TestPageReaderStreamOwnershipAndSeekAfterClose(t *testing.T) {
	// Owned stream is released once on Close, Close is idempotent, and SeekToPageWithRow fails.
	owned := &trackingBufferedReader{BufferedReader: utils.NewByteReader(nil)}
	p := &serializedPageReader{r: owned, ownsStream: true, nrows: 2}
	require.NoError(t, p.Close())
	require.Equal(t, 1, owned.released)
	require.Nil(t, p.r)
	require.NoError(t, p.Close())
	require.Equal(t, 1, owned.released)
	require.ErrorIs(t, p.SeekToPageWithRow(0), errPageReaderClosed)

	// Caller-provided stream passed to NewPageReader is NOT released on Close.
	caller := &trackingBufferedReader{BufferedReader: utils.NewByteReader(nil)}
	pr, err := NewPageReader(caller, 2, compress.Codecs.Uncompressed, memory.DefaultAllocator, nil)
	require.NoError(t, err)
	require.NoError(t, pr.Close())
	require.Zero(t, caller.released)

	// Reset releases an owned stream and leaves a caller-provided replacement unowned.
	owned2 := &trackingBufferedReader{BufferedReader: utils.NewByteReader(nil)}
	p2 := &serializedPageReader{r: owned2, ownsStream: true, nrows: 2}
	caller2 := &trackingBufferedReader{BufferedReader: utils.NewByteReader(nil)}
	p2.Reset(caller2, 2, compress.Codecs.Uncompressed, nil)
	require.Equal(t, 1, owned2.released)
	require.NoError(t, p2.Close())
	require.Zero(t, caller2.released)
}

func TestBufferedStreamConcurrentDictionaryZstdLookups(t *testing.T) {
	const numRows = 2000
	expected := make([]int32, numRows)
	for i := range expected {
		expected[i] = int32((i % 17) * 100)
	}
	raw := writeInt32Column(t, parquet.Repetitions.Required, expected, nil, nil,
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithDictionaryDefault(true),
		parquet.WithDataPageSize(512),
		parquet.WithPageIndexEnabled(true),
	)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			props := parquet.NewReaderProperties(memory.DefaultAllocator)
			props.BufferedStreamEnabled = true
			rdr, err := NewParquetReader(bytes.NewReader(raw), WithReadProps(props))
			if err != nil {
				t.Errorf("worker %d NewParquetReader: %v", id, err)
				return
			}
			defer rdr.Close()

			col, err := rdr.RowGroup(0).Column(0)
			if err != nil {
				t.Errorf("worker %d Column(0): %v", id, err)
				return
			}
			defer col.Close()

			ic := col.(*Int32ColumnChunkReader)
			vals := make([]int32, 1)
			for step := range 25 {
				row := int64((id*97 + step*73) % numRows)
				if err := ic.SeekToRow(row); err != nil {
					t.Errorf("worker %d SeekToRow(%d): %v", id, row, err)
					return
				}
				if _, read, err := ic.ReadBatch(1, vals, nil, nil); err != nil || read != 1 || vals[0] != expected[row] {
					t.Errorf("worker %d row %d: got (%d, %d, %v), want (1, %d, nil)", id, row, read, vals[0], err, expected[row])
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestBufferedStreamWithPageStreamingPartialReadCloseAndReset(t *testing.T) {
	origThreshold := streamingThreshold
	streamingThreshold = 64
	t.Cleanup(func() { streamingThreshold = origThreshold })

	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("val", parquet.Repetitions.Required, -1),
	}, -1)))

	var buf bytes.Buffer
	w := NewParquetWriter(&buf, sc.Root(),
		WithWriterProps(parquet.NewWriterProperties(
			parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithDictionaryDefault(false),
		)),
	)
	rgw := w.AppendRowGroup()
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	vals := make([]parquet.ByteArray, 64)
	for i := range vals {
		vals[i] = parquet.ByteArray(bytes.Repeat([]byte{byte('a' + i%26)}, 32))
	}
	_, err = cw.(*ByteArrayColumnChunkWriter).WriteBatch(vals, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	props.BufferedStreamEnabled = true
	props.PageStreamingEnabled = true

	rdr, err := NewParquetReader(bytes.NewReader(buf.Bytes()), WithReadProps(props))
	require.NoError(t, err)
	defer rdr.Close()

	// Partial read then Close: curPage.Release() must drain p.r before releaseStream().
	pr, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	require.True(t, pr.Next())
	require.NoError(t, pr.Close())

	// Partial read then Reset: curPage.Release() must drain p.r before releaseStream().
	pr2, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	require.True(t, pr2.Next())
	pr2.Reset(utils.NewByteReader(nil), 0, compress.Codecs.Uncompressed, nil)
	require.NoError(t, pr2.Close())
}

func TestBufferedStreamEncryptedRead(t *testing.T) {
	const key = "0123456789012345"
	expected := []int32{10, 20, 30, 40}
	raw := writeInt32Column(t, parquet.Repetitions.Required, expected, nil, nil,
		parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(key)),
	)

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	props.BufferedStreamEnabled = true
	props.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(key))

	rdr, err := NewParquetReader(bytes.NewReader(raw), WithReadProps(props))
	require.NoError(t, err)
	defer rdr.Close()

	col, err := rdr.RowGroup(0).Column(0)
	require.NoError(t, err)
	defer col.Close()

	got := make([]int32, len(expected))
	_, read, err := col.(*Int32ColumnChunkReader).ReadBatch(int64(len(expected)), got, nil, nil)
	require.NoError(t, err)
	require.Equal(t, len(expected), read)
	require.Equal(t, expected, got)
}

// A column whose page body is missing must not report io.EOF, which callers
// take for the end of the column.
func TestColumnWithMissingPageBodyIsUnexpectedEOF(t *testing.T) {
	body := []byte{1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0}
	page := serializePage(t, dataPageSpec(3, format.Encoding_PLAIN, body))

	p, _ := unencryptedChunkReader(t, 3, page[:len(page)-len(body)])
	col := requiredInt32Column(t, p)
	_, _, err := col.ReadBatch(3, make([]int32, 3), nil, nil)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NotErrorIs(t, err, io.EOF)
	require.NotErrorIs(t, col.Err(), io.EOF)
}

// Files from parquet-mr before 1.2.9 get up to 100 extra bytes after each
// column chunk (PARQUET-816), so only the value count ends the chunk.
func TestRepeatedChunkEndsAfterLastValue(t *testing.T) {
	const numRows = 60
	var (
		values     []int32
		defs, reps []int16
		rowStarts  []int
	)
	for row := range numRows {
		rowStarts = append(rowStarts, len(values))
		n := 3
		if row == numRows-1 {
			n = 100 // without a page index this V1 row continues on later pages
		}
		for i := range n {
			values = append(values, int32(len(values)))
			defs = append(defs, 1)
			reps = append(reps, min(int16(i), 1))
		}
	}

	for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		for _, pageIndex := range []bool{false, true} {
			t.Run(fmt.Sprintf("DataPageVersion=%v/pageIndex=%v", version+1, pageIndex), func(t *testing.T) {
				data := writeInt32Column(t, parquet.Repetitions.Repeated, values, defs, reps,
					parquet.WithCreatedBy("parquet-mr"),
					parquet.WithDataPageVersion(version),
					parquet.WithPageIndexEnabled(pageIndex),
					parquet.WithDictionaryDefault(false),
					parquet.WithDataPageSize(64),
					parquet.WithBatchSize(16))
				rdr, err := NewParquetReader(bytes.NewReader(data))
				require.NoError(t, err)
				defer rdr.Close()
				rg := rdr.RowGroup(0)

				chunk, err := rg.MetaData().ColumnChunk(0)
				require.NoError(t, err)
				require.Equal(t, pageIndex, chunk.GetOffsetIndexLocation() != nil)

				col, err := rg.Column(0)
				require.NoError(t, err)
				defer col.Close()
				readRest := func(row int) {
					from := rowStarts[row]
					got := make([]int32, len(values)+1)
					gotDefs, gotReps := make([]int16, len(got)), make([]int16, len(got))
					n, _, err := col.(*Int32ColumnChunkReader).ReadBatch(int64(len(got)), got, gotDefs, gotReps)
					require.NoError(t, err)
					require.Equal(t, values[from:], got[:n])
					require.Equal(t, reps[from:], gotReps[:n])
				}
				readRest(0)
				for _, row := range []int{numRows / 2, 0, numRows - 1} {
					require.NoError(t, col.SeekToRow(int64(row)))
					readRest(row)
				}

				pr, err := rg.GetColumnPageReader(0)
				require.NoError(t, err)
				defer pr.Close()
				start, length, err := columnChunkRange(rdr.MetaData(), chunk, rdr.sourceSize)
				require.NoError(t, err)
				for range 2 {
					pages, seen := 0, 0
					for pr.Next() {
						pages++
						seen += int(pr.Page().NumValues())
					}
					require.NoError(t, pr.Err())
					require.Greater(t, pages, 2)
					require.Equal(t, len(values), seen)
					pr.Reset(utils.NewByteReader(data[start:start+length]), int64(len(values)), compress.Codecs.Uncompressed, nil)
				}
			})
		}
	}
}
