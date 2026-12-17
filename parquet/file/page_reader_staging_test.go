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

const stagingKey = "0123456789012345"

// stagingStreams are the stream shapes a page reader reads a chunk from: a
// slice-backed byteReader can lend out page bytes, a bufferedReader cannot.
var stagingStreams = []struct {
	name   string
	borrow bool
	new    func([]byte) parquet.BufferedReader
}{
	{"ByteReader", true, func(b []byte) parquet.BufferedReader { return utils.NewByteReader(b) }},
	{"BufferedReader", false, func(b []byte) parquet.BufferedReader { return utils.NewBufferedReader(bytes.NewReader(b), 64) }},
}

// stagingAlloc returns a checked allocator that must be leak-free at the end of
// the test, after every reader handed it has been closed.
func stagingAlloc(t *testing.T) *memory.CheckedAllocator {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	return mem
}

func stagingPageReader(t *testing.T, mem memory.Allocator, rd parquet.BufferedReader, nrows int64, codec compress.Compression, ctx *CryptoContext) *serializedPageReader {
	t.Helper()
	pr, err := NewPageReader(rd, nrows, codec, mem, ctx)
	require.NoError(t, err)
	spr := pr.(*serializedPageReader)
	t.Cleanup(func() { require.NoError(t, spr.Close()) })
	return spr
}

func int32Values(n int, base, step uint32) []byte {
	values := make([]byte, 4*n)
	for i := 0; i < n; i++ {
		binary.LittleEndian.PutUint32(values[4*i:], base+step*uint32(i))
	}
	return values
}

func dataPageV2Spec(numValues, numRows int32, enc format.Encoding, isCompressed bool, levels, values []byte) pageSpec {
	hdr := format.NewPageHeader()
	hdr.Type = format.PageType_DATA_PAGE_V2
	hdr.DataPageHeaderV2 = format.NewDataPageHeaderV2()
	hdr.DataPageHeaderV2.NumValues = numValues
	hdr.DataPageHeaderV2.NumRows = numRows
	hdr.DataPageHeaderV2.Encoding = enc
	hdr.DataPageHeaderV2.DefinitionLevelsByteLength = int32(len(levels))
	hdr.DataPageHeaderV2.IsCompressed = isCompressed
	return pageSpec{hdr, append(append([]byte(nil), levels...), values...)}
}

// compressedBody compresses a page the way a writer does: a V2 page leaves its
// levels uncompressed and honours is_compressed, any other page compresses its
// whole body.
func compressedBody(t *testing.T, pg pageSpec, codec compress.Compression) []byte {
	t.Helper()
	c, err := compress.GetCodec(codec)
	require.NoError(t, err)
	if pg.hdr.Type != format.PageType_DATA_PAGE_V2 {
		return c.Encode(nil, pg.body)
	}
	hdr := pg.hdr.DataPageHeaderV2
	if !hdr.GetIsCompressed() {
		return pg.body
	}
	lvl := int(hdr.GetDefinitionLevelsByteLength() + hdr.GetRepetitionLevelsByteLength())
	return append(append([]byte(nil), pg.body[:lvl]...), c.Encode(nil, pg.body[lvl:])...)
}

func serializePageWithCodec(t *testing.T, pg pageSpec, codec compress.Compression) []byte {
	t.Helper()
	body := compressedBody(t, pg, codec)
	pg.hdr.CompressedPageSize, pg.hdr.UncompressedPageSize = int32(len(body)), int32(len(pg.body))
	hdrBytes, err := thrift.NewThriftSerializer().Write(context.Background(), pg.hdr)
	require.NoError(t, err)
	return append(hdrBytes, body...)
}

// buildEncryptedChunk encrypts pages with the AADs a writer uses, numbering data
// pages from 0, compresses their values with codec, and returns the file AAD a
// reader must decrypt them with.
func buildEncryptedChunk(t *testing.T, codec compress.Compression, pages ...pageSpec) (chunk []byte, fileAad string) {
	t.Helper()
	props := parquet.NewFileEncryptionProperties(stagingKey)
	enc := encryption.NewFileEncryptor(props, memory.DefaultAllocator).GetFooterEncryptor()

	var stream bytes.Buffer
	var ord int16
	for _, pg := range pages {
		hdrModule, bodyModule, pageOrd := encryption.DataPageHeaderModule, encryption.DataPageModule, ord
		if pg.hdr.Type == format.PageType_DICTIONARY_PAGE {
			hdrModule, bodyModule, pageOrd = encryption.DictPageHeaderModule, encryption.DictPageModule, -1
		} else {
			ord++
		}

		var encBody bytes.Buffer
		enc.UpdateAad(encryption.CreateModuleAad(props.FileAad(), bodyModule, 0, 0, pageOrd))
		enc.Encrypt(&encBody, compressedBody(t, pg, codec))
		pg.hdr.CompressedPageSize, pg.hdr.UncompressedPageSize = int32(encBody.Len()), int32(len(pg.body))
		hdrBytes, err := thrift.NewThriftSerializer().Write(context.Background(), pg.hdr)
		require.NoError(t, err)

		enc.UpdateAad(encryption.CreateModuleAad(props.FileAad(), hdrModule, 0, 0, pageOrd))
		enc.Encrypt(&stream, hdrBytes)
		stream.Write(encBody.Bytes())
	}
	return stream.Bytes(), props.FileAad()
}

func stagingCryptoCtx(t *testing.T, mem memory.Allocator, fileAad string, startWithDict bool) *CryptoContext {
	t.Helper()
	dec := encryption.NewFileDecryptor(parquet.NewFileDecryptionProperties(parquet.WithFooterKey(stagingKey)),
		fileAad, parquet.AesGcm, "", mem)
	return &CryptoContext{
		StartDecryptWithDictionaryPage: startWithDict,
		MetaDecryptor:                  dec.GetFooterDecryptorForColumnMeta(""),
		DataDecryptor:                  dec.GetFooterDecryptorForColumnData(""),
	}
}

// requireBorrowedPage asserts the current page is a read-only view of
// chunk[off:] with no staging copy behind it.
func requireBorrowedPage(t *testing.T, spr *serializedPageReader, want, chunk []byte, off int) {
	t.Helper()
	data := spr.Page().Data()
	require.Equal(t, want, data)
	require.Same(t, &chunk[off], &data[0])
	require.Equal(t, len(want), cap(data))
	require.Nil(t, spr.decompressBuffer)
	require.Nil(t, spr.dataPageBuffer)
	require.Nil(t, spr.dictPageBuffer)
}

func TestPageReaderZeroCopyUncompressedByteReader(t *testing.T) {
	dictSpec := dictPageSpec(10, 20, 30)
	dataSpec := dataPageSpec(4, format.Encoding_RLE_DICTIONARY, []byte{2, 2, 0x1b, 0x00})
	dictRaw, dataRaw := serializePage(t, dictSpec), serializePage(t, dataSpec)
	chunk := append(dictRaw, dataRaw...)
	dictOff := len(dictRaw) - len(dictSpec.body)

	mem := stagingAlloc(t)
	spr := stagingPageReader(t, mem, stagingStreams[0].new(chunk), 4, compress.Codecs.Uncompressed, nil)

	require.True(t, spr.Next())
	dictPg, ok := spr.Page().(*DictionaryPage)
	require.True(t, ok)
	requireBorrowedPage(t, spr, dictSpec.body, chunk, dictOff)

	// The cached dictionary page is the same borrowed slice.
	cached, err := spr.GetDictionaryPage()
	require.NoError(t, err)
	require.Equal(t, dictPg.Data(), cached.Data())
	require.Same(t, &chunk[dictOff], &cached.Data()[0])

	require.True(t, spr.Next())
	_, ok = spr.Page().(*DataPageV1)
	require.True(t, ok)
	requireBorrowedPage(t, spr, dataSpec.body, chunk, len(chunk)-len(dataSpec.body))
	require.Zero(t, mem.CurrentAlloc())
}

// Pages decode correctly across versions, codecs, dictionary placement and
// encryption, and stream without a staging copy whenever the underlying stream
// can lend the bytes.
func TestPageReaderStagingMatrix(t *testing.T) {
	values := int32Values(8, 42, 1)
	levels := []byte{0x02, 0x01, 0x05, 0x03}

	for _, stream := range stagingStreams {
		for _, codec := range []compress.Compression{compress.Codecs.Uncompressed, compress.Codecs.Snappy, compress.Codecs.Zstd, compress.Codecs.Gzip} {
			for _, withDict := range []bool{true, false} {
				for _, encrypted := range []bool{false, true} {
					dictName, encName := "NoDict", "Plain"
					if withDict {
						dictName = "WithDict"
					}
					if encrypted {
						encName = "Encrypted"
					}

					t.Run(stream.name+"/"+codec.String()+"/"+encName+"/"+dictName, func(t *testing.T) {
						pages := []pageSpec{
							dataPageSpec(8, format.Encoding_PLAIN, values),
							dataPageV2Spec(8, 8, format.Encoding_PLAIN, false, nil, values),
							dataPageV2Spec(8, 8, format.Encoding_PLAIN, true, levels, values),
						}
						if withDict {
							pages = append([]pageSpec{dictPageSpec(1, 2, 3, 4)}, pages...)
						}

						var (
							chunk   []byte
							fileAad string
							offs    []int
							ctx     *CryptoContext
						)
						mem := stagingAlloc(t)
						if encrypted {
							chunk, fileAad = buildEncryptedChunk(t, codec, pages...)
							ctx = stagingCryptoCtx(t, mem, fileAad, withDict)
						} else {
							for _, pg := range pages {
								offs = append(offs, len(chunk))
								chunk = append(chunk, serializePageWithCodec(t, pg, codec)...)
							}
							offs = append(offs, len(chunk))
						}

						spr := stagingPageReader(t, mem, stream.new(chunk), 24, codec, ctx)
						for i, pg := range pages {
							require.True(t, spr.Next(), "page %d err=%v", i, spr.Err())
							data := spr.Page().Data()
							require.Equal(t, pg.body, data)
							if stream.borrow && !encrypted && codec == compress.Codecs.Uncompressed {
								require.Same(t, &chunk[offs[i+1]-len(pg.body)], &data[0])
								require.Equal(t, len(pg.body), cap(data))
								require.Nil(t, spr.dataPageBuffer)
							}
						}
						require.False(t, spr.Next())
						require.NoError(t, spr.Err())
						if stream.borrow {
							require.Nil(t, spr.decompressBuffer)
						}
					})
				}
			}
		}
	}
}

func TestPageReaderErrorParity(t *testing.T) {
	body := []byte{1, 2, 3, 4, 5, 6, 7, 8}

	tests := []struct {
		name    string
		chunk   []byte
		wantErr error
		wantMsg string
	}{
		{"V1SizeMismatch", serializePageWithSizes(t, dataPageSpec(2, format.Encoding_PLAIN, body), 8, 16), nil, "metadata said 16 bytes uncompressed data page, got 8 bytes"},
		{"DictSizeMismatch", serializePageWithSizes(t, dictPageSpec(1, 2), 8, 16), nil, "metadata said 16 bytes uncompressed dictionary page, got 8 bytes"},
		{"V2SizeMismatch", serializePageWithSizes(t, dataPageV2Spec(2, 2, format.Encoding_PLAIN, true, nil, body), 8, 16), nil, "metadata said 16 bytes uncompressed data page, got 8 bytes"},
		{"V1TruncatedBody", serializePageWithSizes(t, dataPageSpec(2, format.Encoding_PLAIN, body[:4]), 8, 8), io.ErrUnexpectedEOF, ""},
		{"V1EmptyBodyAtEOF", serializePageWithSizes(t, dataPageSpec(2, format.Encoding_PLAIN, nil), 8, 8), io.EOF, ""},
		{"V2TruncatedBody", serializePageWithSizes(t, dataPageV2Spec(2, 2, format.Encoding_PLAIN, false, nil, body[:4]), 8, 8), io.ErrUnexpectedEOF, ""},
		{"V2EmptyBodyAtEOF", serializePageWithSizes(t, dataPageV2Spec(2, 2, format.Encoding_PLAIN, false, nil, nil), 8, 8), io.EOF, ""},
	}

	for _, tt := range tests {
		for _, stream := range stagingStreams {
			t.Run(tt.name+"/"+stream.name, func(t *testing.T) {
				spr := stagingPageReader(t, stagingAlloc(t), stream.new(tt.chunk), 2, compress.Codecs.Uncompressed, nil)

				require.False(t, spr.Next())
				if tt.wantErr != nil {
					require.ErrorIs(t, spr.Err(), tt.wantErr)
				} else {
					require.ErrorContains(t, spr.Err(), tt.wantMsg)
				}
			})
		}
	}
}

type xorUncompressedCodec struct {
	compress.Codec
	decodeCalls int
}

func (c *xorUncompressedCodec) Decode(dst, src []byte) []byte {
	c.decodeCalls++
	dst = append(dst[:0], src...)
	for i := range dst {
		dst[i] ^= 0xff
	}
	return dst
}

func (c *xorUncompressedCodec) DecodeWithError(dst, src []byte) ([]byte, error) {
	return c.Decode(dst, src), nil
}

// srcMutatingCodec decodes correctly but writes over its source, as a third
// party codec might.
type srcMutatingCodec struct {
	compress.Codec
}

func (c srcMutatingCodec) Decode(dst, src []byte) []byte {
	out, err := c.DecodeWithError(dst, src)
	if err != nil {
		panic(err)
	}
	return out
}

func (c srcMutatingCodec) DecodeWithError(dst, src []byte) ([]byte, error) {
	decoded, err := compress.Decode(c.Codec, dst, src)
	if len(src) > 0 {
		src[0] ^= 0xff
	}
	return decoded, err
}

func registerStagingCodec(t *testing.T, typ compress.Compression, c compress.Codec) {
	t.Helper()
	orig, err := compress.GetCodec(typ)
	require.NoError(t, err)
	compress.RegisterCodec(typ, c)
	t.Cleanup(func() { compress.RegisterCodec(typ, orig) })
}

// A registered codec is used for every page, and a codec that writes over its
// source cannot corrupt the chunk a seek has to read again.
func TestPageReaderCustomCodecs(t *testing.T) {
	raw := []byte{0x01, 0x02, 0x03, 0x04}
	want := []byte{0xfe, 0xfd, 0xfc, 0xfb}

	t.Run("UncompressedOverride", func(t *testing.T) {
		orig, err := compress.GetCodec(compress.Codecs.Uncompressed)
		require.NoError(t, err)
		custom := &xorUncompressedCodec{Codec: orig}
		registerStagingCodec(t, compress.Codecs.Uncompressed, custom)

		for _, tt := range []struct {
			name  string
			chunk []byte
		}{
			{"V1DataPage", serializePage(t, dataPageSpec(1, format.Encoding_PLAIN, raw))},
			{"DictPage", serializePage(t, dictPageSpec(0x04030201))},
			{"V2DataPage", serializePage(t, dataPageV2Spec(1, 1, format.Encoding_PLAIN, true, nil, raw))},
		} {
			t.Run(tt.name, func(t *testing.T) {
				custom.decodeCalls = 0
				spr := stagingPageReader(t, stagingAlloc(t), stagingStreams[0].new(tt.chunk), 1, compress.Codecs.Uncompressed, nil)

				require.True(t, spr.Next())
				require.Equal(t, want, spr.Page().Data())
				require.Equal(t, 1, custom.decodeCalls)
			})
		}
	})

	t.Run("SourceMutating", func(t *testing.T) {
		orig, err := compress.GetCodec(compress.Codecs.Snappy)
		require.NoError(t, err)
		registerStagingCodec(t, compress.Codecs.Snappy, srcMutatingCodec{Codec: orig})

		values := int32Values(8, 10, 1)
		chunk := serializePageWithCodec(t, dataPageSpec(8, format.Encoding_PLAIN, values), compress.Codecs.Snappy)
		chunkCopy := append([]byte(nil), chunk...)

		spr := stagingPageReader(t, stagingAlloc(t), stagingStreams[0].new(chunk), 8, compress.Codecs.Snappy, nil)

		require.True(t, spr.Next())
		require.Equal(t, values, spr.Page().Data())
		require.NotNil(t, spr.decompressBuffer)
		require.Equal(t, chunkCopy, chunk)

		// A backward seek re-reads and re-decodes the same page.
		require.NoError(t, spr.SeekToPageWithRow(0))
		require.Equal(t, values, spr.Page().Data())
		require.Equal(t, chunkCopy, chunk)
	})
}

func TestPageReaderV2UncompressedSizeMismatch(t *testing.T) {
	values := int32Values(4, 1, 1)
	pg := dataPageV2Spec(4, 4, format.Encoding_PLAIN, false, nil, values)
	pg.hdr.UncompressedPageSize = int32(len(pg.body))
	pg.hdr.CompressedPageSize = int32(len(pg.body)) + 4
	hdrBytes, err := thrift.NewThriftSerializer().Write(context.Background(), pg.hdr)
	require.NoError(t, err)
	chunk := append(hdrBytes, pg.body...)
	chunk = append(chunk, 0, 0, 0, 0)

	for _, stream := range stagingStreams {
		t.Run(stream.name, func(t *testing.T) {
			spr := stagingPageReader(t, stagingAlloc(t), stream.new(chunk), 4, compress.Codecs.Snappy, nil)
			require.False(t, spr.Next())
			require.ErrorContains(t, spr.Err(), "metadata said")
		})
	}
}

func TestRecordReaderClearsValueBufTailAcrossDecreasingRowGroups(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("req_bin", parquet.Repetitions.Required, -1),
		schema.NewByteArrayNode("opt_bin", parquet.Repetitions.Optional, -1),
		schema.NewFixedLenByteArrayNode("req_flba", parquet.Repetitions.Required, 4, -1),
		schema.NewFixedLenByteArrayNode("opt_flba", parquet.Repetitions.Optional, 4, -1),
	}, -1)))
	props := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Uncompressed),
		parquet.WithDictionaryDefault(false),
	)

	var buf bytes.Buffer
	pw := NewParquetWriter(&buf, sc.Root(), WithWriterProps(props))

	reqBin, reqFlba, optDef := make([]parquet.ByteArray, 64), make([]parquet.FixedLenByteArray, 64), make([]int16, 64)
	optBin, optFlba := make([]parquet.ByteArray, 0, 64), make([]parquet.FixedLenByteArray, 0, 64)
	for i := 0; i < 64; i++ {
		reqBin[i], reqFlba[i] = parquet.ByteArray("payload-req"), parquet.FixedLenByteArray("abcd")
		if i%2 == 0 {
			optDef[i] = 1
			optBin = append(optBin, parquet.ByteArray("payload-opt"))
			optFlba = append(optFlba, parquet.FixedLenByteArray("wxyz"))
		}
	}

	// One write per column, in schema order: required and optional byte arrays,
	// then required and optional fixed length byte arrays.
	rgRows := []int{64, 8}
	rows := rgRows[0]
	writes := []func(ColumnChunkWriter) (int64, error){
		func(cw ColumnChunkWriter) (int64, error) {
			return cw.(*ByteArrayColumnChunkWriter).WriteBatch(reqBin[:rows], nil, nil)
		},
		func(cw ColumnChunkWriter) (int64, error) {
			return cw.(*ByteArrayColumnChunkWriter).WriteBatch(optBin[:rows/2], optDef[:rows], nil)
		},
		func(cw ColumnChunkWriter) (int64, error) {
			return cw.(*FixedLenByteArrayColumnChunkWriter).WriteBatch(reqFlba[:rows], nil, nil)
		},
		func(cw ColumnChunkWriter) (int64, error) {
			return cw.(*FixedLenByteArrayColumnChunkWriter).WriteBatch(optFlba[:rows/2], optDef[:rows], nil)
		},
	}
	for _, rows = range rgRows {
		writeStagingRowGroup(t, pw.AppendRowGroup(), writes...)
	}
	require.NoError(t, pw.Close())

	mem := stagingAlloc(t)
	rdr, err := NewParquetReader(bytes.NewReader(buf.Bytes()), WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rdr.Close()) })

	for colIdx := range 4 {
		descr := rdr.MetaData().Schema.Column(colIdx)
		var dtype arrow.DataType = arrow.BinaryTypes.Binary
		if colIdx >= 2 {
			dtype = &arrow.FixedSizeBinaryType{ByteWidth: 4}
		}
		rr := NewRecordReader(descr, LevelInfo{DefLevel: descr.MaxDefinitionLevel()}, dtype, mem, nil)

		for rgIdx, rows := range rgRows {
			pr, err := rdr.RowGroup(rgIdx).GetColumnPageReader(colIdx)
			require.NoError(t, err)
			rr.SetPageReader(pr)
			n, err := rr.ReadRecords(int64(rows))
			require.NoError(t, err)
			require.Equal(t, int64(rows), n)

			// No reference to a released page may remain within valueBuf's capacity.
			brr := rr.(*binaryRecordReader)
			requireNoStaleValues(t, brr, colIdx, rgIdx)

			for _, ch := range brr.GetBuilderChunks() {
				ch.Release()
			}
			rr.Reset()
		}
		rr.Release()
	}
}

func requireNoStaleValues(t *testing.T, brr *binaryRecordReader, colIdx, rgIdx int) {
	t.Helper()
	switch impl := brr.recordReaderImpl.(type) {
	case *byteArrayRecordReader:
		for i, v := range impl.valueBuf[:cap(impl.valueBuf)] {
			require.Nil(t, v, "col %d rg %d stale byteArrayRecordReader.valueBuf[%d]", colIdx, rgIdx, i)
		}
	case *flbaRecordReader:
		for i, v := range impl.valueBuf[:cap(impl.valueBuf)] {
			require.Nil(t, v, "col %d rg %d stale flbaRecordReader.valueBuf[%d]", colIdx, rgIdx, i)
		}
	}
}

func writeStagingRowGroup(tb testing.TB, rgw SerialRowGroupWriter, writes ...func(ColumnChunkWriter) (int64, error)) {
	tb.Helper()
	for _, write := range writes {
		cw, err := rgw.NextColumn()
		require.NoError(tb, err)
		_, err = write(cw)
		require.NoError(tb, err)
		require.NoError(tb, cw.Close())
	}
	require.NoError(tb, rgw.Close())
}

func writeStagingTestParquetFile(tb testing.TB, version parquet.DataPageVersion, codec compress.Compression, numRows int, pageSize int64, pageIndex bool) ([]byte, []int64, []int32) {
	tb.Helper()
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt64Node("plain_i64", parquet.Repetitions.Required, -1),
		schema.NewInt32Node("dict_i32", parquet.Repetitions.Required, -1),
	}, -1)))
	props := parquet.NewWriterProperties(
		parquet.WithDataPageVersion(version),
		parquet.WithCompression(codec),
		parquet.WithDataPageSize(pageSize),
		parquet.WithDictionaryFor("plain_i64", false),
		parquet.WithDictionaryFor("dict_i32", true),
		parquet.WithPageIndexEnabled(pageIndex),
	)

	wantI64, wantI32 := make([]int64, numRows), make([]int32, numRows)
	for i := 0; i < numRows; i++ {
		wantI64[i], wantI32[i] = int64(i*3), int32(i%17)
	}

	var buf bytes.Buffer
	pw := NewParquetWriter(&buf, sc.Root(), WithWriterProps(props))
	writeStagingRowGroup(tb, pw.AppendRowGroup(),
		func(cw ColumnChunkWriter) (int64, error) {
			return cw.(*Int64ColumnChunkWriter).WriteBatch(wantI64, nil, nil)
		},
		func(cw ColumnChunkWriter) (int64, error) {
			return cw.(*Int32ColumnChunkWriter).WriteBatch(wantI32, nil, nil)
		},
	)
	require.NoError(tb, pw.Close())
	return buf.Bytes(), wantI64, wantI32
}

type stagingColumnReader[T any] interface {
	ReadBatch(batchSize int64, values []T, defLvls, repLvls []int16) (total int64, valuesRead int, err error)
	SeekToRow(rowIdx int64) error
	Close() error
}

// readStagingColumn reads the whole column, then seeks forward and backward and
// checks every batch against want.
func readStagingColumn[T any](t *testing.T, cr stagingColumnReader[T], want []T) {
	t.Helper()
	got := make([]T, len(want))
	_, n, err := cr.ReadBatch(int64(len(want)), got, nil, nil)
	require.NoError(t, err)
	require.Equal(t, len(want), n)
	require.Equal(t, want, got)

	for _, row := range []int64{2500, 100, 3900, 0} {
		require.NoError(t, cr.SeekToRow(row))
		batch := make([]T, 32)
		_, n, err := cr.ReadBatch(int64(len(batch)), batch, nil, nil)
		require.NoError(t, err)
		require.Equal(t, len(batch), n)
		require.Equal(t, want[row:row+int64(len(batch))], batch)
	}
	require.NoError(t, cr.Close())
}

func TestPageReaderMultiPageModesAndSeek(t *testing.T) {
	const numRows = 4096
	codecs := []compress.Compression{
		compress.Codecs.Uncompressed,
		compress.Codecs.Snappy,
		compress.Codecs.Zstd,
		compress.Codecs.Gzip,
	}

	for _, ver := range []struct {
		name string
		ver  parquet.DataPageVersion
	}{
		{"V1", parquet.DataPageV1},
		{"V2", parquet.DataPageV2},
	} {
		for _, codec := range codecs {
			for _, pageIndex := range []bool{false, true} {
				fileBytes, wantI64, wantI32 := writeStagingTestParquetFile(t, ver.ver, codec, numRows, 1024, pageIndex)
				idxName := "NoIndex"
				if pageIndex {
					idxName = "WithIndex"
				}
				for _, mode := range []string{"ByteReader", "PreBuffer", "BufferedStream"} {
					t.Run(ver.name+"/"+codec.String()+"/"+idxName+"/"+mode, func(t *testing.T) {
						mem := stagingAlloc(t)
						props := parquet.NewReaderProperties(mem)
						if mode == "BufferedStream" {
							props.BufferedStreamEnabled = true
							props.BufferSize = 256
						}

						rdr, err := NewParquetReader(bytes.NewReader(fileBytes), WithReadProps(props))
						require.NoError(t, err)
						t.Cleanup(func() { require.NoError(t, rdr.Close()) })
						if mode == "PreBuffer" {
							require.NoError(t, rdr.PreBuffer([]int{0}, []int{0, 1}, parquet.DefaultCacheOptions()))
						}

						rg := rdr.RowGroup(0)
						col0, err := rg.Column(0)
						require.NoError(t, err)
						readStagingColumn(t, col0.(*Int64ColumnChunkReader), wantI64)
						col1, err := rg.Column(1)
						require.NoError(t, err)
						readStagingColumn(t, col1.(*Int32ColumnChunkReader), wantI32)
					})
				}
			}
		}
	}
}

func BenchmarkPageReaderStaging(b *testing.B) {
	const (
		numRows  = 262144 // 2 MiB of int64 values (~32 pages at 64 KiB)
		pageSize = 64 * 1024
	)

	for _, ver := range []struct {
		name string
		ver  parquet.DataPageVersion
	}{
		{"V1", parquet.DataPageV1},
		{"V2", parquet.DataPageV2},
	} {
		for _, codec := range []compress.Compression{compress.Codecs.Uncompressed, compress.Codecs.Snappy, compress.Codecs.Zstd} {
			fileBytes, _, _ := writeStagingTestParquetFile(b, ver.ver, codec, numRows, pageSize, false)

			rdr, err := NewParquetReader(bytes.NewReader(fileBytes))
			require.NoError(b, err)
			colMeta, err := rdr.MetaData().RowGroup(0).ColumnChunk(0)
			require.NoError(b, err)
			colStart, colLen, err := columnChunkRange(rdr.MetaData(), colMeta, rdr.sourceSize)
			require.NoError(b, err)
			chunkBytes := fileBytes[colStart : colStart+colLen]
			uncompSize := colMeta.TotalUncompressedSize()
			require.NoError(b, rdr.Close())

			prefix := ver.name + "/" + codec.String()
			b.Run(prefix+"/ByteReader", func(b *testing.B) {
				pool := make(chan pageReaderBuffers, 1)
				defer func() {
					for {
						select {
						case bufs := <-pool:
							if bufs.decompress != nil {
								bufs.decompress.Release()
							}
							if bufs.data != nil {
								bufs.data.Release()
							}
						default:
							return
						}
					}
				}()
				benchmarkPageReads(b, uncompSize, func() (PageReader, error) {
					pr, err := NewPageReader(utils.NewByteReader(chunkBytes), numRows, codec, memory.DefaultAllocator, nil)
					if err != nil {
						return nil, err
					}
					pr.(*serializedPageReader).bufferPool = pool
					return pr, nil
				})
			})
			b.Run(prefix+"/BufferedStream", func(b *testing.B) {
				props := parquet.NewReaderProperties(memory.DefaultAllocator)
				props.BufferedStreamEnabled = true
				streamRdr, err := NewParquetReader(bytes.NewReader(fileBytes), WithReadProps(props))
				require.NoError(b, err)
				defer func() { require.NoError(b, streamRdr.Close()) }()

				benchmarkPageReads(b, uncompSize, func() (PageReader, error) {
					return streamRdr.RowGroup(0).GetColumnPageReader(0)
				})
			})
		}
	}
}

func benchmarkPageReads(b *testing.B, uncompSize int64, open func() (PageReader, error)) {
	b.SetBytes(uncompSize)
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		pr, err := open()
		if err != nil {
			b.Fatal(err)
		}
		for pr.Next() {
			_ = pr.Page().Data()
		}
		if err := pr.Err(); err != nil {
			b.Fatal(err)
		}
		if err := pr.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
