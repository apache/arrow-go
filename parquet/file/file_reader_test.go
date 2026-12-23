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
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/thrift"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	libthrift "github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

func getDummyStats(statSize int, fillAll bool) *format.Statistics {
	statBytes := make([]byte, statSize)
	memory.Set(statBytes, 1)

	ret := format.NewStatistics()
	ret.Max = statBytes
	if fillAll {
		ret.Min = statBytes
		ret.NullCount = libthrift.Int64Ptr(42)
		ret.DistinctCount = libthrift.Int64Ptr(1)
	}
	return ret
}

func checkStatistics(t *testing.T, stats format.Statistics, actual metadata.EncodedStatistics) {
	if stats.IsSetMax() {
		assert.Equal(t, stats.Max, actual.Max)
	}
	if stats.IsSetMin() {
		assert.Equal(t, stats.Min, actual.Min)
	}
	if stats.IsSetNullCount() {
		assert.Equal(t, stats.GetNullCount(), actual.NullCount)
	}
	if stats.IsSetDistinctCount() {
		assert.Equal(t, stats.GetDistinctCount(), actual.DistinctCount)
	}
}

type testReader struct {
	*bytes.Reader
}

// ReadAt for testReader returns io.EOF when off + len(b) is exactly the length of the underlying input source.
func (tr testReader) ReadAt(b []byte, off int64) (int, error) {
	n, err := tr.Reader.ReadAt(b, off)
	if err == nil && (int64(n)+off == tr.Size()) {
		return n, io.EOF
	}
	return n, err
}

type PageSerdeSuite struct {
	suite.Suite

	sink   *encoding.BufferWriter
	buffer *memory.Buffer

	pageHdr       format.PageHeader
	dataPageHdr   format.DataPageHeader
	dataPageHdrV2 format.DataPageHeaderV2

	alloc      *memory.CheckedAllocator
	pageReader file.PageReader
}

func TestFileDeserializing(t *testing.T) {
	t.Parallel()
	suite.Run(t, new(PageSerdeSuite))
}

func (p *PageSerdeSuite) ResetStream() {
	p.sink = encoding.NewBufferWriter(0, memory.DefaultAllocator)
}

func (p *PageSerdeSuite) EndStream() {
	p.buffer = p.sink.Finish()
}

func (p *PageSerdeSuite) SetupTest() {
	p.dataPageHdr.Encoding = format.Encoding_PLAIN
	p.dataPageHdr.DefinitionLevelEncoding = format.Encoding_RLE
	p.dataPageHdr.RepetitionLevelEncoding = format.Encoding_RLE

	p.ResetStream()
}

func (p *PageSerdeSuite) InitSerializedPageReader(nrows int64, codec compress.Compression) {
	p.EndStream()

	p.alloc = memory.NewCheckedAllocator(memory.NewGoAllocator())
	p.pageReader, _ = file.NewPageReader(utils.NewByteReader(p.buffer.Bytes()), nrows, codec, p.alloc, nil)
}

func (p *PageSerdeSuite) WriteDataPageHeader(maxSerialized int, uncompressed, compressed int32) {
	// simplifying writing serialized data page headers which may or may
	// not have meaningful data associated with them

	p.pageHdr.DataPageHeader = &p.dataPageHdr
	p.pageHdr.UncompressedPageSize = uncompressed
	p.pageHdr.CompressedPageSize = compressed
	p.pageHdr.Type = format.PageType_DATA_PAGE

	serializer := thrift.NewThriftSerializer()
	p.NotPanics(func() {
		serializer.Serialize(&p.pageHdr, p.sink, nil)
	})
}

func (p *PageSerdeSuite) WriteDataPageHeaderV2(maxSerialized int, uncompressed, compressed int32) {
	p.pageHdr.DataPageHeaderV2 = &p.dataPageHdrV2
	p.pageHdr.UncompressedPageSize = uncompressed
	p.pageHdr.CompressedPageSize = compressed
	p.pageHdr.Type = format.PageType_DATA_PAGE_V2

	serializer := thrift.NewThriftSerializer()
	p.NotPanics(func() {
		serializer.Serialize(&p.pageHdr, p.sink, nil)
	})
}

func (p *PageSerdeSuite) CheckDataPageHeader(expected format.DataPageHeader, page file.Page) {
	p.Equal(format.PageType_DATA_PAGE, page.Type())

	p.IsType(&file.DataPageV1{}, page)
	p.Equal(expected.NumValues, page.NumValues())
	p.Equal(expected.Encoding, page.Encoding())
	p.EqualValues(expected.DefinitionLevelEncoding, page.(*file.DataPageV1).DefinitionLevelEncoding())
	p.EqualValues(expected.RepetitionLevelEncoding, page.(*file.DataPageV1).RepetitionLevelEncoding())
	checkStatistics(p.T(), *expected.Statistics, page.(file.DataPage).Statistics())
}

func (p *PageSerdeSuite) CheckDataPageHeaderV2(expected format.DataPageHeaderV2, page file.Page) {
	p.Equal(format.PageType_DATA_PAGE_V2, page.Type())

	p.IsType(&file.DataPageV2{}, page)
	p.Equal(expected.NumValues, page.NumValues())
	p.Equal(expected.Encoding, page.Encoding())
	p.Equal(expected.NumNulls, page.(*file.DataPageV2).NumNulls())
	p.Equal(expected.DefinitionLevelsByteLength, page.(*file.DataPageV2).DefinitionLevelByteLen())
	p.Equal(expected.RepetitionLevelsByteLength, page.(*file.DataPageV2).RepetitionLevelByteLen())
	p.Equal(expected.IsCompressed, page.(*file.DataPageV2).IsCompressed())
	checkStatistics(p.T(), *expected.Statistics, page.(file.DataPage).Statistics())
}

func (p *PageSerdeSuite) TestDataPageV1() {
	const (
		statsSize = 512
		nrows     = 4444
	)
	p.dataPageHdr.Statistics = getDummyStats(statsSize, true)
	p.dataPageHdr.NumValues = nrows

	p.WriteDataPageHeader(1024, 0, 0)
	p.InitSerializedPageReader(nrows, compress.Codecs.Uncompressed)
	p.True(p.pageReader.Next())
	currentPage := p.pageReader.Page()
	p.CheckDataPageHeader(p.dataPageHdr, currentPage)
	p.NoError(p.pageReader.Close())
	p.alloc.AssertSize(p.T(), 0)
}

func (p *PageSerdeSuite) TestDataPageV2() {
	const (
		statsSize = 512
		nrows     = 4444
	)

	p.dataPageHdrV2.Statistics = getDummyStats(statsSize, true)
	p.dataPageHdrV2.NumValues = nrows
	p.WriteDataPageHeaderV2(1024, 0, 0)
	p.InitSerializedPageReader(nrows, compress.Codecs.Uncompressed)
	p.True(p.pageReader.Next())
	p.CheckDataPageHeaderV2(p.dataPageHdrV2, p.pageReader.Page())
	p.pageReader.Close()
	p.alloc.AssertSize(p.T(), 0)
}

func (p *PageSerdeSuite) TestDataPageV2CorruptDecodedLength() {
	rawData := bytes.Repeat([]byte{0x42}, 128)
	codec, err := compress.GetCodec(compress.Codecs.Snappy)
	p.NoError(err)

	buffer := make([]byte, int(codec.CompressBound(int64(len(rawData)))))
	compressed := codec.Encode(buffer, rawData)

	p.dataPageHdrV2 = *format.NewDataPageHeaderV2()
	p.dataPageHdrV2.NumValues = 1
	p.dataPageHdrV2.NumRows = 1
	p.dataPageHdrV2.Encoding = format.Encoding_PLAIN

	p.WriteDataPageHeaderV2(1024, int32(len(rawData)+1), int32(len(compressed)))
	_, err = p.sink.Write(compressed)
	p.NoError(err)

	p.InitSerializedPageReader(1, compress.Codecs.Snappy)
	p.False(p.pageReader.Next())
	p.ErrorContains(p.pageReader.Err(), "metadata said 129 bytes uncompressed data page, got 128 bytes")
	p.NoError(p.pageReader.Close())
	p.alloc.AssertSize(p.T(), 0)
}

func (p *PageSerdeSuite) TestDataPageV2Compressed() {
	rawData := bytes.Repeat([]byte{0x42}, 128)
	codec, err := compress.GetCodec(compress.Codecs.Snappy)
	p.NoError(err)

	buffer := make([]byte, int(codec.CompressBound(int64(len(rawData)))))
	compressed := codec.Encode(buffer, rawData)

	p.dataPageHdrV2 = *format.NewDataPageHeaderV2()
	p.dataPageHdrV2.NumValues = 1
	p.dataPageHdrV2.NumRows = 1
	p.dataPageHdrV2.Encoding = format.Encoding_PLAIN

	p.WriteDataPageHeaderV2(1024, int32(len(rawData)), int32(len(compressed)))
	_, err = p.sink.Write(compressed)
	p.NoError(err)

	p.InitSerializedPageReader(1, compress.Codecs.Snappy)
	p.True(p.pageReader.Next())
	p.Equal(rawData, p.pageReader.Page().Data())
	p.NoError(p.pageReader.Close())
	p.alloc.AssertSize(p.T(), 0)
}

type mockDecryptor struct {
	decrypt func([]byte) []byte

	aad []byte
	mem memory.Allocator
}

func (m *mockDecryptor) FileAad() string { return "" }

func (m *mockDecryptor) Allocator() memory.Allocator {
	if m.mem == nil {
		return memory.DefaultAllocator
	}

	return m.mem
}

func (m *mockDecryptor) CiphertextSizeDelta() int { return 0 }

func (m *mockDecryptor) Decrypt(src []byte) ([]byte, error) { return m.decrypt(src), nil }

func (m *mockDecryptor) DecryptFrom(r io.Reader, _ int64) ([]byte, error) {
	decrypted, _ := io.ReadAll(r)
	return m.Decrypt(decrypted)
}

func (m *mockDecryptor) UpdateAad(aad string) { m.aad = []byte(aad) }

func (p *PageSerdeSuite) TestDataPageV2EncryptedUncompressedLengthMismatch() {
	p.dataPageHdrV2 = *format.NewDataPageHeaderV2()
	p.dataPageHdrV2.NumValues = 1
	p.dataPageHdrV2.NumRows = 1
	p.dataPageHdrV2.Encoding = format.Encoding_PLAIN
	p.dataPageHdrV2.IsCompressed = false

	payload := bytes.Repeat([]byte{0xaa}, 4)
	decryptedPayload := []byte{0xaa}

	p.WriteDataPageHeaderV2(1024, int32(len(payload)), int32(len(payload)))
	_, err := p.sink.Write(payload)
	p.NoError(err)

	p.EndStream()
	p.alloc = memory.NewCheckedAllocator(memory.NewGoAllocator())
	p.pageReader, _ = file.NewPageReader(utils.NewByteReader(p.buffer.Bytes()), 1, compress.Codecs.Uncompressed, p.alloc, &file.CryptoContext{
		DataDecryptor: &mockDecryptor{decrypt: func([]byte) []byte { return decryptedPayload }},
	})

	p.False(p.pageReader.Next())
	p.ErrorContains(p.pageReader.Err(), "metadata said 4 bytes uncompressed data page, got 1 bytes")
	p.NoError(p.pageReader.Close())
	p.alloc.AssertSize(p.T(), 0)
}

func (p *PageSerdeSuite) TestLargePageHeaders() {
	const (
		statsSize     = 256 * 1024 // 256KB
		nrows         = 4141
		maxHeaderSize = 512 * 1024 // 512KB
	)

	p.dataPageHdr.Statistics = getDummyStats(statsSize, false)
	p.dataPageHdr.NumValues = nrows
	p.WriteDataPageHeader(maxHeaderSize, 0, 0)
	pos, err := p.sink.Seek(0, io.SeekCurrent)
	p.NoError(err)
	p.GreaterOrEqual(maxHeaderSize, int(pos))
	p.LessOrEqual(statsSize, int(pos))
	p.GreaterOrEqual(16*1024*1024, int(pos))

	p.InitSerializedPageReader(nrows, compress.Codecs.Uncompressed)
	p.True(p.pageReader.Next())
	p.CheckDataPageHeader(p.dataPageHdr, p.pageReader.Page())
	p.NoError(p.pageReader.Close())
	p.alloc.AssertSize(p.T(), 0)
}

func (p *PageSerdeSuite) TestFailLargePageHeaders() {
	const (
		statsSize      = 256 * 1024 // 256KB
		nrows          = 1337       // dummy value
		maxHeaderSize  = 512 * 1024 // 512 KB
		smallerMaxSize = 128 * 1024 // 128KB
	)
	p.dataPageHdr.Statistics = getDummyStats(statsSize, false)
	p.WriteDataPageHeader(maxHeaderSize, 0, 0)
	pos, err := p.sink.Seek(0, io.SeekCurrent)
	p.NoError(err)
	p.GreaterOrEqual(maxHeaderSize, int(pos))

	p.LessOrEqual(smallerMaxSize, int(pos))
	p.InitSerializedPageReader(nrows, compress.Codecs.Uncompressed)
	p.pageReader.SetMaxPageHeaderSize(smallerMaxSize)
	p.NotPanics(func() { p.False(p.pageReader.Next()) })
	p.Error(p.pageReader.Err())
	p.NoError(p.pageReader.Close())
	p.alloc.AssertSize(p.T(), 0)
}

func (p *PageSerdeSuite) TestCompression() {
	codecs := []compress.Compression{
		compress.Codecs.Snappy,
		compress.Codecs.Brotli,
		compress.Codecs.Gzip,
		// compress.Codecs.Lz4, // not yet implemented
		compress.Codecs.Zstd,
	}

	const (
		nrows  = 32 // dummy value
		npages = 10
	)
	p.dataPageHdr.NumValues = nrows

	fauxData := make([][]byte, npages)
	for idx := range fauxData {
		// each page is larger
		fauxData[idx] = make([]byte, (idx+1)*64)
		rand.Read(fauxData[idx])
	}
	for _, c := range codecs {
		p.Run(c.String(), func() {
			codec, _ := compress.GetCodec(c)
			for _, data := range fauxData {
				maxCompressed := codec.CompressBound(int64(len(data)))
				buffer := make([]byte, maxCompressed)
				buffer = codec.Encode(buffer, data)
				p.WriteDataPageHeader(1024, int32(len(data)), int32(len(buffer)))
				_, err := p.sink.Write(buffer)
				p.NoError(err)
			}

			p.InitSerializedPageReader(nrows*npages, c)

			for _, data := range fauxData {
				p.True(p.pageReader.Next())
				page := p.pageReader.Page()
				p.IsType(&file.DataPageV1{}, page)
				p.Equal(data, page.Data())
			}
			p.pageReader.Close()
			p.alloc.AssertSize(p.T(), 0)
			p.ResetStream()
		})
	}
}

func TestWithEOFReader(t *testing.T) {
	root, _ := schema.NewGroupNode("schema", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt32Node("int_col", parquet.Repetitions.Required, -1),
	}, -1)
	props := parquet.NewWriterProperties(parquet.WithVersion(parquet.V2_LATEST))

	var buf bytes.Buffer
	wr := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
	require.NoError(t, wr.Close())

	r := bytes.NewReader(buf.Bytes())
	_, err := file.NewParquetReader(testReader{Reader: r})
	assert.NoError(t, err)
}

func TestInvalidHeaders(t *testing.T) {
	badHeader := []byte("PAR2")
	_, err := file.NewParquetReader(bytes.NewReader(badHeader))
	assert.Error(t, err)
}

func TestInvalidFooter(t *testing.T) {
	// file is smaller than FOOTER_SIZE
	badFile := []byte("PAR1PAR")
	_, err := file.NewParquetReader(bytes.NewReader(badFile))
	assert.Error(t, err)

	// Magic Number Incorrect
	badFile2 := []byte("PAR1PAR2")
	_, err = file.NewParquetReader(bytes.NewReader(badFile2))
	assert.Error(t, err)
}

func TestIncompleteMetadata(t *testing.T) {
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	magic := []byte("PAR1")

	sink.Write(magic)
	sink.Write(make([]byte, 10))
	const metadataLen = 24
	binary.Write(sink, binary.LittleEndian, uint32(metadataLen))
	sink.Write(magic)
	buf := sink.Finish()
	defer buf.Release()
	_, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	assert.Error(t, err)
}

func TestDeltaLengthByteArrayPackingWithNulls(t *testing.T) {
	// produce file with DeltaLengthByteArray Encoding with mostly null values but one actual value.
	root, _ := schema.NewGroupNode("schema", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewByteArrayNode("byte_array_col", parquet.Repetitions.Optional, -1),
	}, -1)
	props := parquet.NewWriterProperties(parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithEncoding(parquet.Encodings.DeltaLengthByteArray), parquet.WithDictionaryDefault(false))
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)

	writer := file.NewParquetWriter(sink, root, file.WithWriterProps(props))
	rgw := writer.AppendRowGroup()
	ccw, err := rgw.NextColumn()
	assert.NoError(t, err)
	const elements = 500
	data := make([]parquet.ByteArray, elements)
	data[0] = parquet.ByteArray{1, 2, 3, 4, 5, 6, 7, 8}

	defLvls := make([]int16, elements)
	repLvls := make([]int16, elements)
	defLvls[0] = 1

	_, err = ccw.(*file.ByteArrayColumnChunkWriter).WriteBatch(data, defLvls, repLvls)
	assert.NoError(t, err)
	assert.NoError(t, ccw.Close())
	assert.NoError(t, rgw.Close())
	assert.NoError(t, writer.Close())
	buf := sink.Finish()
	defer buf.Release()

	// read file back in
	reader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	assert.NoError(t, err)
	defer reader.Close()
	ccr, err := reader.RowGroup(0).Column(0)
	assert.NoError(t, err)
	const batchSize = 500

	for ccr.HasNext() {
		readData := make([]parquet.ByteArray, batchSize)
		readdevLvls := make([]int16, batchSize)
		readrepLvls := make([]int16, batchSize)
		cr := ccr.(*file.ByteArrayColumnChunkReader)

		total, read, err := cr.ReadBatch(batchSize, readData, readdevLvls, readrepLvls)
		assert.NoError(t, err)
		assert.Equal(t, int64(batchSize), total)
		assert.Equal(t, 1, read)
		assert.Equal(t, data[0], readData[0])
		assert.NotNil(t, readData[0])
	}
}

func TestRleBooleanEncodingFileRead(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	assert.DirExists(t, dir)

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	fileReader, err := file.OpenParquetFile(path.Join(dir, "rle_boolean_encoding.parquet"),
		false, file.WithReadProps(props))
	require.NoError(t, err)
	defer fileReader.Close()

	assert.Equal(t, 1, fileReader.NumRowGroups())
	rgr := fileReader.RowGroup(0)
	assert.EqualValues(t, 68, rgr.NumRows())

	rdr, err := rgr.Column(0)
	require.NoError(t, err)
	brdr := rdr.(*file.BooleanColumnChunkReader)

	values := make([]bool, 68)
	defLvls, repLvls := make([]int16, 68), make([]int16, 68)
	total, read, err := brdr.ReadBatch(68, values, defLvls, repLvls)
	require.NoError(t, err)

	assert.EqualValues(t, 68, total)
	md, err := rgr.MetaData().ColumnChunk(0)
	require.NoError(t, err)
	stats, err := md.Statistics()
	require.NoError(t, err)
	assert.EqualValues(t, total-stats.NullCount(), read)

	expected := []bool{
		true, false, true, true, false, false,
		true, true, true, false, false, true, true,
		false, true, true, false, false, true, true,
		false, true, true, false, false, true, true,
		true, false, false, false, false, true, true,
		false, true, true, false, false, true, true,
		true, false, false, true, true, false, false,
		true, true, true, false, true, true, false,
		true, true, false, false, true, true, true,
	}
	expectedNulls := []int{2, 15, 23, 38, 48, 60}

	expectedNullIdx := 0
	for i, v := range defLvls {
		if expectedNullIdx < len(expectedNulls) && i == expectedNulls[expectedNullIdx] {
			assert.Zero(t, v)
			expectedNullIdx++
		} else {
			assert.EqualValues(t, 1, v)
		}
	}

	assert.Equal(t, expected, values[:len(expected)])
}

type mockBadReader struct {
	cnt    int
	reader *os.File
}

func (m *mockBadReader) Seek(offset int64, whence int) (int64, error) {
	return m.reader.Seek(offset, whence)
}

func (m *mockBadReader) ReadAt(p []byte, off int64) (n int, err error) {
	if m.cnt == 0 {
		return 0, fmt.Errorf("mock error")
	}
	m.cnt--
	return m.reader.ReadAt(p, off)
}

func TestBadReader(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	require.DirExists(t, dir)

	filePath := path.Join(dir, "byte_stream_split_extended.gzip.parquet")
	f, err := os.Open(filePath)
	assert.NoError(t, err)
	defer f.Close()

	reader := &mockBadReader{
		cnt:    2,
		reader: f,
	}
	r, err := file.NewParquetReader(reader, file.WithReadProps(&parquet.ReaderProperties{
		BufferSize:            int64(1024),
		BufferedStreamEnabled: true,
	}))
	assert.NoError(t, err)

	fileReader, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	assert.NoError(t, err)

	columnReader, err := fileReader.GetColumn(context.Background(), 0)
	assert.NoError(t, err)

	_, err = columnReader.NextBatch(1)
	assert.ErrorContains(t, err, "mock error") // Expect an error to occur.
}

func TestByteStreamSplitEncodingFileRead(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	require.DirExists(t, dir)

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	fileReader, err := file.OpenParquetFile(path.Join(dir, "byte_stream_split_extended.gzip.parquet"),
		false, file.WithReadProps(props))
	require.NoError(t, err)
	defer fileReader.Close()

	nRows := 200
	nCols := 14
	require.Equal(t, 1, fileReader.NumRowGroups())
	rgr := fileReader.RowGroup(0)
	require.EqualValues(t, nRows, rgr.NumRows())
	require.EqualValues(t, nCols, rgr.NumColumns())

	// Helper to unpack values from column of a specific type
	getValues := func(rdr file.ColumnChunkReader, typ parquet.Type) any {
		var (
			vals  any
			total int64
			read  int
			err   error
		)

		switch typ {
		case parquet.Types.FixedLenByteArray:
			r, ok := rdr.(*file.FixedLenByteArrayColumnChunkReader)
			require.True(t, ok)

			values := make([]parquet.FixedLenByteArray, nRows)
			total, read, err = r.ReadBatch(int64(nRows), values, nil, nil)
			vals = values
		case parquet.Types.Float:
			r, ok := rdr.(*file.Float32ColumnChunkReader)
			require.True(t, ok)

			values := make([]float32, nRows)
			total, read, err = r.ReadBatch(int64(nRows), values, nil, nil)
			vals = values
		case parquet.Types.Double:
			r, ok := rdr.(*file.Float64ColumnChunkReader)
			require.True(t, ok)

			values := make([]float64, nRows)
			total, read, err = r.ReadBatch(int64(nRows), values, nil, nil)
			vals = values
		case parquet.Types.Int32:
			r, ok := rdr.(*file.Int32ColumnChunkReader)
			require.True(t, ok)

			values := make([]int32, nRows)
			total, read, err = r.ReadBatch(int64(nRows), values, nil, nil)
			vals = values
		case parquet.Types.Int64:
			r, ok := rdr.(*file.Int64ColumnChunkReader)
			require.True(t, ok)

			values := make([]int64, nRows)
			total, read, err = r.ReadBatch(int64(nRows), values, nil, nil)
			vals = values
		default:
			t.Fatalf("unrecognized parquet type: %s", typ)
		}

		require.NoError(t, err)
		require.EqualValues(t, nRows, total)
		require.EqualValues(t, nRows, read)

		return vals
	}

	// Test conformance against Parquet reference
	// Expected structure: https://github.com/apache/parquet-testing/blob/1bf4bd39df2135d132451c281754268f03dc1c0e/data/README.md?plain=1#L358
	for i, tc := range []struct {
		PhysicalType parquet.Type
		LogicalType  schema.LogicalType
	}{
		{
			PhysicalType: parquet.Types.FixedLenByteArray,
			LogicalType:  schema.Float16LogicalType{},
		},
		{
			PhysicalType: parquet.Types.Float,
			LogicalType:  schema.NoLogicalType{},
		},
		{
			PhysicalType: parquet.Types.Double,
			LogicalType:  schema.NoLogicalType{},
		},
		{
			PhysicalType: parquet.Types.Int32,
			LogicalType:  schema.NoLogicalType{},
		},
		{
			PhysicalType: parquet.Types.Int64,
			LogicalType:  schema.NoLogicalType{},
		},
		{
			PhysicalType: parquet.Types.FixedLenByteArray,
			LogicalType:  schema.NoLogicalType{},
		},
		{
			PhysicalType: parquet.Types.FixedLenByteArray,
			LogicalType:  schema.NewDecimalLogicalType(7, 3),
		},
	} {
		t.Run(fmt.Sprintf("(Physical:%s/Logical:%s)", tc.PhysicalType, tc.LogicalType), func(t *testing.T) {
			// Iterate through pairs of adjacent columns
			colIdx := 2 * i

			// Read Plain-encoded column
			rdrPlain, err := rgr.Column(colIdx)
			require.NoError(t, err)

			// Read ByteStreamSplit-encoded column
			rdrByteStreamSplit, err := rgr.Column(colIdx + 1)
			require.NoError(t, err)

			// Logical types match
			require.True(t, rdrPlain.Descriptor().LogicalType().Equals(tc.LogicalType))
			require.True(t, rdrByteStreamSplit.Descriptor().LogicalType().Equals(tc.LogicalType))

			// Decoded values match
			valuesPlain := getValues(rdrPlain, tc.PhysicalType)
			valuesByteStreamSplit := getValues(rdrByteStreamSplit, tc.PhysicalType)
			require.Equal(t, valuesPlain, valuesByteStreamSplit)
		})
	}
}

func TestDeltaBinaryPackedMultipleBatches(t *testing.T) {
	size := 10
	batchSize := size / 2 // write 2 batches

	// Define the schema for the test data
	fields := []arrow.Field{
		{Name: "int64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}
	schema := arrow.NewSchema(fields, nil)

	// Create a record batch with the test data
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()

	for i := 0; i < size; i++ {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	// Write the data to Parquet using the file writer
	props := parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(false),
		parquet.WithEncoding(parquet.Encodings.DeltaBinaryPacked))
	writerProps := pqarrow.DefaultWriterProps()

	var buf bytes.Buffer
	pw, err := pqarrow.NewFileWriter(schema, &buf, props, writerProps)
	require.NoError(t, err)
	require.NoError(t, pw.Write(rec))
	require.NoError(t, pw.Close())

	// Read the data back from the Parquet file
	reader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer reader.Close()

	pr, err := pqarrow.NewFileReader(reader, pqarrow.ArrowReadProperties{BatchSize: int64(batchSize)}, memory.DefaultAllocator)
	require.NoError(t, err)

	rr, err := pr.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)

	totalRows := 0
	for rr.Next() {
		rec := rr.RecordBatch()
		for i := 0; i < int(rec.NumRows()); i++ {
			col := rec.Column(0).(*array.Int64)

			val := col.Value(i)
			require.Equal(t, val, int64(totalRows+i))
		}
		totalRows += int(rec.NumRows())
	}

	require.Equalf(t, size, totalRows, "Expected %d rows, but got %d rows", size, totalRows)
}

// Test read file lz4_raw_compressed.parquet
// Contents documented at https://github.com/apache/parquet-testing/commit/ddd898958803cb89b7156c6350584d1cda0fe8de
func TestLZ4RawFileRead(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	require.DirExists(t, dir)

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	fileReader, err := file.OpenParquetFile(path.Join(dir, "lz4_raw_compressed.parquet"),
		false, file.WithReadProps(props))
	require.NoError(t, err)
	defer fileReader.Close()

	nRows := 4
	nCols := 3
	require.Equal(t, 1, fileReader.NumRowGroups())
	rgr := fileReader.RowGroup(0)
	require.EqualValues(t, nRows, rgr.NumRows())
	require.EqualValues(t, nCols, rgr.NumColumns())

	rdr, err := rgr.Column(0)
	require.NoError(t, err)

	rowsInt64, ok := rdr.(*file.Int64ColumnChunkReader)
	require.True(t, ok)

	valsInt64 := make([]int64, nRows)
	total, read, err := rowsInt64.ReadBatch(int64(nRows), valsInt64, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int64(nRows), total)
	require.Equal(t, nRows, read)

	expectedValsInt64 := []int64{
		1593604800,
		1593604800,
		1593604801,
		1593604801,
	}
	require.Equal(t, expectedValsInt64, valsInt64)

	rdr, err = rgr.Column(1)
	require.NoError(t, err)

	rowsByteArray, ok := rdr.(*file.ByteArrayColumnChunkReader)
	require.True(t, ok)

	valsByteArray := make([]parquet.ByteArray, nRows)
	total, read, err = rowsByteArray.ReadBatch(int64(nRows), valsByteArray, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int64(nRows), total)
	require.Equal(t, nRows, read)

	expectedValsByteArray := []parquet.ByteArray{
		[]byte("abc"),
		[]byte("def"),
		[]byte("abc"),
		[]byte("def"),
	}
	require.Equal(t, expectedValsByteArray, valsByteArray)

	rdr, err = rgr.Column(2)
	require.NoError(t, err)

	rowsFloat64, ok := rdr.(*file.Float64ColumnChunkReader)
	require.True(t, ok)

	valsFloat64 := make([]float64, nRows)
	total, read, err = rowsFloat64.ReadBatch(int64(nRows), valsFloat64, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int64(nRows), total)
	require.Equal(t, nRows, read)

	expectedValsFloat64 := []float64{
		42.0,
		7.7,
		42.125,
		7.7,
	}
	require.Equal(t, expectedValsFloat64, valsFloat64)
}

// Test read file lz4_raw_compressed_larger.parquet
// Contents documented at https://github.com/apache/parquet-testing/commit/ddd898958803cb89b7156c6350584d1cda0fe8de
func TestLZ4RawLargerFileRead(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	require.DirExists(t, dir)

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	fileReader, err := file.OpenParquetFile(path.Join(dir, "lz4_raw_compressed_larger.parquet"),
		false, file.WithReadProps(props))
	require.NoError(t, err)
	defer fileReader.Close()

	nRows := 10000
	nCols := 1
	require.Equal(t, 1, fileReader.NumRowGroups())
	rgr := fileReader.RowGroup(0)
	require.EqualValues(t, nRows, rgr.NumRows())
	require.EqualValues(t, nCols, rgr.NumColumns())

	rdr, err := rgr.Column(0)
	require.NoError(t, err)

	rows, ok := rdr.(*file.ByteArrayColumnChunkReader)
	require.True(t, ok)

	vals := make([]parquet.ByteArray, nRows)
	total, read, err := rows.ReadBatch(int64(nRows), vals, nil, nil)
	require.NoError(t, err)
	require.Equal(t, int64(nRows), total)
	require.Equal(t, nRows, read)

	expectedValsHead := []parquet.ByteArray{
		[]byte("c7ce6bef-d5b0-4863-b199-8ea8c7fb117b"),
		[]byte("e8fb9197-cb9f-4118-b67f-fbfa65f61843"),
		[]byte("885136e1-0aa1-4fdb-8847-63d87b07c205"),
		[]byte("ce7b2019-8ebe-4906-a74d-0afa2409e5df"),
		[]byte("a9ee2527-821b-4b71-a926-03f73c3fc8b7"),
	}
	require.Equal(t, expectedValsHead, vals[:len(expectedValsHead)])
}

func TestDeltaByteArray(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	require.DirExists(t, dir)

	expected, err := os.ReadFile(path.Join(dir, "delta_byte_array_expect.csv"))
	require.NoError(t, err)
	csvReader := csv.NewReader(bytes.NewReader(expected))

	records, err := csvReader.ReadAll()
	require.NoError(t, err)

	records = records[1:] // skip header

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	fileReader, err := file.OpenParquetFile(path.Join(dir, "delta_byte_array.parquet"),
		false, file.WithReadProps(props))
	require.NoError(t, err)
	defer fileReader.Close()

	nrows := fileReader.MetaData().NumRows
	assert.Equal(t, nrows, int64(len(records)), "expected %d rows, got %d", len(records), nrows)

	arrowReader, err := pqarrow.NewFileReader(
		fileReader,
		pqarrow.ArrowReadProperties{BatchSize: 1024},
		memory.DefaultAllocator,
	)
	require.NoError(t, err)

	rr, err := arrowReader.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)
	defer rr.Release()

	for rr.Next() {
		rec := rr.RecordBatch()
		for i := range int(rec.NumCols()) {
			vals := rec.Column(i)
			for j := range vals.Len() {
				if vals.IsNull(j) {
					require.Equal(t, records[j][i], "")
					continue
				}
				require.Equal(t, records[j][i], vals.ValueStr(j))
			}
		}
	}
}

func TestListColumns(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	require.DirExists(t, dir)

	records := [][]string{
		{"[1,2,3]", "[\"abc\",\"efg\",\"hij\"]"},
		{"[null,1]", ""},
		{"[4]", "[\"efg\",null,\"hij\",\"xyz\"]"},
	}

	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	fileReader, err := file.OpenParquetFile(path.Join(dir, "list_columns.parquet"),
		false, file.WithReadProps(props))
	require.NoError(t, err)
	defer fileReader.Close()

	nrows := fileReader.MetaData().NumRows
	assert.Equal(t, nrows, int64(len(records)), "expected %d rows, got %d", len(records), nrows)

	arrowReader, err := pqarrow.NewFileReader(
		fileReader,
		pqarrow.ArrowReadProperties{BatchSize: 1024},
		memory.DefaultAllocator,
	)
	require.NoError(t, err)

	rr, err := arrowReader.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)
	defer rr.Release()

	for rr.Next() {
		rec := rr.RecordBatch()
		for i := range int(rec.NumCols()) {
			vals := rec.Column(i)
			for j := range vals.Len() {
				if vals.IsNull(j) {
					require.Equal(t, records[j][i], "")
					continue
				}
				require.Equal(t, records[j][i], vals.ValueStr(j))
			}
		}
	}
}

// alpConformanceFile contains matching ALP and PLAIN columns published by
// apache/parquet-testing. Its ALP columns use vectors of 32, 1024, and 4096
// values, so decoding cannot assume the writer's default vector size.
//
// The fixture independently covers NaN payloads, infinities, negative zero,
// subnormals, nulls, constant and all-exception vectors, and full-width frames.
// See parquet-testing/data/README.md.
const alpConformanceFile = "alp_extended.zstd.parquet"

// floatBitsValue keeps NaN payloads and distinguishes negative zero from zero.
type floatBitsValue struct {
	null bool
	bits uint64
}

func TestReadALPConformanceFile(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../parquet-testing/data")
	}
	require.DirExists(t, dir)

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	props := parquet.NewReaderProperties(mem)
	rdr, err := file.OpenParquetFile(path.Join(dir, alpConformanceFile), false,
		file.WithReadProps(props))
	require.NoError(t, err)
	defer rdr.Close()

	const numRows = 9032
	require.EqualValues(t, numRows, rdr.MetaData().GetNumRows())

	for _, tc := range []struct {
		alp, plain string
	}{
		{"float_alp_1024", "float_plain"},
		{"float_alp_4096", "float_plain"},
		{"float_alp_32", "float_plain"},
		{"double_alp_1024", "double_plain"},
		{"double_alp_4096", "double_plain"},
		{"double_alp_32", "double_plain"},
	} {
		t.Run(tc.alp, func(t *testing.T) {
			alpCol := alpColumnIndex(t, rdr, tc.alp)

			// A decoder that fell back to another encoding would satisfy the
			// comparison below, so check that the pages really are ALP.
			for rg := range rdr.NumRowGroups() {
				chunk, err := rdr.RowGroup(rg).MetaData().ColumnChunk(alpCol)
				require.NoError(t, err)
				assertALPDataPageEncoding(t, chunk)
			}

			want := readFloatColumn(t, rdr, alpColumnIndex(t, rdr, tc.plain))
			got := readFloatColumn(t, rdr, alpCol)
			require.Len(t, want, numRows)
			require.Len(t, got, numRows)

			for i := range want {
				if want[i] != got[i] {
					t.Fatalf("row %d: got %s, want %s", i, got[i], want[i])
				}
			}
		})
	}
}

func (v floatBitsValue) String() string {
	if v.null {
		return "null"
	}
	return fmt.Sprintf("%#016x", v.bits)
}

// alpColumnIndex returns the index of the named leaf column.
func alpColumnIndex(t *testing.T, rdr *file.Reader, name string) int {
	t.Helper()

	schema := rdr.MetaData().Schema
	for c := range schema.NumColumns() {
		if schema.Column(c).Name() == name {
			return c
		}
	}
	t.Fatalf("no column named %s", name)
	return -1
}

// readFloatColumn reads one column of every row group, one entry per row. Float
// bit patterns are widened to 64 bits so that both physical types compare the
// same way.
func readFloatColumn(t *testing.T, rdr *file.Reader, col int) []floatBitsValue {
	t.Helper()

	maxDef := rdr.MetaData().Schema.Column(col).MaxDefinitionLevel()
	var values []floatBitsValue
	for rg := range rdr.NumRowGroups() {
		cr, err := rdr.RowGroup(rg).Column(col)
		require.NoError(t, err)
		defer cr.Close()

		switch r := cr.(type) {
		case *file.Float32ColumnChunkReader:
			values = appendFloatValues(t, values, maxDef, r.ReadBatch,
				func(v float32) uint64 { return uint64(math.Float32bits(v)) })
		case *file.Float64ColumnChunkReader:
			values = appendFloatValues(t, values, maxDef, r.ReadBatch, math.Float64bits)
		default:
			t.Fatalf("column %d: unexpected reader %T", col, cr)
		}
	}
	return values
}

// appendFloatValues drains one column chunk, which ReadBatch may return one page
// at a time. Nulls take a definition level but not a value, so the two advance
// independently.
func appendFloatValues[T float32 | float64](t *testing.T, values []floatBitsValue, maxDef int16,
	readBatch func(int64, []T, []int16, []int16) (int64, int, error),
	bits func(T) uint64) []floatBitsValue {
	t.Helper()

	const batchSize = 1024
	batch := make([]T, batchSize)
	defLvls := make([]int16, batchSize)
	for {
		total, valuesRead, err := readBatch(batchSize, batch, defLvls, nil)
		require.NoError(t, err)
		if total == 0 {
			return values
		}

		taken := 0
		for i := range int(total) {
			if defLvls[i] < maxDef {
				values = append(values, floatBitsValue{null: true})
				continue
			}
			values = append(values, floatBitsValue{bits: bits(batch[taken])})
			taken++
		}
		require.Equal(t, valuesRead, taken, "read %d values for %d non-null levels", valuesRead, taken)
	}
}

func TestEncryptedFileCipherAndAAD(t *testing.T) {
	const footerKey = "0123456789012345"
	values := []int32{3, 7, 11}
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{schema.NewInt32Node("value", parquet.Repetitions.Required, -1)}, -1)
	require.NoError(t, err)
	for _, cipher := range []struct {
		name      string
		algorithm parquet.Cipher
	}{
		{"GCM", parquet.AesGcm}, {"CTR", parquet.AesCtr},
	} {
		for _, footer := range []struct {
			name        string
			plaintext   bool
			aad         string
			externalAAD bool
		}{
			{"encrypted", false, "", false},
			{"plaintext", true, "", false},
			{"plaintext_stored_aad", true, "test-file", false},
			{"plaintext_external_aad", true, "test-file", true},
		} {
			t.Run(fmt.Sprintf("%s/%s", cipher.name, footer.name), func(t *testing.T) {
				opts := []parquet.EncryptOption{parquet.WithAlg(cipher.algorithm), parquet.WithFooterKeyMetadata("footer-key")}
				if footer.plaintext {
					opts = append(opts, parquet.WithPlaintextFooter())
				}
				if footer.aad != "" {
					opts = append(opts, parquet.WithAadPrefix(footer.aad))
				}
				if footer.externalAAD {
					opts = append(opts, parquet.DisableAadPrefixStorage())
				}
				encryption := parquet.NewFileEncryptionProperties(footerKey, opts...)
				props := parquet.NewWriterProperties(parquet.WithEncryptionProperties(encryption), parquet.WithDictionaryDefault(false))
				var buf bytes.Buffer
				writer, err := file.NewParquetWriterWithError(&buf, sc, file.WithWriterProps(props))
				require.NoError(t, err)
				group, err := writer.AppendRowGroupChecked()
				require.NoError(t, err)
				column, err := group.NextColumn()
				require.NoError(t, err)
				n, err := column.(*file.Int32ColumnChunkWriter).WriteBatch(values, nil, nil)
				require.NoError(t, err)
				require.EqualValues(t, len(values), n)
				require.NoError(t, group.Close())
				require.NoError(t, writer.Close())

				if footer.plaintext {
					// Inspect the serialized footer, including the AAD storage policy.
					data := buf.Bytes()
					footerLength := int(binary.LittleEndian.Uint32(data[len(data)-8:]))
					meta, err := metadata.NewFileMetaData(data[len(data)-8-footerLength:len(data)-8], nil)
					require.NoError(t, err)
					assert.Equal(t, encryption.Algorithm(), meta.EncryptionAlgorithm())
					assert.Equal(t, []byte("footer-key"), meta.GetFooterSigningKeyMetadata())
				}

				alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
				defer alloc.AssertSize(t, 0)

				readerProps := func() *parquet.ReaderProperties {
					decryption := []parquet.FileDecryptionOption{parquet.WithFooterKey(footerKey)}
					if footer.externalAAD {
						decryption = append(decryption, parquet.WithDecryptAadPrefix(footer.aad))
					}
					p := parquet.NewReaderProperties(alloc)
					p.FileDecryptProps = parquet.NewFileDecryptionProperties(decryption...)
					return p
				}
				reader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(readerProps()))
				require.NoError(t, err)
				defer reader.Close()
				require.EqualValues(t, len(values), reader.NumRows())
				readColumn, err := reader.RowGroup(0).Column(0)
				require.NoError(t, err)
				defer readColumn.Close()
				actual := make([]int32, len(values))
				total, count, err := readColumn.(*file.Int32ColumnChunkReader).ReadBatch(int64(len(values)), actual, nil, nil)
				require.NoError(t, err)
				require.NoError(t, readColumn.Err())
				require.EqualValues(t, len(values), total)
				require.Equal(t, len(values), count)
				assert.Equal(t, values, actual)
				assert.False(t, readColumn.HasNext())
				require.NoError(t, readColumn.Err())

				if cipher.algorithm == parquet.AesCtr && footer.plaintext && footer.aad == "" {
					// CTR data pages still use a GCM signature for a plaintext footer.
					corrupted := bytes.Clone(buf.Bytes())
					corrupted[len(corrupted)-9] ^= 1
					_, err := file.NewParquetReader(bytes.NewReader(corrupted), file.WithReadProps(readerProps()))
					require.ErrorContains(t, err, "signature verification failed")
				}
			})
		}
	}
}

func TestEncryptedFileReaderOmittedSupplyAadPrefix(t *testing.T) {
	const footerKey = "0123456789abcdef"
	values := []int32{1, 2, 3, 4}
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{schema.NewInt32Node("value", parquet.Repetitions.Required, -1)}, -1)
	require.NoError(t, err)

	writeParquet := func(t *testing.T, opts ...parquet.WriterProperty) []byte {
		t.Helper()
		var buf bytes.Buffer
		w, err := file.NewParquetWriterWithError(&buf, sc, file.WithWriterProps(parquet.NewWriterProperties(opts...)))
		require.NoError(t, err)
		rg, err := w.AppendRowGroupChecked()
		require.NoError(t, err)
		col, err := rg.NextColumn()
		require.NoError(t, err)
		_, err = col.(*file.Int32ColumnChunkWriter).WriteBatch(values, nil, nil)
		require.NoError(t, err)
		require.NoError(t, rg.Close())
		require.NoError(t, w.Close())
		return buf.Bytes()
	}

	rewriteFooter := func(raw []byte, fn func([]byte) []byte) []byte {
		n := int(binary.LittleEndian.Uint32(raw[len(raw)-8 : len(raw)-4]))
		start := len(raw) - 8 - n
		nf := fn(raw[start : len(raw)-8])
		out := append(bytes.Clone(raw[:start]), nf...)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(nf)))
		return append(out, raw[len(raw)-4:]...)
	}

	readProps := func() *parquet.ReaderProperties {
		p := parquet.NewReaderProperties(memory.DefaultAllocator)
		p.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(footerKey))
		return p
	}

	var gcmRaw []byte
	for _, tc := range []struct {
		name string
		alg  parquet.Cipher
	}{{"GCM", parquet.AesGcm}, {"CTR", parquet.AesCtr}} {
		t.Run(tc.name, func(t *testing.T) {
			raw := writeParquet(t, parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(footerKey, parquet.WithAlg(tc.alg))))
			if tc.alg == parquet.AesGcm {
				gcmRaw = raw
			}
			rewritten := rewriteFooter(raw, func(footer []byte) []byte {
				cm := format.NewFileCryptoMetaData()
				remain, err := thrift.DeserializeThrift(cm, footer)
				require.NoError(t, err)
				if cm.EncryptionAlgorithm.IsSetAES_GCM_V1() {
					cm.EncryptionAlgorithm.AES_GCM_V1.SupplyAadPrefix = nil
				} else if cm.EncryptionAlgorithm.IsSetAES_GCM_CTR_V1() {
					cm.EncryptionAlgorithm.AES_GCM_CTR_V1.SupplyAadPrefix = nil
				}
				var buf bytes.Buffer
				_, err = thrift.NewThriftSerializer().Serialize(cm, &buf, nil)
				require.NoError(t, err)
				return append(buf.Bytes(), footer[len(footer)-int(remain):]...)
			})

			rdr, err := file.NewParquetReader(bytes.NewReader(rewritten), file.WithReadProps(readProps()))
			require.NoError(t, err)
			defer rdr.Close()
			col, err := rdr.RowGroup(0).Column(0)
			require.NoError(t, err)
			defer col.Close()
			got := make([]int32, len(values))
			_, count, err := col.(*file.Int32ColumnChunkReader).ReadBatch(int64(len(values)), got, nil, nil)
			require.NoError(t, err)
			require.Equal(t, len(values), count)
			assert.Equal(t, values, got)
		})
	}

	t.Run("encrypted footer unknown algorithm", func(t *testing.T) {
		// Minimal PARE file whose FileCryptoMetaData has unknown EncryptionAlgorithm field 3.
		raw := []byte{'P', 'A', 'R', 'E', 0x1c, 0x3c, 0x00, 0x00, 0x00, 5, 0, 0, 0, 'P', 'A', 'R', 'E'}
		_, err := file.NewParquetReader(bytes.NewReader(raw), file.WithReadProps(readProps()))
		require.ErrorContains(t, err, "unsupported or missing encryption algorithm")
	})

	t.Run("plaintext footer unknown algorithm", func(t *testing.T) {
		rewritten := rewriteFooter(writeParquet(t), func(footer []byte) []byte {
			// Replace FileMetaData STOP with field 8 (encryption_algorithm) = { field 3: {} }.
			return append(bytes.Clone(footer[:len(footer)-1]), 0x0c, 0x10, 0x3c, 0x00, 0x00, 0x00)
		})
		_, err := file.NewParquetReader(bytes.NewReader(rewritten), file.WithReadProps(readProps()))
		require.ErrorContains(t, err, "unsupported or missing encryption algorithm")

		rdr, err := file.NewParquetReader(bytes.NewReader(rewritten))
		require.NoError(t, err)
		require.NoError(t, rdr.Close())
	})

	t.Run("empty column crypto metadata", func(t *testing.T) {
		rdr, err := file.NewParquetReader(bytes.NewReader(gcmRaw), file.WithReadProps(readProps()))
		require.NoError(t, err)
		defer rdr.Close()
		rdr.MetaData().RowGroups[0].Columns[0].CryptoMetadata = &format.ColumnCryptoMetaData{}
		col, err := rdr.RowGroup(0).Column(0)
		require.ErrorContains(t, err, "neither footer key nor column key")
		assert.Nil(t, col)
	})
}

func TestParallelEncryptedFileRead(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	arrowSchema := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int64},
		{Name: "b", Type: arrow.PrimitiveTypes.Int64},
		{Name: "c", Type: arrow.PrimitiveTypes.Int64},
		{Name: "d", Type: arrow.PrimitiveTypes.Int64},
	}, nil)

	const nRows = 4096
	rb := array.NewRecordBuilder(mem, arrowSchema)
	for i := range nRows {
		for col := range 4 {
			rb.Field(col).(*array.Int64Builder).Append(int64(i*10 + col))
		}
	}
	rec := rb.NewRecordBatch()
	rb.Release()
	defer rec.Release()

	footerKey := "0123456789012345"
	colKey1 := "1234567890123450"
	colKey2 := "1234567890123451"

	cases := []struct {
		name      string
		alg       parquet.Cipher
		perColumn bool
	}{
		{name: "uniform GCM", alg: parquet.AesGcm},
		{name: "uniform CTR", alg: parquet.AesCtr},
		{name: "per-column GCM", alg: parquet.AesGcm, perColumn: true},
		{name: "per-column CTR", alg: parquet.AesCtr, perColumn: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encOpts := []parquet.EncryptOption{parquet.WithAlg(tc.alg)}
			if tc.perColumn {
				encOpts = append(encOpts, parquet.WithEncryptedColumns(parquet.ColumnPathToEncryptionPropsMap{
					"a": parquet.NewColumnEncryptionProperties("a", parquet.WithKey(colKey1)),
					"b": parquet.NewColumnEncryptionProperties("b", parquet.WithKey(colKey2)),
					"c": parquet.NewColumnEncryptionProperties("c", parquet.WithKey(colKey1)),
					"d": parquet.NewColumnEncryptionProperties("d", parquet.WithKey(colKey2)),
				}))
			}

			var buf bytes.Buffer
			wProps := parquet.NewWriterProperties(
				parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(footerKey, encOpts...)),
				parquet.WithDataPageSize(512),
				parquet.WithMaxRowGroupLength(1024),
			)
			fw, err := pqarrow.NewFileWriter(arrowSchema, &buf, wProps, pqarrow.DefaultWriterProps())
			require.NoError(t, err)
			require.NoError(t, fw.Write(rec))
			require.NoError(t, fw.Close())

			newReadProps := func() *parquet.ReaderProperties {
				decOpts := []parquet.FileDecryptionOption{parquet.WithFooterKey(footerKey)}
				if tc.perColumn {
					decOpts = append(decOpts, parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{
						"a": parquet.NewColumnDecryptionProperties("a", parquet.WithDecryptKey(colKey1)),
						"b": parquet.NewColumnDecryptionProperties("b", parquet.WithDecryptKey(colKey2)),
						"c": parquet.NewColumnDecryptionProperties("c", parquet.WithDecryptKey(colKey1)),
						"d": parquet.NewColumnDecryptionProperties("d", parquet.WithDecryptKey(colKey2)),
					}))
				}
				rp := parquet.NewReaderProperties(mem)
				rp.FileDecryptProps = parquet.NewFileDecryptionProperties(decOpts...)
				return rp
			}

			// Parallel ReadTable across columns.
			pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(newReadProps()))
			require.NoError(t, err)
			fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{Parallel: true}, mem)
			require.NoError(t, err)
			tbl, err := fr.ReadTable(context.Background())
			require.NoError(t, err)
			require.Equal(t, int64(nRows), tbl.NumRows())
			require.Equal(t, int64(4), tbl.NumCols())
			tbl.Release()
			require.NoError(t, pf.Close())

			// Concurrent low-level reads across all row groups and columns.
			pf2, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(newReadProps()))
			require.NoError(t, err)
			var wg sync.WaitGroup
			errCh := make(chan error, pf2.NumRowGroups()*4)
			for rg := range pf2.NumRowGroups() {
				for col := range 4 {
					wg.Add(1)
					go func(rg, col int) {
						defer wg.Done()
						cr, err := pf2.RowGroup(rg).Column(col)
						if err != nil {
							errCh <- err
							return
						}
						defer cr.Close()
						ir := cr.(*file.Int64ColumnChunkReader)
						vals := make([]int64, 256)
						rowOffset := rg * 1024
						for ir.HasNext() {
							_, n, err := ir.ReadBatch(int64(len(vals)), vals, nil, nil)
							if err != nil {
								errCh <- err
								return
							}
							for i := range n {
								want := int64((rowOffset+i)*10 + col)
								if vals[i] != want {
									errCh <- fmt.Errorf("rg %d col %d row %d: got %d want %d", rg, col, rowOffset+i, vals[i], want)
									return
								}
							}
							rowOffset += n
						}
					}(rg, col)
				}
			}
			wg.Wait()
			close(errCh)
			require.NoError(t, pf2.Close())
			for err := range errCh {
				require.NoError(t, err)
			}
		})
	}
}
