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
	"errors"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	arrutils "github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/testutils"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

const (
	SmallSize = 100
	// larger to test some corner cases, only in some specific cases
	LargeSize = 100000
	// very large to test dictionary fallback
	VeryLargeSize = 400000
	// dictionary page size for testing fallback
	DictionaryPageSize = 1024 * 1024
)

type mockpagewriter struct {
	mock.Mock
}

func (m *mockpagewriter) Close(hasDict, fallBack bool) error {
	return m.Called(hasDict, fallBack).Error(0)
}
func (m *mockpagewriter) WriteDataPage(page file.DataPage) (int64, error) {
	args := m.Called(page)
	return int64(args.Int(0)), args.Error(1)
}
func (m *mockpagewriter) WriteDictionaryPage(page *file.DictionaryPage) (int64, error) {
	args := m.Called(page)
	return int64(args.Int(0)), args.Error(1)
}
func (m *mockpagewriter) HasCompressor() bool {
	return m.Called().Bool(0)
}
func (m *mockpagewriter) Compress(buf *bytes.Buffer, src []byte) []byte {
	return m.Called(buf, src).Get(0).([]byte)
}
func (m *mockpagewriter) Reset(sink utils.WriterTell, codec compress.Compression, compressionLevel int, metadata *metadata.ColumnChunkMetaDataBuilder, rgOrdinal, columnOrdinal int16, metaEncryptor, dataEncryptor encryption.Encryptor) error {
	return m.Called().Error(0)
}
func (m *mockpagewriter) SetIndexBuilders(colidx metadata.ColumnIndexBuilder, offsetidx *metadata.OffsetIndexBuilder) {
	m.Called(colidx, offsetidx)
}

func TestColumnChunkBoundsObserverStandalone(t *testing.T) {
	sc := schema.NewSchema(newSingleColumnSchema(t))
	for _, tc := range []struct {
		name  string
		typed bool
	}{
		{"generic constructor", false},
		{"typed constructor", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			props := parquet.NewWriterProperties(
				parquet.WithDictionaryDefault(false),
				parquet.WithColumnChunkBoundsObserver(func(bounds parquet.ColumnChunkBounds) {
					calls++
					require.Equal(t, -1, bounds.RowGroup)
					require.Equal(t, -1, bounds.Column)
				}),
			)
			meta := metadata.NewColumnChunkMetaDataBuilder(props, sc.Column(0))
			pager, err := file.NewPageWriter(&utils.TellWrapper{Writer: new(bytes.Buffer)}, compress.Codecs.Uncompressed,
				compress.DefaultCompressionLevel, meta, 0, 0, props.Allocator(), false, nil, nil)
			require.NoError(t, err)

			var w *file.Int32ColumnChunkWriter
			if tc.typed {
				w = file.NewInt32ColumnChunkWriter(meta, pager, false, parquet.Encodings.Plain, props)
			} else {
				w = file.NewColumnChunkWriter(meta, pager, props).(*file.Int32ColumnChunkWriter)
			}
			_, err = w.WriteBatch([]int32{1}, nil, nil)
			require.NoError(t, err)
			require.NoError(t, w.Close())
			require.Equal(t, 1, calls)
		})
	}
}

func TestWriteDataPageV1NumValues(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.ListOf(
			schema.Must(schema.NewPrimitiveNode("column", parquet.Repetitions.Optional, parquet.Types.Int32, -1, -1)),
			parquet.Repetitions.Optional, -1)),
	}, -1)))
	descr := sc.Column(0)
	props := parquet.NewWriterProperties(
		parquet.WithStats(true),
		parquet.WithVersion(parquet.V1_0),
		parquet.WithDataPageVersion(parquet.DataPageV1),
		parquet.WithDictionaryDefault(false))

	metadata := metadata.NewColumnChunkMetaDataBuilder(props, descr)
	pager := new(mockpagewriter)
	defer pager.AssertExpectations(t)
	pager.On("HasCompressor").Return(false)
	wr := file.NewColumnChunkWriter(metadata, pager, props).(*file.Int32ColumnChunkWriter)

	// write a list "[[0, 1], null, [2, null, 3]]"
	// should be 6 values, 2 nulls and 3 rows
	wr.WriteBatch([]int32{0, 1, 2, 3},
		[]int16{3, 3, 0, 3, 2, 3},
		[]int16{0, 1, 0, 0, 1, 1})

	pager.On("WriteDataPage", mock.MatchedBy(func(page file.DataPage) bool {
		pagev1, ok := page.(*file.DataPageV1)
		if !ok {
			return false
		}

		encodedStats := pagev1.Statistics()
		// only match if the page being written has 2 nulls, 6 values and 3 rows
		return pagev1.NumValues() == 6 &&
			encodedStats.HasNullCount &&
			encodedStats.NullCount == 2
	})).Return(10, nil)

	wr.FlushBufferedDataPages()
	assert.EqualValues(t, 3, wr.RowsWritten())
}

func TestWriteDataPageV2NumRows(t *testing.T) {
	// test issue from PARQUET-2066
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.ListOf(
			schema.Must(schema.NewPrimitiveNode("column", parquet.Repetitions.Optional, parquet.Types.Int32, -1, -1)),
			parquet.Repetitions.Optional, -1)),
	}, -1)))
	descr := sc.Column(0)
	props := parquet.NewWriterProperties(
		parquet.WithStats(true),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false))

	metadata := metadata.NewColumnChunkMetaDataBuilder(props, descr)
	pager := new(mockpagewriter)
	defer pager.AssertExpectations(t)
	pager.On("HasCompressor").Return(false)
	wr := file.NewColumnChunkWriter(metadata, pager, props).(*file.Int32ColumnChunkWriter)

	// write a list "[[0, 1], null, [2, null, 3]]"
	// should be 6 values, 2 nulls and 3 rows
	wr.WriteBatch([]int32{0, 1, 2, 3},
		[]int16{3, 3, 0, 3, 2, 3},
		[]int16{0, 1, 0, 0, 1, 1})

	pager.On("WriteDataPage", mock.MatchedBy(func(page file.DataPage) bool {
		pagev2, ok := page.(*file.DataPageV2)
		if !ok {
			return false
		}

		encodedStats := pagev2.Statistics()
		// only match if the page being written has 2 nulls, 6 values and 3 rows
		return !pagev2.IsCompressed() &&
			pagev2.NumNulls() == 2 && encodedStats.NullCount == 2 &&
			pagev2.NumValues() == 6 &&
			pagev2.NumRows() == 3
	})).Return(10, nil)

	wr.FlushBufferedDataPages()
	assert.EqualValues(t, 3, wr.RowsWritten())
}

func TestDataPageV2NumNulls(t *testing.T) {
	optionalInt := schema.NewInt32Node("v", parquet.Repetitions.Optional, -1)

	tests := []struct {
		name  string
		node  schema.Node
		props []parquet.WriterProperty
		write func(file.ColumnChunkWriter) error
		nulls []int32
	}{
		// levels: a null list, an empty list, then [1, null, 2]
		{"list spaced statistics off",
			schema.Must(schema.ListOf(optionalInt, parquet.Repetitions.Optional, -1)),
			[]parquet.WriterProperty{parquet.WithStats(false)},
			func(cw file.ColumnChunkWriter) error {
				_, err := cw.(*file.Int32ColumnChunkWriter).WriteBatchSpacedWithError([]int32{1, 0, 2},
					[]int16{0, 1, 3, 2, 3}, []int16{0, 0, 0, 1, 1}, []byte{0b101}, 0)
				return err
			}, []int32{3}},
		// statistics are on, but a column with an unknown sort order has none
		{"interval statistics on",
			schema.MustPrimitive(schema.NewPrimitiveNodeLogical("v", parquet.Repetitions.Optional,
				schema.IntervalLogicalType{}, parquet.Types.FixedLenByteArray, 12, -1)),
			nil,
			func(cw file.ColumnChunkWriter) error {
				_, err := cw.(*file.FixedLenByteArrayColumnChunkWriter).WriteBatch(
					[]parquet.FixedLenByteArray{make([]byte, 12)}, []int16{0, 1}, nil)
				return err
			}, []int32{1}},
		{"optional statistics off two pages", optionalInt,
			[]parquet.WriterProperty{parquet.WithStats(false), parquet.WithBatchSize(3), parquet.WithDataPageSize(1)},
			func(cw file.ColumnChunkWriter) error {
				_, err := cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1, 2, 3}, []int16{1, 0, 0, 1, 0, 1}, nil)
				return err
			}, []int32{2, 1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{tt.node}, -1))
			props := parquet.NewWriterProperties(append([]parquet.WriterProperty{
				parquet.WithAllocator(mem),
				parquet.WithDataPageVersion(parquet.DataPageV2),
				parquet.WithDictionaryDefault(false),
			}, tt.props...)...)

			var buf bytes.Buffer
			w := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
			rgw := w.AppendRowGroup()
			cw, err := rgw.NextColumn()
			require.NoError(t, err)
			require.NoError(t, tt.write(cw))
			require.NoError(t, cw.Close())
			require.NoError(t, rgw.Close())
			require.NoError(t, w.Close())

			rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
				file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer rdr.Close()
			pages, err := rdr.RowGroup(0).GetColumnPageReader(0)
			require.NoError(t, err)
			defer pages.Close()

			var nulls []int32
			for pages.Next() {
				page, ok := pages.Page().(*file.DataPageV2)
				require.True(t, ok)
				nulls = append(nulls, page.NumNulls())
			}
			require.NoError(t, pages.Err())
			assert.Equal(t, tt.nulls, nulls)
		})
	}
}

func TestWriteDictIndicesRejectsBeforeWritingLevels(t *testing.T) {
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt32Node("v", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	props := parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(true),
		parquet.WithStats(false),
	)
	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
	rgw := w.AppendRowGroup()
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	writer := cw.(*file.Int32ColumnChunkWriter)

	dictionary := array.NewInt32Builder(memory.DefaultAllocator)
	dictionary.AppendValues([]int32{10, 20}, nil)
	dictValues := dictionary.NewArray()
	dictionary.Release()
	defer dictValues.Release()
	indices := array.NewInt8Builder(memory.DefaultAllocator)
	indices.Append(2)
	invalidIndices := indices.NewArray()
	indices.Release()
	defer invalidIndices.Release()

	dictEncoder := cw.CurrentEncoder().(encoding.DictEncoder)
	require.NoError(t, dictEncoder.PutDictionary(dictValues))
	require.ErrorIs(t, writer.WriteDictIndices(invalidIndices, nil, nil), arrow.ErrInvalid)
	assert.Equal(t, 0, writer.RowsWritten())

	validBuilder := array.NewInt8Builder(memory.DefaultAllocator)
	validBuilder.Append(0)
	validIndices := validBuilder.NewArray()
	validBuilder.Release()
	defer validIndices.Release()
	require.NoError(t, writer.WriteDictIndices(validIndices, nil, nil))
	assert.Equal(t, 1, writer.RowsWritten())

	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())
}

func TestDataPageV2RowBoundaries(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.ListOf(
			schema.Must(schema.NewPrimitiveNode("column", parquet.Repetitions.Optional, parquet.Types.Int32, -1, -1)),
			parquet.Repetitions.Optional, -1)),
	}, -1)))
	descr := sc.Column(0)
	props := parquet.NewWriterProperties(
		parquet.WithBatchSize(128),
		parquet.WithDataPageSize(1024),
		parquet.WithVersion(parquet.V2_LATEST),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithDictionaryDefault(false))

	metadata := metadata.NewColumnChunkMetaDataBuilder(props, descr)
	pager := new(mockpagewriter)
	defer pager.AssertExpectations(t)
	pager.On("HasCompressor").Return(false)
	wr := file.NewColumnChunkWriter(metadata, pager, props).(*file.Int32ColumnChunkWriter)

	pager.On("WriteDataPage", mock.MatchedBy(func(page file.DataPage) bool {
		pagev2, ok := page.(*file.DataPageV2)
		if !ok {
			return false
		}

		// only match if the page being written has 2 nulls, 6 values and 3 rows
		return !pagev2.IsCompressed() &&
			pagev2.NumNulls() == 0 &&
			pagev2.NumValues() == 378 &&
			pagev2.NumRows() == 126
	})).Return(10, nil)

	// create rows of lists of 3 values each
	values := make([]int32, 1024)
	defLevels := make([]int16, 1024)
	repLevels := make([]int16, 1024)
	for i := range values {
		values[i] = int32(i)
		defLevels[i] = 3

		switch i % 3 {
		case 0:
			repLevels[i] = 0
		case 1, 2:
			repLevels[i] = 1
		}
	}

	wr.WriteBatch(values, defLevels, repLevels)
}

func TestDataPageV1OffsetIndexRowBoundaries(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.ListOf(
			schema.Must(schema.NewPrimitiveNode("column", parquet.Repetitions.Optional, parquet.Types.Int32, -1, -1)),
			parquet.Repetitions.Optional, -1)),
	}, -1)))
	descr := sc.Column(0)
	props := parquet.NewWriterProperties(
		parquet.WithBatchSize(128),
		parquet.WithDataPageSize(1024),
		parquet.WithDataPageVersion(parquet.DataPageV1),
		parquet.WithPageIndexEnabled(true),
		parquet.WithDictionaryDefault(false))

	metadata := metadata.NewColumnChunkMetaDataBuilder(props, descr)
	pager := new(mockpagewriter)
	defer pager.AssertExpectations(t)
	pager.On("HasCompressor").Return(false)
	wr := file.NewColumnChunkWriter(metadata, pager, props).(*file.Int32ColumnChunkWriter)

	pager.On("WriteDataPage", mock.MatchedBy(func(page file.DataPage) bool {
		pagev1, ok := page.(*file.DataPageV1)
		return ok && pagev1.NumValues()%3 == 0
	})).Return(10, nil)
	pager.On("Close", false, false).Return(nil).Once()

	values := make([]int32, 1023)
	defLevels := make([]int16, 1023)
	repLevels := make([]int16, 1023)
	for i := range values {
		values[i] = int32(i)
		defLevels[i] = 3
		if i%3 != 0 {
			repLevels[i] = 1
		}
	}

	wr.WriteBatch(values, defLevels, repLevels)
	assert.NoError(t, wr.Close())
}

type PrimitiveWriterTestSuite struct {
	testutils.PrimitiveTypedTest
	suite.Suite

	props *parquet.WriterProperties
	descr *schema.Column

	metadata   *metadata.ColumnChunkMetaDataBuilder
	sink       *encoding.BufferWriter
	readbuffer *memory.Buffer

	bufferPool sync.Pool
}

func (p *PrimitiveWriterTestSuite) SetupTest() {
	p.SetupValuesOut(SmallSize)
	p.props = parquet.NewWriterProperties()
	p.SetupSchema(parquet.Repetitions.Required, 1)
	p.descr = p.Schema.Column(0)

	p.bufferPool = sync.Pool{
		New: func() interface{} {
			buf := memory.NewResizableBuffer(mem)
			runtime.SetFinalizer(buf, func(obj *memory.Buffer) {
				obj.Release()
			})
			return buf
		},
	}
}

func (p *PrimitiveWriterTestSuite) TearDownTest() {
	p.bufferPool = sync.Pool{}
}

func (p *PrimitiveWriterTestSuite) buildReader(nrows int64, compression compress.Compression) file.ColumnChunkReader {
	p.readbuffer = p.sink.Finish()
	pagereader, _ := file.NewPageReader(arrutils.NewByteReader(p.readbuffer.Bytes()), nrows, compression, mem, nil)
	return file.NewColumnReader(p.descr, pagereader, mem, &p.bufferPool)
}

func (p *PrimitiveWriterTestSuite) buildWriter(_ int64, columnProps parquet.ColumnProperties, opts ...parquet.WriterProperty) file.ColumnChunkWriter {
	p.sink = encoding.NewBufferWriter(0, mem)
	if columnProps.Encoding == parquet.Encodings.PlainDict || columnProps.Encoding == parquet.Encodings.RLEDict {
		opts = append(opts, parquet.WithDictionaryDefault(true), parquet.WithDictionaryPageSizeLimit(DictionaryPageSize))
	} else {
		opts = append(opts, parquet.WithDictionaryDefault(false), parquet.WithEncoding(columnProps.Encoding))
	}
	if columnProps.Encoding == parquet.Encodings.ALP {
		opts = append(opts, parquet.WithALPEncoding(true))
	}
	opts = append(opts, parquet.WithMaxStatsSize(columnProps.MaxStatsSize), parquet.WithStats(columnProps.StatsEnabled))
	p.props = parquet.NewWriterProperties(opts...)

	p.metadata = metadata.NewColumnChunkMetaDataBuilder(p.props, p.descr)
	pager, _ := file.NewPageWriter(p.sink, columnProps.Codec, compress.DefaultCompressionLevel, p.metadata, -1, -1, memory.DefaultAllocator, false, nil, nil)
	return file.NewColumnChunkWriter(p.metadata, pager, p.props)
}

func (p *PrimitiveWriterTestSuite) readColumn(compression compress.Compression) int64 {
	totalValues := int64(len(p.DefLevelsOut))
	reader := p.buildReader(totalValues, compression)
	return p.ReadBatch(reader, totalValues, 0, p.DefLevelsOut, p.RepLevelsOut)
}

func (p *PrimitiveWriterTestSuite) readColumnFully(compression compress.Compression) int64 {
	totalValues := int64(len(p.DefLevelsOut))
	reader := p.buildReader(totalValues, compression)
	valuesRead := int64(0)
	for valuesRead < totalValues {
		read := p.ReadBatch(reader, totalValues-valuesRead, valuesRead, p.DefLevelsOut[valuesRead:], p.RepLevelsOut[valuesRead:])
		valuesRead += read
	}
	p.NoError(reader.Close())
	return valuesRead
}

// checkReadColumnByPage is used to check the data read from two interface is same
func (p *PrimitiveWriterTestSuite) checkReadColumnByPage(compression compress.Compression) {
	if p.descr.PhysicalType() != parquet.Types.FixedLenByteArray && p.descr.PhysicalType() != parquet.Types.ByteArray {
		return
	}
	totalValues := int64(len(p.DefLevelsOut))
	pagereader, _ := file.NewPageReader(arrutils.NewByteReader(p.readbuffer.Bytes()), totalValues, compression, mem, nil)
	reader := file.NewColumnReader(p.descr, pagereader, mem, &p.bufferPool)

	valuesRead := int64(0)
	for valuesRead < totalValues {
		read := p.ReadBatchInPage(reader, totalValues-valuesRead, p.DefLevelsOut, p.RepLevelsOut)
		switch reader.(type) {
		case *file.ByteArrayColumnChunkReader:
			batchOut := p.ValuesOut.([]parquet.ByteArray)
			pageOut := p.ValuesOutPage.([]parquet.ByteArray)
			p.Equal(batchOut[valuesRead:valuesRead+read], pageOut[:read])
		case *file.FixedLenByteArrayColumnChunkReader:
			batchOut := p.ValuesOut.([]parquet.FixedLenByteArray)
			pageOut := p.ValuesOutPage.([]parquet.FixedLenByteArray)
			p.Equal(batchOut[valuesRead:valuesRead+read], pageOut[:read])
		}
		valuesRead += read
	}
	p.NoError(reader.Close())
}

func (p *PrimitiveWriterTestSuite) readAndCompare(compression compress.Compression, nrows int64) {
	p.SetupValuesOut(nrows)
	p.readColumnFully(compression)
	p.checkReadColumnByPage(compression)
	p.Equal(p.Values, p.ValuesOut)
}

func (p *PrimitiveWriterTestSuite) writeRequiredWithSettings(encoding parquet.Encoding, compression compress.Compression, dict, stats bool, compressLvl int, nrows int64) {
	columnProperties := parquet.ColumnProperties{
		Encoding:          encoding,
		Codec:             compression,
		DictionaryEnabled: dict,
		StatsEnabled:      stats,
		CompressionLevel:  compressLvl,
	}
	writer := p.buildWriter(nrows, columnProperties, parquet.WithVersion(parquet.V1_0))
	p.WriteBatchValues(writer, nil, nil)
	// behavior should be independent of the number of calls to Close
	writer.Close()
	writer.Close()
}

func (p *PrimitiveWriterTestSuite) writeRequiredWithSettingsSpaced(encoding parquet.Encoding, compression compress.Compression, dict, stats bool, nrows int64, compressionLvl int) {
	validBits := make([]byte, int(bitutil.BytesForBits(int64(len(p.DefLevels))))+1)
	memory.Set(validBits, 255)
	columnProperties := parquet.ColumnProperties{
		Encoding:          encoding,
		Codec:             compression,
		DictionaryEnabled: dict,
		StatsEnabled:      stats,
		CompressionLevel:  compressionLvl,
	}
	writer := p.buildWriter(nrows, columnProperties, parquet.WithVersion(parquet.V1_0))
	p.WriteBatchValuesSpaced(writer, nil, nil, validBits, 0)
	// behavior should be independent from the number of close calls
	writer.Close()
	writer.Close()
}

func (p *PrimitiveWriterTestSuite) testRequiredWithSettings(encoding parquet.Encoding, compression compress.Compression, dict, stats bool, nrows int64, compressLvl int) {
	p.GenerateData(nrows)
	p.writeRequiredWithSettings(encoding, compression, dict, stats, compressLvl, nrows)
	p.NotPanics(func() { p.readAndCompare(compression, nrows) })
	p.writeRequiredWithSettingsSpaced(encoding, compression, dict, stats, nrows, compressLvl)
	p.NotPanics(func() { p.readAndCompare(compression, nrows) })
}

func (p *PrimitiveWriterTestSuite) testRequiredWithEncoding(encoding parquet.Encoding) {
	p.testRequiredWithSettings(encoding, compress.Codecs.Uncompressed, false, false, SmallSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) metadataNumValues() int64 {
	// metadata accessor created lazily
	metadata, _ := metadata.NewColumnChunkMetaData(p.metadata.Contents(), p.descr, nil, 0, 0, nil)
	return metadata.NumValues()
}

func (p *PrimitiveWriterTestSuite) metadataEncodings() []parquet.Encoding {
	metadata, _ := metadata.NewColumnChunkMetaData(p.metadata.Contents(), p.descr, nil, 0, 0, nil)
	return metadata.Encodings()
}

func (p *PrimitiveWriterTestSuite) metadataEncodingStats() []metadata.PageEncodingStats {
	metadata, _ := metadata.NewColumnChunkMetaData(p.metadata.Contents(), p.descr, nil, 0, 0, nil)
	return metadata.EncodingStats()
}

func (p *PrimitiveWriterTestSuite) metadataStatsHasMinMax() (hasMin, hasMax bool) {
	appVersion := metadata.NewAppVersion(p.props.CreatedBy())
	metadata, _ := metadata.NewColumnChunkMetaData(p.metadata.Contents(), p.descr, appVersion, 0, 0, nil)
	stats, _ := metadata.Statistics()
	encoded, _ := stats.Encode()
	return encoded.HasMin, encoded.HasMax
}

func (p *PrimitiveWriterTestSuite) metadataIsStatsSet() bool {
	appVersion := metadata.NewAppVersion(p.props.CreatedBy())
	metadata, _ := metadata.NewColumnChunkMetaData(p.metadata.Contents(), p.descr, appVersion, 0, 0, nil)
	set, _ := metadata.StatsSet()
	return set
}

func (p *PrimitiveWriterTestSuite) testDictionaryFallbackEncoding(version parquet.Version) {
	p.GenerateData(VeryLargeSize)
	props := parquet.DefaultColumnProperties()
	props.DictionaryEnabled = true

	if version == parquet.V1_0 {
		props.Encoding = parquet.Encodings.PlainDict
	} else {
		props.Encoding = parquet.Encodings.RLEDict
	}

	writer := p.buildWriter(VeryLargeSize, props, parquet.WithVersion(version))
	p.WriteBatchValues(writer, nil, nil)
	writer.Close()

	// Read all the rows so that we are sure that also the non-dictionary pages are read correctly
	p.SetupValuesOut(VeryLargeSize)
	valuesRead := p.readColumnFully(compress.Codecs.Uncompressed)
	p.checkReadColumnByPage(compress.Codecs.Uncompressed)
	p.EqualValues(VeryLargeSize, valuesRead)
	p.Equal(p.Values, p.ValuesOut)

	// With the parquet-mr-aligned fallback behavior, a dictionary that overflows
	// before any dict-encoded data page has been flushed is discarded entirely.
	// With the default page-size parameters used here the dict-encoded
	// EstimatedDataEncodedSize (RLE indices) stays under DataPageSize right up
	// to the overflow point, so no dict page and no dict-encoded data pages
	// appear in the output — the column is pure PLAIN.
	encodings := p.metadataEncodings()
	p.Equal([]parquet.Encoding{parquet.Encodings.Plain, parquet.Encodings.RLE}, encodings)

	encodingStats := p.metadataEncodingStats()
	p.NotEmpty(encodingStats)
	for _, es := range encodingStats {
		p.Equal(parquet.Encodings.Plain, es.Encoding)
		p.Equal(format.PageType_DATA_PAGE, es.PageType)
	}
}

func (p *PrimitiveWriterTestSuite) testDictionaryFallbackAndCompressedSize(version parquet.Version) {
	// skip boolean as dictionary encoding is not used
	if p.Typ.Kind() == reflect.Bool {
		return
	}

	p.GenerateData(SmallSize)
	props := parquet.DefaultColumnProperties()
	props.DictionaryEnabled = true

	if version == parquet.V1_0 {
		props.Encoding = parquet.Encodings.PlainDict
	} else {
		props.Encoding = parquet.Encodings.RLEDict
	}

	writer := p.buildWriter(SmallSize, props, parquet.WithVersion(version), parquet.WithDataPageSize(SmallSize-1))
	p.WriteBatchValues(writer, nil, nil)
	p.NotZero(writer.TotalBytesWritten())
	writer.FallbackToPlain()
	p.NotZero(writer.TotalCompressedBytes())
	writer.Close()
	p.NotZero(writer.TotalCompressedBytes())
	p.NotZero(writer.TotalBytesWritten())
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlain() {
	p.testRequiredWithEncoding(parquet.Encodings.Plain)
}

func (p *PrimitiveWriterTestSuite) TestRequiredByteStreamSplit() {
	switch p.Typ {
	case reflect.TypeOf(float32(0)), reflect.TypeOf(float64(0)), reflect.TypeOf(int32(0)), reflect.TypeOf(int64(0)), reflect.TypeOf(parquet.FixedLenByteArray{}):
		p.testRequiredWithEncoding(parquet.Encodings.ByteStreamSplit)
	default:
		p.Panics(func() { p.testRequiredWithEncoding(parquet.Encodings.ByteStreamSplit) })
	}
}

func (p *PrimitiveWriterTestSuite) TestRequiredALP() {
	switch p.Typ {
	case reflect.TypeOf(float32(0)), reflect.TypeOf(float64(0)):
		p.testRequiredWithEncoding(parquet.Encodings.ALP)
	default:
		p.Panics(func() { p.testRequiredWithEncoding(parquet.Encodings.ALP) })
	}
}

func (p *PrimitiveWriterTestSuite) TestRequiredDeltaByteArray() {
	switch p.Typ {
	case reflect.TypeOf(parquet.ByteArray{}), reflect.TypeOf(parquet.FixedLenByteArray{}):
		p.testRequiredWithEncoding(parquet.Encodings.DeltaByteArray)
	default:
		p.Panics(func() { p.testRequiredWithEncoding(parquet.Encodings.DeltaByteArray) })
	}
}

func (p *PrimitiveWriterTestSuite) TestRequiredDictionary() {
	p.testRequiredWithEncoding(parquet.Encodings.PlainDict)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithStats() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Uncompressed, false, true, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithSnappy() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Snappy, false, false, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithStatsAndSnappy() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Snappy, false, true, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithBrotli() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Brotli, false, false, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithBrotliAndLevel() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Brotli, false, false, LargeSize, 10)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithStatsAndBrotli() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Brotli, false, true, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithGzip() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Gzip, false, false, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithGzipAndLevel() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Gzip, false, false, LargeSize, 10)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithStatsAndGzip() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Gzip, false, true, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithZstd() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Zstd, false, false, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithZstdAndLevel() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Zstd, false, false, LargeSize, 6)
}

func (p *PrimitiveWriterTestSuite) TestRequiredPlainWithStatsAndZstd() {
	p.testRequiredWithSettings(parquet.Encodings.Plain, compress.Codecs.Zstd, false, true, LargeSize, compress.DefaultCompressionLevel)
}

func (p *PrimitiveWriterTestSuite) TestOptionalNonRepeated() {
	p.SetupSchema(parquet.Repetitions.Optional, 1)
	p.descr = p.Schema.Column(0)

	p.GenerateData(SmallSize)
	p.DefLevels[1] = 0

	writer := p.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0))
	p.WriteBatchValues(writer, p.DefLevels, nil)
	writer.Close()

	p.Equal(int64(100), p.metadataNumValues())

	values := p.readColumn(compress.Codecs.Uncompressed)
	p.EqualValues(99, values)
	p.Equal(reflect.ValueOf(p.Values).Slice(0, 99).Interface(), reflect.ValueOf(p.ValuesOut).Slice(0, 99).Interface())
}

func (p *PrimitiveWriterTestSuite) TestOptionalSpaced() {
	p.SetupSchema(parquet.Repetitions.Optional, 1)
	p.descr = p.Schema.Column(0)

	p.GenerateData(SmallSize)
	validBits := make([]byte, int(bitutil.BytesForBits(SmallSize)))
	memory.Set(validBits, 255)
	p.DefLevels[SmallSize-1] = 0
	bitutil.ClearBit(validBits, SmallSize-1)
	p.DefLevels[1] = 0
	bitutil.ClearBit(validBits, 1)

	writer := p.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0))
	p.WriteBatchValuesSpaced(writer, p.DefLevels, nil, validBits, 0)
	writer.Close()

	p.Equal(int64(100), p.metadataNumValues())

	values := p.readColumn(compress.Codecs.Uncompressed)
	p.EqualValues(98, values)

	orig := reflect.ValueOf(p.Values)
	orig = orig.Slice(0, 99)
	reflect.Copy(orig.Slice(1, orig.Len()), orig.Slice(2, orig.Len()))
	orig = orig.Slice(0, 98)
	out := reflect.ValueOf(p.ValuesOut)
	out = out.Slice(0, 98)

	p.Equal(orig.Interface(), out.Interface())
}

func (p *PrimitiveWriterTestSuite) TestWriteRepeated() {
	// optional and repeated so def and repetition levels
	p.SetupSchema(parquet.Repetitions.Repeated, 1)
	p.descr = p.Schema.Column(0)
	p.GenerateData(SmallSize)
	p.DefLevels[1] = 0
	p.RepLevels = make([]int16, SmallSize)
	for idx := range p.RepLevels {
		p.RepLevels[idx] = 0
	}

	writer := p.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0))
	p.WriteBatchValues(writer, p.DefLevels, p.RepLevels)
	writer.Close()

	values := p.readColumn(compress.Codecs.Uncompressed)
	p.EqualValues(SmallSize-1, values)
	out := reflect.ValueOf(p.ValuesOut).Slice(0, SmallSize-1).Interface()
	vals := reflect.ValueOf(p.Values).Slice(0, SmallSize-1).Interface()
	p.Equal(vals, out)
}

func (p *PrimitiveWriterTestSuite) TestRequiredLargeChunk() {
	p.GenerateData(LargeSize)

	// Test 1: required and non-repeated, so no def or rep levels
	writer := p.buildWriter(LargeSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0))
	p.WriteBatchValues(writer, nil, nil)
	writer.Close()

	// just read the first SmallSize rows to ensure we could read it back in
	values := p.readColumn(compress.Codecs.Uncompressed)
	p.EqualValues(SmallSize, values)
	p.Equal(reflect.ValueOf(p.Values).Slice(0, SmallSize).Interface(), p.ValuesOut)
}

func (p *PrimitiveWriterTestSuite) TestDictionaryFallbackEncodingV1() {
	p.testDictionaryFallbackEncoding(parquet.V1_0)
}

func (p *PrimitiveWriterTestSuite) TestDictionaryFallbackEncodingV2() {
	p.testDictionaryFallbackEncoding(parquet.V2_LATEST)
}

func (p *PrimitiveWriterTestSuite) TestDictionaryFallbackStatsV1() {
	p.testDictionaryFallbackAndCompressedSize(parquet.V1_0)
}

func (p *PrimitiveWriterTestSuite) TestDictionaryFallbackStatsV2() {
	p.testDictionaryFallbackAndCompressedSize(parquet.V2_LATEST)
}

func (p *PrimitiveWriterTestSuite) TestOptionalNullValueChunk() {
	// test case for NULL values
	p.SetupSchema(parquet.Repetitions.Optional, 1)
	p.descr = p.Schema.Column(0)
	p.GenerateData(LargeSize)
	p.RepLevels = make([]int16, LargeSize)
	for idx := range p.DefLevels {
		p.DefLevels[idx] = 0
		p.RepLevels[idx] = 0
	}

	writer := p.buildWriter(LargeSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0))
	p.WriteBatchValues(writer, p.DefLevels, p.RepLevels)
	writer.Close()

	valuesRead := p.readColumn(compress.Codecs.Uncompressed)
	p.Zero(valuesRead)
}

func createWriterTestSuite(typ reflect.Type) suite.TestingSuite {
	switch typ {
	case reflect.TypeOf(true):
		return &BooleanValueWriterSuite{PrimitiveWriterTestSuite{PrimitiveTypedTest: testutils.NewPrimitiveTypedTest(typ)}}
	case reflect.TypeOf(parquet.ByteArray{}):
		return &ByteArrayWriterSuite{PrimitiveWriterTestSuite{PrimitiveTypedTest: testutils.NewPrimitiveTypedTest(typ)}}
	}
	return &PrimitiveWriterTestSuite{PrimitiveTypedTest: testutils.NewPrimitiveTypedTest(typ)}
}

func TestColumnWriter(t *testing.T) {
	t.Parallel()
	types := []struct {
		typ reflect.Type
	}{
		{reflect.TypeOf(true)},
		{reflect.TypeOf(int32(0))},
		{reflect.TypeOf(int64(0))},
		{reflect.TypeOf(float32(0))},
		{reflect.TypeOf(float64(0))},
		{reflect.TypeOf(parquet.Int96{})},
		{reflect.TypeOf(parquet.ByteArray{})},
		{reflect.TypeOf(parquet.FixedLenByteArray{})},
	}
	for _, tt := range types {
		tt := tt
		t.Run(tt.typ.String(), func(t *testing.T) {
			t.Parallel()
			suite.Run(t, createWriterTestSuite(tt.typ))
		})
	}
}

type ByteArrayWriterSuite struct {
	PrimitiveWriterTestSuite
}

func (b *ByteArrayWriterSuite) TestClippedStatsAcrossPages() {
	for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		for _, dictionary := range []bool{false, true} {
			b.Run(fmt.Sprintf("v%d/dictionary=%t", version+1, dictionary), func() {
				colprops := parquet.DefaultColumnProperties()
				colprops.MaxStatsSize = 2
				opts := []parquet.WriterProperty{parquet.WithDataPageVersion(version),
					parquet.WithDataPageSize(1), parquet.WithBatchSize(1)}
				if dictionary {
					colprops.Encoding = parquet.Encodings.RLEDict
					opts = append(opts, parquet.WithDictionaryCostFallbackFor(b.descr.Path(), false))
				}
				writer := b.buildWriter(5, colprops, opts...).(*file.ByteArrayColumnChunkWriter)
				values := []parquet.ByteArray{[]byte("aaX"), []byte("zzX"), []byte("bb"), []byte("a"), {255}}
				for _, value := range values {
					_, err := writer.WriteBatch([]parquet.ByteArray{value}, nil, nil)
					b.Require().NoError(err)
				}
				b.Require().NoError(writer.Close())
				stats := b.metadata.Contents().GetMetaData().GetStatistics()
				b.Require().NotNil(stats)
				b.Equal([]byte("a"), stats.GetMinValue())
				b.Equal([]byte{255}, stats.GetMaxValue())

				data := b.sink.Finish()
				defer data.Release()
				pages, err := file.NewPageReader(arrutils.NewByteReader(data.Bytes()), int64(len(values)),
					compress.Codecs.Uncompressed, memory.DefaultAllocator, nil)
				b.Require().NoError(err)
				defer func() { b.NoError(pages.Close()) }()
				var index int
				var sawDictionary bool
				for pages.Next() {
					page, ok := pages.Page().(file.DataPage)
					if !ok {
						b.Equal(file.PageTypeDictionaryPage, pages.Page().Type())
						sawDictionary = true
						continue
					}
					b.Equal(colprops.Encoding, parquet.Encoding(page.Encoding()))
					b.Require().Less(index, len(values))
					pageStats := page.Statistics()
					if len(values[index]) > 2 {
						b.False(pageStats.HasMin)
						b.False(pageStats.HasMax)
					} else {
						b.Equal([]byte(values[index]), pageStats.Min)
						b.Equal([]byte(values[index]), pageStats.Max)
					}
					index++
				}
				b.Require().NoError(pages.Err())
				b.Equal(len(values), index)
				b.Equal(dictionary, sawDictionary)
			})
		}
	}
}

func (b *ByteArrayWriterSuite) TestOmitStats() {
	// prevent writing large MIN,MAX stats
	minLen := 1024 * 4
	maxLen := 1024 * 8
	b.SetupSchema(parquet.Repetitions.Required, 1)
	b.Values = make([]parquet.ByteArray, SmallSize)
	writer := b.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0))
	testutils.RandomByteArray(0, b.Values.([]parquet.ByteArray), b.Buffer, minLen, maxLen)
	writer.(*file.ByteArrayColumnChunkWriter).WriteBatch(b.Values.([]parquet.ByteArray), nil, nil)
	writer.Close()

	hasMin, hasMax := b.metadataStatsHasMinMax()
	b.False(hasMin)
	b.False(hasMax)
}

func (b *ByteArrayWriterSuite) TestOmitDataPageStats() {
	// prevent writing large stats in DataPageHeader
	minLen := math.Pow10(7)
	maxLen := math.Pow10(7)
	b.SetupSchema(parquet.Repetitions.Required, 1)
	colprops := parquet.DefaultColumnProperties()
	colprops.StatsEnabled = false

	writer := b.buildWriter(SmallSize, colprops, parquet.WithVersion(parquet.V1_0))
	b.Values = make([]parquet.ByteArray, 1)
	testutils.RandomByteArray(0, b.Values.([]parquet.ByteArray), b.Buffer, int(minLen), int(maxLen))
	writer.(*file.ByteArrayColumnChunkWriter).WriteBatch(b.Values.([]parquet.ByteArray), nil, nil)
	writer.Close()

	b.NotPanics(func() { b.readColumn(compress.Codecs.Uncompressed) })
}

func (b *ByteArrayWriterSuite) TestLimitStats() {
	minLen := 1024 * 4
	maxLen := 1024 * 8
	b.SetupSchema(parquet.Repetitions.Required, 1)
	colprops := parquet.DefaultColumnProperties()
	colprops.MaxStatsSize = int64(maxLen)

	writer := b.buildWriter(SmallSize, colprops, parquet.WithVersion(parquet.V1_0)).(*file.ByteArrayColumnChunkWriter)
	b.Values = make([]parquet.ByteArray, SmallSize)
	testutils.RandomByteArray(0, b.Values.([]parquet.ByteArray), b.Buffer, minLen, maxLen)
	writer.WriteBatch(b.Values.([]parquet.ByteArray), nil, nil)
	writer.Close()

	b.True(b.metadataIsStatsSet())
}

func (b *ByteArrayWriterSuite) TestCheckDefaultStats() {
	b.SetupSchema(parquet.Repetitions.Required, 1)
	writer := b.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0))
	b.GenerateData(SmallSize)
	b.WriteBatchValues(writer, nil, nil)
	writer.Close()

	b.True(b.metadataIsStatsSet())
}

type BooleanValueWriterSuite struct {
	PrimitiveWriterTestSuite
}

func (b *BooleanValueWriterSuite) TestAlternateBooleanValues() {
	b.SetupSchema(parquet.Repetitions.Required, 1)
	// We use an unusual data-page size to try to flush out Boolean encoder issues in usage of the BitMapWriter
	writer := b.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0), parquet.WithDataPageSize(7)).(*file.BooleanColumnChunkWriter)
	for i := 0; i < SmallSize; i++ {
		val := i%2 == 0
		writer.WriteBatch([]bool{val}, nil, nil)
	}
	writer.Close()
	b.readColumn(compress.Codecs.Uncompressed)
	for i := 0; i < SmallSize; i++ {
		b.Equal(i%2 == 0, b.ValuesOut.([]bool)[i])
	}
}

func TestDictionaryReslice(t *testing.T) {
	pts := []arrow.DataType{
		arrow.PrimitiveTypes.Int8,
		arrow.PrimitiveTypes.Int16,
		arrow.PrimitiveTypes.Int32,
		arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint8,
		arrow.PrimitiveTypes.Uint16,
		arrow.PrimitiveTypes.Uint32,
		arrow.PrimitiveTypes.Uint64,
	}
	for _, pt := range pts {
		t.Run(pt.String(), func(t *testing.T) {
			mem := memory.NewGoAllocator()
			dt := &arrow.DictionaryType{
				IndexType: pt,
				ValueType: &arrow.StringType{},
			}
			field := arrow.Field{Name: "test_field", Type: dt, Nullable: true}
			schema := arrow.NewSchema([]arrow.Field{field}, nil)
			b := array.NewRecordBuilder(mem, schema)
			for i := 0; i < 2000; i++ {
				b.Field(0).(*array.BinaryDictionaryBuilder).AppendString("test_value")
			}
			rec := b.NewRecordBatch()
			out := &bytes.Buffer{}
			pqw, err := pqarrow.NewFileWriter(rec.Schema(), out, nil, pqarrow.NewArrowWriterProperties())
			assert.NoError(t, err)
			err = pqw.WriteBuffered(rec)
			assert.NoError(t, err)

		})
	}
}

// TestWriteDataFailure asserts that if WriteDataPage fails, the internal state of the
// ColumnChunkWriter is still valid and accessing function does not panic.
func TestWriteDataFailure(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.ListOf(
			schema.Must(schema.NewPrimitiveNode("column", parquet.Repetitions.Optional, parquet.Types.Int32, -1, -1)),
			parquet.Repetitions.Optional, -1)),
	}, -1)))
	descr := sc.Column(0)
	props := parquet.NewWriterProperties(
		parquet.WithStats(true),
		parquet.WithVersion(parquet.V1_0),
		parquet.WithDataPageVersion(parquet.DataPageV1),
		parquet.WithDictionaryDefault(true)) // true to enable buffering pages.

	metadata := metadata.NewColumnChunkMetaDataBuilder(props, descr)
	pager := new(mockpagewriter)
	defer pager.AssertExpectations(t)
	pager.On("HasCompressor").Return(false)
	wr := file.NewColumnChunkWriter(metadata, pager, props).(*file.Int32ColumnChunkWriter)

	// Write some valid data.
	wr.WriteBatch([]int32{0, 1, 2, 3},
		[]int16{3, 3, 0, 3, 2, 3},
		[]int16{0, 1, 0, 0, 1, 1})

	// Simulate WriteDataPage failure.
	failureErr := errors.New("mock error from WriteDataPage")
	pager.On("WriteDataPage", mock.MatchedBy(func(page file.DataPage) bool {
		_, ok := page.(*file.DataPageV1)
		return ok
	})).Return(0, failureErr)

	// Expect error from FlushBufferedDataPages but it should leave internal fields in valid state.
	err := wr.FlushBufferedDataPages()
	assert.Equal(t, err, failureErr)
	assert.Equal(t, int64(0), wr.TotalBytesWritten())
}

func panicErr(t *testing.T, fn func()) error {
	t.Helper()
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		fn()
	}()
	err, ok := recovered.(error)
	if !ok {
		t.Fatalf("expected a panic with an error, got %v", recovered)
	}
	return err
}

// TestWriteBatchSpacedWithErrorPropagatesWriteFailure verifies the new
// error-returning variant surfaces a write failure, and that the deprecated
// WriteBatchSpaced now surfaces that failure by panicking instead of silently
// discarding it.
func TestWriteBatchSpacedWithErrorPropagatesWriteFailure(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("column", parquet.Repetitions.Optional, parquet.Types.Int32, -1, -1)),
	}, -1)))
	descr := sc.Column(0)
	failureErr := errors.New("mock error from WriteDataPage")

	newWriter := func() (*file.Int32ColumnChunkWriter, *mockpagewriter) {
		props := parquet.NewWriterProperties(
			parquet.WithStats(true),
			parquet.WithVersion(parquet.V1_0),
			parquet.WithDataPageVersion(parquet.DataPageV1),
			parquet.WithDictionaryDefault(false), // write pages eagerly instead of buffering
			parquet.WithDataPageSize(1),          // tiny page size forces a flush on the first commit
		)
		md := metadata.NewColumnChunkMetaDataBuilder(props, descr)
		pager := new(mockpagewriter)
		pager.On("HasCompressor").Return(false)
		pager.On("WriteDataPage", mock.Anything).Return(0, failureErr)
		return file.NewColumnChunkWriter(md, pager, props).(*file.Int32ColumnChunkWriter), pager
	}

	values := []int32{10, 20, 30, 40}
	defLevels := []int16{1, 1, 1, 1}
	validBits := []byte{0x0f}

	wr, pager := newWriter()
	defer pager.AssertExpectations(t)
	_, err := wr.WriteBatchSpacedWithError(values, defLevels, nil, validBits, 0)
	assert.ErrorIs(t, err, failureErr)

	wrLegacy, pagerLegacy := newWriter()
	defer pagerLegacy.AssertExpectations(t)
	legacyErr := panicErr(t, func() {
		wrLegacy.WriteBatchSpaced(values, defLevels, nil, validBits, 0)
	})
	assert.ErrorIs(t, legacyErr, failureErr)
}

// TestWriteBitmapBatchSpacedWithErrorPropagatesWriteFailure verifies the new
// error-returning variant surfaces a write failure, and that the deprecated
// WriteBitmapBatchSpaced now surfaces that failure by panicking instead of
// silently discarding it.
func TestWriteBitmapBatchSpacedWithErrorPropagatesWriteFailure(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("column", parquet.Repetitions.Optional, parquet.Types.Boolean, -1, -1)),
	}, -1)))
	descr := sc.Column(0)
	failureErr := errors.New("mock error from WriteDataPage")

	newWriter := func() (*file.BooleanColumnChunkWriter, *mockpagewriter) {
		props := parquet.NewWriterProperties(
			parquet.WithStats(true),
			parquet.WithVersion(parquet.V1_0),
			parquet.WithDataPageVersion(parquet.DataPageV1),
			// no dictionary + tiny page size forces a page flush (WriteDataPage) mid-call
			parquet.WithDictionaryDefault(false),
			parquet.WithDataPageSize(1),
		)
		md := metadata.NewColumnChunkMetaDataBuilder(props, descr)
		pager := new(mockpagewriter)
		pager.On("HasCompressor").Return(false)
		pager.On("WriteDataPage", mock.Anything).Return(0, failureErr)
		return file.NewColumnChunkWriter(md, pager, props).(*file.BooleanColumnChunkWriter), pager
	}

	bitmap := []byte{0x0a}
	defLevels := []int16{1, 1, 1, 1}
	validBits := []byte{0x0f}

	wr, pager := newWriter()
	defer pager.AssertExpectations(t)
	_, err := wr.WriteBitmapBatchSpacedWithError(bitmap, 0, 4, defLevels, nil, validBits, 0)
	assert.ErrorIs(t, err, failureErr)

	wrLegacy, pagerLegacy := newWriter()
	defer pagerLegacy.AssertExpectations(t)
	legacyErr := panicErr(t, func() {
		wrLegacy.WriteBitmapBatchSpaced(bitmap, 0, 4, defLevels, nil, validBits, 0)
	})
	assert.ErrorIs(t, legacyErr, failureErr)
}

func (b *BooleanValueWriterSuite) TestWriteBitmapBatch() {
	b.SetupSchema(parquet.Repetitions.Required, 1)
	writer := b.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0)).(*file.BooleanColumnChunkWriter)

	// Create test bitmap with alternating pattern for SmallSize elements
	expected := make([]bool, SmallSize)
	bitmapBytes := make([]byte, bitutil.BytesForBits(int64(SmallSize)))
	for i := 0; i < SmallSize; i++ {
		val := (i % 4) < 2 // Pattern: true, true, false, false, repeat
		expected[i] = val
		if val {
			bitutil.SetBit(bitmapBytes, i)
		}
	}

	// Write using WriteBitmapBatch
	n, err := writer.WriteBitmapBatch(bitmapBytes, 0, SmallSize, nil, nil)
	b.NoError(err)
	b.Equal(int64(SmallSize), n)

	writer.Close()
	b.readColumn(compress.Codecs.Uncompressed)
	b.Equal(expected, b.ValuesOut)
}

func (b *BooleanValueWriterSuite) TestWriteBitmapBatchUnaligned() {
	b.SetupSchema(parquet.Repetitions.Required, 1)
	writer := b.buildWriter(SmallSize, parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0)).(*file.BooleanColumnChunkWriter)

	// Create source bitmap with more elements
	srcSize := SmallSize + 10
	srcBits := make([]bool, srcSize)
	bitmapBytes := make([]byte, bitutil.BytesForBits(int64(srcSize)))
	for i := 0; i < srcSize; i++ {
		val := (i % 3) == 0
		srcBits[i] = val
		if val {
			bitutil.SetBit(bitmapBytes, i)
		}
	}

	// Write SmallSize bits starting from offset 5
	expected := srcBits[5 : 5+SmallSize]
	n, err := writer.WriteBitmapBatch(bitmapBytes, 5, SmallSize, nil, nil)
	b.NoError(err)
	b.Equal(int64(SmallSize), n)

	writer.Close()
	b.readColumn(compress.Codecs.Uncompressed)
	b.Equal(expected, b.ValuesOut)
}

func (b *BooleanValueWriterSuite) TestWriteBitmapBatchSpaced() {
	b.SetupSchema(parquet.Repetitions.Optional, 1)
	b.descr = b.Schema.Column(0)

	// Create test data with nulls (every 4th element is null)
	bitmapBytes := make([]byte, bitutil.BytesForBits(int64(SmallSize)))
	validBits := make([]byte, bitutil.BytesForBits(int64(SmallSize)))
	defLevels := make([]int16, SmallSize)
	expected := make([]bool, 0)

	for i := 0; i < SmallSize; i++ {
		if i%4 == 0 {
			// Null value
			defLevels[i] = 0
		} else {
			// Valid value
			defLevels[i] = 1
			bitutil.SetBit(validBits, i)
			val := (i % 3) == 1
			if val {
				bitutil.SetBit(bitmapBytes, i)
			}
			expected = append(expected, val)
		}
	}

	writer := b.buildWriter(int64(SmallSize), parquet.DefaultColumnProperties(), parquet.WithVersion(parquet.V1_0)).(*file.BooleanColumnChunkWriter)
	writer.WriteBitmapBatchSpaced(bitmapBytes, 0, SmallSize, defLevels, nil, validBits, 0)
	writer.Close()

	// Read back with proper def levels setup
	b.GenerateData(SmallSize) // This initializes DefLevels and DefLevelsOut properly for optional
	values := b.readColumn(compress.Codecs.Uncompressed)
	b.Equal(int64(len(expected)), values) // Should read only non-null values

	// ValuesOut should contain only the non-null values
	b.Equal(expected, b.ValuesOut.([]bool)[:values])
}

func TestFixedLenByteArrayDeltaByteArrayRejectsWrongLength(t *testing.T) {
	values := []parquet.FixedLenByteArray{[]byte("abcd"), []byte("abc"), []byte("abce")}
	spacedValues := []parquet.FixedLenByteArray{[]byte("abcd"), nil, []byte("abc")}
	tests := []struct {
		name  string
		write func(*file.FixedLenByteArrayColumnChunkWriter) error
	}{
		{"WriteBatch", func(w *file.FixedLenByteArrayColumnChunkWriter) error {
			_, err := w.WriteBatch(values, []int16{1, 1, 1}, nil)
			return err
		}},
		{"WriteBatchSpacedWithError", func(w *file.FixedLenByteArrayColumnChunkWriter) error {
			_, err := w.WriteBatchSpacedWithError(spacedValues, []int16{1, 0, 1}, nil, []byte{0b101}, 0)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
				schema.NewFixedLenByteArrayNode("v", parquet.Repetitions.Optional, 4, -1),
			}, -1))
			props := parquet.NewWriterProperties(
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.DeltaByteArray),
			)
			var buf bytes.Buffer
			w := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
			rgw := w.AppendRowGroup()
			cw, err := rgw.NextColumn()
			require.NoError(t, err)

			err = tt.write(cw.(*file.FixedLenByteArrayColumnChunkWriter))
			require.ErrorContains(t, err, "parquet: FLBA type requires fixed-length 4 but got 3")
		})
	}
}

// TestFlushCurrentPageWithoutBufferedValues checks that flushing twice in a row
// writes a single page: the second flush, with nothing buffered, used to write
// an empty data page, or panic for an optional column with V1 data pages.
func TestFlushCurrentPageWithoutBufferedValues(t *testing.T) {
	for _, rep := range []parquet.Repetition{parquet.Repetitions.Required, parquet.Repetitions.Optional} {
		t.Run(rep.String(), func(t *testing.T) {
			sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
				schema.NewInt32Node("v", rep, -1),
			}, -1)))
			props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(false), parquet.WithDataPageVersion(parquet.DataPageV1))
			pager := new(mockpagewriter)
			defer pager.AssertExpectations(t)
			pager.On("HasCompressor").Return(false)
			pager.On("WriteDataPage", mock.Anything).Return(10, nil).Once()
			wr := file.NewColumnChunkWriter(metadata.NewColumnChunkMetaDataBuilder(props, sc.Column(0)), pager, props).(*file.Int32ColumnChunkWriter)

			_, err := wr.WriteBatch([]int32{1, 2, 3}, []int16{1, 1, 1}, nil)
			require.NoError(t, err)
			require.NoError(t, wr.FlushCurrentPage())
			require.NoError(t, wr.FlushCurrentPage())
		})
	}
}

func TestWriteBitmapBatchSpacedMatchesWriteBatchSpaced(t *testing.T) {
	listRoot := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.MustGroup(schema.NewGroupNodeLogical("items", parquet.Repetitions.Optional, schema.FieldList{
			schema.MustGroup(schema.NewGroupNode("list", parquet.Repetitions.Repeated, schema.FieldList{
				schema.NewBooleanNode("element", parquet.Repetitions.Optional, -1),
			}, -1)),
		}, schema.ListLogicalType{}, -1)),
	}, -1))
	optRoot := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewBooleanNode("flag", parquet.Repetitions.Optional, -1),
	}, -1))

	buildBitmap := func(vals []bool, offset int64) []byte {
		buf := make([]byte, bitutil.BytesForBits(offset+int64(len(vals))))
		for i, v := range vals {
			if v {
				bitutil.SetBit(buf, int(offset)+i)
			}
		}
		return buf
	}

	type testCase struct {
		name                      string
		root                      *schema.GroupNode
		values, valid             []bool
		nilBitmap                 bool
		bitmapOffset, validOffset int64
		defLevels, repLevels      []int16
		batchSize                 int64
	}
	cases := []testCase{
		{
			// Batch size 4 hits numSpaced == 0 in batch 0 and numSpaced < batch in later batches.
			name: "repeated_list_empty_null_and_mixed", root: listRoot,
			values: []bool{true, true, false, true, false, true, false}, bitmapOffset: 3,
			defLevels: []int16{1, 0, 1, 0, 3, 2, 3, 1, 3, 2, 2, 3}, repLevels: []int16{0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 1, 0},
			valid: []bool{true, false, true, true, false, false, true}, validOffset: 5, batchSize: 4,
		},
		{
			name: "optional_all_null_nil_bitmap", root: optRoot, nilBitmap: true,
			values: make([]bool, 5), defLevels: make([]int16, 5), valid: make([]bool, 5), batchSize: 2,
		},
		{
			name: "optional_all_valid_nil_valid_bits", root: optRoot,
			values: []bool{true, false, true, true, false, false, true}, bitmapOffset: 5,
			defLevels: []int16{1, 1, 1, 1, 1, 1, 1}, batchSize: 3,
		},
		{
			name: "optional_only_true_with_nulls", root: optRoot,
			values: []bool{false, true, false, true, false, true}, bitmapOffset: 7,
			defLevels: []int16{0, 1, 0, 1, 0, 1}, valid: []bool{false, true, false, true, false, true},
			validOffset: 2, batchSize: 3,
		},
	}

	writeParquet := func(t *testing.T, tc testCase, enc parquet.Encoding, useBitmap bool) ([]byte, int64) {
		t.Helper()
		var buf bytes.Buffer
		w := file.NewParquetWriter(&buf, tc.root, file.WithWriterProps(parquet.NewWriterProperties(
			parquet.WithCompression(compress.Codecs.Uncompressed), parquet.WithDictionaryDefault(false),
			parquet.WithEncoding(enc), parquet.WithStats(true),
			parquet.WithBatchSize(tc.batchSize), parquet.WithBloomFilterEnabled(true),
		)))
		rgw := w.AppendRowGroup()
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		bw := cw.(*file.BooleanColumnChunkWriter)

		var validBits []byte
		if tc.valid != nil || !useBitmap {
			valid := tc.valid
			if valid == nil {
				valid = make([]bool, len(tc.values))
				for i := range valid {
					valid[i] = true
				}
			}
			validBits = buildBitmap(valid, tc.validOffset)
		}

		var written int64
		if useBitmap {
			var bitmap []byte
			if !tc.nilBitmap {
				bitmap = buildBitmap(tc.values, tc.bitmapOffset)
			}
			written, err = bw.WriteBitmapBatchSpacedWithError(bitmap, tc.bitmapOffset, len(tc.values), tc.defLevels, tc.repLevels, validBits, tc.validOffset)
		} else {
			written, err = bw.WriteBatchSpacedWithError(tc.values, tc.defLevels, tc.repLevels, validBits, tc.validOffset)
		}
		require.NoError(t, err)
		require.NoError(t, bw.Close())
		require.NoError(t, rgw.Close())
		require.NoError(t, w.Close())
		return buf.Bytes(), written
	}

	type readResult struct {
		vals       []bool
		defs, reps []int16
		stats      metadata.EncodedStatistics
		bloom      [2]bool
	}
	readBack := func(t *testing.T, data []byte, numLevels int) readResult {
		t.Helper()
		r, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer r.Close()
		colChunk, err := r.MetaData().RowGroup(0).ColumnChunk(0)
		require.NoError(t, err)
		statsRaw, err := colChunk.Statistics()
		require.NoError(t, err)
		encStats, err := statsRaw.(*metadata.BooleanStatistics).Encode()
		require.NoError(t, err)
		var bloom [2]bool
		rgBloom, err := r.GetBloomFilterReader().RowGroup(0)
		require.NoError(t, err)
		require.NoError(t, rgBloom.VisitColumnBloomFilter(0, func(filter metadata.BloomFilter) error {
			tf := metadata.TypedBloomFilter[bool]{BloomFilter: filter}
			bloom = [2]bool{tf.Check(false), tf.Check(true)}
			return nil
		}))
		cr, err := r.RowGroup(0).Column(0)
		require.NoError(t, err)
		vals, defs, reps := make([]bool, numLevels), make([]int16, numLevels), make([]int16, numLevels)
		total, nVals, err := cr.(*file.BooleanColumnChunkReader).ReadBatch(int64(numLevels), vals, defs, reps)
		require.NoError(t, err)
		require.EqualValues(t, numLevels, total)
		return readResult{vals[:nVals], defs[:total], reps[:total], encStats, bloom}
	}

	for _, enc := range []parquet.Encoding{parquet.Encodings.Plain, parquet.Encodings.RLE} {
		for _, tc := range cases {
			t.Run(enc.String()+"/"+tc.name, func(t *testing.T) {
				wantBytes, nWant := writeParquet(t, tc, enc, false)
				gotBytes, nGot := writeParquet(t, tc, enc, true)
				assert.EqualValues(t, len(tc.values), nWant)
				assert.Equal(t, nWant, nGot)
				assert.Equal(t, readBack(t, wantBytes, len(tc.defLevels)), readBack(t, gotBytes, len(tc.defLevels)))
			})
		}
	}
}
