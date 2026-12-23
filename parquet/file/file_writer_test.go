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
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/internal/testutils"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type SerializeTestSuite struct {
	testutils.PrimitiveTypedTest
	suite.Suite

	numCols      int
	numRowGroups int
	rowsPerRG    int
	rowsPerBatch int
}

func (t *SerializeTestSuite) SetupTest() {
	t.numCols = 4
	t.numRowGroups = 4
	t.rowsPerRG = 50
	t.rowsPerBatch = 10
	t.SetupSchema(parquet.Repetitions.Optional, t.numCols)
}

func (t *SerializeTestSuite) fileSerializeTest(codec compress.Compression, expected compress.Compression) {
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)

	opts := make([]parquet.WriterProperty, 0)
	for i := 0; i < t.numCols; i++ {
		opts = append(opts, parquet.WithCompressionFor(t.Schema.Column(i).Name(), codec))
	}

	props := parquet.NewWriterProperties(opts...)

	writer := file.NewParquetWriter(sink, t.Schema.Root(), file.WithWriterProps(props))
	t.GenerateData(int64(t.rowsPerRG))

	t.serializeGeneratedData(writer)
	writer.FlushWithFooter()

	t.validateSerializedData(writer, sink, expected)

	t.serializeGeneratedData(writer)
	writer.Close()

	t.numRowGroups *= 2
	t.validateSerializedData(writer, sink, expected)
}

func (t *SerializeTestSuite) serializeGeneratedData(writer *file.Writer) {
	for rg := 0; rg < t.numRowGroups/2; rg++ {
		rgw := writer.AppendRowGroup()
		for col := 0; col < t.numCols; col++ {
			cw, _ := rgw.NextColumn()
			t.WriteBatchValues(cw, t.DefLevels, nil)
			cw.Close()
			// ensure column() api which is specific to bufferedrowgroups cannot be called
			t.Panics(func() { rgw.(file.BufferedRowGroupWriter).Column(col) })
		}
		rgw.Close()
	}

	// write half buffered row groups
	for rg := 0; rg < t.numRowGroups/2; rg++ {
		rgw := writer.AppendBufferedRowGroup()
		for batch := 0; batch < (t.rowsPerRG / t.rowsPerBatch); batch++ {
			for col := 0; col < t.numCols; col++ {
				cw, _ := rgw.Column(col)
				offset := batch * t.rowsPerBatch
				t.WriteBatchSubset(t.rowsPerBatch, offset, cw, t.DefLevels[offset:t.rowsPerBatch+offset], nil)
				// Ensure NextColumn api which is specific to RowGroup cannot be called
				t.Panics(func() { rgw.(file.SerialRowGroupWriter).NextColumn() })
			}
		}
		for col := 0; col < t.numCols; col++ {
			cw, _ := rgw.Column(col)
			cw.Close()
		}
		rgw.Close()
	}
}

func (t *SerializeTestSuite) validateSerializedData(writer *file.Writer, sink *encoding.BufferWriter, expected compress.Compression) {
	nrows := t.numRowGroups * t.rowsPerRG
	t.EqualValues(nrows, writer.NumRows())

	reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	t.NoError(err)
	t.Equal(t.numCols, reader.MetaData().Schema.NumColumns())
	t.Equal(t.numRowGroups, reader.NumRowGroups())
	t.EqualValues(nrows, reader.NumRows())

	for rg := 0; rg < t.numRowGroups; rg++ {
		rgr := reader.RowGroup(rg)
		t.Equal(t.numCols, rgr.NumColumns())
		t.EqualValues(t.rowsPerRG, rgr.NumRows())
		chunk, _ := rgr.MetaData().ColumnChunk(0)
		t.Equal(expected, chunk.Compression())

		valuesRead := int64(0)

		for i := 0; i < t.numCols; i++ {
			chunk, _ := rgr.MetaData().ColumnChunk(i)
			t.False(chunk.HasIndexPage())
			t.DefLevelsOut = make([]int16, t.rowsPerRG)
			t.RepLevelsOut = make([]int16, t.rowsPerRG)
			colReader, err := rgr.Column(i)
			t.NoError(err)
			t.SetupValuesOut(int64(t.rowsPerRG))
			valuesRead = t.ReadBatch(colReader, int64(t.rowsPerRG), 0, t.DefLevelsOut, t.RepLevelsOut)
			t.EqualValues(t.rowsPerRG, valuesRead)
			t.Equal(t.Values, t.ValuesOut)
			t.Equal(t.DefLevels, t.DefLevelsOut)
		}
	}
}

func (t *SerializeTestSuite) unequalNumRows(maxRows int64, rowsPerCol []int64) {
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	props := parquet.NewWriterProperties()
	writer := file.NewParquetWriter(sink, t.Schema.Root(), file.WithWriterProps(props))
	defer writer.Close()

	rgw := writer.AppendRowGroup()
	t.GenerateData(maxRows)
	for col := 0; col < t.numCols; col++ {
		cw, _ := rgw.NextColumn()
		t.WriteBatchSubset(int(rowsPerCol[col]), 0, cw, t.DefLevels[:rowsPerCol[col]], nil)
		cw.Close()
	}
	err := rgw.Close()
	t.Error(err)
	t.ErrorContains(err, "row mismatch for unbuffered row group")
}

func (t *SerializeTestSuite) unequalNumRowsBuffered(maxRows int64, rowsPerCol []int64) {
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	writer := file.NewParquetWriter(sink, t.Schema.Root())
	defer writer.Close()

	rgw := writer.AppendBufferedRowGroup()
	t.GenerateData(maxRows)
	for col := 0; col < t.numCols; col++ {
		cw, _ := rgw.Column(col)
		t.WriteBatchSubset(int(rowsPerCol[col]), 0, cw, t.DefLevels[:rowsPerCol[col]], nil)
		cw.Close()
	}
	err := rgw.Close()
	t.Error(err)
	t.ErrorContains(err, "row mismatch for buffered row group")
}

func (t *SerializeTestSuite) TestZeroRows() {
	t.NotPanics(func() {
		sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
		writer := file.NewParquetWriter(sink, t.Schema.Root())
		defer writer.Close()

		srgw := writer.AppendRowGroup()
		for col := 0; col < t.numCols; col++ {
			cw, _ := srgw.NextColumn()
			cw.Close()
		}
		srgw.Close()

		brgw := writer.AppendBufferedRowGroup()
		for col := 0; col < t.numCols; col++ {
			cw, _ := brgw.Column(col)
			cw.Close()
		}
		brgw.Close()
	})
}

func (t *SerializeTestSuite) TestTooManyColumns() {
	t.SetupSchema(parquet.Repetitions.Optional, 1)
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	writer := file.NewParquetWriter(sink, t.Schema.Root())
	rgw := writer.AppendRowGroup()

	rgw.NextColumn()                      // first column
	t.Panics(func() { rgw.NextColumn() }) // only one column!
}

func (t *SerializeTestSuite) TestRepeatedTooFewRows() {
	// optional and repeated, so definition and repetition levels
	t.SetupSchema(parquet.Repetitions.Repeated, 1)
	const nrows = 100
	t.GenerateData(nrows)

	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	writer := file.NewParquetWriter(sink, t.Schema.Root())

	rgw := writer.AppendRowGroup()
	t.RepLevels = make([]int16, nrows)
	for idx := range t.RepLevels {
		t.RepLevels[idx] = 0
	}

	cw, _ := rgw.NextColumn()
	t.WriteBatchValues(cw, t.DefLevels, t.RepLevels)
	cw.Close()

	t.RepLevels[3] = 1 // this makes it so that values 2 and 3 are a single row
	// as a result there's one too few rows in the result

	t.Panics(func() {
		cw, _ = rgw.NextColumn()
		t.WriteBatchValues(cw, t.DefLevels, t.RepLevels)
		cw.Close()
	})
}

func (t *SerializeTestSuite) TestTooFewRows() {
	rowsPerCol := []int64{100, 100, 100, 99}
	t.NotPanics(func() { t.unequalNumRows(100, rowsPerCol) })
	t.NotPanics(func() { t.unequalNumRowsBuffered(100, rowsPerCol) })
}

func (t *SerializeTestSuite) TestTooManyRows() {
	rowsPerCol := []int64{100, 100, 100, 101}
	t.NotPanics(func() { t.unequalNumRows(101, rowsPerCol) })
	t.NotPanics(func() { t.unequalNumRowsBuffered(101, rowsPerCol) })
}

func (t *SerializeTestSuite) TestSmallFile() {
	codecs := []compress.Compression{
		compress.Codecs.Uncompressed,
		compress.Codecs.Snappy,
		compress.Codecs.Brotli,
		compress.Codecs.Gzip,
		compress.Codecs.Zstd,
		compress.Codecs.Lz4Raw,
		// compress.Codecs.Lzo,
	}
	for _, c := range codecs {
		t.Run(c.String(), func() {
			t.NotPanics(func() { t.fileSerializeTest(c, c) })
		})
	}
}

func TestBufferedDisabledDictionary(t *testing.T) {
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	fields := schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, 1)}
	sc, _ := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, 0)
	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))

	writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	rgw := writer.AppendBufferedRowGroup()
	cwr, _ := rgw.Column(0)
	cw := cwr.(*file.Int32ColumnChunkWriter)
	cw.WriteBatch([]int32{1}, nil, nil)
	rgw.Close()
	writer.Close()

	buffer := sink.Finish()
	defer buffer.Release()
	reader, err := file.NewParquetReader(bytes.NewReader(buffer.Bytes()))
	assert.NoError(t, err)
	assert.EqualValues(t, 1, reader.NumRowGroups())
	rgReader := reader.RowGroup(0)
	assert.EqualValues(t, 1, rgReader.NumRows())
	chunk, _ := rgReader.MetaData().ColumnChunk(0)
	assert.False(t, chunk.HasDictionaryPage())
}

func TestBufferedMultiPageDisabledDictionary(t *testing.T) {
	const (
		valueCount = 10000
		pageSize   = 16384
	)
	for _, pageVersion := range []struct {
		name    string
		version parquet.DataPageVersion
	}{
		{name: "v1", version: parquet.DataPageV1},
		{name: "v2", version: parquet.DataPageV2},
	} {
		t.Run(pageVersion.name, func(t *testing.T) {
			sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
			props := parquet.NewWriterProperties(
				parquet.WithDictionaryDefault(false),
				parquet.WithDataPageVersion(pageVersion.version),
				parquet.WithDataPageSize(pageSize),
			)
			sc, _ := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
				schema.NewInt32Node("col", parquet.Repetitions.Optional, -1),
			}, -1)

			writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
			rgWriter := writer.AppendBufferedRowGroup()
			cwr, _ := rgWriter.Column(0)
			cw := cwr.(*file.Int32ColumnChunkWriter)
			valuesIn := make([]int32, 0, valueCount)
			defLevels := make([]int16, 0, valueCount)
			for i := int32(0); i < valueCount; i++ {
				valuesIn = append(valuesIn, (i%100)+1)
				defLevels = append(defLevels, 1)
			}
			_, err := cw.WriteBatch(valuesIn, defLevels, nil)
			assert.NoError(t, err)
			assert.NoError(t, rgWriter.Close())
			assert.NoError(t, writer.Close())
			buffer := sink.Finish()
			defer buffer.Release()

			reader, err := file.NewParquetReader(bytes.NewReader(buffer.Bytes()))
			assert.NoError(t, err)
			defer reader.Close()

			assert.EqualValues(t, 1, reader.NumRowGroups())
			valuesOut := make([]int32, valueCount)

			for r := 0; r < reader.NumRowGroups(); r++ {
				rgr := reader.RowGroup(r)
				assert.EqualValues(t, 1, rgr.NumColumns())
				assert.EqualValues(t, valueCount, rgr.NumRows())

				var totalRead int64
				col, err := rgr.Column(0)
				assert.NoError(t, err)
				colReader := col.(*file.Int32ColumnChunkReader)
				for colReader.HasNext() {
					total, _, err := colReader.ReadBatch(valueCount-totalRead, valuesOut[totalRead:], nil, nil)
					assert.NoError(t, err)
					totalRead += total
				}
				assert.EqualValues(t, valueCount, totalRead)
				assert.Equal(t, valuesIn, valuesOut)
			}
		})
	}
}

func TestAllNulls(t *testing.T) {
	sc, _ := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt32Node("nulls", parquet.Repetitions.Optional, -1),
	}, -1)
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)

	writer := file.NewParquetWriter(sink, sc)
	rgw := writer.AppendRowGroup()
	cwr, _ := rgw.NextColumn()
	cw := cwr.(*file.Int32ColumnChunkWriter)

	var (
		values    [3]int32
		defLevels = [...]int16{0, 0, 0}
	)

	cw.WriteBatch(values[:], defLevels[:], nil)
	cw.Close()
	rgw.Close()
	writer.Close()

	buffer := sink.Finish()
	defer buffer.Release()
	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	props.BufferedStreamEnabled = true

	reader, err := file.NewParquetReader(bytes.NewReader(buffer.Bytes()), file.WithReadProps(props))
	assert.NoError(t, err)

	rgr := reader.RowGroup(0)
	col, err := rgr.Column(0)
	assert.NoError(t, err)
	cr := col.(*file.Int32ColumnChunkReader)

	defLevels[0] = -1
	defLevels[1] = -1
	defLevels[2] = -1
	valRead, read, _ := cr.ReadBatch(3, values[:], defLevels[:], nil)
	assert.EqualValues(t, 3, valRead)
	assert.EqualValues(t, 0, read)
	assert.Equal(t, []int16{0, 0, 0}, defLevels[:])
}

func TestKeyValueMetadata(t *testing.T) {
	fields := schema.FieldList{
		schema.NewInt32Node("unused", parquet.Repetitions.Optional, -1),
	}
	sc, _ := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)
	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)

	writer := file.NewParquetWriter(sink, sc)

	testKey := "testKey"
	testValue := "testValue"
	writer.AppendKeyValueMetadata(testKey, testValue)
	writer.Close()

	buffer := sink.Finish()
	defer buffer.Release()
	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	props.BufferedStreamEnabled = true

	reader, err := file.NewParquetReader(bytes.NewReader(buffer.Bytes()), file.WithReadProps(props))
	assert.NoError(t, err)

	metadata := reader.MetaData()
	got := metadata.KeyValueMetadata().FindValue(testKey)
	require.NotNil(t, got)
	assert.Equal(t, testValue, *got)
}

func TestWriterTotalBytesAndCompressedBytes(t *testing.T) {
	fields := schema.FieldList{
		schema.NewInt32Node("col", parquet.Repetitions.Required, -1),
	}
	sc, _ := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)

	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
	writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))

	rgw := writer.AppendRowGroup()
	cwr, err := rgw.NextColumn()
	require.NoError(t, err)
	cw := cwr.(*file.Int32ColumnChunkWriter)

	values := []int32{1, 2, 3, 4, 5}
	_, err = cw.WriteBatch(values, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, writer.Close())

	// TotalBytesWritten should match the size of the underlying sink.
	buffer := sink.Finish()
	defer buffer.Release()
	require.Equal(t, int64(buffer.Len()), writer.TotalBytesWritten())

	// TotalCompressedBytes should match the sum of row group compressed sizes
	// reported in the file metadata.
	reader, err := file.NewParquetReader(bytes.NewReader(buffer.Bytes()))
	require.NoError(t, err)
	defer reader.Close()

	fileMeta := reader.MetaData()
	var totalCompressed int64
	for i := 0; i < fileMeta.NumRowGroups(); i++ {
		totalCompressed += fileMeta.RowGroup(i).TotalCompressedSize()
	}
	require.Equal(t, totalCompressed, writer.TotalCompressedBytes())
}

func createSerializeTestSuite(typ reflect.Type) suite.TestingSuite {
	return &SerializeTestSuite{PrimitiveTypedTest: testutils.NewPrimitiveTypedTest(typ)}
}

func TestSerialize(t *testing.T) {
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
	}
	for _, tt := range types {
		tt := tt
		t.Run(tt.typ.String(), func(t *testing.T) {
			t.Parallel()
			suite.Run(t, createSerializeTestSuite(tt.typ))
		})
	}
}

type errCloseWriter struct {
	sink *encoding.BufferWriter
}

func (c *errCloseWriter) Write(p []byte) (n int, err error) {
	return c.sink.Write(p)
}

func (c *errCloseWriter) Close() error {
	return fmt.Errorf("error during close")
}

func (c *errCloseWriter) Bytes() []byte {
	return c.sink.Bytes()
}

func TestCloseError(t *testing.T) {
	fields := schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, 1)}
	sc, _ := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, 0)
	sink := &errCloseWriter{sink: encoding.NewBufferWriter(0, memory.DefaultAllocator)}
	writer := file.NewParquetWriter(sink, sc)
	assert.Error(t, writer.Close())
}

func TestBatchedByteStreamSplitFileRoundtrip(t *testing.T) {
	input := []parquet.FixedLenByteArray{
		{1, 2},
		{3, 4},
		{5, 6},
		{7, 8},
	}

	size := len(input)
	chunk := size / 2

	props := parquet.NewWriterProperties(
		parquet.WithEncoding(parquet.Encodings.ByteStreamSplit),
		parquet.WithDictionaryDefault(false),
		parquet.WithBatchSize(int64(chunk)),
		parquet.WithDataPageSize(int64(size)*2),
	)

	field, err := schema.NewPrimitiveNodeLogical("f16", parquet.Repetitions.Required, schema.Float16LogicalType{}, parquet.Types.FixedLenByteArray, 2, 1)
	require.NoError(t, err)

	schema, err := schema.NewGroupNode("test", parquet.Repetitions.Required, schema.FieldList{field}, 0)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	writer := file.NewParquetWriter(sink, schema, file.WithWriterProps(props))

	rgw := writer.AppendRowGroup()
	cw, err := rgw.NextColumn()
	require.NoError(t, err)

	f16ColumnWriter, ok := cw.(*file.FixedLenByteArrayColumnChunkWriter)
	require.True(t, ok)

	nVals, err := f16ColumnWriter.WriteBatch(input[:chunk], nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, chunk, nVals)

	nVals, err = f16ColumnWriter.WriteBatch(input[chunk:], nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, chunk, nVals)

	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, writer.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	require.NoError(t, err)

	require.Equal(t, 1, rdr.NumRowGroups())
	require.EqualValues(t, size, rdr.NumRows())

	rgr := rdr.RowGroup(0)
	cr, err := rgr.Column(0)
	require.NoError(t, err)

	f16ColumnReader, ok := cr.(*file.FixedLenByteArrayColumnChunkReader)
	require.True(t, ok)

	output := make([]parquet.FixedLenByteArray, size)

	total, valuesRead, err := f16ColumnReader.ReadBatch(int64(chunk), output[:chunk], nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, chunk, total)
	require.EqualValues(t, chunk, valuesRead)

	total, valuesRead, err = f16ColumnReader.ReadBatch(int64(chunk), output[chunk:], nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, chunk, total)
	require.EqualValues(t, chunk, valuesRead)

	require.Equal(t, input, output)

	require.NoError(t, rdr.Close())
}

func TestLZ4RawFileRoundtrip(t *testing.T) {
	input := []int64{
		-1, 0, 1, 2, 3, 4, 5, 123456789, -123456789,
	}

	size := len(input)

	field, err := schema.NewPrimitiveNodeLogical("int64", parquet.Repetitions.Required, nil, parquet.Types.Int64, 0, 1)
	require.NoError(t, err)

	schema, err := schema.NewGroupNode("test", parquet.Repetitions.Required, schema.FieldList{field}, 0)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	writer := file.NewParquetWriter(sink, schema, file.WithWriterProps(parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Lz4Raw))))

	rgw := writer.AppendRowGroup()
	cw, err := rgw.NextColumn()
	require.NoError(t, err)

	i64ColumnWriter, ok := cw.(*file.Int64ColumnChunkWriter)
	require.True(t, ok)

	nVals, err := i64ColumnWriter.WriteBatch(input, nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, size, nVals)

	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, writer.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	require.NoError(t, err)

	require.Equal(t, 1, rdr.NumRowGroups())
	require.EqualValues(t, size, rdr.NumRows())

	rgr := rdr.RowGroup(0)
	cr, err := rgr.Column(0)
	require.NoError(t, err)

	i64ColumnReader, ok := cr.(*file.Int64ColumnChunkReader)
	require.True(t, ok)

	output := make([]int64, size)

	total, valuesRead, err := i64ColumnReader.ReadBatch(int64(size), output, nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, size, total)
	require.EqualValues(t, size, valuesRead)

	require.Equal(t, input, output)

	require.NoError(t, rdr.Close())
}

type ColumnIndexObject struct {
	nullPages     []bool
	minValues     [][]byte
	maxValues     [][]byte
	boundaryOrder metadata.BoundaryOrder
	nullCounts    []int64
}

func NewColumnIndexObject(colIdx metadata.ColumnIndex) (ret ColumnIndexObject) {
	if colIdx == nil {
		return
	}

	ret.nullPages = colIdx.GetNullPages()
	ret.minValues = colIdx.GetMinValues()
	ret.maxValues = colIdx.GetMaxValues()
	ret.boundaryOrder = colIdx.GetBoundaryOrder()
	if colIdx.IsSetNullCounts() {
		ret.nullCounts = colIdx.GetNullCounts()
	}
	return
}

func simpleEncode[T int32 | int64 | float32 | float64](val T) []byte {
	val = utils.ToLE(val)
	return unsafe.Slice((*byte)(unsafe.Pointer(&val)), unsafe.Sizeof(val))
}

type PageIndexRoundTripSuite struct {
	suite.Suite

	mem           *memory.CheckedAllocator
	buf           bytes.Buffer
	columnIndexes []ColumnIndexObject
	pageVersion   parquet.DataPageVersion
}

func (t *PageIndexRoundTripSuite) SetupTest() {
	t.mem = memory.NewCheckedAllocator(memory.NewGoAllocator())

	t.buf.Reset()
	t.columnIndexes = make([]ColumnIndexObject, 0)
}

func (t *PageIndexRoundTripSuite) TearDownTest() {
	t.mem.AssertSize(t.T(), 0)
}

func (t *PageIndexRoundTripSuite) writeFile(props *parquet.WriterProperties, tbl arrow.Table) {
	schema := tbl.Schema()
	arrWriterProps := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(t.mem))

	wr, err := pqarrow.NewFileWriter(schema, &t.buf, props, arrWriterProps)
	t.Require().NoError(err)

	t.Require().NoError(wr.WriteTable(tbl, tbl.NumRows()))
	t.Require().NoError(wr.Close())
}

func (t *PageIndexRoundTripSuite) readPageIndexes(expectNumRG, expectNumPages int, expectColsWithoutIdx []int) {
	rdr, err := file.NewParquetReader(bytes.NewReader(t.buf.Bytes()),
		file.WithReadProps(parquet.NewReaderProperties(t.mem)))
	t.Require().NoError(err)
	defer rdr.Close()

	fileMeta := rdr.MetaData()
	t.Equal(expectNumRG, fileMeta.NumRowGroups())

	pageIdxReader := rdr.GetPageIndexReader()
	t.Require().NotNil(pageIdxReader)

	offsetLowerBound := int64(0)
	for rg := range fileMeta.NumRowGroups() {
		rgIdxRdr, err := pageIdxReader.RowGroup(rg)
		t.Require().NoError(err)
		t.Require().NotNil(rgIdxRdr)

		rgReader := rdr.RowGroup(rg)
		t.Require().NotNil(rgReader)

		for col := range fileMeta.Schema.NumColumns() {
			colIdx, err := rgIdxRdr.GetColumnIndex(col)
			t.Require().NoError(err)

			t.columnIndexes = append(t.columnIndexes, NewColumnIndexObject(colIdx))
			expectNoPageIndex := slices.Contains(expectColsWithoutIdx, col)

			offsetIdx, err := rgIdxRdr.GetOffsetIndex(col)
			t.Require().NoError(err)
			if expectNoPageIndex {
				t.Nil(offsetIdx)
			} else {
				t.checkOffsetIndex(offsetIdx, expectNumPages, &offsetLowerBound)
			}

			// verify page stats are not written to page header if page index
			// is enabled
			pgRdr, err := rgReader.GetColumnPageReader(col)
			t.Require().NoError(err)
			t.Require().NotNil(pgRdr)

			for pgRdr.Next() {
				page := pgRdr.Page()
				t.Require().NotNil(page)

				if page.Type() == file.PageTypeDataPage || page.Type() == file.PageTypeDataPageV2 {
					stats := page.(file.DataPage).Statistics()
					t.Equalf(expectNoPageIndex, stats.IsSet(), "rg: %d, col: %d", rg, col)
				}
			}

			t.Require().NoError(pgRdr.Close())
			t.Require().NoError(pgRdr.Err())
		}
	}
}

func (t *PageIndexRoundTripSuite) checkOffsetIndex(offsetIdx metadata.OffsetIndex, expectNumPages int, offsetLowerBoundInOut *int64) {
	t.Require().NotNil(offsetIdx)
	locations := offsetIdx.GetPageLocations()
	t.Len(locations, expectNumPages)

	prevFirstRowIdx := int64(-1)
	for _, loc := range locations {
		// make sure first row index is ascending within a row group
		t.Greater(loc.FirstRowIndex, prevFirstRowIdx)
		// make sure page offset is ascending across the file
		t.GreaterOrEqual(loc.Offset, *offsetLowerBoundInOut)
		// make sure page size is positive
		t.Greater(loc.CompressedPageSize, int32(0))
		prevFirstRowIdx = loc.FirstRowIndex
		*offsetLowerBoundInOut = loc.Offset + int64(loc.CompressedPageSize)
	}
}

func (t *PageIndexRoundTripSuite) TestSimpleRoundTrip() {
	props := parquet.NewWriterProperties(parquet.WithAllocator(t.mem),
		parquet.WithDataPageVersion(t.pageVersion),
		parquet.WithPageIndexEnabled(true), parquet.WithMaxRowGroupLength(4))

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "c2", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64), Nullable: true},
	}, nil)

	tbl, err := array.TableFromJSON(t.mem, sc, []string{`[
		{"c0": 1,    "c1": "a",  "c2": [1]},
		{"c0": 2,    "c1": "b",  "c2": [1, 2]},
		{"c0": 3,    "c1": "c",  "c2": [null]},
		{"c0": null, "c1": "d",  "c2": []},
		{"c0": 5,    "c1": null, "c2": [3, 3, 3]},
		{"c0": 6,    "c1": "f",  "c2": null}
	]`})
	t.Require().NoError(err)
	defer tbl.Release()

	t.writeFile(props, tbl)
	t.readPageIndexes(2, 1, []int{})

	t.Equal(t.columnIndexes, []ColumnIndexObject{
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(1))},
			maxValues:     [][]byte{simpleEncode(int64(3))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{1},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{[]byte("a")},
			maxValues:     [][]byte{[]byte("d")},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(1))},
			maxValues:     [][]byte{simpleEncode(int64(2))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{2},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(5))},
			maxValues:     [][]byte{simpleEncode(int64(6))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{[]byte("f")},
			maxValues:     [][]byte{[]byte("f")},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{1},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(3))},
			maxValues:     [][]byte{simpleEncode(int64(3))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{1},
		},
	})
}

func (t *PageIndexRoundTripSuite) TestRoundTripWithStatsDisabled() {
	props := parquet.NewWriterProperties(parquet.WithAllocator(t.mem),
		parquet.WithDataPageVersion(t.pageVersion),
		parquet.WithPageIndexEnabled(true), parquet.WithStats(false))

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "c2", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64), Nullable: true},
	}, nil)

	tbl, err := array.TableFromJSON(t.mem, sc, []string{`[
		{"c0": 1,    "c1": "a",  "c2": [1]},
		{"c0": 2,    "c1": "b",  "c2": [1, 2]},
		{"c0": 3,    "c1": "c",  "c2": [null]},
		{"c0": null, "c1": "d",  "c2": []},
		{"c0": 5,    "c1": null, "c2": [3, 3, 3]},
		{"c0": 6,    "c1": "f",  "c2": null}
	]`})
	t.Require().NoError(err)
	defer tbl.Release()

	t.writeFile(props, tbl)
	t.readPageIndexes(1, 1, []int{})

	for _, colidx := range t.columnIndexes {
		t.Zero(colidx)
	}
}

func (t *PageIndexRoundTripSuite) TestRoundTripWithColumnStatsDisabled() {
	props := parquet.NewWriterProperties(parquet.WithAllocator(t.mem),
		parquet.WithDataPageVersion(t.pageVersion),
		parquet.WithPageIndexEnabled(true), parquet.WithStatsFor("c0", false),
		parquet.WithMaxRowGroupLength(4))

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "c2", Type: arrow.ListOf(arrow.PrimitiveTypes.Int64), Nullable: true},
	}, nil)

	tbl, err := array.TableFromJSON(t.mem, sc, []string{`[
		{"c0": 1,    "c1": "a",  "c2": [1]},
		{"c0": 2,    "c1": "b",  "c2": [1, 2]},
		{"c0": 3,    "c1": "c",  "c2": [null]},
		{"c0": null, "c1": "d",  "c2": []},
		{"c0": 5,    "c1": null, "c2": [3, 3, 3]},
		{"c0": 6,    "c1": "f",  "c2": null}
	]`})
	t.Require().NoError(err)
	defer tbl.Release()

	t.writeFile(props, tbl)
	t.readPageIndexes(2, 1, []int{})

	var emptyColIndex ColumnIndexObject
	t.Equal(t.columnIndexes, []ColumnIndexObject{
		emptyColIndex,
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{[]byte("a")},
			maxValues:     [][]byte{[]byte("d")},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(1))},
			maxValues:     [][]byte{simpleEncode(int64(2))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{2},
		},
		emptyColIndex,
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{[]byte("f")},
			maxValues:     [][]byte{[]byte("f")},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{1},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(3))},
			maxValues:     [][]byte{simpleEncode(int64(3))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{1},
		},
	})
}

func (t *PageIndexRoundTripSuite) TestDropLargeStats() {
	props := parquet.NewWriterProperties(parquet.WithAllocator(t.mem),
		parquet.WithDataPageVersion(t.pageVersion),
		parquet.WithPageIndexEnabled(true), parquet.WithMaxRowGroupLength(1),
		parquet.WithMaxStatsSize(20))

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	tbl, err := array.TableFromJSON(t.mem, sc, []string{`[
		{"c0": "short_string"},
		{"c0": "very_large_string_to_drop_stats"}
	]`})
	t.Require().NoError(err)
	defer tbl.Release()

	t.writeFile(props, tbl)
	t.readPageIndexes(2, 1, []int{})

	t.Equal(t.columnIndexes, []ColumnIndexObject{
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{[]byte("short_string")},
			maxValues:     [][]byte{[]byte("short_string")},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{},
	})
}

func (t *PageIndexRoundTripSuite) TestMultiplePages() {
	props := parquet.NewWriterProperties(parquet.WithAllocator(t.mem),
		parquet.WithDataPageVersion(t.pageVersion),
		parquet.WithPageIndexEnabled(true), parquet.WithDataPageSize(1))

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c1", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	tbl, err := array.TableFromJSON(t.mem, sc, []string{
		`[{"c0": 1, "c1": "a"},{"c0": 2, "c1": "b"}]`,
		`[{"c0": 3, "c1": "c"}, {"c0": 4, "c1": "d"}]`,
		`[{"c0": null, "c1": null}, {"c0": 6, "c1": "f"}]`,
		`[{"c0": null, "c1": null}, {"c0": null, "c1": null}]`,
	})
	t.Require().NoError(err)
	defer tbl.Release()

	t.writeFile(props, tbl)
	t.readPageIndexes(1, 4, []int{})

	t.Equal(t.columnIndexes, []ColumnIndexObject{
		{
			nullPages: []bool{false, false, false, true},
			minValues: [][]byte{
				simpleEncode(int64(1)), simpleEncode(int64(3)),
				simpleEncode(int64(6)),
				{},
			},
			maxValues: [][]byte{
				simpleEncode(int64(2)), simpleEncode(int64(4)),
				simpleEncode(int64(6)),
				{},
			},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0, 0, 1, 2},
		},
		{
			nullPages:     []bool{false, false, false, true},
			minValues:     [][]byte{[]byte("a"), []byte("c"), []byte("f"), {}},
			maxValues:     [][]byte{[]byte("b"), []byte("d"), []byte("f"), {}},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0, 0, 1, 2},
		},
	})
}

func (t *PageIndexRoundTripSuite) TestDoubleWithNaNs() {
	props := parquet.NewWriterProperties(parquet.WithAllocator(t.mem),
		parquet.WithDataPageVersion(t.pageVersion),
		parquet.WithPageIndexEnabled(true), parquet.WithMaxRowGroupLength(3))

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)

	bldr := array.NewFloat64Builder(t.mem)
	defer bldr.Release()

	chunks := make([]arrow.Array, 4)
	defer func() {
		for _, c := range chunks {
			if c != nil {
				c.Release()
			}
		}
	}()

	nan := math.NaN()
	bldr.AppendValues([]float64{1, nan, 0.1}, nil)
	chunks[0] = bldr.NewArray()
	bldr.AppendValues([]float64{0, nan, 0}, nil)
	chunks[1] = bldr.NewArray()
	bldr.AppendValues([]float64{math.Copysign(0, -1), nan, math.Copysign(0, -1)}, nil)
	chunks[2] = bldr.NewArray()
	bldr.AppendValues([]float64{nan, nan, nan}, nil)
	chunks[3] = bldr.NewArray()

	tbl := array.NewTableFromSlice(sc, [][]arrow.Array{chunks})
	defer tbl.Release()

	t.writeFile(props, tbl)
	t.readPageIndexes(4, 1, []int{})

	t.Equal(t.columnIndexes, []ColumnIndexObject{
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(float64(0.1))},
			maxValues:     [][]byte{simpleEncode(float64(1))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(math.Copysign(0, -1))},
			maxValues:     [][]byte{simpleEncode(float64(0))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(math.Copysign(0, -1))},
			maxValues:     [][]byte{simpleEncode(float64(0))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{}, // page with only NaN values does not have column index built
	})
}

func (t *PageIndexRoundTripSuite) TestEnablePerColumn() {
	props := parquet.NewWriterProperties(parquet.WithAllocator(t.mem),
		parquet.WithDataPageVersion(t.pageVersion),
		parquet.WithPageIndexEnabled(true),
		parquet.WithPageIndexEnabledFor("c0", true),
		parquet.WithPageIndexEnabledFor("c1", false))

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "c0", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c1", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "c2", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	tbl, err := array.TableFromJSON(t.mem, sc, []string{
		`[{"c0": 0, "c1": 1, "c2": 2}]`,
	})
	t.Require().NoError(err)
	defer tbl.Release()

	t.writeFile(props, tbl)
	t.readPageIndexes(1, 1, []int{1})

	t.Equal(t.columnIndexes, []ColumnIndexObject{
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(0))},
			maxValues:     [][]byte{simpleEncode(int64(0))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
		{}, // page index of c1 is disabled
		{
			nullPages:     []bool{false},
			minValues:     [][]byte{simpleEncode(int64(2))},
			maxValues:     [][]byte{simpleEncode(int64(2))},
			boundaryOrder: metadata.Ascending, nullCounts: []int64{0},
		},
	})
}

func TestPageIndexRoundTripSuite(t *testing.T) {
	t.Run("datapagev1", func(t *testing.T) {
		suite.Run(t, &PageIndexRoundTripSuite{pageVersion: parquet.DataPageV1})
	})
	t.Run("datapagev2", func(t *testing.T) {
		suite.Run(t, &PageIndexRoundTripSuite{pageVersion: parquet.DataPageV2})
	})
}

func TestColumnChunkBoundsObserver(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "value", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "other", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()

	long := string(bytes.Repeat([]byte("z"), int(parquet.DefaultMaxStatsSize)+1))
	b.Field(0).(*array.StringBuilder).AppendValues(
		[]string{"a", long, "", "", long, long, "", ""},
		[]bool{true, true, false, false, true, true, true, true},
	)
	b.Field(1).(*array.StringBuilder).AppendValues(
		[]string{"", "", "b", "d", "", "", "", ""},
		[]bool{true, true, true, true, false, false, false, false},
	)
	rec := b.NewRecordBatch()
	defer rec.Release()

	for _, buffered := range []bool{false, true} {
		name := "serial"
		if buffered {
			name = "buffered"
		}
		t.Run(name, func(t *testing.T) {
			write := func(opts ...parquet.WriterProperty) []byte {
				var buf bytes.Buffer
				props := parquet.NewWriterProperties(append([]parquet.WriterProperty{parquet.WithMaxRowGroupLength(2)}, opts...)...)
				w, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.DefaultWriterProps())
				require.NoError(t, err)
				if buffered {
					require.NoError(t, w.WriteBuffered(rec))
				} else {
					require.NoError(t, w.Write(rec))
				}
				require.NoError(t, w.Close())
				return buf.Bytes()
			}

			type bound struct {
				rowGroup, column int
				path, min, max   string
			}
			var bounds []bound
			observer := parquet.WithColumnChunkBoundsObserver(func(b parquet.ColumnChunkBounds) {
				bounds = append(bounds, bound{b.RowGroup, b.Column, b.Path.String(), string(b.Min), string(b.Max)})
			})
			data := write(observer)
			require.ElementsMatch(t, []bound{
				{0, 0, "value", "a", long},
				{0, 1, "other", "", ""},
				{1, 1, "other", "b", "d"},
				{2, 0, "value", long, long},
				{3, 0, "value", "", ""},
			}, bounds)
			require.Equal(t, write(), data)

			r, err := file.NewParquetReader(bytes.NewReader(data))
			require.NoError(t, err)
			defer r.Close()
			require.Equal(t, 4, r.NumRowGroups())
			meta := r.MetaData()
			first := meta.RowGroups[0].Columns[0].MetaData.Statistics
			require.Equal(t, []byte("a"), first.MinValue)
			require.False(t, first.IsSetMaxValue())
			oversized := meta.RowGroups[2].Columns[0].MetaData.Statistics
			require.False(t, oversized.IsSetMinValue())
			require.False(t, oversized.IsSetMaxValue())

			bounds = nil
			statsOff := parquet.WithStatsFor("value", false)
			require.Equal(t, write(statsOff), write(statsOff, observer))
			require.ElementsMatch(t, []bound{{0, 1, "other", "", ""}, {1, 1, "other", "b", "d"}}, bounds)
		})
	}
}

func TestWriteBloomFilters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	input1 := []parquet.ByteArray{
		parquet.ByteArray("hello"),
		parquet.ByteArray("world"),
		parquet.ByteArray("hello"),
		parquet.ByteArray("parquet"),
	}

	input2 := []parquet.ByteArray{
		parquet.ByteArray("foo"),
		parquet.ByteArray("bar"),
		parquet.ByteArray("baz"),
		parquet.ByteArray("columns"),
	}

	size := len(input1)
	chunk := size / 2

	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithDictionaryDefault(false),
		parquet.WithBloomFilterEnabledFor("col1", true),
		parquet.WithBatchSize(int64(chunk)),
	)

	field1, err := schema.NewPrimitiveNode("col1", parquet.Repetitions.Required,
		parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	field2, err := schema.NewPrimitiveNode("col2", parquet.Repetitions.Required,
		parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	sc, err := schema.NewGroupNode("test", parquet.Repetitions.Required,
		schema.FieldList{field1, field2}, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, mem)
	defer sink.Release()
	writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))

	rgw := writer.AppendRowGroup()
	cwr, err := rgw.NextColumn()
	require.NoError(t, err)

	cw, ok := cwr.(*file.ByteArrayColumnChunkWriter)
	require.True(t, ok)

	nVals, err := cw.WriteBatch(input1[:chunk], nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, chunk, nVals)

	nVals, err = cw.WriteBatch(input1[chunk:], nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, chunk, nVals)

	cwr, err = rgw.NextColumn()
	require.NoError(t, err)
	cw, ok = cwr.(*file.ByteArrayColumnChunkWriter)
	require.True(t, ok)

	nVals, err = cw.WriteBatch(input2, nil, nil)
	require.NoError(t, err)
	require.EqualValues(t, size, nVals)

	require.NoError(t, cwr.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, writer.Close())

	rdr, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	require.NoError(t, err)
	defer rdr.Close()

	bloom := rdr.GetBloomFilterReader()
	bloomRgr, err := bloom.RowGroup(0)
	require.NoError(t, err)

	filter, err := bloomRgr.GetColumnBloomFilter(1)
	require.NoError(t, err)
	require.Nil(t, filter) // no filter written for col2

	filter, err = bloomRgr.GetColumnBloomFilter(0)
	require.NoError(t, err)
	require.NotNil(t, filter)

	byteArrayFilter := metadata.TypedBloomFilter[parquet.ByteArray]{BloomFilter: filter}
	assert.True(t, byteArrayFilter.Check(parquet.ByteArray("hello")))
	assert.True(t, byteArrayFilter.Check(parquet.ByteArray("world")))
	assert.True(t, byteArrayFilter.Check(parquet.ByteArray("parquet")))
	assert.False(t, byteArrayFilter.Check(parquet.ByteArray("foo")))
	assert.False(t, byteArrayFilter.Check(parquet.ByteArray("bar")))
	assert.False(t, byteArrayFilter.Check(parquet.ByteArray("baz")))
}

func TestWriteDictionaryBloomFilterAfterFallback(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	values := []parquet.ByteArray{
		parquet.ByteArray("alpha"),
		parquet.ByteArray("beta"),
		parquet.ByteArray("alpha"),
	}
	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithDictionaryDefault(true),
		parquet.WithDictionaryPageSizeLimit(1),
		parquet.WithBloomFilterEnabledFor("values", true),
		parquet.WithBloomFilterNDVFor("values", 2),
	)
	field := schema.NewByteArrayNode("values", parquet.Repetitions.Required, -1)
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{field}, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, mem)
	defer sink.Release()
	writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	rowGroup := writer.AppendRowGroup()
	column, err := rowGroup.NextColumn()
	require.NoError(t, err)
	_, err = column.(*file.ByteArrayColumnChunkWriter).WriteBatch(values, nil, nil)
	require.NoError(t, err)
	require.NoError(t, column.Close())
	require.NoError(t, rowGroup.Close())
	require.NoError(t, writer.Close())

	reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	require.NoError(t, err)
	defer reader.Close()
	bloomReader := reader.GetBloomFilterReader()
	rowGroupBloom, err := bloomReader.RowGroup(0)
	require.NoError(t, err)
	require.NoError(t, rowGroupBloom.VisitColumnBloomFilter(0, func(filter metadata.BloomFilter) error {
		typedFilter := metadata.TypedBloomFilter[parquet.ByteArray]{BloomFilter: filter}
		assert.True(t, typedFilter.Check(parquet.ByteArray("alpha")))
		assert.True(t, typedFilter.Check(parquet.ByteArray("beta")))
		return nil
	}))
}

func TestWriteBloomFilterColumnKeyEncryption(t *testing.T) {
	const (
		footerKey = "0123456789012345"
		columnKey = "1234567890123450"
	)

	for _, plaintextFooter := range []bool{false, true} {
		t.Run(fmt.Sprintf("plaintext_footer=%t", plaintextFooter), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			encOpts := []parquet.EncryptOption{
				parquet.WithFooterKeyID("kf"),
				parquet.WithEncryptedColumns(parquet.ColumnPathToEncryptionPropsMap{
					"values": parquet.NewColumnEncryptionProperties("values",
						parquet.WithKey(columnKey), parquet.WithKeyID("kc")),
				}),
			}
			if plaintextFooter {
				encOpts = append(encOpts, parquet.WithPlaintextFooter())
			}
			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(footerKey, encOpts...)),
				parquet.WithBloomFilterEnabledFor("values", true),
			)

			field := schema.NewByteArrayNode("values", parquet.Repetitions.Required, -1)
			sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{field}, -1)
			require.NoError(t, err)

			sink := encoding.NewBufferWriter(0, mem)
			defer sink.Release()
			writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
			rowGroup, err := writer.AppendRowGroupChecked()
			require.NoError(t, err)
			column, err := rowGroup.NextColumn()
			require.NoError(t, err)
			_, err = column.(*file.ByteArrayColumnChunkWriter).WriteBatch(
				[]parquet.ByteArray{parquet.ByteArray("alpha"), parquet.ByteArray("beta")}, nil, nil)
			require.NoError(t, err)
			require.NoError(t, column.Close())
			require.NoError(t, rowGroup.Close())
			require.NoError(t, writer.Close())

			readProps := parquet.NewReaderProperties(mem)
			readProps.FileDecryptProps = parquet.NewFileDecryptionProperties(
				parquet.WithFooterKey(footerKey),
				parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{
					"values": parquet.NewColumnDecryptionProperties("values", parquet.WithDecryptKey(columnKey)),
				}))
			reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()), file.WithReadProps(readProps))
			require.NoError(t, err)
			defer reader.Close()

			rowGroupBloom, err := reader.GetBloomFilterReader().RowGroup(0)
			require.NoError(t, err)
			filter, err := rowGroupBloom.GetColumnBloomFilter(0)
			require.NoError(t, err)
			require.NotNil(t, filter)

			typedFilter := metadata.TypedBloomFilter[parquet.ByteArray]{BloomFilter: filter}
			assert.True(t, typedFilter.Check(parquet.ByteArray("alpha")))
			assert.True(t, typedFilter.Check(parquet.ByteArray("beta")))
			assert.False(t, typedFilter.Check(parquet.ByteArray("gamma")))
		})
	}
}

func TestWriteDictionaryBloomFilterAcrossPages(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	values := []int32{7, 42, 7, 99, 42, 7}
	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithDictionaryDefault(true),
		parquet.WithDataPageSize(1),
		parquet.WithBatchSize(2),
		parquet.WithBloomFilterEnabledFor("values", true),
		parquet.WithBloomFilterNDVFor("values", 3),
	)
	field := schema.NewInt32Node("values", parquet.Repetitions.Required, -1)
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{field}, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, mem)
	defer sink.Release()
	writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	rowGroup := writer.AppendRowGroup()
	column, err := rowGroup.NextColumn()
	require.NoError(t, err)
	_, err = column.(*file.Int32ColumnChunkWriter).WriteBatch(values, nil, nil)
	require.NoError(t, err)
	require.NoError(t, column.Close())
	require.NoError(t, rowGroup.Close())
	require.NoError(t, writer.Close())

	reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	require.NoError(t, err)
	defer reader.Close()
	rowGroupBloom, err := reader.GetBloomFilterReader().RowGroup(0)
	require.NoError(t, err)
	require.NoError(t, rowGroupBloom.VisitColumnBloomFilter(0, func(filter metadata.BloomFilter) error {
		typedFilter := metadata.TypedBloomFilter[int32]{BloomFilter: filter}
		assert.True(t, typedFilter.Check(7))
		assert.True(t, typedFilter.Check(42))
		assert.True(t, typedFilter.Check(99))
		return nil
	}))
}

// TestBufferedStreamDictionaryCompressed tests the fix for issue #619
// where BufferedStreamEnabled=true with dictionary encoding and compression
// caused "dict spaced eof exception" and "snappy: corrupt input" errors.
// This was due to a bug in the decompress() method that read from the wrong buffer.
func TestBufferedStreamDictionaryCompressed(t *testing.T) {
	// Create schema with a string column that will use dictionary encoding
	fields := schema.FieldList{
		schema.NewByteArrayNode("dict_col", parquet.Repetitions.Required, -1),
		schema.NewInt32Node("value_col", parquet.Repetitions.Required, -1),
	}
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)

	sink := encoding.NewBufferWriter(0, memory.DefaultAllocator)
	defer sink.Release()

	// Write with dictionary encoding and Snappy compression
	props := parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(true),
		parquet.WithCompression(compress.Codecs.Snappy),
	)

	writer := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	rgWriter := writer.AppendBufferedRowGroup()

	// Write dictionary column with repeated values to trigger dictionary encoding
	dictCol, err := rgWriter.Column(0)
	require.NoError(t, err)
	dictWriter := dictCol.(*file.ByteArrayColumnChunkWriter)

	const numValues = 1000
	dictValues := make([]parquet.ByteArray, numValues)
	for i := 0; i < numValues; i++ {
		// Use only 10 unique values to ensure dictionary encoding is used
		dictValues[i] = parquet.ByteArray(fmt.Sprintf("value_%d", i%10))
	}
	_, err = dictWriter.WriteBatch(dictValues, nil, nil)
	require.NoError(t, err)

	// Write value column
	valueCol, err := rgWriter.Column(1)
	require.NoError(t, err)
	valueWriter := valueCol.(*file.Int32ColumnChunkWriter)

	values := make([]int32, numValues)
	for i := 0; i < numValues; i++ {
		values[i] = int32(i)
	}
	_, err = valueWriter.WriteBatch(values, nil, nil)
	require.NoError(t, err)

	require.NoError(t, rgWriter.Close())
	require.NoError(t, writer.Close())

	buffer := sink.Finish()
	defer buffer.Release()

	// Verify dictionary page was written
	reader, err := file.NewParquetReader(bytes.NewReader(buffer.Bytes()))
	require.NoError(t, err)
	defer reader.Close()

	rgReader := reader.RowGroup(0)
	chunk, err := rgReader.MetaData().ColumnChunk(0)
	require.NoError(t, err)
	assert.True(t, chunk.HasDictionaryPage(), "Expected dictionary page to be written")

	// Now read with BufferedStreamEnabled=true (the issue #619 condition)
	readProps := parquet.NewReaderProperties(memory.DefaultAllocator)
	readProps.BufferSize = 1024
	readProps.BufferedStreamEnabled = true

	bufferedReader, err := file.NewParquetReader(bytes.NewReader(buffer.Bytes()), file.WithReadProps(readProps))
	require.NoError(t, err)
	defer bufferedReader.Close()

	// Read the data back
	bufferedRgReader := bufferedReader.RowGroup(0)
	assert.EqualValues(t, numValues, bufferedRgReader.NumRows())

	// Read dictionary column
	dictColReader, err := bufferedRgReader.Column(0)
	require.NoError(t, err)
	dictChunkReader := dictColReader.(*file.ByteArrayColumnChunkReader)

	readDictValues := make([]parquet.ByteArray, numValues)
	defLevels := make([]int16, numValues)
	repLevels := make([]int16, numValues)

	total, valuesRead, err := dictChunkReader.ReadBatch(int64(numValues), readDictValues, defLevels, repLevels)
	require.NoError(t, err, "Should not get 'dict spaced eof exception' or 'snappy: corrupt input'")
	assert.EqualValues(t, numValues, total)
	assert.EqualValues(t, numValues, valuesRead)

	// Verify the data is correct
	for i := 0; i < numValues; i++ {
		expected := parquet.ByteArray(fmt.Sprintf("value_%d", i%10))
		assert.Equal(t, expected, readDictValues[i], "Value mismatch at index %d", i)
	}

	// Read value column to ensure it also works
	valueColReader, err := bufferedRgReader.Column(1)
	require.NoError(t, err)
	valueChunkReader := valueColReader.(*file.Int32ColumnChunkReader)

	readValues := make([]int32, numValues)
	total, valuesRead, err = valueChunkReader.ReadBatch(int64(numValues), readValues, defLevels, repLevels)
	require.NoError(t, err)
	assert.EqualValues(t, numValues, total)
	assert.EqualValues(t, numValues, valuesRead)

	for i := 0; i < numValues; i++ {
		assert.Equal(t, int32(i), readValues[i])
	}
}

// flakyMagicSink models a transient I/O failure on the first Write call,
// the failure mode reported in apache/arrow-go#820 for cloud-storage upload
// writers. Set firstErr to fail with that error on the first Write, or set
// short to true to return n=len(p)-1, nil on the first Write. All subsequent
// writes succeed and forward to the embedded buffer.
type flakyMagicSink struct {
	buf      bytes.Buffer
	writes   int
	firstErr error
	short    bool
}

func (f *flakyMagicSink) Write(p []byte) (int, error) {
	f.writes++
	if f.writes == 1 {
		if f.firstErr != nil {
			return 0, f.firstErr
		}
		if f.short {
			return len(p) - 1, nil
		}
	}
	return f.buf.Write(p)
}

type controlledSink struct {
	buf       bytes.Buffer
	failAfter int
	failErr   error
	short     bool
}

func (s *controlledSink) Write(p []byte) (int, error) {
	if s.failAfter >= 0 {
		if s.failAfter == 0 {
			if s.short {
				return len(p) - 1, nil
			}
			return 0, s.failErr
		}
		s.failAfter--
	}
	return s.buf.Write(p)
}

func newSingleColumnSchema(t *testing.T) *schema.GroupNode {
	t.Helper()
	fields := schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, 1)}
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, 0)
	require.NoError(t, err)
	return sc
}

func newTwoColumnSchema(t *testing.T) *schema.GroupNode {
	t.Helper()
	fields := schema.FieldList{
		schema.NewInt32Node("col0", parquet.Repetitions.Required, 1),
		schema.NewInt32Node("col1", parquet.Repetitions.Required, 1),
	}
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, 0)
	require.NoError(t, err)
	return sc
}

func TestAppendRowGroupCheckedPropagatesCloseError(t *testing.T) {
	closeErr := errors.New("row group close failed")
	sink := &controlledSink{failAfter: -1}
	writer, err := file.NewParquetWriterWithError(sink, newSingleColumnSchema(t),
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))))
	require.NoError(t, err)

	rgw, err := writer.AppendRowGroupChecked()
	require.NoError(t, err)
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1}, []int16{1}, nil)
	require.NoError(t, err)

	sink.failErr = closeErr
	sink.failAfter = 0
	_, err = writer.AppendRowGroupChecked()
	require.ErrorIs(t, err, closeErr)
	require.Zero(t, writer.NumRows())
	require.ErrorIs(t, writer.Close(), closeErr)
	_, err = file.NewParquetReader(bytes.NewReader(sink.buf.Bytes()))
	require.Error(t, err)
}

func TestBufferedRowGroupPropagatesShortWrite(t *testing.T) {
	sink := &controlledSink{failAfter: -1}
	writer, err := file.NewParquetWriterWithError(sink, newSingleColumnSchema(t),
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))))
	require.NoError(t, err)

	rgw, err := writer.AppendBufferedRowGroupChecked()
	require.NoError(t, err)
	cw, err := rgw.Column(0)
	require.NoError(t, err)
	_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1}, []int16{1}, nil)
	require.NoError(t, err)

	sink.short = true
	sink.failAfter = 0
	require.ErrorIs(t, rgw.Close(), io.ErrShortWrite)
	require.ErrorIs(t, writer.Close(), io.ErrShortWrite)
	_, err = file.NewParquetReader(bytes.NewReader(sink.buf.Bytes()))
	require.Error(t, err)
}

func TestFlushWithFooterPropagatesPageIndexWriteError(t *testing.T) {
	pageIndexErr := errors.New("page index write failed")
	sink := &controlledSink{failAfter: -1}
	props := parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(false),
		parquet.WithPageIndexEnabled(true),
	)
	writer, err := file.NewParquetWriterWithError(sink, newTwoColumnSchema(t), file.WithWriterProps(props))
	require.NoError(t, err)

	rgw, err := writer.AppendRowGroupChecked()
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{int32(i)}, []int16{1}, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
	}
	require.NoError(t, rgw.Close())

	sink.failErr = pageIndexErr
	sink.failAfter = 1
	require.ErrorIs(t, writer.FlushWithFooter(), pageIndexErr)
	require.ErrorIs(t, writer.Close(), pageIndexErr)
	_, err = file.NewParquetReader(bytes.NewReader(sink.buf.Bytes()))
	require.Error(t, err)
}

func TestRowGroupClosePropagatesMetadataFinishError(t *testing.T) {
	var sink bytes.Buffer
	writer, err := file.NewParquetWriterWithError(&sink, newSingleColumnSchema(t),
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))))
	require.NoError(t, err)

	rgw, err := writer.AppendRowGroupChecked()
	require.NoError(t, err)

	require.ErrorContains(t, rgw.Close(), "only 0 out of 1 columns are initialized")
	require.ErrorContains(t, writer.Close(), "only 0 out of 1 columns are initialized")
}

func TestFlushWithFooterKeepsPageIndexBuilderAppendable(t *testing.T) {
	var sink bytes.Buffer
	props := parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(false),
		parquet.WithPageIndexEnabled(true),
	)
	writer, err := file.NewParquetWriterWithError(&sink, newSingleColumnSchema(t), file.WithWriterProps(props))
	require.NoError(t, err)

	writeRowGroup := func(value int32) {
		rgw, err := writer.AppendRowGroupChecked()
		require.NoError(t, err)
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{value}, []int16{1}, nil)
		require.NoError(t, err)
		require.NoError(t, rgw.Close())
	}

	writeRowGroup(1)
	require.NoError(t, writer.FlushWithFooter())
	writeRowGroup(2)
	require.NoError(t, writer.Close())

	reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	require.NoError(t, err)
	defer reader.Close()
	require.Equal(t, 2, reader.NumRowGroups())
	for i := 0; i < reader.NumRowGroups(); i++ {
		colMeta, err := reader.MetaData().RowGroup(i).ColumnChunk(0)
		require.NoError(t, err)
		require.NotNil(t, colMeta.GetColumnIndexLocation())
		require.NotNil(t, colMeta.GetOffsetIndexLocation())
	}
}

func TestFlushWithFooterDoesNotRewriteBloomFilters(t *testing.T) {
	for _, tc := range []struct {
		name     string
		adaptive bool
	}{
		{name: "fixed", adaptive: false},
		{name: "adaptive", adaptive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			var sink bytes.Buffer
			opts := []parquet.WriterProperty{
				parquet.WithAllocator(mem),
				parquet.WithDictionaryDefault(false),
				parquet.WithBloomFilterEnabled(true),
			}
			if tc.adaptive {
				opts = append(opts, parquet.WithAdaptiveBloomFilterEnabled(true))
			}

			writer, err := file.NewParquetWriterWithError(&sink, newSingleColumnSchema(t),
				file.WithWriterProps(parquet.NewWriterProperties(opts...)))
			require.NoError(t, err)

			writeRowGroup := func(value int32) {
				rgw, err := writer.AppendRowGroupChecked()
				require.NoError(t, err)
				cw, err := rgw.NextColumn()
				require.NoError(t, err)
				_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{value}, []int16{1}, nil)
				require.NoError(t, err)
				require.NoError(t, rgw.Close())
			}

			writeRowGroup(11)
			require.NoError(t, writer.FlushWithFooter())

			metaMid, err := writer.FileMetadata()
			require.NoError(t, err)
			cc0Mid, err := metaMid.RowGroup(0).ColumnChunk(0)
			require.NoError(t, err)
			rg0OffsetAfterFlush := cc0Mid.BloomFilterOffset()
			require.Greater(t, rg0OffsetAfterFlush, int64(0))

			writeRowGroup(22)
			require.NoError(t, writer.Close())

			reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
			require.NoError(t, err)
			defer reader.Close()
			require.Equal(t, 2, reader.NumRowGroups())

			cc0Final, err := reader.MetaData().RowGroup(0).ColumnChunk(0)
			require.NoError(t, err)
			assert.Equal(t, rg0OffsetAfterFlush, cc0Final.BloomFilterOffset(),
				"row group 0 bloom filter must not be rewritten on subsequent flush")

			bfr := reader.GetBloomFilterReader()
			for rg, wantVal := range []int32{11, 22} {
				rgbf, err := bfr.RowGroup(rg)
				require.NoError(t, err)
				require.NoError(t, rgbf.VisitColumnBloomFilter(0, func(bf metadata.BloomFilter) error {
					require.NotNil(t, bf)
					tbf := metadata.TypedBloomFilter[int32]{BloomFilter: bf}
					assert.True(t, tbf.Check(wantVal))
					return nil
				}))
			}
		})
	}
}

func TestNewParquetWriterWithError_Success(t *testing.T) {
	var buf bytes.Buffer
	writer, err := file.NewParquetWriterWithError(&buf, newSingleColumnSchema(t))
	require.NoError(t, err)
	require.NotNil(t, writer)
	require.NoError(t, writer.Close())
}

func TestNewParquetWriterWithError_FirstWriteFails(t *testing.T) {
	sink := &flakyMagicSink{firstErr: io.ErrUnexpectedEOF}
	writer, err := file.NewParquetWriterWithError(sink, newSingleColumnSchema(t))
	require.Error(t, err)
	require.Nil(t, writer)
	require.True(t, errors.Is(err, io.ErrUnexpectedEOF),
		"expected returned error to wrap io.ErrUnexpectedEOF, got %v", err)
}

func TestNewParquetWriterWithError_FirstWriteShortWrites(t *testing.T) {
	sink := &flakyMagicSink{short: true}
	writer, err := file.NewParquetWriterWithError(sink, newSingleColumnSchema(t))
	require.Error(t, err)
	require.Nil(t, writer)
	require.Contains(t, err.Error(), "short write of magic number")
}

func TestNewParquetWriter_PreservesPanicMessage(t *testing.T) {
	sink := &flakyMagicSink{firstErr: io.ErrUnexpectedEOF}

	defer func() {
		r := recover()
		require.NotNil(t, r, "NewParquetWriter should panic on first-write failure")
		msg, ok := r.(string)
		require.True(t, ok, "panic value should remain a string for back-compat (got %T)", r)
		require.Equal(t, "failed to write magic number", msg)
	}()

	_ = file.NewParquetWriter(sink, newSingleColumnSchema(t))
	t.Fatalf("expected NewParquetWriter to panic, but it returned normally")
}

func TestPqarrowNewFileWriter_PropagatesInitError(t *testing.T) {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "f", Type: arrow.PrimitiveTypes.Int32}}, nil)
	sink := &flakyMagicSink{firstErr: io.ErrUnexpectedEOF}

	writer, err := pqarrow.NewFileWriter(arrowSchema, sink,
		parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.Error(t, err)
	require.Nil(t, writer)
	require.True(t, errors.Is(err, io.ErrUnexpectedEOF),
		"expected returned error to wrap io.ErrUnexpectedEOF, got %v", err)
}

func TestPqarrowNewFileWriter_PropagatesShortWrite(t *testing.T) {
	arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "f", Type: arrow.PrimitiveTypes.Int32}}, nil)
	sink := &flakyMagicSink{short: true}

	writer, err := pqarrow.NewFileWriter(arrowSchema, sink,
		parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.Error(t, err)
	require.Nil(t, writer)
	require.Contains(t, err.Error(), "short write of magic number")
}

const (
	encryptedOrdinalLimit = math.MaxInt16 + 1
	ordinalLimitKey       = "0123456789012345"
)

func encryptionOpt(columns ...string) parquet.WriterProperty {
	var opts []parquet.EncryptOption
	if len(columns) > 0 {
		cols := parquet.ColumnPathToEncryptionPropsMap{}
		for _, c := range columns {
			cols[c] = parquet.NewColumnEncryptionProperties(c)
		}
		opts = append(opts, parquet.WithEncryptedColumns(cols))
	}
	return parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(ordinalLimitKey, opts...))
}

func newWideSchema(t *testing.T, n int) *schema.GroupNode {
	t.Helper()
	fields := make(schema.FieldList, n)
	for i := range fields {
		fields[i] = schema.NewInt32Node("c"+strconv.Itoa(i), parquet.Repetitions.Required, -1)
	}
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)
	return sc
}

func TestEncryptedRowGroupLimit(t *testing.T) {
	sc := newSingleColumnSchema(t)

	for _, buffered := range []bool{false, true} {
		name := "serial row group after the limit is refused and Close writes the rest"
		if buffered {
			name = "buffered row group after the limit is refused and Close writes the rest"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			props := parquet.NewWriterProperties(parquet.WithAllocator(mem),
				parquet.WithDataPageSize(1), parquet.WithBatchSize(1), encryptionOpt())
			var buf bytes.Buffer
			w, err := file.NewParquetWriterWithError(&buf, sc, file.WithWriterProps(props))
			require.NoError(t, err)

			for range encryptedOrdinalLimit - 1 {
				rgw, err := w.AppendRowGroupChecked()
				require.NoError(t, err)
				cw, err := rgw.NextColumn()
				require.NoError(t, err)
				_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1}, nil, nil)
				require.NoError(t, err)
			}

			// The last allowed row group holds flushed pages and a dictionary
			// that only Close releases.
			var cw file.ColumnChunkWriter
			if buffered {
				rgw, err := w.AppendBufferedRowGroupChecked()
				require.NoError(t, err)
				cw, err = rgw.Column(0)
				require.NoError(t, err)
			} else {
				rgw, err := w.AppendRowGroupChecked()
				require.NoError(t, err)
				cw, err = rgw.NextColumn()
				require.NoError(t, err)
			}
			_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1, 2, 3}, nil, nil)
			require.NoError(t, err)

			if buffered {
				_, err = w.AppendBufferedRowGroupChecked()
			} else {
				_, err = w.AppendRowGroupChecked()
			}
			require.ErrorContains(t, err, "more than 32768 row groups")
			require.Equal(t, encryptedOrdinalLimit, w.NumRowGroups())

			require.NoError(t, w.Close())
			assert.Equal(t, encryptedOrdinalLimit+2, w.NumRows())
			mem.AssertSize(t, 0)

			rp := parquet.NewReaderProperties(nil)
			rp.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(ordinalLimitKey))
			r, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(rp))
			require.NoError(t, err)
			assert.Equal(t, encryptedOrdinalLimit, r.NumRowGroups())
			assert.EqualValues(t, encryptedOrdinalLimit+2, r.NumRows())
		})
	}

	t.Run("unencrypted files are not limited", func(t *testing.T) {
		lastRowGroup := -1
		props := parquet.NewWriterProperties(
			parquet.WithDictionaryDefault(false),
			parquet.WithColumnChunkBoundsObserver(func(b parquet.ColumnChunkBounds) {
				lastRowGroup = b.RowGroup
			}),
		)
		w, err := file.NewParquetWriterWithError(io.Discard, sc, file.WithWriterProps(props))
		require.NoError(t, err)
		for range encryptedOrdinalLimit + 1 {
			rgw, err := w.AppendRowGroupChecked()
			require.NoError(t, err)
			cw, err := rgw.NextColumn()
			require.NoError(t, err)
			_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1}, nil, nil)
			require.NoError(t, err)
		}
		require.NoError(t, w.Close())
		require.Equal(t, encryptedOrdinalLimit, lastRowGroup)
	})
}

func TestEncryptedColumnLimit(t *testing.T) {
	newWriter := func(w io.Writer, columns int, opts ...parquet.WriterProperty) (*file.Writer, error) {
		return file.NewParquetWriterWithError(w, newWideSchema(t, columns),
			file.WithWriterProps(parquet.NewWriterProperties(opts...)))
	}

	t.Run("last allowed encrypted column is accepted", func(t *testing.T) {
		w, err := newWriter(io.Discard, encryptedOrdinalLimit, encryptionOpt())
		require.NoError(t, err)
		require.NoError(t, w.Close())
	})

	t.Run("encrypted column after the limit is rejected before any write", func(t *testing.T) {
		var buf bytes.Buffer
		w, err := newWriter(&buf, encryptedOrdinalLimit+1, encryptionOpt())
		require.ErrorContains(t, err, "cannot encrypt column")
		require.Nil(t, w)
		require.Zero(t, buf.Len())
	})

	t.Run("only the encrypted columns are checked", func(t *testing.T) {
		w, err := newWriter(io.Discard, encryptedOrdinalLimit+1, encryptionOpt("c0"))
		require.NoError(t, err)
		require.NoError(t, w.Close())
	})

	t.Run("unencrypted files are not limited", func(t *testing.T) {
		w, err := newWriter(io.Discard, encryptedOrdinalLimit+1)
		require.NoError(t, err)
		require.NoError(t, w.Close())
	})

	t.Run("an encrypted column inside the wide range is rejected", func(t *testing.T) {
		_, err := newWriter(io.Discard, encryptedOrdinalLimit+3, encryptionOpt("c32769"))
		require.ErrorContains(t, err, `cannot encrypt column "c32769"`)
	})
}

type byteLimitSink struct {
	buf   bytes.Buffer
	limit int
}

var errSinkFull = errors.New("sink full")

func (s *byteLimitSink) Write(p []byte) (int, error) {
	if room := s.limit - s.buf.Len(); len(p) > room {
		s.buf.Write(p[:max(room, 0)])
		return max(room, 0), errSinkFull
	}
	return s.buf.Write(p)
}

func newPlainAndDictStringSchema(t *testing.T) *schema.GroupNode {
	t.Helper()
	fields := schema.FieldList{
		schema.Must(schema.NewPrimitiveNodeLogical("plain", parquet.Repetitions.Optional,
			schema.StringLogicalType{}, parquet.Types.ByteArray, -1, -1)),
		schema.Must(schema.NewPrimitiveNodeLogical("dict", parquet.Repetitions.Optional,
			schema.StringLogicalType{}, parquet.Types.ByteArray, -1, -1)),
	}
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, fields, 0)
	require.NoError(t, err)
	return sc
}

func writeStringColumn(cw file.ColumnChunkWriter) error {
	const n = 300
	values := make([]parquet.ByteArray, n)
	defLevels := make([]int16, n)
	for i := range values {
		values[i] = parquet.ByteArray("value-" + strconv.Itoa(i%10))
		defLevels[i] = 1
	}
	_, err := cw.(*file.ByteArrayColumnChunkWriter).WriteBatch(values, defLevels, nil)
	return err
}

func TestWriterReleasesBuffersWhenSinkFails(t *testing.T) {
	writeFile := func(t *testing.T, mem memory.Allocator, sink io.Writer, buffered bool) error {
		props := parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithDictionaryDefault(true),
			parquet.WithDictionaryFor("plain", false),
			parquet.WithDataPageSize(1024),
			parquet.WithBatchSize(100),
		)
		writer, err := file.NewParquetWriterWithError(sink, newPlainAndDictStringSchema(t), file.WithWriterProps(props))
		require.NoError(t, err)

		if buffered {
			rgw, err := writer.AppendBufferedRowGroupChecked()
			require.NoError(t, err)
			for i := 0; i < rgw.NumColumns(); i++ {
				cw, err := rgw.Column(i)
				require.NoError(t, err)
				require.NoError(t, writeStringColumn(cw))
			}
		} else {
			rgw, err := writer.AppendRowGroupChecked()
			require.NoError(t, err)
			for i := 0; i < rgw.NumColumns(); i++ {
				cw, err := rgw.NextColumn()
				if err == nil {
					err = writeStringColumn(cw)
				}
				if err != nil {
					return errors.Join(err, writer.Close())
				}
			}
		}
		return writer.Close()
	}

	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("buffered=%t", buffered), func(t *testing.T) {
			var full writeOffsetsSink
			require.NoError(t, writeFile(t, memory.DefaultAllocator, &full, buffered))

			for _, limit := range sinkFailureLimits(t, &full) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				err := writeFile(t, mem, &byteLimitSink{limit: limit}, buffered)
				require.ErrorIs(t, err, errSinkFull, "limit %d", limit)
				mem.AssertSize(t, 0)
				if t.Failed() {
					t.Fatalf("buffers leaked when the sink fails after %d of %d bytes", limit, full.Len())
				}
			}
		})
	}
}

func TestRowGroupCloseDiscardsColumnsOnRowMismatch(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		t.Run(fmt.Sprintf("buffered=%t", buffered), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithDictionaryFor("plain", false),
				parquet.WithDataPageSize(1024),
				parquet.WithBatchSize(100),
			)
			var sink bytes.Buffer
			writer, err := file.NewParquetWriterWithError(&sink, newPlainAndDictStringSchema(t), file.WithWriterProps(props))
			require.NoError(t, err)

			var rgw file.RowGroupWriter
			nextColumn := func(i int) file.ColumnChunkWriter {
				var cw file.ColumnChunkWriter
				if buffered {
					cw, err = rgw.(file.BufferedRowGroupWriter).Column(i)
				} else {
					cw, err = rgw.(file.SerialRowGroupWriter).NextColumn()
				}
				require.NoError(t, err)
				return cw
			}
			if buffered {
				rgw, err = writer.AppendBufferedRowGroupChecked()
			} else {
				rgw, err = writer.AppendRowGroupChecked()
			}
			require.NoError(t, err)

			first := nextColumn(0)
			require.NoError(t, writeStringColumn(first))
			last := nextColumn(1)
			_, err = last.(*file.ByteArrayColumnChunkWriter).WriteBatch(
				[]parquet.ByteArray{parquet.ByteArray("a")}, []int16{1}, nil)
			require.NoError(t, err)

			written := sink.Len()
			require.ErrorContains(t, rgw.Close(), "row mismatch")
			require.NoError(t, first.Close())
			require.NoError(t, last.Close())
			require.ErrorContains(t, writer.Close(), "row mismatch")
			require.Equal(t, written, sink.Len(), "bytes written after the row count mismatch")
			mem.AssertSize(t, 0)
		})
	}
}

// writeOffsetsSink records where each Write starts, which marks every page
// header, page body and footer boundary of the written file.
type writeOffsetsSink struct {
	bytes.Buffer
	starts []int
}

func (s *writeOffsetsSink) Write(p []byte) (int, error) {
	s.starts = append(s.starts, s.Len())
	return s.Buffer.Write(p)
}

// sinkFailureLimits returns the byte counts after which to fail the sink:
// one byte either side of every page and column chunk boundary of the file
// in full, plus a stride sample of everything in between.
func sinkFailureLimits(t *testing.T, full *writeOffsetsSink) []int {
	t.Helper()
	const stride = 37
	boundaries := slices.Clone(full.starts)
	rdr, err := file.NewParquetReader(bytes.NewReader(full.Bytes()))
	require.NoError(t, err)
	defer rdr.Close()
	for i := 0; i < rdr.NumRowGroups(); i++ {
		rg := rdr.MetaData().RowGroup(i)
		for j := 0; j < rg.NumColumns(); j++ {
			col, err := rg.ColumnChunk(j)
			require.NoError(t, err)
			start := col.DataPageOffset()
			if col.HasDictionaryPage() {
				boundaries = append(boundaries, int(col.DictionaryPageOffset()))
				start = min(start, col.DictionaryPageOffset())
			}
			boundaries = append(boundaries, int(col.DataPageOffset()), int(start+col.TotalCompressedSize()))
		}
	}
	for off := 0; off < full.Len(); off += stride {
		boundaries = append(boundaries, off)
	}

	var limits []int
	for _, b := range boundaries {
		for _, limit := range []int{b - 1, b, b + 1} {
			if limit >= 4 && limit < full.Len() {
				limits = append(limits, limit)
			}
		}
	}
	slices.Sort(limits)
	return slices.Compact(limits)
}

func TestEncryptedPageLimitClose(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		dictionary, buffered bool
	}{
		{"PlainSerial", false, false},
		{"DictionarySerial", true, false},
		{"DictionaryBuffered", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			const key = "0123456789012345"
			props := parquet.NewWriterProperties(parquet.WithAllocator(mem),
				parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(key)),
				parquet.WithDictionaryDefault(tc.dictionary),
				parquet.WithDictionaryCostFallbackFor("col", false),
				parquet.WithBatchSize(1), parquet.WithDataPageSize(1))
			sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required,
				schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, -1)}, -1)
			require.NoError(t, err)
			var buf bytes.Buffer
			writer := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))
			var rg file.RowGroupWriter
			var col file.ColumnChunkWriter
			if tc.buffered {
				group := writer.AppendBufferedRowGroup()
				rg = group
				col, err = group.Column(0)
			} else {
				group := writer.AppendRowGroup()
				rg = group
				col, err = group.NextColumn()
			}
			require.NoError(t, err)
			_, writeErr := col.(*file.Int32ColumnChunkWriter).WriteBatch(make([]int32, 32770), nil, nil)
			if tc.dictionary {
				require.NoError(t, writeErr)
				if tc.buffered {
					writeErr = rg.Close()
				} else {
					writeErr = col.Close()
				}
			}
			require.ErrorContains(t, writeErr, "more than 32767 pages")
			failedSize := buf.Len()
			for i := 0; i < 2; i++ {
				assert.ErrorContains(t, col.Close(), "more than 32767 pages", "column close %d", i)
				assert.ErrorContains(t, rg.Close(), "more than 32767 pages", "row group close %d", i)
				assert.ErrorContains(t, writer.Close(), "more than 32767 pages", "file close %d", i)
			}
			assert.ErrorContains(t, writer.FlushWithFooter(), "more than 32767 pages")
			assert.Equal(t, failedSize, buf.Len(), "close must not append a footer")
			readProps := parquet.NewReaderProperties(memory.DefaultAllocator)
			readProps.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(key))
			_, readErr := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(readProps))
			assert.Error(t, readErr, "failed writes must not produce a readable footer")
		})
	}
}
