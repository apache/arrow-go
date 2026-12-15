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
	"errors"
	"io"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	shared_utils "github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

type shortPageSink struct {
	data        []byte
	pos         int64
	headerShort bool
}

func (s *shortPageSink) Tell() int64 { return s.pos }

func (s *shortPageSink) Write(p []byte) (int, error) {
	n := len(p)
	if s.headerShort || bytes.Equal(p, s.data) {
		n--
	}
	s.pos += int64(n)
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func TestSerializedPageWriterRejectsShortHeaderWrites(t *testing.T) {
	sink := &shortPageSink{headerShort: true, pos: 17}
	writer, err := NewPageWriter(sink, compress.Codecs.Uncompressed,
		compress.DefaultCompressionLevel, nil, -1, -1, memory.DefaultAllocator, false, nil, nil)
	require.NoError(t, err)

	buf := memory.NewBufferBytes([]byte("page body"))
	defer buf.Release()
	_, err = writer.WriteDictionaryPage(NewDictionaryPage(buf, 1, parquet.Encodings.Plain))
	require.ErrorIs(t, err, io.ErrShortWrite)
	serialized := writer.(*serializedPageWriter)
	require.Zero(t, serialized.NumValues())
	require.Zero(t, serialized.DictionaryPageOffset())
}

func TestSerializedPageWriterRejectsShortWrites(t *testing.T) {
	data := []byte("page body")

	tests := []struct {
		name        string
		wantWritten int64
		write       func(PageWriter, *memory.Buffer) (int64, error)
	}{
		{
			name:        "dictionary page",
			wantWritten: 0,
			write: func(writer PageWriter, data *memory.Buffer) (int64, error) {
				return writer.WriteDictionaryPage(NewDictionaryPage(data, 1, parquet.Encodings.Plain))
			},
		},
		{
			name:        "data page",
			wantWritten: int64(len(data) - 1),
			write: func(writer PageWriter, data *memory.Buffer) (int64, error) {
				return writer.WriteDataPage(NewDataPageV1(data, 1, parquet.Encodings.Plain,
					parquet.Encodings.RLE, parquet.Encodings.RLE, int32(data.Len())))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sink := &shortPageSink{data: data, pos: 17}
			writer, err := NewPageWriter(sink, compress.Codecs.Uncompressed,
				compress.DefaultCompressionLevel, nil, -1, -1, memory.DefaultAllocator, false, nil, nil)
			require.NoError(t, err)

			buf := memory.NewBufferBytes(data)
			defer buf.Release()
			written, err := tt.write(writer, buf)
			require.True(t, errors.Is(err, io.ErrShortWrite))
			require.Equal(t, tt.wantWritten, written)
			serialized := writer.(*serializedPageWriter)
			require.Zero(t, serialized.NumValues())
			require.Zero(t, serialized.DictionaryPageOffset())
			require.Zero(t, serialized.DataPageoffset())
		})
	}
}

type discardTellSink struct {
	pos int64
}

func (s *discardTellSink) Tell() int64 { return s.pos }
func (s *discardTellSink) Write(p []byte) (int, error) {
	s.pos += int64(len(p))
	return len(p), nil
}

func TestSerializedPageWriterDataPageOffsetPageOrdinalWrap(t *testing.T) {
	sink := &discardTellSink{pos: 4}
	writer, err := NewPageWriter(sink, compress.Codecs.Uncompressed,
		compress.DefaultCompressionLevel, nil, -1, -1, memory.DefaultAllocator, false, nil, nil)
	require.NoError(t, err)

	buf := memory.NewBufferBytes([]byte("page body"))
	defer buf.Release()

	page := NewDataPageV1(buf, 1, parquet.Encodings.Plain,
		parquet.Encodings.RLE, parquet.Encodings.RLE, int32(buf.Len()))

	for i := 0; i < 65537; i++ {
		_, err := writer.WriteDataPage(page)
		require.NoError(t, err)
	}

	serialized := writer.(*serializedPageWriter)
	require.Equal(t, int64(4), serialized.DataPageoffset())
	require.Equal(t, int32(65537), serialized.pageOrdinal)
}

func TestSerializedPageWriterEncryptionRejectsMoreThanMaxInt16Pages(t *testing.T) {
	const key = "0123456789012345"
	encProps := parquet.NewFileEncryptionProperties(key)
	fileEnc := encryption.NewFileEncryptor(encProps, memory.DefaultAllocator)

	sink := &discardTellSink{pos: 4}
	writer, err := NewPageWriter(sink, compress.Codecs.Uncompressed,
		compress.DefaultCompressionLevel, nil, 0, 0, memory.DefaultAllocator, false,
		fileEnc.GetColumnMetaEncryptor("col"), fileEnc.GetColumnDataEncryptor("col"))
	require.NoError(t, err)

	serialized := writer.(*serializedPageWriter)
	serialized.pageOrdinal = math.MaxInt16

	buf := memory.NewBufferBytes([]byte("page body"))
	defer buf.Release()
	page := NewDataPageV1(buf, 1, parquet.Encodings.Plain,
		parquet.Encodings.RLE, parquet.Encodings.RLE, int32(buf.Len()))

	_, err = writer.WriteDataPage(page)
	require.NoError(t, err)
	require.Equal(t, int32(math.MaxInt16+1), serialized.pageOrdinal)

	_, err = writer.WriteDataPage(page)
	require.Error(t, err)
	require.Contains(t, err.Error(), "encrypted parquet files cannot have more than 32767 pages per chunk")
}

// failingFlushEncoder fails its first FlushValues call and works afterwards,
// so only a kept error can make a later Close fail.
type failingFlushEncoder struct {
	encoding.Int32Encoder
	failed bool
}

func (e *failingFlushEncoder) FlushValues() (encoding.Buffer, error) {
	if !e.failed {
		e.failed = true
		return nil, errors.New("flush values failed")
	}
	return e.Int32Encoder.FlushValues()
}

// A FlushCurrentPage failure other than a page write must also stay on the
// column, so Close does not finish a chunk that is missing data.
func TestWriteBatchFlushErrorIsKeptForClose(t *testing.T) {
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, -1)}, -1)
	require.NoError(t, err)
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(false), parquet.WithDataPageSize(1))
	writer := NewParquetWriter(&buf, sc, WithWriterProps(props))
	rg := writer.AppendRowGroup()
	col, err := rg.NextColumn()
	require.NoError(t, err)
	w := col.(*Int32ColumnChunkWriter)
	w.currentEncoder = &failingFlushEncoder{Int32Encoder: w.currentEncoder.(encoding.Int32Encoder)}

	_, err = w.WriteBatch([]int32{1, 2, 3}, nil, nil)
	require.ErrorContains(t, err, "flush values failed")
	failedSize := buf.Len()
	for i := 0; i < 2; i++ {
		require.ErrorContains(t, w.Close(), "flush values failed", "column close %d", i)
		require.ErrorContains(t, rg.Close(), "flush values failed", "row group close %d", i)
		require.ErrorContains(t, writer.Close(), "flush values failed", "file close %d", i)
	}
	require.Equal(t, failedSize, buf.Len(), "close must not append a footer")
	_, readErr := NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.Error(t, readErr, "failed writes must not produce a readable footer")
}

// The exported FlushCurrentPage keeps its failure too.
func TestExplicitFlushCurrentPageErrorIsKeptForClose(t *testing.T) {
	sc, err := schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{schema.NewInt32Node("col", parquet.Repetitions.Required, -1)}, -1)
	require.NoError(t, err)
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))
	writer := NewParquetWriter(&buf, sc, WithWriterProps(props))
	rg := writer.AppendRowGroup()
	col, err := rg.NextColumn()
	require.NoError(t, err)
	w := col.(*Int32ColumnChunkWriter)
	_, err = w.WriteBatch([]int32{1, 2, 3}, nil, nil)
	require.NoError(t, err)
	w.currentEncoder = &failingFlushEncoder{Int32Encoder: w.currentEncoder.(encoding.Int32Encoder)}

	require.ErrorContains(t, w.FlushCurrentPage(), "flush values failed")
	failedSize := buf.Len()
	require.ErrorContains(t, w.Close(), "flush values failed")
	require.ErrorContains(t, writer.Close(), "flush values failed")
	require.Equal(t, failedSize, buf.Len(), "close must not append a footer")
}

func TestSerializedPageWriterCompressedDictionaryPageWithAndWithoutEncryption(t *testing.T) {
	payload := bytes.Repeat([]byte("dictionary-entry-value-0123456789"), 256)

	for _, encrypted := range []bool{false, true} {
		name := "unencrypted"
		if encrypted {
			name = "encrypted"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			var (
				metaEnc, dataEnc encryption.Encryptor
				fileDec          encryption.FileDecryptor
			)
			if encrypted {
				const key = "0123456789012345"
				encProps := parquet.NewFileEncryptionProperties(key)
				fileEnc := encryption.NewFileEncryptor(encProps, mem)
				metaEnc = fileEnc.GetColumnMetaEncryptor("col")
				dataEnc = fileEnc.GetColumnDataEncryptor("col")

				decProps := parquet.NewFileDecryptionProperties(parquet.WithFooterKey(key))
				fileDec = encryption.NewFileDecryptor(decProps, encProps.FileAad(), encProps.Algorithm().Algo, "", mem)
			}

			var out1, out2 bytes.Buffer
			sink1 := &utils.TellWrapper{Writer: &out1}
			writer, err := NewPageWriter(sink1, compress.Codecs.Zstd,
				compress.DefaultCompressionLevel, nil, 0, 0, mem, false, metaEnc, dataEnc)
			require.NoError(t, err)

			buf := memory.NewBufferBytes(payload)
			defer buf.Release()
			page := NewDictionaryPage(buf, 256, parquet.Encodings.Plain)

			n1, err := writer.WriteDictionaryPage(page)
			require.NoError(t, err)
			require.Equal(t, int(n1), out1.Len())

			sink2 := &utils.TellWrapper{Writer: &out2}
			require.NoError(t, writer.Reset(sink2, compress.Codecs.Zstd,
				compress.DefaultCompressionLevel, nil, 0, 1, metaEnc, dataEnc))
			n2, err := writer.WriteDictionaryPage(page)
			require.NoError(t, err)
			require.Equal(t, int(n2), out2.Len())
			if !encrypted {
				require.Equal(t, out1.Bytes(), out2.Bytes())
			}

			for colOrd, raw := range [][]byte{out1.Bytes(), out2.Bytes()} {
				var ctx *CryptoContext
				if encrypted {
					ctx = &CryptoContext{
						StartDecryptWithDictionaryPage: true,
						RowGroupOrdinal:                0,
						ColumnOrdinal:                  int16(colOrd),
						MetaDecryptor:                  fileDec.GetFooterDecryptorForColumnMeta(""),
						DataDecryptor:                  fileDec.GetFooterDecryptorForColumnData(""),
					}
				}
				pr, err := NewPageReader(shared_utils.NewByteReader(raw), 256, compress.Codecs.Zstd, mem, ctx)
				require.NoError(t, err)
				require.True(t, pr.Next())
				got, ok := pr.Page().(*DictionaryPage)
				require.True(t, ok)
				require.Equal(t, int32(256), got.NumValues())
				require.Equal(t, payload, got.Data())
				require.False(t, pr.Next())
				require.NoError(t, pr.Err())
				require.NoError(t, pr.Close())
			}
		})
	}
}
