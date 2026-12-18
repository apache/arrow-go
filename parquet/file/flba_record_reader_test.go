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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func makeFLBARecordValues(n, width int, seed byte) [][]byte {
	vals := make([][]byte, n)
	for i := range n {
		b := make([]byte, width)
		for j := range width {
			b[j] = byte((i*17+j*5)&0xff) ^ seed
		}
		vals[i] = b
	}
	return vals
}

func writeFLBAParquetFile(t *testing.T, mem memory.Allocator, width int32, nullable bool, enc parquet.Encoding, useDict bool, pageSize, batchSize int64, rgs [][][]byte) []byte {
	t.Helper()
	rep := parquet.Repetitions.Required
	if nullable {
		rep = parquet.Repetitions.Optional
	}
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{
		schema.NewFixedLenByteArrayNode("flba", rep, width, -1),
	}, -1)))

	opts := []parquet.WriterProperty{
		parquet.WithCompression(compress.Codecs.Uncompressed),
		parquet.WithDataPageSize(pageSize),
		parquet.WithDictionaryDefault(useDict),
		parquet.WithAllocator(mem),
	}
	if batchSize > 0 {
		opts = append(opts, parquet.WithBatchSize(batchSize))
	}
	if !useDict {
		opts = append(opts, parquet.WithEncodingFor("flba", enc))
	}

	var buf bytes.Buffer
	pw := NewParquetWriter(&buf, sc.Root(), WithWriterProps(parquet.NewWriterProperties(opts...)))
	for _, rows := range rgs {
		rgw := pw.AppendRowGroup()
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		var defLevels []int16
		if nullable {
			defLevels = make([]int16, len(rows))
		}
		nonNull := make([]parquet.FixedLenByteArray, 0, len(rows))
		for i, v := range rows {
			if v != nil {
				if nullable {
					defLevels[i] = 1
				}
				nonNull = append(nonNull, v)
			}
		}
		_, err = cw.(*FixedLenByteArrayColumnChunkWriter).WriteBatch(nonNull, defLevels, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
		require.NoError(t, rgw.Close())
	}
	require.NoError(t, pw.Close())
	return buf.Bytes()
}

func openFLBARecordReader(t *testing.T, mem memory.Allocator, data []byte, streaming bool, width int) (*Reader, RecordReader) {
	t.Helper()
	rprops := parquet.NewReaderProperties(mem)
	rprops.PageStreamingEnabled = streaming
	rdr, err := NewParquetReader(bytes.NewReader(data), WithReadProps(rprops))
	require.NoError(t, err)
	descr := rdr.MetaData().Schema.Column(0)
	rr := NewRecordReader(descr, LevelInfo{DefLevel: descr.MaxDefinitionLevel()}, &arrow.FixedSizeBinaryType{ByteWidth: width}, mem, nil)
	return rdr, rr
}

func assertEmptyFLBAChunks(t *testing.T, brr BinaryRecordReader) {
	t.Helper()
	chunks := brr.GetBuilderChunks()
	require.Len(t, chunks, 1)
	require.Zero(t, chunks[0].Len())
	chunks[0].Release()
}

func assertFLBAChunksEqual(t *testing.T, chunks []arrow.Array, want [][]byte) {
	t.Helper()
	defer func() {
		for _, ch := range chunks {
			ch.Release()
		}
	}()
	row := 0
	for _, ch := range chunks {
		arr := ch.(*array.FixedSizeBinary)
		for i := range arr.Len() {
			if want[row] == nil {
				require.True(t, arr.IsNull(i), "row %d expected null", row)
			} else {
				require.False(t, arr.IsNull(i), "row %d expected non-null", row)
				require.Equal(t, want[row], arr.Value(i), "row %d mismatch", row)
			}
			row++
		}
	}
	require.Equal(t, len(want), row)
}

func TestFLBARecordReaderEncodingsAndStreaming(t *testing.T) {
	const width = 16
	encodings := []struct {
		name      string
		enc       parquet.Encoding
		useDict   bool
		streaming bool
	}{
		{"Plain", parquet.Encodings.Plain, false, false},
		{"PlainStreaming", parquet.Encodings.Plain, false, true},
		{"RLEDict", parquet.Encodings.Plain, true, false},
		{"ByteStreamSplit", parquet.Encodings.ByteStreamSplit, false, false},
		{"DeltaByteArray", parquet.Encodings.DeltaByteArray, false, false},
	}

	for _, tc := range encodings {
		for _, nullable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/nullable=%t", tc.name, nullable), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				rgs := [][][]byte{
					makeFLBARecordValues(120, width, 0x10),
					makeFLBARecordValues(75, width, 0x30),
				}
				for _, rows := range rgs {
					if tc.useDict {
						for i := range rows {
							rows[i] = rows[i%7]
						}
					}
					if nullable {
						for i := 0; i < len(rows); i += 5 {
							rows[i] = nil
						}
					}
				}

				data := writeFLBAParquetFile(t, mem, width, nullable, tc.enc, tc.useDict, 256, 0, rgs)
				rdr, rr := openFLBARecordReader(t, mem, data, tc.streaming, width)
				defer func() { require.NoError(t, rdr.Close()) }()
				defer rr.Release()
				brr := rr.(BinaryRecordReader)

				for rgIdx, rows := range rgs {
					pr, err := rdr.RowGroup(rgIdx).GetColumnPageReader(0)
					require.NoError(t, err)
					rr.SetPageReader(pr)

					mid := len(rows) / 2
					for _, part := range [][][]byte{rows[:mid], rows[mid:]} {
						n, err := rr.ReadRecords(int64(len(part)))
						require.NoError(t, err)
						require.Equal(t, int64(len(part)), n)
						assertFLBAChunksEqual(t, brr.GetBuilderChunks(), part)
						rr.Reset()
					}
				}
			})
		}
	}
}

func TestFLBARecordReaderMultiPageMixedDenseAndSpaced(t *testing.T) {
	const (
		width = 8
		seg   = 64
		total = seg * 4
	)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// 4 segments: dense -> mixed nulls -> dense -> all nulls.
	rows := makeFLBARecordValues(total, width, 0x77)
	for i := range total {
		if (i/seg == 1 && i%3 == 0) || i/seg == 3 {
			rows[i] = nil
		}
	}

	data := writeFLBAParquetFile(t, mem, width, true, parquet.Encodings.Plain, false, 128, 32, [][][]byte{rows})
	rdr, rr := openFLBARecordReader(t, mem, data, false, width)
	defer func() { require.NoError(t, rdr.Close()) }()
	defer rr.Release()

	pr, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	rr.SetPageReader(pr)

	n, err := rr.ReadRecords(int64(total))
	require.NoError(t, err)
	require.Equal(t, int64(total), n)
	assertFLBAChunksEqual(t, rr.(BinaryRecordReader).GetBuilderChunks(), rows)
}

func TestFLBARecordReaderEmptyResetAndDoubleGetBuilderChunks(t *testing.T) {
	const width = 4
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	rows := makeFLBARecordValues(12, width, 0x55)
	rows[1], rows[6], rows[10] = nil, nil, nil
	data := writeFLBAParquetFile(t, mem, width, true, parquet.Encodings.Plain, false, 256, 0, [][][]byte{rows})
	rdr, rr := openFLBARecordReader(t, mem, data, false, width)
	defer func() { require.NoError(t, rdr.Close()) }()
	defer rr.Release()
	brr := rr.(BinaryRecordReader)

	// Empty GetBuilderChunks before any reads, after Reserve, and repeated.
	assertEmptyFLBAChunks(t, brr)
	require.NoError(t, rr.Reserve(32))
	assertEmptyFLBAChunks(t, brr)
	assertEmptyFLBAChunks(t, brr)

	// Populated GetBuilderChunks -> immediate empty GetBuilderChunks -> second nullable batch
	// while retaining the first array verifies buffer ownership isolation.
	pr, err := rdr.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	rr.SetPageReader(pr)
	n, err := rr.ReadRecords(4)
	require.NoError(t, err)
	require.Equal(t, int64(4), n)
	firstChunks := brr.GetBuilderChunks()
	assertEmptyFLBAChunks(t, brr)

	rr.Reset()
	n, err = rr.ReadRecords(4)
	require.NoError(t, err)
	require.Equal(t, int64(4), n)
	secondChunks := brr.GetBuilderChunks()
	assertFLBAChunksEqual(t, firstChunks, rows[:4])
	assertFLBAChunksEqual(t, secondChunks, rows[4:8])

	// Reset() before GetBuilderChunks() discards unread rows cleanly.
	rr.Reset()
	n, err = rr.ReadRecords(4)
	require.NoError(t, err)
	require.Equal(t, int64(4), n)
	rr.Reset()
	assertEmptyFLBAChunks(t, brr)
}

func TestFLBARecordReaderDecodeErrorRollback(t *testing.T) {
	const width = 4
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	chunk := append(
		serializePage(t, dataPageSpec(4, format.Encoding_PLAIN, []byte("aaaabbbbccccdddd"))),
		serializePage(t, dataPageSpec(4, format.Encoding_PLAIN, []byte("eeeeffff")))...,
	)

	descr := schema.NewColumn(schema.NewFixedLenByteArrayNode("flba", parquet.Repetitions.Required, width, -1), 0, 0)
	rr := NewRecordReader(descr, LevelInfo{}, &arrow.FixedSizeBinaryType{ByteWidth: width}, mem, nil)
	defer rr.Release()

	pr, err := NewPageReader(utils.NewByteReader(chunk), 8, compress.Codecs.Uncompressed, mem, nil)
	require.NoError(t, err)
	rr.SetPageReader(pr)

	n, err := rr.ReadRecords(8)
	require.Error(t, err)
	require.Equal(t, int64(4), n)
	assertFLBAChunksEqual(t, rr.(BinaryRecordReader).GetBuilderChunks(), [][]byte{
		[]byte("aaaa"), []byte("bbbb"), []byte("cccc"), []byte("dddd"),
	})
}
