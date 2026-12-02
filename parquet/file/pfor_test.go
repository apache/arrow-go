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
	"math/rand/v2"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

// Writes an INT32 and an INT64 column with PFOR through the file writer, with
// small pages so that a column spans several, and reads them back.
func TestPFORFileRoundtrip(t *testing.T) {
	for _, optional := range []bool{false, true} {
		rep := parquet.Repetitions.Required
		if optional {
			rep = parquet.Repetitions.Optional
		}
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())

		const n = 20000
		rng := rand.New(rand.NewPCG(7, 8))
		v32 := make([]int32, n)
		v64 := make([]int64, n)
		ts := int64(1_700_000_000_000)
		for i := range v32 {
			v32[i] = int32(rng.IntN(5000))
			if i%1000 == 0 {
				v32[i] = int32(rng.Uint32())
			}
			ts += int64(rng.IntN(1000))
			v64[i] = ts
		}
		var defLevels []int16
		var vals32 []int32
		var vals64 []int64
		if optional {
			defLevels = make([]int16, n)
			for i := range defLevels {
				if i%7 != 3 {
					defLevels[i] = 1
					vals32 = append(vals32, v32[i])
					vals64 = append(vals64, v64[i])
				}
			}
		} else {
			vals32, vals64 = v32, v64
		}

		sc, err := schema.NewGroupNode("test", parquet.Repetitions.Required, schema.FieldList{
			schema.NewInt32Node("i32", rep, -1),
			schema.NewInt64Node("i64", rep, -1),
		}, -1)
		require.NoError(t, err)
		props := parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithDictionaryDefault(false),
			parquet.WithPFOREncoding(true),
			parquet.WithEncoding(parquet.Encodings.PFOR),
			parquet.WithDataPageSize(16*1024),
		)
		var sink bytes.Buffer
		writer := file.NewParquetWriter(&sink, sc, file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch(vals32, defLevels, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
		cw, err = rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch(vals64, defLevels, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
		require.NoError(t, rgw.Close())
		require.NoError(t, writer.Close())

		reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()),
			file.WithReadProps(parquet.NewReaderProperties(mem)))
		require.NoError(t, err)
		rg := reader.RowGroup(0)
		for col := range 2 {
			chunk, err := rg.MetaData().ColumnChunk(col)
			require.NoError(t, err)
			for _, stat := range chunk.EncodingStats() {
				if stat.PageType == file.PageTypeDataPage || stat.PageType == file.PageTypeDataPageV2 {
					require.Equal(t, parquet.Encodings.PFOR, stat.Encoding)
				}
			}
			pr, err := rg.GetColumnPageReader(col)
			require.NoError(t, err)
			pages := 0
			for pr.Next() {
				require.Equal(t, parquet.Encodings.PFOR, parquet.Encoding(pr.Page().Encoding()))
				pages++
			}
			require.NoError(t, pr.Err())
			require.NoError(t, pr.Close())
			require.Greater(t, pages, 1, "column %d should span several pages", col)
		}

		got32 := make([]int32, n)
		got64 := make([]int64, n)
		gotDef := make([]int16, n)
		cr, err := rg.Column(0)
		require.NoError(t, err)
		_, read32, err := cr.(*file.Int32ColumnChunkReader).ReadBatch(n, got32, gotDef, nil)
		require.NoError(t, err)
		require.Equal(t, vals32, got32[:read32])
		require.NoError(t, cr.Close())
		cr, err = rg.Column(1)
		require.NoError(t, err)
		_, read64, err := cr.(*file.Int64ColumnChunkReader).ReadBatch(n, got64, gotDef, nil)
		require.NoError(t, err)
		require.Equal(t, vals64, got64[:read64])
		require.NoError(t, cr.Close())
		require.NoError(t, reader.Close())
		mem.AssertSize(t, 0)
	}
}

// A page whose PFOR header holds fewer values than its non-null count fails
// through the column reader instead of returning a short batch.
func TestPFORFileRejectsMissingValues(t *testing.T) {
	for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		const n = 100
		defLevels := make([]int16, n)
		var values []int32
		for i := range defLevels {
			if i%4 != 0 {
				defLevels[i] = 1
				values = append(values, int32(i))
			}
		}
		sc, err := schema.NewGroupNode("test", parquet.Repetitions.Required, schema.FieldList{
			schema.NewInt32Node("i32", parquet.Repetitions.Optional, -1),
		}, -1)
		require.NoError(t, err)
		props := parquet.NewWriterProperties(
			parquet.WithDictionaryDefault(false),
			parquet.WithPFOREncoding(true),
			parquet.WithEncoding(parquet.Encodings.PFOR),
			parquet.WithDataPageVersion(version),
		)
		var sink bytes.Buffer
		writer := file.NewParquetWriter(&sink, sc, file.WithWriterProps(props))
		rgw := writer.AppendRowGroup()
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch(values, defLevels, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
		require.NoError(t, rgw.Close())
		require.NoError(t, writer.Close())

		// The PFOR header: packing mode 0, 1,024 values per vector, 4-byte
		// values, then the element count.
		header := binary.LittleEndian.AppendUint32([]byte{0, 10, 4}, uint32(len(values)))
		data := sink.Bytes()
		require.Equal(t, 1, bytes.Count(data, header))
		at := bytes.Index(data, header)
		binary.LittleEndian.PutUint32(data[at+3:], uint32(len(values)-1))

		reader, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		cr, err := reader.RowGroup(0).Column(0)
		require.NoError(t, err)
		_, _, err = cr.(*file.Int32ColumnChunkReader).ReadBatch(n, make([]int32, n), make([]int16, n), nil)
		require.ErrorContains(t, err, "more were requested", "page version %v", version)
		require.NoError(t, cr.Close())
		require.NoError(t, reader.Close())
	}
}

type pforBatchWriter[T int32 | int64] interface {
	WriteBatch(values []T, defLevels, repLevels []int16) (int64, error)
}

type pforBatchReader[T int32 | int64] interface {
	ReadBatch(batchSize int64, values []T, defLvls, repLvls []int16) (int64, int, error)
}

// pforWriteRequiredColumns writes values to one required column per name, with
// PFOR as the default encoding and no dictionary, and returns a reader over the
// file. extra holds further writer properties, such as per-column settings.
func pforWriteRequiredColumns[T int32 | int64](t *testing.T, typ parquet.Type, names []string,
	values []T, extra ...parquet.WriterProperty) *file.Reader {
	t.Helper()
	nodes := make(schema.FieldList, len(names))
	for i, name := range names {
		node, err := schema.NewPrimitiveNode(name, parquet.Repetitions.Required, typ, -1, -1)
		require.NoError(t, err)
		nodes[i] = node
	}
	sc, err := schema.NewGroupNode("test", parquet.Repetitions.Required, nodes, -1)
	require.NoError(t, err)
	props := parquet.NewWriterProperties(append([]parquet.WriterProperty{
		parquet.WithDictionaryDefault(false),
		parquet.WithPFOREncoding(true),
		parquet.WithEncoding(parquet.Encodings.PFOR),
	}, extra...)...)

	var sink bytes.Buffer
	writer := file.NewParquetWriter(&sink, sc, file.WithWriterProps(props))
	rgw := writer.AppendRowGroup()
	for range names {
		cw, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw.(pforBatchWriter[T]).WriteBatch(values, nil, nil)
		require.NoError(t, err)
		require.NoError(t, cw.Close())
	}
	require.NoError(t, rgw.Close())
	require.NoError(t, writer.Close())

	reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	return reader
}

// pforCheckColumn calls check on every data page of column col, then reads the
// column back and requires it to equal values.
func pforCheckColumn[T int32 | int64](t *testing.T, reader *file.Reader, col int, values []T,
	check func(page file.DataPage)) {
	t.Helper()
	pr, err := reader.RowGroup(0).GetColumnPageReader(col)
	require.NoError(t, err)
	for pr.Next() {
		if page, ok := pr.Page().(file.DataPage); ok {
			check(page)
		}
	}
	require.NoError(t, pr.Err())
	require.NoError(t, pr.Close())

	cr, err := reader.RowGroup(0).Column(col)
	require.NoError(t, err)
	got := make([]T, len(values))
	_, read, err := cr.(pforBatchReader[T]).ReadBatch(int64(len(values)), got, nil, nil)
	require.NoError(t, err)
	require.Equal(t, values, got[:read])
	require.NoError(t, cr.Close())
}

// The column writer passes the delta switch to the encoder: with it on, a
// sorted column packs its differences, and with it off for one column that
// column packs its values. Bit 7 of each vector's width byte says which.
func TestPFORFileDeltaSwitch(t *testing.T) {
	const n = 4096
	values := make([]int64, n)
	for i := range values {
		values[i] = 1_700_000_000_000 + int64(i)*1000
	}
	reader := pforWriteRequiredColumns(t, parquet.Types.Int64, []string{"with_delta", "without_delta"}, values,
		parquet.WithPFORDeltaModeFor("without_delta", parquet.PFORDeltaDisabled))
	for col, wantDelta := range []bool{true, false} {
		pforCheckColumn(t, reader, col, values, func(page file.DataPage) {
			data := page.Data()
			numVectors := (int(binary.LittleEndian.Uint32(data[3:7])) + 1023) / 1024
			for v := range numVectors {
				at := 7 + int(binary.LittleEndian.Uint32(data[7+4*v:])) + 8
				require.Equal(t, wantDelta, data[at]&0x80 != 0, "column %d vector %d", col, v)
			}
		})
	}
}

// The column writer passes the FastLanes delta setting to the encoder. The
// first byte of a page is its packing mode, so it says which columns were
// written with it, and every column reads back the same values.
func TestPFORFileFastLanesSwitch(t *testing.T) {
	const n = 4096 + 300
	values := make([]int32, n)
	for i := range values {
		values[i] = 1_000_000 + int32(i)*7 + int32(i%5)
	}
	reader := pforWriteRequiredColumns(t, parquet.Types.Int32, []string{"fastlanes", "sequential"}, values,
		parquet.WithPFORDeltaModeFor("fastlanes", parquet.PFORDeltaFastLanes))
	for col, wantMode := range []byte{1, 0} {
		pforCheckColumn(t, reader, col, values, func(page file.DataPage) {
			require.Equal(t, wantMode, page.Data()[0], "column %d packing mode", col)
		})
	}
}
