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

package pqarrow_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func getDataDir() string {
	datadir := os.Getenv("PARQUET_TEST_DATA")
	if datadir == "" {
		panic("please point PARQUET_TEST_DATA env var to the test data directory")
	}
	return datadir
}

func TestArrowReaderAdHocReadDecimals(t *testing.T) {
	tests := []struct {
		file string
		typ  *arrow.Decimal128Type
	}{
		{"int32_decimal", &arrow.Decimal128Type{Precision: 4, Scale: 2}},
		{"int64_decimal", &arrow.Decimal128Type{Precision: 10, Scale: 2}},
		{"fixed_length_decimal", &arrow.Decimal128Type{Precision: 25, Scale: 2}},
		{"fixed_length_decimal_legacy", &arrow.Decimal128Type{Precision: 13, Scale: 2}},
		{"byte_array_decimal", &arrow.Decimal128Type{Precision: 4, Scale: 2}},
	}

	dataDir := getDataDir()
	for _, tt := range tests {
		t.Run(tt.file, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			filename := filepath.Join(dataDir, tt.file+".parquet")
			require.FileExists(t, filename)

			rdr, err := file.OpenParquetFile(filename, false, file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer rdr.Close()
			arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, mem)
			require.NoError(t, err)

			tbl, err := arrowRdr.ReadTable(context.Background())
			require.NoError(t, err)
			defer tbl.Release()

			assert.EqualValues(t, 1, tbl.NumCols())
			assert.Truef(t, arrow.TypeEqual(tbl.Schema().Field(0).Type, tt.typ), "expected: %s\ngot: %s", tbl.Schema().Field(0).Type, tt.typ)

			const expectedLen = 24
			valCol := tbl.Column(0)

			assert.EqualValues(t, expectedLen, valCol.Len())
			assert.Len(t, valCol.Data().Chunks(), 1)

			chunk := valCol.Data().Chunk(0)
			bldr := array.NewDecimal128Builder(mem, tt.typ)
			defer bldr.Release()
			for i := 0; i < expectedLen; i++ {
				bldr.Append(decimal128.FromI64(int64((i + 1) * 100)))
			}

			expectedArr := bldr.NewDecimal128Array()
			defer expectedArr.Release()

			assert.Truef(t, array.Equal(expectedArr, chunk), "expected: %s\ngot: %s", expectedArr, chunk)
		})
	}
}

func TestArrowReaderAdHocReadFloat16s(t *testing.T) {
	tests := []struct {
		file string
		len  int
		vals []float16.Num
	}{
		{"float16_nonzeros_and_nans", 8,
			[]float16.Num{
				float16.New(1.0),
				float16.New(-2.0),
				float16.NaN(),
				float16.New(0.0),
				float16.New(-1.0),
				float16.New(0.0).Negate(),
				float16.New(2.0),
			}},
		{"float16_zeros_and_nans", 3,
			[]float16.Num{
				float16.New(0.0),
				float16.NaN(),
			}},
	}

	dataDir := getDataDir()
	for _, tt := range tests {
		t.Run(tt.file, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			filename := filepath.Join(dataDir, tt.file+".parquet")
			require.FileExists(t, filename)

			rdr, err := file.OpenParquetFile(filename, false, file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer rdr.Close()

			arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, mem)
			require.NoError(t, err)

			tbl, err := arrowRdr.ReadTable(context.Background())
			require.NoError(t, err)
			defer tbl.Release()

			assert.EqualValues(t, 1, tbl.NumCols())
			assert.Truef(t, arrow.TypeEqual(tbl.Schema().Field(0).Type, &arrow.Float16Type{}), "expected: %s\ngot: %s", tbl.Schema().Field(0).Type, arrow.Float16Type{})

			valCol := tbl.Column(0)
			assert.EqualValues(t, tt.len, valCol.Len())
			assert.Len(t, valCol.Data().Chunks(), 1)

			chunk := valCol.Data().Chunk(0).(*array.Float16)
			assert.True(t, chunk.IsNull(0))
			for i := 0; i < tt.len-1; i++ {
				expected := tt.vals[i]
				actual := chunk.Value(i + 1)
				if expected.IsNaN() {
					// NaN representations aren't guaranteed to be exact on a binary level
					assert.True(t, actual.IsNaN())
				} else {
					assert.Equal(t, expected.Uint16(), actual.Uint16())
				}
			}
		})
	}
}

func TestArrowReaderCanceledContext(t *testing.T) {
	dataDir := getDataDir()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	filename := filepath.Join(dataDir, "int32_decimal.parquet")
	require.FileExists(t, filename)

	rdr, err := file.OpenParquetFile(filename, false, file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer rdr.Close()
	arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)

	// create a canceled context
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = arrowRdr.ReadTable(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

type failingReaderAt struct {
	*bytes.Reader
	failOffset int64
	err        error
}

func (r *failingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off == r.failOffset {
		return 0, r.err
	}
	return r.Reader.ReadAt(p, off)
}

func TestGetFieldReadersReleasesPartialReadersOnError(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "first", Type: arrow.PrimitiveTypes.Int32},
		{Name: "second", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema,
		strings.NewReader(`[{"first": 1, "second": 2}]`))
	require.NoError(t, err)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	readErr := errors.New("read second column")
	source := &failingReaderAt{
		Reader:     bytes.NewReader(buf.Bytes()),
		failOffset: -1,
		err:        readErr,
	}
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	parquetReader, err := file.NewParquetReader(source,
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer parquetReader.Close()

	column, err := parquetReader.MetaData().RowGroup(0).ColumnChunk(1)
	require.NoError(t, err)
	source.failOffset = column.DataPageOffset()
	if column.HasDictionaryPage() && column.DictionaryPageOffset() > 0 {
		source.failOffset = column.DictionaryPageOffset()
	}

	reader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	readers, resultSchema, err := reader.GetFieldReaders(context.Background(), []int{0, 1}, []int{0})
	require.ErrorIs(t, err, readErr)
	require.Nil(t, readers)
	require.Nil(t, resultSchema)
	require.Zero(t, mem.CurrentAlloc())
}

func TestPartialVariantProjection(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: extensions.NewDefaultVariantType()}}, nil)
	record, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(`[{"v": {"a": 42}}]`))
	require.NoError(t, err)
	defer record.Release()

	data := writeRecords(t, mem, nil, false, record)
	pq, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer pq.Close()
	reader, err := pqarrow.NewFileReader(pq, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)

	t.Run("all leaves", func(t *testing.T) {
		table, err := reader.ReadRowGroups(context.Background(), []int{0, 1}, []int{0})
		require.NoError(t, err)
		defer table.Release()
		require.True(t, arrow.TypeEqual(schema.Field(0).Type, table.Column(0).DataType()))
	})

	for i, name := range []string{"metadata", "value"} {
		t.Run(name, func(t *testing.T) {
			col, err := reader.GetFieldReader(context.Background(), 0, map[int]bool{i: true}, []int{0})
			if col != nil {
				defer col.Release()
			}
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.ErrorContains(t, err, "arrow.parquet.variant")
			require.ErrorContains(t, err, "select all storage columns")
		})
	}
}

func TestGetFieldReadersPrunesNestedFields(t *testing.T) {
	xy := arrow.StructOf(
		arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "y", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Nullable: true, Type: arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			arrow.Field{Name: "inner", Type: xy, Nullable: true},
		)},
		{Name: "l", Nullable: true, Type: arrow.ListOf(xy)},
		{Name: "ll", Nullable: true, Type: arrow.LargeListOf(xy)},
		{Name: "fl", Nullable: true, Type: arrow.FixedSizeListOf(1, xy)},
	}, nil)
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(`[
		{"s": {"a": 1, "inner": {"x": 2, "y": 3}}, "l": [{"x": 4, "y": 5}],
		 "ll": [{"x": 6, "y": 7}], "fl": [{"x": 8, "y": 9}]}
	]`))
	require.NoError(t, err)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, nil,
		pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	x := arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
	expected := []arrow.DataType{
		arrow.StructOf(arrow.Field{Name: "inner", Type: x, Nullable: true}),
		arrow.ListOf(x),
		arrow.LargeListOf(x),
		arrow.FixedSizeListOf(1, x),
	}

	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%t", parallel), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			parquetReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer parquetReader.Close()

			reader, err := pqarrow.NewFileReader(parquetReader,
				pqarrow.ArrowReadProperties{Parallel: parallel, BatchSize: 10}, mem)
			require.NoError(t, err)

			pqSchema := parquetReader.MetaData().Schema
			var leaves []int
			for _, path := range []string{"s.inner.x", "l.list.element.x", "ll.list.element.x", "fl.list.element.x"} {
				idx := pqSchema.ColumnIndexByName(path)
				require.GreaterOrEqual(t, idx, 0, path)
				leaves = append(leaves, idx)
			}

			readers, outSchema, err := reader.GetFieldReaders(context.Background(), leaves, nil)
			require.NoError(t, err)
			for _, r := range readers {
				r.Release()
			}
			require.Equal(t, len(expected), outSchema.NumFields())
			for i, want := range expected {
				assert.Truef(t, arrow.TypeEqual(want, outSchema.Field(i).Type),
					"field %d: want %s, got %s", i, want, outSchema.Field(i).Type)
			}

			rr, err := reader.GetRecordReader(context.Background(), leaves, nil)
			require.NoError(t, err)
			defer rr.Release()
			require.True(t, rr.Next())
			batch := rr.RecordBatch()
			for i, col := range batch.Columns() {
				assert.Truef(t, arrow.TypeEqual(expected[i], col.DataType()),
					"column %d: want %s, got %s", i, expected[i], col.DataType())
			}
			assert.NoError(t, array.ValidateRecordFull(batch))
			assert.False(t, rr.Next())
			require.NoError(t, rr.Err())
		})
	}
}

func TestGetFieldReadersPrunesUnselectedMap(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Nullable: true, Type: arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			arrow.Field{Name: "m", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32), Nullable: true},
		)},
	}, nil)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	rb := array.NewRecordBuilder(mem, schema)
	defer rb.Release()
	sb := rb.Field(0).(*array.StructBuilder)
	sb.Append(true)
	sb.FieldBuilder(0).(*array.Int32Builder).Append(1)
	mb := sb.FieldBuilder(1).(*array.MapBuilder)
	mb.Append(true)
	mb.KeyBuilder().(*array.StringBuilder).Append("k")
	mb.ItemBuilder().(*array.Int32Builder).Append(2)
	record := rb.NewRecordBatch()
	defer record.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	a := arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
	m := arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)
	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%t", parallel), func(t *testing.T) {
			parquetReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer parquetReader.Close()
			reader, err := pqarrow.NewFileReader(parquetReader,
				pqarrow.ArrowReadProperties{Parallel: parallel}, mem)
			require.NoError(t, err)

			pqSchema := parquetReader.MetaData().Schema
			aIdx := pqSchema.ColumnIndexByName("s.a")
			require.GreaterOrEqual(t, aIdx, 0)
			keyIdx := pqSchema.ColumnIndexByName("s.m.key_value.key")
			require.GreaterOrEqual(t, keyIdx, 0)

			// Selecting only s.a must not include the unselected map.
			rr, err := reader.GetRecordReader(context.Background(), []int{aIdx}, nil)
			require.NoError(t, err)
			require.True(t, rr.Next())
			batch := rr.RecordBatch()
			require.True(t, arrow.TypeEqual(a, batch.Schema().Field(0).Type),
				"want %s, got %s", a, batch.Schema().Field(0).Type)
			require.True(t, arrow.TypeEqual(a, batch.Column(0).DataType()),
				"column want %s, got %s", a, batch.Column(0).DataType())
			require.NoError(t, array.ValidateRecordFull(batch))
			require.False(t, rr.Next())
			require.NoError(t, rr.Err())
			rr.Release()

			// Selecting one leaf of the map still reads the complete map.
			rr, err = reader.GetRecordReader(context.Background(), []int{keyIdx}, nil)
			require.NoError(t, err)
			require.True(t, rr.Next())
			batch = rr.RecordBatch()
			want := arrow.StructOf(arrow.Field{Name: "m", Type: m, Nullable: true})
			require.True(t, arrow.TypeEqual(want, batch.Column(0).DataType()),
				"column want %s, got %s", want, batch.Column(0).DataType())
			require.NoError(t, array.ValidateRecordFull(batch))
			require.False(t, rr.Next())
			require.NoError(t, rr.Err())
			rr.Release()
		})
	}
}

func TestGetFieldReaderReturnsNilReaderOnError(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "first", Type: arrow.PrimitiveTypes.Int32},
		{Name: "second", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema,
		strings.NewReader(`[{"first": 1, "second": 2}]`))
	require.NoError(t, err)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	readErr := errors.New("read second column")
	source := &failingReaderAt{
		Reader:     bytes.NewReader(buf.Bytes()),
		failOffset: -1,
		err:        readErr,
	}
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	parquetReader, err := file.NewParquetReader(source,
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer parquetReader.Close()

	column, err := parquetReader.MetaData().RowGroup(0).ColumnChunk(1)
	require.NoError(t, err)
	source.failOffset = column.DataPageOffset()
	if column.HasDictionaryPage() && column.DictionaryPageOffset() > 0 {
		source.failOffset = column.DictionaryPageOffset()
	}

	reader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	fieldReader, err := reader.GetFieldReader(context.Background(), 1, map[int]bool{1: true}, []int{0})
	require.ErrorIs(t, err, readErr)
	require.Nil(t, fieldReader, "a reader returned with an error is never released by callers")
}

func TestGetFieldReaderReleasesStructChildrenOnError(t *testing.T) {
	structType := arrow.StructOf(
		arrow.Field{Name: "first", Type: arrow.PrimitiveTypes.Int32},
		arrow.Field{Name: "second", Type: arrow.PrimitiveTypes.Int32},
		arrow.Field{Name: "third", Type: arrow.PrimitiveTypes.Int32},
	)
	schema := arrow.NewSchema([]arrow.Field{{Name: "nested", Type: structType}}, nil)
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema,
		strings.NewReader(`[{"nested": {"first": 1, "second": 2, "third": 3}}]`))
	require.NoError(t, err)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%t", parallel), func(t *testing.T) {
			readErr := errors.New("read second child")
			source := &failingReaderAt{
				Reader:     bytes.NewReader(buf.Bytes()),
				failOffset: -1,
				err:        readErr,
			}
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			parquetReader, err := file.NewParquetReader(source,
				file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer parquetReader.Close()

			column, err := parquetReader.MetaData().RowGroup(0).ColumnChunk(1)
			require.NoError(t, err)
			source.failOffset = column.DataPageOffset()
			if column.HasDictionaryPage() && column.DictionaryPageOffset() > 0 {
				source.failOffset = column.DictionaryPageOffset()
			}

			reader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{Parallel: parallel}, mem)
			require.NoError(t, err)
			fieldReader, err := reader.GetFieldReader(context.Background(), 0,
				map[int]bool{0: true, 1: true, 2: true}, []int{0})
			require.ErrorIs(t, err, readErr)
			require.Nil(t, fieldReader)
			require.Zero(t, mem.CurrentAlloc())
		})
	}
}

// offsetRecordingReaderAt records the offset of every read.
type offsetRecordingReaderAt struct {
	*failingReaderAt
	offsets []int64
}

func (r *offsetRecordingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	r.offsets = append(r.offsets, off)
	return r.failingReaderAt.ReadAt(p, off)
}

func TestGetFieldReaderSerialReturnsFirstChildError(t *testing.T) {
	structType := arrow.StructOf(
		arrow.Field{Name: "first", Type: arrow.PrimitiveTypes.Int32},
		arrow.Field{Name: "second", Type: arrow.PrimitiveTypes.Int32},
		arrow.Field{Name: "third", Type: arrow.PrimitiveTypes.Int32},
	)
	schema := arrow.NewSchema([]arrow.Field{{Name: "nested", Type: structType}}, nil)
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema,
		strings.NewReader(`[{"nested": {"first": 1, "second": 2, "third": 3}}]`))
	require.NoError(t, err)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	readErr := errors.New("read second child")
	source := &offsetRecordingReaderAt{failingReaderAt: &failingReaderAt{
		Reader:     bytes.NewReader(buf.Bytes()),
		failOffset: -1,
		err:        readErr,
	}}
	parquetReader, err := file.NewParquetReader(source)
	require.NoError(t, err)
	defer parquetReader.Close()

	chunkOffset := func(col int) int64 {
		column, err := parquetReader.MetaData().RowGroup(0).ColumnChunk(col)
		require.NoError(t, err)
		if column.HasDictionaryPage() && column.DictionaryPageOffset() > 0 {
			return column.DictionaryPageOffset()
		}
		return column.DataPageOffset()
	}
	source.failOffset = chunkOffset(1)
	thirdOffset := chunkOffset(2)

	reader, err := pqarrow.NewFileReader(parquetReader, pqarrow.ArrowReadProperties{Parallel: false}, memory.DefaultAllocator)
	require.NoError(t, err)
	source.offsets = nil
	_, err = reader.GetFieldReader(context.Background(), 0, map[int]bool{0: true, 1: true, 2: true}, []int{0})
	require.ErrorIs(t, err, readErr)
	require.NotContains(t, source.offsets, thirdOffset, "children after the failing one should not be read")
}

func TestRecordReaderParallel(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tbl := makeDateTimeTypesTable(mem, true, true)
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, tbl.NumRows(), nil, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)

	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 3, Parallel: true}, mem)
	require.NoError(t, err)

	sc, err := reader.Schema()
	assert.NoError(t, err)
	assert.Truef(t, tbl.Schema().Equal(sc), "expected: %s\ngot: %s", tbl.Schema(), sc)

	rr, err := reader.GetRecordReader(context.Background(), nil, nil)
	assert.NoError(t, err)
	assert.NotNil(t, rr)
	defer rr.Release()

	records := make([]arrow.RecordBatch, 0)
	for rr.Next() {
		rec := rr.RecordBatch()
		defer rec.Release()

		assert.Truef(t, sc.Equal(rec.Schema()), "expected: %s\ngot: %s", sc, rec.Schema())
		rec.Retain()
		records = append(records, rec)
	}

	assert.False(t, rr.Next())

	tr := array.NewTableReader(tbl, 3)
	defer tr.Release()

	assert.True(t, tr.Next())
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), records[0]), "expected: %s\ngot: %s", tr.RecordBatch(), records[0])
	assert.True(t, tr.Next())
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), records[1]), "expected: %s\ngot: %s", tr.RecordBatch(), records[1])
}

func TestRecordReaderSerial(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tbl := makeDateTimeTypesTable(mem, true, true)
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, tbl.NumRows(), nil, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)

	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 2}, mem)
	require.NoError(t, err)

	sc, err := reader.Schema()
	assert.NoError(t, err)
	assert.Truef(t, tbl.Schema().Equal(sc), "expected: %s\ngot: %s", tbl.Schema(), sc)

	rr, err := reader.GetRecordReader(context.Background(), nil, nil)
	assert.NoError(t, err)
	assert.NotNil(t, rr)
	defer rr.Release()

	tr := array.NewTableReader(tbl, 2)
	defer tr.Release()

	rec, err := rr.Read()
	assert.NoError(t, err)
	tr.Next()
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	rec, err = rr.Read()
	assert.NoError(t, err)
	tr.Next()
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	rec, err = rr.Read()
	assert.NoError(t, err)
	tr.Next()
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	rec, err = rr.Read()
	assert.Same(t, io.EOF, err)
	assert.Nil(t, rec)
}

func TestRecordReaderSeekToRow(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tbl := makeDateTimeTypesTable(mem, true, true)
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, tbl.NumRows(), nil, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))

	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%v", parallel), func(t *testing.T) {
			pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)

			reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 2, Parallel: parallel}, mem)
			require.NoError(t, err)

			sc, err := reader.Schema()
			assert.NoError(t, err)
			assert.Truef(t, tbl.Schema().Equal(sc), "expected: %s\ngot: %s", tbl.Schema(), sc)

			rr, err := reader.GetRecordReader(context.Background(), nil, nil)
			assert.NoError(t, err)
			assert.NotNil(t, rr)
			defer rr.Release()

			tr := array.NewTableReader(tbl, 2)
			defer tr.Release()

			rec, err := rr.Read()
			assert.NoError(t, err)
			tr.Next()
			assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

			require.NoError(t, rr.SeekToRow(0))
			rec, err = rr.Read()
			assert.NoError(t, err)
			assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

			rec, err = rr.Read()
			assert.NoError(t, err)
			tr.Next()
			assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

			require.NoError(t, rr.SeekToRow(2))
			rec, err = rr.Read()
			assert.NoError(t, err)
			assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

			require.NoError(t, rr.SeekToRow(4))
			rec, err = rr.Read()
			tr.Next()
			assert.NoError(t, err)
			assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)
		})
	}
}

func TestRecordReaderSeekToCorruptPage(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc := arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	for i := range 30 {
		bldr.Append(int32(i))
	}
	arr := bldr.NewArray()
	defer arr.Release()
	rec := array.NewRecordBatch(sc, []arrow.Array{arr}, 30)
	defer rec.Release()

	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Gzip),
		parquet.WithDictionaryDefault(false), parquet.WithDataPageSize(1), parquet.WithBatchSize(10),
		parquet.WithPageIndexEnabled(true))
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	data := buf.Bytes()

	pf, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	rgIdx, err := pf.GetPageIndexReader().RowGroup(0)
	require.NoError(t, err)
	oidx, err := rgIdx.GetOffsetIndex(0)
	require.NoError(t, err)
	locs := oidx.GetPageLocations()
	require.Len(t, locs, 3)
	require.NoError(t, pf.Close())

	// the last eight bytes of a gzip stream are its CRC-32 and length
	data[locs[1].Offset+int64(locs[1].CompressedPageSize)-8] ^= 0xff

	pf, err = file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()
	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 5}, mem)
	require.NoError(t, err)
	rr, err := reader.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)
	defer rr.Release()

	require.True(t, rr.Next())
	require.ErrorContains(t, rr.SeekToRow(15), "invalid checksum")
	assert.False(t, rr.Next())
	assert.ErrorContains(t, rr.Err(), "invalid checksum")
}

func TestRecordReaderSeekToRowRepeatedV1WithoutPageIndex(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const nrows = 300
	sb := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
	defer sb.Release()
	vb := sb.ValueBuilder().(*array.Int32Builder)
	for i := 0; i < nrows; i++ {
		sb.Append(true)
		vb.AppendValues([]int32{int32(3 * i), int32(3*i + 1), int32(3*i + 2)}, nil)
	}
	col := sb.NewListArray()
	defer col.Release()

	lstField := arrow.Field{Name: "lst", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true}
	column := arrow.NewColumnFromArr(lstField, col)
	defer column.Release()

	tbl := array.NewTable(
		arrow.NewSchema([]arrow.Field{lstField}, nil),
		[]arrow.Column{column}, nrows)
	defer tbl.Release()

	for _, pageVersion := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		t.Run(fmt.Sprintf("page-v%d", int(pageVersion)+1), func(t *testing.T) {
			var buf bytes.Buffer
			wrProps := parquet.NewWriterProperties(
				parquet.WithDataPageVersion(pageVersion),
				parquet.WithDictionaryDefault(false),
				parquet.WithDataPageSize(256),
				parquet.WithBatchSize(16),
				parquet.WithPageIndexEnabled(false),
			)
			require.NoError(t, pqarrow.WriteTable(tbl, &buf, nrows, wrProps, pqarrow.NewArrowWriterProperties()))

			for _, seekRow := range []int64{0, 1, 150, 299} {
				t.Run(fmt.Sprintf("seek=%d", seekRow), func(t *testing.T) {
					pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
					require.NoError(t, err)
					defer pf.Close()

					reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 1024}, mem)
					require.NoError(t, err)

					rr, err := reader.GetRecordReader(context.Background(), nil, nil)
					require.NoError(t, err)
					defer rr.Release()

					require.NoError(t, rr.SeekToRow(seekRow))

					totalRows := 0
					var firstRow []int32
					for {
						rec, err := rr.Read()
						if errors.Is(err, io.EOF) {
							break
						}
						require.NoError(t, err)

						lst := rec.Column(0).(*array.List)
						for i := 0; i < lst.Len(); i++ {
							if totalRows == 0 {
								s, e := lst.ValueOffsets(0)
								v := lst.ListValues().(*array.Int32)
								for j := s; j < e; j++ {
									firstRow = append(firstRow, v.Value(int(j)))
								}
							}
							totalRows++
						}
					}

					// Row seekRow holds [3*seekRow, 3*seekRow+1, 3*seekRow+2]
					// and nrows-seekRow rows remain to the end.
					assert.Equal(t, int(nrows-seekRow), totalRows)
					assert.Equal(t, []int32{int32(3 * seekRow), int32(3*seekRow + 1), int32(3*seekRow + 2)}, firstRow)
				})
			}
		})
	}
}

func TestRecordReaderMultiRowGroup(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tbl := makeDateTimeTypesTable(mem, true, true)
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, 2, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)

	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 2}, mem)
	require.NoError(t, err)

	sc, err := reader.Schema()
	assert.NoError(t, err)
	assert.Truef(t, tbl.Schema().Equal(sc), "expected: %s\ngot: %s", tbl.Schema(), sc)

	rr, err := reader.GetRecordReader(context.Background(), nil, nil)
	assert.NoError(t, err)
	assert.NotNil(t, rr)
	defer rr.Release()

	tr := array.NewTableReader(tbl, 2)
	defer tr.Release()

	rec, err := rr.Read()
	assert.NoError(t, err)
	tr.Next()
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	rec, err = rr.Read()
	assert.NoError(t, err)
	tr.Next()
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	rec, err = rr.Read()
	assert.NoError(t, err)
	tr.Next()
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	rec, err = rr.Read()
	assert.Same(t, io.EOF, err)
	assert.Nil(t, rec)
}

func TestRecordReaderSeekToRowMultiRowGroup(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tbl := makeDateTimeTypesTable(mem, true, true)
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, 2, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)

	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 2}, mem)
	require.NoError(t, err)

	sc, err := reader.Schema()
	assert.NoError(t, err)
	assert.Truef(t, tbl.Schema().Equal(sc), "expected: %s\ngot: %s", tbl.Schema(), sc)

	rr, err := reader.GetRecordReader(context.Background(), nil, nil)
	assert.NoError(t, err)
	assert.NotNil(t, rr)
	defer rr.Release()

	tr := array.NewTableReader(tbl, 2)
	defer tr.Release()

	rec, err := rr.Read()
	assert.NoError(t, err)
	tr.Next()
	first := tr.RecordBatch()
	first.Retain()
	defer first.Release()

	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	require.NoError(t, rr.SeekToRow(0))
	rec, err = rr.Read()
	assert.NoError(t, err)
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	rec, err = rr.Read()
	assert.NoError(t, err)
	tr.Next()
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	require.NoError(t, rr.SeekToRow(2))
	rec, err = rr.Read()
	assert.NoError(t, err)
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	require.NoError(t, rr.SeekToRow(4))
	rec, err = rr.Read()
	tr.Next()
	assert.NoError(t, err)
	assert.Truef(t, array.RecordEqual(tr.RecordBatch(), rec), "expected: %s\ngot: %s", tr.RecordBatch(), rec)

	require.NoError(t, rr.SeekToRow(0))
	rec, err = rr.Read()
	assert.NoError(t, err)
	assert.Truef(t, array.RecordEqual(first, rec), "expected: %s\ngot: %s", first, rec)
}

// string_col in alltypes_tiny_pages is dictionary encoded and its chunk has no
// dictionary_page_offset.
func TestRecordReaderSeekToRowDictionaryAtDataPageOffset(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	pf, err := file.OpenParquetFile(path.Join(getDataDir(), "alltypes_tiny_pages.parquet"), false,
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 100}, mem)
	require.NoError(t, err)

	const stringCol, batch = 9, 36
	newReader := func() pqarrow.RecordReader {
		rr, err := fr.GetRecordReader(context.Background(), []int{stringCol}, nil)
		require.NoError(t, err)
		return rr
	}

	seq := newReader()
	defer seq.Release()
	for range batch {
		_, err := seq.Read()
		require.NoError(t, err)
	}
	want, err := seq.Read()
	require.NoError(t, err)

	rr := newReader()
	defer rr.Release()
	require.NoError(t, rr.SeekToRow(batch*100))
	got, err := rr.Read()
	require.NoError(t, err)
	require.Truef(t, array.RecordEqual(want, got), "expected: %s\ngot: %s", want, got)
}

// A record reader builds a new page reader for each seek, which starts at the
// dictionary page of an encrypted chunk.
func TestRecordReaderSeekToRowEncryptedDictionary(t *testing.T) {
	const (
		footerKey = "0123456789012345"
		rowGroups = 2
		rowsPerRG = 1500
		row       = 2200
	)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := array.NewInt64Builder(mem)
	defer bldr.Release()
	for i := range rowGroups * rowsPerRG {
		bldr.Append(int64((i*31 + i/rowsPerRG) % 97))
	}
	arr := bldr.NewArray()
	defer arr.Release()
	sc := arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int64}}, nil)
	tbl := array.NewTableFromSlice(sc, [][]arrow.Array{{arr}})
	defer tbl.Release()

	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, rowsPerRG, parquet.NewWriterProperties(
		parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(footerKey)),
		parquet.WithDictionaryDefault(true),
		parquet.WithDictionaryCostFallbackFor("x", false),
		parquet.WithDictionaryPageSizeLimit(1<<20),
		parquet.WithDataPageSize(400),
		parquet.WithBatchSize(16)),
		pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))

	props := parquet.NewReaderProperties(mem)
	props.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(footerKey))
	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(props))
	require.NoError(t, err)
	defer pf.Close()
	chunk, err := pf.MetaData().RowGroup(rowGroups - 1).ColumnChunk(0)
	require.NoError(t, err)
	require.True(t, chunk.HasDictionaryPage())

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 100}, mem)
	require.NoError(t, err)
	seq, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	defer seq.Release()
	var want []int64
	for _, c := range seq.Column(0).Data().Chunks() {
		want = append(want, c.(*array.Int64).Int64Values()...)
	}
	require.Len(t, want, rowGroups*rowsPerRG)

	rr, err := fr.GetRecordReader(context.Background(), []int{0}, nil)
	require.NoError(t, err)
	defer rr.Release()
	require.NoError(t, rr.SeekToRow(row))
	rec, err := rr.Read()
	require.NoError(t, err)
	got := rec.Column(0).(*array.Int64).Int64Values()
	require.NotEmpty(t, got)
	require.Equal(t, want[row:row+len(got)], got)
}

func TestRecordReaderSeekToRowRepeated(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true}}, nil)

	for _, dataPageVersion := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
		t.Run(fmt.Sprintf("DataPageVersion=%v", dataPageVersion+1), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			tbl, err := array.TableFromJSON(mem, sc, []string{`[
				{"x": [1, 2, 3, 4]},
				{"x": [5]},
				{"x": [6]},
				{"x": [7, 8]}
			]`})
			require.NoError(t, err)
			defer tbl.Release()

			var buf bytes.Buffer
			props := parquet.NewWriterProperties(parquet.WithAllocator(mem), parquet.WithDataPageVersion(dataPageVersion))
			require.NoError(t, pqarrow.WriteTable(tbl, &buf, 2, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))

			pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer pf.Close()

			reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 10}, mem)
			require.NoError(t, err)

			rr, err := reader.GetRecordReader(context.Background(), nil, nil)
			require.NoError(t, err)
			defer rr.Release()

			require.NoError(t, rr.SeekToRow(1))

			var got []string
			for rr.Next() {
				rec := rr.RecordBatch()
				for i := 0; i < int(rec.NumRows()); i++ {
					got = append(got, rec.Column(0).ValueStr(i))
				}
			}
			require.NoError(t, rr.Err())
			assert.Equal(t, []string{"[5]", "[6]", "[7,8]"}, got)
		})
	}
}

func TestFileReaderWriterMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tbl := makeDateTimeTypesTable(mem, true, true)
	defer tbl.Release()

	meta := arrow.NewMetadata([]string{"foo", "bar"}, []string{"bar", "baz"})
	sc := arrow.NewSchema(tbl.Schema().Fields(), &meta)

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(sc, &buf, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	require.NoError(t, writer.WriteTable(tbl, tbl.NumRows()))
	require.NoError(t, writer.Close())

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()

	kvMeta := pf.MetaData().KeyValueMetadata()
	assert.Equal(t, []string{"foo", "bar"}, kvMeta.Keys())
	assert.Equal(t, []string{"bar", "baz"}, kvMeta.Values())
}

func TestFileReaderColumnChunkBoundsErrors(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "zero", Type: arrow.PrimitiveTypes.Float64},
		{Name: "g", Type: arrow.StructOf(
			arrow.Field{Name: "one", Type: arrow.PrimitiveTypes.Float64},
			arrow.Field{Name: "two", Type: arrow.PrimitiveTypes.Float64},
			arrow.Field{Name: "three", Type: arrow.PrimitiveTypes.Float64},
		)},
	}, nil)

	// generate Parquet data with four columns
	// that are represented by two logical fields
	data := `[
		{
			"zero": 1,
			"g": {
				"one": 1,
				"two": 1,
				"three": 1
			}
		},
		{
			"zero": 2,
			"g": {
				"one": 2,
				"two": 2,
				"three": 2
			}
		}
	]`

	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(data))
	require.NoError(t, err)

	output := &bytes.Buffer{}
	writer, err := pqarrow.NewFileWriter(schema, output, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	fileReader, err := file.NewParquetReader(bytes.NewReader(output.Bytes()))
	require.NoError(t, err)

	arrowReader, err := pqarrow.NewFileReader(fileReader, pqarrow.ArrowReadProperties{BatchSize: 1024}, memory.DefaultAllocator)
	require.NoError(t, err)

	// assert that errors are returned for indexes outside the bounds of the logical fields (instead of the physical columns)
	ctx := pqarrow.NewArrowWriteContext(context.Background(), nil)
	assert.Greater(t, fileReader.NumRowGroups(), 0)
	for rowGroupIndex := 0; rowGroupIndex < fileReader.NumRowGroups(); rowGroupIndex += 1 {
		rowGroupReader := arrowReader.RowGroup(rowGroupIndex)
		for fieldNum := 0; fieldNum < schema.NumFields(); fieldNum += 1 {
			_, err := rowGroupReader.Column(fieldNum).Read(ctx)
			assert.NoError(t, err, "reading field num: %d", fieldNum)
		}

		_, subZeroErr := rowGroupReader.Column(-1).Read(ctx)
		assert.Error(t, subZeroErr)

		_, tooHighErr := rowGroupReader.Column(schema.NumFields()).Read(ctx)
		assert.ErrorContains(t, tooHighErr, fmt.Sprintf("there are only %d columns", schema.NumFields()))
	}
}

func TestFileReaderIndexValidation(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	record, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema,
		strings.NewReader(`[{"value": 1}]`))
	require.NoError(t, err)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	fileReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer fileReader.Close()

	arrowReader, err := pqarrow.NewFileReader(fileReader, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)

	_, err = arrowReader.GetFieldReader(context.Background(), -1, nil, []int{0})
	require.ErrorIs(t, err, arrow.ErrIndex)
	_, err = arrowReader.GetFieldReader(context.Background(), 1, nil, []int{0})
	require.ErrorIs(t, err, arrow.ErrIndex)
	_, err = arrowReader.GetFieldReader(context.Background(), 0, nil, []int{1})
	require.ErrorIs(t, err, arrow.ErrIndex)
	_, err = arrowReader.GetFieldReader(context.Background(), 0, nil, []int{-1})
	require.ErrorIs(t, err, arrow.ErrIndex)

	fieldReader, err := arrowReader.GetFieldReader(context.Background(), 0, map[int]bool{0: true}, []int{0})
	require.NoError(t, err)
	fieldReader.Release()

	_, err = arrowReader.GetColumn(context.Background(), -1)
	require.ErrorIs(t, err, arrow.ErrIndex)
	columnReader, err := arrowReader.GetColumn(context.Background(), 0)
	require.NoError(t, err)
	defer columnReader.Release()
	_, err = arrowReader.ReadColumn([]int{1}, columnReader)
	require.ErrorIs(t, err, arrow.ErrIndex)
	chunked, err := arrowReader.ReadColumn([]int{0}, columnReader)
	require.NoError(t, err)
	chunked.Release()
}

func TestReadParquetFile(t *testing.T) {
	dir := os.Getenv("PARQUET_TEST_BAD_DATA")
	if dir == "" {
		t.Skip("no path supplied with PARQUET_TEST_BAD_DATA")
	}
	assert.DirExists(t, dir)
	filename := path.Join(dir, "ARROW-GH-43605.parquet")
	ctx := context.TODO()

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)

	rdr, err := file.OpenParquetFile(
		filename,
		false,
		file.WithReadProps(parquet.NewReaderProperties(mem)),
	)
	require.NoError(t, err)
	defer func() {
		if err2 := rdr.Close(); err2 != nil {
			t.Errorf("unexpected error: %v", err2)
		}
	}()

	arrowRdr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{
		Parallel:  false,
		BatchSize: 0,
	}, mem)
	require.NoError(t, err)

	_, err = arrowRdr.ReadTable(ctx)
	assert.NoError(t, err)
}

func TestPartialStructColumnRead(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Create schema with nested struct containing multiple fields
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "nested", Type: arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Float64},
			arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Float64},
			arrow.Field{Name: "c", Type: arrow.PrimitiveTypes.Float64},
		)},
	}, nil)

	// Write parquet file with sample data
	buf := new(bytes.Buffer)
	writer, err := pqarrow.NewFileWriter(schema, buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	sb := b.Field(0).(*array.StructBuilder)
	sb.Append(true)
	sb.FieldBuilder(0).(*array.Float64Builder).Append(1.0)
	sb.FieldBuilder(1).(*array.Float64Builder).Append(2.0)
	sb.FieldBuilder(2).(*array.Float64Builder).Append(3.0)

	rec := b.NewRecordBatch()
	defer rec.Release()

	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	// Read back with partial column projection (only nested.a and nested.c)
	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer pf.Close()

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)

	// Only read leaf indices 0 (nested.a) and 2 (nested.c), skip 1 (nested.b)
	partialLeaves := map[int]bool{0: true, 2: true}
	fieldIdx, err := fr.Manifest.GetFieldIndices([]int{0})
	require.NoError(t, err)

	// This should NOT panic
	reader, err := fr.GetFieldReader(context.Background(), fieldIdx[0], partialLeaves, []int{0})
	require.NoError(t, err)
	require.NotNil(t, reader)

	// Verify the filtered struct type only has 2 fields (a and c)
	field := reader.Field()
	structType := field.Type.(*arrow.StructType)
	require.Equal(t, 2, structType.NumFields())
	require.Equal(t, "a", structType.Field(0).Name)
	require.Equal(t, "c", structType.Field(1).Name)

	// Read and verify data
	chunked, err := reader.NextBatch(1)
	require.NoError(t, err)
	defer chunked.Release()
	require.Equal(t, 1, chunked.Len())

	// Get the first chunk and verify values (should have a=1.0, c=3.0, no b)
	arr := chunked.Chunk(0).(*array.Struct)

	aArr := arr.Field(0).(*array.Float64)
	require.Equal(t, 1.0, aArr.Value(0))

	cArr := arr.Field(1).(*array.Float64)
	require.Equal(t, 3.0, cArr.Value(0))
}

// TestMapColumnWithFilters tests that map columns can be read correctly when
// using column filtering. This is a regression test for a bug where reading
// a map column with filters would fail because the code tried to filter the
// individual key and value columns of the map's internal key-value struct.
// Maps require both key and value columns to be read together, so leaf filtering
// must be disabled for map types.
func TestMapColumnWithFilters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Create schema with a map column and other columns
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "properties", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)},
		{Name: "value", Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	// Build test data
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	// Build ID column
	idBuilder := b.Field(0).(*array.Int64Builder)
	idBuilder.AppendValues([]int64{1, 2}, nil)

	// Build map column
	mapBuilder := b.Field(1).(*array.MapBuilder)
	kb := mapBuilder.KeyBuilder().(*array.StringBuilder)
	vb := mapBuilder.ItemBuilder().(*array.Int32Builder)

	// First map: {"key1": 100, "key2": 200}
	mapBuilder.Append(true)
	kb.AppendValues([]string{"key1", "key2"}, nil)
	vb.AppendValues([]int32{100, 200}, nil)

	// Second map: {"key3": 300}
	mapBuilder.Append(true)
	kb.AppendValues([]string{"key3"}, nil)
	vb.AppendValues([]int32{300}, nil)

	// Build value column
	valueBuilder := b.Field(2).(*array.Float64Builder)
	valueBuilder.AppendValues([]float64{1.5, 2.5}, nil)

	rec := b.NewRecordBatch()
	defer rec.Release()

	// Write to parquet
	buf := new(bytes.Buffer)
	writer, err := pqarrow.NewFileWriter(schema, buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	// Read back with column filtering (only read id and properties, skip value)
	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer pf.Close()

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)

	// Read only columns for the first two fields (id and map)
	// Column 0 = id
	// Column 1 = map.key
	// Column 2 = map.value
	// Column 3 = value (skipped)
	// This exercises the code path where maps need both key and value columns
	// even when column filtering is active
	ctx := context.Background()
	colIndices := []int{0, 1, 2} // id, map.key, map.value
	rr, err := fr.GetRecordReader(ctx, colIndices, nil)
	require.NoError(t, err)
	require.NotNil(t, rr)
	defer rr.Release()

	// Read the record batch
	require.True(t, rr.Next())
	result := rr.RecordBatch()
	// Note: Don't release result manually - the record reader owns it

	// Verify schema - should have only 2 fields (id and properties)
	require.Equal(t, 2, int(result.NumCols()))
	require.Equal(t, "id", result.Schema().Field(0).Name)
	require.Equal(t, "properties", result.Schema().Field(1).Name)

	// Verify ID column
	idCol := result.Column(0).(*array.Int64)
	require.Equal(t, int64(1), idCol.Value(0))
	require.Equal(t, int64(2), idCol.Value(1))

	// Verify map column - this is the critical test for the fix
	// The key test is that reading succeeds without panic
	mapCol := result.Column(1).(*array.Map)
	require.Equal(t, 2, mapCol.Len())

	// Verify the map has the correct structure (keys and items arrays exist)
	keys := mapCol.Keys().(*array.String)
	vals := mapCol.Items().(*array.Int32)
	require.NotNil(t, keys)
	require.NotNil(t, vals)

	// Verify total number of key-value pairs across all maps
	require.Equal(t, 3, keys.Len()) // Total: 2 from first map + 1 from second map
	require.Equal(t, 3, vals.Len())

	// Verify the map offsets are correct
	start0, end0 := mapCol.ValueOffsets(0)
	require.Equal(t, int64(0), start0)
	require.Equal(t, int64(2), end0) // First map has entries from 0 to 2 (2 entries)

	start1, end1 := mapCol.ValueOffsets(1)
	require.Equal(t, int64(2), start1)
	require.Equal(t, int64(3), end1) // Second map has entries from 2 to 3 (1 entry)

	// Verify key-value pairs
	require.Equal(t, "key1", keys.Value(0))
	require.Equal(t, int32(100), vals.Value(0))
	require.Equal(t, "key2", keys.Value(1))
	require.Equal(t, int32(200), vals.Value(1))
	require.Equal(t, "key3", keys.Value(2))
	require.Equal(t, int32(300), vals.Value(2))
}

// Reading a file where only some of the encrypted columns have a decryption
// key should allow reading those columns and return an error (not panic) for
// the columns without a key.
func TestReadEncryptedFileWithMissingColumnKey(t *testing.T) {
	const (
		footerKey = "0123456789012345"
		keyA      = "1234567890123450"
		keyB      = "1234567890123451"
	)

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	sc := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32},
		{Name: "b", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	bldr := array.NewRecordBuilder(mem, sc)
	defer bldr.Release()
	bldr.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)
	bldr.Field(1).(*array.Int32Builder).AppendValues([]int32{4, 5, 6}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	encProps := parquet.NewFileEncryptionProperties(footerKey,
		parquet.WithEncryptedColumns(parquet.ColumnPathToEncryptionPropsMap{
			"a": parquet.NewColumnEncryptionProperties("a", parquet.WithKey(keyA)),
			"b": parquet.NewColumnEncryptionProperties("b", parquet.WithKey(keyB)),
		}))

	var buf bytes.Buffer
	wr, err := pqarrow.NewFileWriter(sc, &buf,
		parquet.NewWriterProperties(parquet.WithEncryptionProperties(encProps)),
		pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, wr.Write(rec))
	require.NoError(t, wr.Close())

	// only provide the key for column "a"
	props := parquet.NewReaderProperties(mem)
	props.FileDecryptProps = parquet.NewFileDecryptionProperties(
		parquet.WithFooterKey(footerKey),
		parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{
			"a": parquet.NewColumnDecryptionProperties("a", parquet.WithDecryptKey(keyA)),
		}))

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(props))
	require.NoError(t, err)
	defer pf.Close()

	_, err = pf.MetaData().RowGroup(0).ColumnChunk(1)
	assert.ErrorContains(t, err, `hidden column, no decryption key available for encrypted column "b"`)
	_, err = pf.RowGroup(0).GetColumnPageReader(1)
	assert.ErrorContains(t, err, `hidden column, no decryption key available for encrypted column "b"`)

	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)

	tbl, err := fr.ReadRowGroups(context.Background(), []int{0}, []int{0})
	require.NoError(t, err)
	defer tbl.Release()
	require.EqualValues(t, 1, tbl.NumCols())
	assert.Equal(t, []int32{1, 2, 3}, tbl.Column(0).Data().Chunk(0).(*array.Int32).Int32Values())

	_, err = fr.ReadRowGroups(context.Background(), []int{1}, []int{0})
	assert.ErrorContains(t, err, `hidden column, no decryption key available for encrypted column "b"`)
}
