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
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/util"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openParquet opens the parquet file, closing it when the test ends.
func openParquet(t *testing.T, data []byte) *file.Reader {
	t.Helper()
	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, rdr.Close()) })
	return rdr
}

// page is a data page: the number of levels it holds, and the checksum of its levels
// and values as written, so the pages of two files are equal only if they hold the
// same data.
type page struct {
	length   int64
	checksum uint32
}

// columnPages is Arrow C++'s GetColumnParquetInfo: the data pages of column col, one
// slice per row group, skipping dictionary pages and failing on empty data pages.
func columnPages(t *testing.T, buf []byte, col int) [][]page {
	t.Helper()
	rdr := openParquet(t, buf)
	var out [][]page
	for i := 0; i < rdr.NumRowGroups(); i++ {
		pr, err := rdr.RowGroup(i).GetColumnPageReader(col)
		require.NoError(t, err)
		pages := []page{}
		for pr.Next() {
			switch p := pr.Page().(type) {
			case *file.DataPageV1, *file.DataPageV2:
				require.Positive(t, p.NumValues(), "empty data page")
				pages = append(pages, page{int64(p.NumValues()), crc32.ChecksumIEEE(p.Data())})
			}
		}
		require.NoError(t, pr.Err())
		out = append(out, pages)
	}
	return out
}

// columnPageLengths returns the number of levels of each data page of column col, one
// slice per row group.
func columnPageLengths(t *testing.T, buf []byte, col int) [][]int64 {
	t.Helper()
	var out [][]int64
	for _, rowGroup := range columnPages(t, buf, col) {
		lengths := []int64{}
		for _, p := range rowGroup {
			lengths = append(lengths, p.length)
		}
		out = append(out, lengths)
	}
	return out
}

// cdcOptions has chunk sizes small enough to cut many pages out of a small table.
var cdcOptions = parquet.CDCOptions{MinChunkSize: 4 * 1024, MaxChunkSize: 16 * 1024}

func cdcProps(opts parquet.CDCOptions) *parquet.WriterProperties {
	return parquet.NewWriterProperties(parquet.WithDictionaryDefault(false), parquet.WithContentDefinedChunking(opts))
}

// writeRecords writes the records and returns the file after checking that it reads
// back equal to the records.
func writeRecords(t *testing.T, mem memory.Allocator, props *parquet.WriterProperties, buffered bool, recs ...arrow.RecordBatch) []byte {
	t.Helper()
	var buf bytes.Buffer
	arrprops := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema())
	fw, err := pqarrow.NewFileWriter(recs[0].Schema(), &buf, props, arrprops)
	require.NoError(t, err)
	for _, rec := range recs {
		if buffered {
			require.NoError(t, fw.WriteBuffered(rec))
		} else {
			require.NoError(t, fw.Write(rec))
		}
	}
	require.NoError(t, fw.Close())
	tbl := array.NewTableFromRecords(recs[0].Schema(), recs)
	defer tbl.Release()
	requireRoundTrip(t, mem, buf.Bytes(), tbl)
	return buf.Bytes()
}

// requireRoundTrip checks that data reads back equal to tbl.
func requireRoundTrip(t *testing.T, mem memory.Allocator, data []byte, tbl arrow.Table) {
	t.Helper()
	readback, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(data), nil, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	defer readback.Release()
	require.Equal(t, tbl.NumRows(), readback.NumRows())
	for i := 0; i < int(tbl.NumCols()); i++ {
		expected, actual := tbl.Column(i).Data(), readback.Column(i).Data()
		if containsDictionary(expected.DataType()) {
			// dictionary arrays are read back with other dictionaries, or as dense
			// arrays if the writer didn't write one, so compare their values
			values := func(c *arrow.Chunked) (out []string) {
				for _, chunk := range c.Chunks() {
					for row := 0; row < chunk.Len(); row++ {
						out = append(out, chunk.ValueStr(row))
					}
				}
				return out
			}
			require.Equalf(t, values(expected), values(actual), "column %d differs", i)
			continue
		}
		require.Truef(t, array.ChunkedEqual(expected, actual), "column %d differs", i)
	}
}

func TestCDCFileWriterCreatesChunkersOnOpen(t *testing.T) {
	var buf bytes.Buffer
	schema := arrow.NewSchema([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int64}}, nil)
	props := parquet.NewWriterProperties(parquet.WithContentDefinedChunking(parquet.CDCOptions{MinChunkSize: 1024 * 1024, MaxChunkSize: 256 * 1024}))
	_, err := pqarrow.NewFileWriter(schema, &buf, props, pqarrow.DefaultWriterProps())
	require.ErrorContains(t, err, "max chunk size")
	assert.Equal(t, 0, buf.Len())
}

// TestCDCWriteErrorsPassThrough checks that a write error, here an unsafe
// timestamp coercion, is returned unchanged with content-defined chunking on,
// and does not panic.
func TestCDCWriteErrorsPassThrough(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_ns}}, nil)
	bldr := array.NewRecordBuilder(mem, schema)
	defer bldr.Release()
	bldr.Field(0).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1, 2, 3}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	arrprops := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithCoerceTimestamps(arrow.Millisecond))
	write := func(props *parquet.WriterProperties) error {
		var buf bytes.Buffer
		fw, err := pqarrow.NewFileWriter(schema, &buf, props, arrprops)
		require.NoError(t, err)
		return fw.Write(rec)
	}

	errPlain := write(parquet.NewWriterProperties())
	require.Error(t, errPlain)
	var errCDC error
	require.NotPanics(t, func() {
		errCDC = write(parquet.NewWriterProperties(parquet.WithContentDefinedChunking(parquet.DefaultCDCOptions())))
	})
	require.EqualError(t, errCDC, errPlain.Error())
}

// TestCDCMissingLevelsError checks that values without the definition levels
// their column needs fail to write with arrow.ErrInvalid: the column is
// optional, but the array's struct field is not nullable, so it produces no
// definition levels.
func TestCDCMissingLevelsError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true})}}, nil)
	bldr := array.NewStructBuilder(mem, arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32}))
	defer bldr.Release()
	for i := range 10000 {
		bldr.Append(true)
		bldr.FieldBuilder(0).(*array.Int32Builder).Append(int32(i))
	}
	arr := bldr.NewArray()
	defer arr.Release()

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithAllocator(mem), parquet.WithContentDefinedChunking(parquet.DefaultCDCOptions()))
	fw, err := pqarrow.NewFileWriter(schema, &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	fw.NewRowGroup()
	require.ErrorIs(t, fw.WriteColumnData(arr), arrow.ErrInvalid)
	require.NoError(t, fw.Close())
}

// TestCDCLowLevelWriters checks that the file package's column writers ignore
// content-defined chunking, and that WriteArrowToColumn rejects it.
func TestCDCLowLevelWriters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const n = 64 * 1024
	props := cdcProps(cdcOptions)
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt32Node("a", parquet.Repetitions.Required, -1),
	}, -1)))

	vals := make([]int32, n)
	for i := range vals {
		vals[i] = int32(i)
	}
	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues(vals, nil)
	arr := bldr.NewArray()
	defer arr.Release()

	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, sc.Root(), file.WithWriterProps(props))
	rgw, err := w.AppendRowGroupChecked()
	require.NoError(t, err)
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw.(*file.Int32ColumnChunkWriter).WriteBatch(vals, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())

	arrprops := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema())
	rgw, err = w.AppendRowGroupChecked()
	require.NoError(t, err)
	cw, err = rgw.NextColumn()
	require.NoError(t, err)
	err = pqarrow.WriteArrowToColumn(pqarrow.NewArrowWriteContext(context.Background(), &arrprops), cw, arr, nil, nil, false)
	require.ErrorIs(t, err, arrow.ErrNotImplemented)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())

	pages := columnPageLengths(t, buf.Bytes(), 0)
	require.Len(t, pages, 2)
	assert.Equal(t, []int64{n}, pages[0])
	assert.Empty(t, pages[1])
}

func TestCDCFixedSizeListNullSlots(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const rows = 16 * 1024
	schema := arrow.NewSchema([]arrow.Field{{Name: "l", Type: arrow.FixedSizeListOf(4, arrow.PrimitiveTypes.Int32), Nullable: true}}, nil)
	bldr := array.NewRecordBuilder(mem, schema)
	defer bldr.Release()
	lb := bldr.Field(0).(*array.FixedSizeListBuilder)
	vb := lb.ValueBuilder().(*array.Int32Builder)
	for i := 0; i < rows; i++ {
		if i%10 == 0 {
			lb.AppendNull()
			continue
		}
		lb.Append(true)
		for j := 0; j < 4; j++ {
			vb.Append(int32(i*4 + j))
		}
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	data := writeRecords(t, mem, cdcProps(parquet.CDCOptions{MinChunkSize: 1024, MaxChunkSize: 4096}), false, rec)
	pages := columnPageLengths(t, data, 0)
	require.Len(t, pages, 1)
	assert.Greater(t, len(pages[0]), 1)
}

func TestCDCEmptyAndAllNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	props := cdcProps(parquet.CDCOptions{MinChunkSize: 1024, MaxChunkSize: 4096})

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "n", Type: arrow.Null, Nullable: true},
		{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, nil)

	empty := array.NewRecordBuilder(mem, schema)
	defer empty.Release()
	emptyRec := empty.NewRecordBatch()
	defer emptyRec.Release()
	writeRecords(t, mem, props, false, emptyRec)

	const rows = 10 * 1024
	bldr := array.NewRecordBuilder(mem, schema)
	defer bldr.Release()
	for _, field := range bldr.Fields() {
		field.AppendNulls(rows)
	}
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	data := writeRecords(t, mem, props, false, rec)
	for col := 0; col < 2; col++ {
		for _, rg := range columnPageLengths(t, data, col) {
			require.Greater(t, len(rg), 1)
		}
	}
}

func TestCDCGenerateArray(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("Integer", func(t *testing.T) {
		arr := generateArray(t, mem, arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}, 10, 0)
		defer arr.Release()
		require.Equal(t, 10, arr.Len())
		assert.True(t, arrow.TypeEqual(arr.DataType(), arrow.PrimitiveTypes.Int32))
		assert.Greater(t, arr.NullN(), 0)
	})

	t.Run("ListOfInteger", func(t *testing.T) {
		field := arrow.Field{Name: "a", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true}
		arr := generateArray(t, mem, field, 12, 0)
		defer arr.Release()
		require.Equal(t, 12, arr.Len())

		list := arr.(*array.List)
		// null, empty list, list of 1 element, list of 3 elements
		for i, elements := range []int64{-1, 0, 1, 3, -1, 0, 1, 3, -1, 0, 1, 3} {
			assert.Equal(t, elements < 0, list.IsNull(i))
			if elements >= 0 {
				start, end := list.ValueOffsets(i)
				assert.Equal(t, elements, end-start)
			}
		}
	})

	t.Run("MapOfInteger", func(t *testing.T) {
		field := arrow.Field{Name: "a", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32), Nullable: true}
		arr := generateArray(t, mem, field, 8, 0)
		defer arr.Release()
		m := arr.(*array.Map)
		require.Equal(t, 8, m.Len())
		// null, empty map, map of 1 entry, map of 3 entries, with unique non-null keys
		for i, entries := range []int64{-1, 0, 1, 3, -1, 0, 1, 3} {
			assert.Equal(t, entries < 0, m.IsNull(i))
			if entries >= 0 {
				start, end := m.ValueOffsets(i)
				assert.Equal(t, entries, end-start)
			}
		}
		assert.Zero(t, m.Keys().NullN())
		keys := map[string]bool{}
		for i := 0; i < m.Keys().Len(); i++ {
			keys[m.Keys().ValueStr(i)] = true
		}
		assert.Len(t, keys, m.Keys().Len())
	})

	t.Run("Dictionary", func(t *testing.T) {
		field := arrow.Field{Name: "a", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String}, Nullable: true}
		first := generateArray(t, mem, field, 100, 0).(*array.Dictionary)
		defer first.Release()
		second := generateArray(t, mem, field, 100, 1).(*array.Dictionary)
		defer second.Release()
		require.Equal(t, 100, first.Len())
		assert.True(t, arrow.TypeEqual(first.DataType(), field.Type))
		assert.Greater(t, first.NullN(), 0)

		// the arrays share the dictionary regardless of the seed, and its values are
		// unique so the column writers can write it directly
		assert.True(t, array.Equal(first.Dictionary(), second.Dictionary()))
		assert.False(t, array.Equal(first.Indices(), second.Indices()))
		unique := map[string]bool{}
		dict := first.Dictionary().(*array.String)
		for i := 0; i < dict.Len(); i++ {
			unique[dict.Value(i)] = true
		}
		assert.Len(t, unique, dict.Len())
	})
}

// generateArray generates length deterministic values of the field's type from the
// seed, about a tenth of them null if the field is nullable.
func generateArray(t testing.TB, mem memory.Allocator, field arrow.Field, length int64, seed uint64) arrow.Array {
	t.Helper()
	switch typ := field.Type.(type) {
	case *arrow.StructType:
		children := make([]arrow.Array, typ.NumFields())
		for i := range children {
			child := generateArray(t, mem, typ.Field(i), length, seed+uint64(i)*10)
			defer child.Release()
			children[i] = child
		}
		arr, err := array.NewStructArrayWithFields(children, typ.Fields())
		require.NoError(t, err)
		return arr

	case *arrow.ListType, *arrow.MapType:
		// repeat the same pattern in the list or map array: null, empty, 1 element,
		// 3 elements. The entries of a map are structs generated like any other,
		// so their keys are never null.
		require.Zero(t, length%4, "the length of a list or map array must be divisible by 4")
		values := generateArray(t, mem, arrow.Field{Name: "item", Type: typ.(arrow.ListLikeType).Elem(), Nullable: true}, length*4, seed)
		defer values.Release()

		offsets := make([]int32, 1, length+1)
		validity := make([]byte, bitutil.BytesForBits(length))
		nulls := 0
		for offset := int32(0); offset < int32(length); offset += 4 {
			// a null, or an empty list if the field isn't nullable
			if field.Nullable {
				nulls++
			} else {
				bitutil.SetBit(validity, len(offsets)-1)
			}
			offsets = append(offsets, offset)
			// an empty list, a list of 1 element, a list of 3 elements
			for _, end := range []int32{offset, offset + 1, offset + 4} {
				bitutil.SetBit(validity, len(offsets)-1)
				offsets = append(offsets, end)
			}
		}
		data := array.NewData(typ, int(length),
			[]*memory.Buffer{memory.NewBufferBytes(validity), memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))},
			[]arrow.ArrayData{values.Data()}, nulls, 0)
		defer data.Release()
		arr := array.MakeFromData(data)
		require.NoError(t, array.ValidateFull(arr))
		return arr

	case *arrow.DictionaryType:
		// the dictionary doesn't depend on the seed, so the generated arrays share it
		// and can be concatenated without unifying their dictionaries, only the
		// indices are generated from the seed
		const dictionaryLength = 100
		dictionary := generateArray(t, mem, arrow.Field{Name: "dictionary", Type: typ.ValueType}, dictionaryLength, 0)
		defer dictionary.Release()
		ib := array.NewBuilder(mem, typ.IndexType)
		defer ib.Release()
		rng := rand.NewPCG(seed, 0)
		for range length {
			val := rng.Uint64()
			if field.Nullable && val%10 == 0 {
				ib.AppendNull()
				continue
			}
			switch b := ib.(type) {
			case *array.Int8Builder:
				b.Append(int8(val % dictionaryLength))
			case *array.Int16Builder:
				b.Append(int16(val % dictionaryLength))
			case *array.Int32Builder:
				b.Append(int32(val % dictionaryLength))
			case *array.Int64Builder:
				b.Append(int64(val % dictionaryLength))
			default:
				t.Fatalf("unsupported dictionary index type %s", typ.IndexType)
			}
		}
		indices := ib.NewArray()
		defer indices.Release()
		return array.NewDictionaryArray(typ, indices, dictionary)

	case arrow.ExtensionType:
		storage := generateArray(t, mem, arrow.Field{Name: "storage", Type: typ.StorageType(), Nullable: true}, length, seed)
		defer storage.Release()
		return array.NewExtensionArrayWithStorage(typ, storage)
	}

	bldr := array.NewBuilder(mem, field.Type)
	defer bldr.Release()
	rng := rand.NewPCG(seed, 0)
	for range length {
		val := rng.Uint64()
		if field.Nullable && val%10 == 0 {
			bldr.AppendNull()
			continue
		}
		switch b := bldr.(type) {
		case *array.BooleanBuilder:
			b.Append(val%2 == 0)
		case *array.Int8Builder:
			b.Append(int8(val))
		case *array.Int16Builder:
			b.Append(int16(val))
		case *array.Int32Builder:
			b.Append(int32(val))
		case *array.Int64Builder:
			b.Append(int64(val))
		case *array.Uint8Builder:
			b.Append(uint8(val))
		case *array.Uint16Builder:
			b.Append(uint16(val))
		case *array.Uint32Builder:
			b.Append(uint32(val))
		case *array.Uint64Builder:
			b.Append(val)
		case *array.Float16Builder:
			b.Append(float16.FromBits(uint16(val % 1000)))
		case *array.Float32Builder:
			b.Append(float32(val%1000) / 1000.0)
		case *array.Float64Builder:
			b.Append(float64(val%100000) / 1000.0)
		case *array.Decimal128Builder:
			// limit the value to fit within the specified precision
			dt := field.Type.(*arrow.Decimal128Type)
			b.Append(decimal128.FromU64(val % uint64(math.Pow10(int(dt.Precision-dt.Scale))-1)))
		case *array.Decimal256Builder:
			// limit the value to fit within the specified precision, capped at 9 to
			// avoid int64 overflow
			dt := field.Type.(*arrow.Decimal256Type)
			b.Append(decimal256.FromU64(val % uint64(math.Pow10(min(9, int(dt.Precision-dt.Scale)))-1)))
		case *array.Date32Builder:
			b.Append(arrow.Date32(int32(val)))
		case *array.Time32Builder:
			b.Append(arrow.Time32(max(int32(val)%86400000, -(int32(val) % 86400000))))
		case *array.Time64Builder:
			b.Append(arrow.Time64(max(int64(val)%86400000000, -(int64(val) % 86400000000))))
		case *array.TimestampBuilder:
			b.Append(arrow.Timestamp(val))
		case *array.StringBuilder:
			b.Append("str_" + strconv.FormatUint(val, 10))
		case *array.LargeStringBuilder:
			b.Append("str_" + strconv.FormatUint(val, 10))
		case *array.BinaryBuilder:
			b.Append([]byte("bin_" + strconv.FormatUint(val, 10)))
		case *array.FixedSizeBinaryBuilder:
			digits := strconv.FormatUint(val, 10)
			width := field.Type.(*arrow.FixedSizeBinaryType).ByteWidth
			require.GreaterOrEqual(t, len(digits), width-4, "fixed size binary of width %d is too wide", width)
			b.Append([]byte("bin_" + digits[:width-4]))
		default:
			t.Fatalf("unsupported data type %s", field.Type)
		}
	}
	return bldr.NewArray()
}

// generateTable generates a column per field of the schema, each from its own seed.
func generateTable(t *testing.T, mem memory.Allocator, schema *arrow.Schema, length int64, seed uint64) arrow.Table {
	t.Helper()
	cols := make([][]arrow.Array, schema.NumFields())
	for i, field := range schema.Fields() {
		seed++
		arr := generateArray(t, mem, field, length, seed)
		defer arr.Release()
		cols[i] = []arrow.Array{arr}
	}
	return array.NewTableFromSlice(schema, cols)
}

// concatTables concatenates the tables into a table of a single chunk per column, so
// it doesn't carry information about the modification points.
func concatTables(t *testing.T, mem memory.Allocator, tables ...arrow.Table) arrow.Table {
	t.Helper()
	schema := tables[0].Schema()
	cols := make([][]arrow.Array, schema.NumFields())
	for i := range cols {
		var chunks []arrow.Array
		for _, tbl := range tables {
			chunks = append(chunks, tbl.Column(i).Data().Chunks()...)
		}
		combined, err := array.Concatenate(chunks, mem)
		require.NoError(t, err)
		defer combined.Release()
		cols[i] = []arrow.Array{combined}
	}
	return array.NewTableFromSlice(schema, cols)
}

// cdcTableProps returns the writer properties of the content defined chunking tests.
func cdcTableProps(t *testing.T, mem memory.Allocator, schema *arrow.Schema, rowGroupLength int64, dictionary bool, version parquet.DataPageVersion) *parquet.WriterProperties {
	t.Helper()
	opts := []parquet.WriterProperty{
		parquet.WithContentDefinedChunking(cdcOptions),
		parquet.WithMaxRowGroupLength(rowGroupLength),
		parquet.WithDictionaryDefault(dictionary),
		parquet.WithDataPageVersion(version),
		parquet.WithAllocator(mem),
	}
	if dictionary {
		// keep the dictionaries regardless of their size, so the pages follow them
		sc, err := pqarrow.ToParquet(schema, parquet.NewWriterProperties(opts...), pqarrow.DefaultWriterProps())
		require.NoError(t, err)
		for i := 0; i < sc.NumColumns(); i++ {
			opts = append(opts, parquet.WithDictionaryCostFallbackFor(sc.Column(i).Path(), false))
		}
	}
	return parquet.NewWriterProperties(opts...)
}

// containsDictionary returns whether the type is a dictionary or a list of one.
func containsDictionary(dt arrow.DataType) bool {
	switch typ := dt.(type) {
	case *arrow.DictionaryType:
		return true
	case *arrow.ListType:
		return containsDictionary(typ.Elem())
	}
	return false
}

// writeCDCTable writes the table with content defined chunking and returns the file
// after checking that its content reads back equal to the table.
func writeCDCTable(t *testing.T, mem memory.Allocator, tbl arrow.Table, rowGroupLength int64, dictionary bool, version parquet.DataPageVersion) []byte {
	t.Helper()
	props := cdcTableProps(t, mem, tbl.Schema(), rowGroupLength, dictionary, version)
	var buf bytes.Buffer
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, rowGroupLength, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema())))
	requireRoundTrip(t, mem, buf.Bytes(), tbl)
	return buf.Bytes()
}

// lengthDifferences is Arrow C++'s FindDifferences, comparing the pages by content
// rather than length as parquet-java does, since a new page may hold as many levels as
// an unchanged one: the levels each run of changed pages gains, in order. For example
// deleting 128 levels turns pages of 100, 200 and 300 levels into 100, 72 and 300, a
// single run gaining -128 levels.
func lengthDifferences(t *testing.T, original, modified []page) []int64 {
	t.Helper()
	// number the distinct pages, so that array.Diff compares them
	ids := map[page]int64{}
	toArray := func(pages []page) arrow.Array {
		bldr := array.NewInt64Builder(memory.DefaultAllocator)
		defer bldr.Release()
		for _, p := range pages {
			if _, ok := ids[p]; !ok {
				ids[p] = int64(len(ids))
			}
			bldr.Append(ids[p])
		}
		return bldr.NewArray()
	}
	base, target := toArray(original), toArray(modified)
	defer base.Release()
	defer target.Release()
	edits, err := array.Diff(base, target)
	require.NoError(t, err)

	// the edit script starts with a run of unchanged pages, then each edit inserts or
	// deletes a page and is followed by a run of unchanged pages, which ends a run of
	// changed pages unless it is empty
	var differences []int64
	var difference int64
	i, j := edits[0].RunLength, edits[0].RunLength
	for k, edit := range edits[1:] {
		if edit.Insert {
			difference += modified[j].length
			j++
		} else {
			difference -= original[i].length
			i++
		}
		i, j = i+edit.RunLength, j+edit.RunLength
		if edit.RunLength > 0 || k == len(edits)-2 {
			differences = append(differences, difference)
			difference = 0
		}
	}
	return differences
}

// assertPageSizes checks that the pages of the fixed width and binary columns are
// within the chunk size range of cdcOptions.
func assertPageSizes(t *testing.T, column *arrow.Chunked, pages []page, nullable bool) {
	t.Helper()
	switch column.DataType().(type) {
	case arrow.FixedWidthDataType,
		*arrow.StringType, *arrow.LargeStringType, *arrow.BinaryType, *arrow.LargeBinaryType:
	default:
		// the size of the other types isn't tracked
		return
	}
	// the size the CDC chunker counts for the array elements belonging to a page
	cdcSize := func(arr arrow.Array) int64 {
		var size int64
		if typ, ok := arr.DataType().(arrow.FixedWidthDataType); ok {
			// a boolean counts as 1 byte
			size = int64(arr.Len()-arr.NullN()) * int64(max(1, typ.BitWidth()/8))
		} else {
			size = int64(len(arr.(array.BinaryLike).ValueBytes()))
		}
		if nullable {
			// plus 2 bytes per definition level
			size += int64(arr.Len()) * 2
		}
		return size
	}

	var offset int64
	for i, p := range pages {
		// the chunking is applied on the logical values before any parquet encoding,
		// so slice the column to get the logical values of the page
		slice := array.NewChunkedSlice(column, offset, offset+p.length)
		var size int64
		for _, chunk := range slice.Chunks() {
			size += cdcSize(chunk)
		}
		slice.Release()
		offset += p.length

		assert.LessOrEqual(t, size, cdcOptions.MaxChunkSize)
		// the min chunk size is not guaranteed for the last page
		if i < len(pages)-1 {
			assert.GreaterOrEqual(t, size, cdcOptions.MinChunkSize)
		}
	}
	// the sum of the page lengths should be equal to the length of the column
	assert.Equal(t, int64(column.Len()), offset)
}

// rowLevels returns the number of levels of the leaf column of each row: a list takes a
// level per element, or a single level if it is null or empty, while the other types of
// the test cases take a single level per row.
func rowLevels(arr arrow.Array) []int64 {
	levels := make([]int64, arr.Len())
	list, isList := arr.(*array.List)
	for i := range levels {
		levels[i] = 1
		if isList && list.IsValid(i) {
			start, end := list.ValueOffsets(i)
			levels[i] = max(1, end-start)
		}
	}
	return levels
}

type cdcCase struct {
	dtype    arrow.DataType
	nullable bool
	version  parquet.DataPageVersion
}

// tables lists the tables of an edit scenario.
func tables(ts ...arrow.Table) []arrow.Table { return ts }

func TestCDCSingleRowGroup(t *testing.T) {
	const (
		partSize       = 128 * 1024
		editSize       = 128
		rowGroupLength = 1024 * 1024
	)

	structOf := func(typ arrow.DataType) arrow.DataType {
		return arrow.StructOf(arrow.Field{Name: "f0", Type: typ, Nullable: true})
	}
	cases := []cdcCase{
		{dtype: arrow.FixedWidthTypes.Boolean},
		{dtype: arrow.PrimitiveTypes.Uint8}, {dtype: arrow.PrimitiveTypes.Uint16},
		{dtype: arrow.PrimitiveTypes.Uint32}, {dtype: arrow.PrimitiveTypes.Uint64, nullable: true},
		{dtype: arrow.PrimitiveTypes.Int8}, {dtype: arrow.PrimitiveTypes.Int16},
		{dtype: arrow.PrimitiveTypes.Int32}, {dtype: arrow.PrimitiveTypes.Int64, nullable: true},
		{dtype: arrow.FixedWidthTypes.Float16}, {dtype: arrow.PrimitiveTypes.Float32},
		{dtype: arrow.PrimitiveTypes.Float64, nullable: true},
		{dtype: &arrow.Decimal128Type{Precision: 18, Scale: 6}},
		{dtype: &arrow.Decimal256Type{Precision: 40, Scale: 6}},
		{dtype: arrow.BinaryTypes.String}, {dtype: arrow.BinaryTypes.Binary, nullable: true},
		{dtype: arrow.BinaryTypes.LargeString, nullable: true},
		{dtype: &arrow.FixedSizeBinaryType{ByteWidth: 16}, nullable: true},
		{dtype: arrow.FixedWidthTypes.Date32},
		{dtype: arrow.FixedWidthTypes.Time32ms, nullable: true},
		{dtype: arrow.FixedWidthTypes.Time64ns},
		{dtype: arrow.FixedWidthTypes.Timestamp_ns, nullable: true},
		{dtype: arrow.ListOf(arrow.PrimitiveTypes.Int16)},
		{dtype: arrow.ListOf(arrow.PrimitiveTypes.Int32), nullable: true},
		{dtype: arrow.ListOf(arrow.BinaryTypes.String), nullable: true},
		{dtype: structOf(arrow.PrimitiveTypes.Int32)},
		{dtype: structOf(arrow.PrimitiveTypes.Float64), nullable: true},
		{dtype: arrow.ListOf(structOf(arrow.PrimitiveTypes.Int32))},
		// the column writers write the dictionary of binary-like values directly and
		// convert the other dictionary arrays to dense arrays
		{dtype: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int64, ValueType: arrow.BinaryTypes.String}},
		{dtype: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.Binary}, nullable: true},
		{dtype: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int64}, nullable: true},
		{dtype: arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}), nullable: true},
		{dtype: extensions.NewUUIDType(), nullable: true},
		{dtype: arrow.BinaryTypes.LargeBinary, version: parquet.DataPageV2},
		{dtype: arrow.ListOf(arrow.BinaryTypes.String), nullable: true, version: parquet.DataPageV2},
	}
	if raceEnabled {
		// The race detector makes the full matrix take minutes, so mirror the
		// reduced type set that the C++ tests use under sanitizers.
		cases = []cdcCase{
			{dtype: arrow.FixedWidthTypes.Boolean},
			{dtype: arrow.PrimitiveTypes.Int64, nullable: true},
			{dtype: arrow.BinaryTypes.String},
			{dtype: &arrow.FixedSizeBinaryType{ByteWidth: 16}, nullable: true},
			{dtype: arrow.ListOf(arrow.PrimitiveTypes.Int32)},
			{dtype: arrow.ListOf(arrow.BinaryTypes.String), nullable: true},
			{dtype: structOf(arrow.PrimitiveTypes.Float64), nullable: true},
			{dtype: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String}, nullable: true},
		}
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%s/nullable=%v/V%d", c.dtype, c.nullable, c.version+1), func(t *testing.T) {
			t.Parallel()
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			field := arrow.Field{Name: "f0", Type: c.dtype, Nullable: c.nullable}
			schema := arrow.NewSchema([]arrow.Field{field}, nil)

			// the chunk sizes are constant, so derive the number of rows from the size
			// of the type, unless it is nested or variable length where a hand picked
			// value avoids generating too large tables
			bytesPerRecord := int64(16)
			if typ, ok := c.dtype.(arrow.FixedWidthDataType); ok {
				bytesPerRecord = int64(max(1, typ.BitWidth()/8))
				if c.nullable {
					bytesPerRecord += 2
				}
			}
			partLength, editLength := partSize/bytesPerRecord, editSize/bytesPerRecord

			var parts []arrow.Table
			for _, spec := range []struct{ length, seed int64 }{
				{partLength, 0}, {editLength, 1}, {partLength, partLength}, {editLength, 2},
				{partLength, 2 * partLength}, {editLength, 3}, {editLength, 4},
			} {
				tbl := generateTable(t, mem, schema, spec.length, uint64(spec.seed))
				defer tbl.Release()
				parts = append(parts, tbl)
			}
			// numbered as in the C++ test
			p1, p2, p3, p4, p5, p6, p7 := parts[0], parts[1], parts[2], parts[3], parts[4], parts[5], parts[6]
			table := concatTables(t, mem, p1, p2, p3)
			defer table.Release()
			// the levels of each edit part, which the page lengths count
			var e int64
			for _, n := range rowLevels(p2.Column(0).Data().Chunk(0)) {
				e += n
			}

			// write writes the parts into a single row group of more than one page and
			// checks the chunk sizes of its pages. It doesn't use dictionary encoding, as
			// an edit could renumber the dictionary values after it.
			write := func(t *testing.T, parts ...arrow.Table) []page {
				t.Helper()
				tbl := concatTables(t, mem, parts...)
				defer tbl.Release()
				pages := columnPages(t, writeCDCTable(t, mem, tbl, rowGroupLength, false, c.version), 0)
				require.Len(t, pages, 1)
				require.Greater(t, len(pages[0]), 1)
				assertPageSizes(t, tbl.Column(0).Data(), pages[0], c.nullable)
				return pages[0]
			}

			for _, s := range []struct {
				name          string
				before, after []arrow.Table
				// the levels each run of changed pages gains after the edits
				differences []int64
			}{
				// a single row group, so no other page changes than the ones around the
				// deleted part 2
				{"DeleteOnce", tables(p1, p2, p3), tables(p1, p3), []int64{-e}},
				{"DeleteTwice", tables(p1, p2, p3, p4, p5), tables(p1, p3, p5), []int64{-e, -e}},
				// an update shifts no level, so its pages hold as many levels
				{"UpdateOnce", tables(p1, p2, p3), tables(p1, p4, p3), []int64{0}},
				{"UpdateTwice", tables(p1, p2, p3, p4, p5), tables(p1, p6, p3, p7, p5), []int64{0, 0}},
				{"InsertOnce", tables(p1, p3), tables(p1, p2, p3), []int64{e}},
				{"InsertTwice", tables(p1, p3, p5), tables(p1, p2, p3, p4, p5), []int64{e, e}},
			} {
				t.Run(s.name, func(t *testing.T) {
					before, after := write(t, s.before...), write(t, s.after...)
					assert.Equal(t, s.differences, lengthDifferences(t, before, after))
					// the pages realign after the edits, so the last one is the same
					assert.Equal(t, before[len(before)-1], after[len(after)-1])
				})
			}

			// as many pages or more at the start, and no later page larger
			t.Run("Prepend", func(t *testing.T) {
				before, after := write(t, p1, p2, p3), write(t, p4, p1, p2, p3)
				assert.LessOrEqual(t, len(before), len(after))
				assert.Equal(t, []int64{e}, lengthDifferences(t, before, after))
				assert.Equal(t, before[len(before)-1], after[len(after)-1])
			})

			// more pages or a larger last page, every other page is the same
			t.Run("Append", func(t *testing.T) {
				before, after := write(t, p1, p2, p3), write(t, p1, p2, p3, p4)
				require.LessOrEqual(t, len(before), len(after))
				last := len(before) - 1
				assert.Equal(t, before[:last], after[:last])
				assert.GreaterOrEqual(t, after[last].length, before[last].length)
			})

			// dictionary encoding, which Arrow C++ runs the edit tests with too, ends the
			// same pages, and writes a dictionary page except for booleans
			t.Run("DictionaryEncodingMovesNoPageEnd", func(t *testing.T) {
				plain := writeCDCTable(t, mem, table, rowGroupLength, false, c.version)
				dictionary := writeCDCTable(t, mem, table, rowGroupLength, true, c.version)
				assert.Equal(t, columnPageLengths(t, plain, 0), columnPageLengths(t, dictionary, 0))
				chunk, err := openParquet(t, dictionary).MetaData().RowGroup(0).ColumnChunk(0)
				require.NoError(t, err)
				assert.Equal(t, c.dtype.ID() != arrow.BOOL, chunk.HasDictionaryPage())
			})

			t.Run("EmptyTable", func(t *testing.T) {
				empty := generateTable(t, mem, schema, 0, 0)
				defer empty.Release()
				for _, dictionary := range []bool{false, true} {
					data := writeCDCTable(t, mem, empty, rowGroupLength, dictionary, c.version)
					pages := columnPageLengths(t, data, 0)
					// a single row group without data pages
					require.Len(t, pages, 1)
					assert.Empty(t, pages[0])
				}
			})

			t.Run("ArrayOffsets", func(t *testing.T) {
				// check that the array offsets are respected in the chunker
				for _, offset := range []int64{0, 512, 1024} {
					chunked := array.NewChunkedSlice(table.Column(0).Data(), offset, table.NumRows())
					sliced := array.NewTableFromSlice(schema, [][]arrow.Array{chunked.Chunks()})
					chunked.Release()
					require.EqualValues(t, offset, sliced.Column(0).Data().Chunk(0).Data().Offset())
					data := writeCDCTable(t, mem, sliced, rowGroupLength, true, c.version)
					assert.Len(t, columnPageLengths(t, data, 0), 1)
					sliced.Release()
				}
			})

			// The chunker state is carried over between the write calls of a column chunk,
			// so writing the column as a single array or as multiple arrays must produce
			// the same pages. Each page of the single array is written with two calls: the
			// first one starts at the page, so it starts with a chunk boundary, and the
			// second one starts in the middle of the page, so it continues the chunk of
			// the previous call:
			//
			//	single call:  |         page 0          |        page 1        |
			//	write calls:  |   call 0   |   call 1   |  call 2   |  call 3  | ...
			t.Run("IndependentOfWriteCalls", func(t *testing.T) {
				arr := table.Column(0).Data().Chunk(0)

				// the page lengths count levels, so find the rows where the pages end
				rowEnds := []int64{0}
				for _, n := range rowLevels(arr) {
					rowEnds = append(rowEnds, rowEnds[len(rowEnds)-1]+n)
				}

				for _, dictionary := range []bool{false, true} {
					props := cdcTableProps(t, mem, schema, rowGroupLength, dictionary, c.version)
					data := writeCDCTable(t, mem, table, rowGroupLength, dictionary, c.version)
					pages := columnPageLengths(t, data, 0)
					require.Len(t, pages, 1)
					require.Greater(t, len(pages[0]), 1)

					var recs []arrow.RecordBatch
					var row, level int64
					addRecord := func(begin, end int64) {
						slice := array.NewSlice(arr, begin, end)
						defer slice.Release()
						recs = append(recs, array.NewRecordBatch(schema, []arrow.Array{slice}, end-begin))
					}
					for _, length := range pages[0] {
						pageBegin := row
						level += length
						idx, _ := slices.BinarySearch(rowEnds, level)
						row = int64(idx)
						// the pages end at row boundaries
						require.Less(t, row, int64(len(rowEnds)))
						require.Equal(t, level, rowEnds[row])
						pageMiddle := pageBegin + (row-pageBegin)/2
						if pageMiddle > pageBegin {
							addRecord(pageBegin, pageMiddle)
						}
						addRecord(pageMiddle, row)
					}
					require.Equal(t, int64(arr.Len()), row)

					chunked := writeRecords(t, mem, props, true, recs...)
					for _, rec := range recs {
						rec.Release()
					}
					assert.Equal(t, pages, columnPageLengths(t, chunked, 0), "dictionary=%v", dictionary)
				}
			})
		})
	}
}

func TestCDCColumnByColumnMatchesWrite(t *testing.T) {
	const rows = 64 * 1024
	props := cdcProps(cdcOptions)

	// the second column of the identical variant has the same content as the first, so
	// a column writer using the chunker of another column cuts other pages
	for _, identical := range []bool{false, true} {
		t.Run(fmt.Sprintf("identical=%v", identical), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			secondType, secondSeed := arrow.DataType(arrow.BinaryTypes.String), uint64(2)
			if identical {
				secondType, secondSeed = arrow.PrimitiveTypes.Int32, 1
			}
			schema := arrow.NewSchema([]arrow.Field{
				{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
				{Name: "b", Type: secondType, Nullable: true},
			}, nil)
			first := generateArray(t, mem, schema.Field(0), rows, 1)
			defer first.Release()
			other := generateArray(t, mem, schema.Field(1), rows, secondSeed)
			defer other.Release()
			rec := array.NewRecordBatch(schema, []arrow.Array{first, other}, rows)
			defer rec.Release()

			written := writeRecords(t, mem, props, false, rec)
			buffered := writeRecords(t, mem, props, true, rec)

			var buf bytes.Buffer
			fw, err := pqarrow.NewFileWriter(schema, &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema()))
			require.NoError(t, err)
			fw.NewRowGroup()
			require.NoError(t, fw.WriteColumnData(first))
			require.NoError(t, fw.WriteColumnData(other))
			require.NoError(t, fw.Close())
			columnByColumn := buf.Bytes()
			tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec})
			defer tbl.Release()
			requireRoundTrip(t, mem, columnByColumn, tbl)

			for col := 0; col < 2; col++ {
				expected := columnPageLengths(t, written, col)
				require.Len(t, expected, 1)
				require.Greater(t, len(expected[0]), 1)
				assert.Equal(t, expected, columnPageLengths(t, buffered, col), "WriteBuffered column %d", col)
				assert.Equal(t, expected, columnPageLengths(t, columnByColumn, col), "WriteColumnData column %d", col)
			}
			if identical {
				for name, data := range map[string][]byte{"Write": written, "WriteBuffered": buffered, "WriteColumnData": columnByColumn} {
					assert.Equal(t, columnPageLengths(t, data, 0), columnPageLengths(t, data, 1), name)
				}
			}
		})
	}
}

func TestCDCIndependentOfArrowChunks(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const rows, chunks = 64 * 1024, 64
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	whole := generateTable(t, mem, schema, rows, 0)
	defer whole.Release()

	cols := make([][]arrow.Array, schema.NumFields())
	for i := range cols {
		arr := whole.Column(i).Data().Chunk(0)
		for j := 0; j < chunks; j++ {
			slice := array.NewSlice(arr, int64(j*rows/chunks), int64((j+1)*rows/chunks))
			defer slice.Release()
			cols[i] = append(cols[i], slice)
		}
	}
	split := array.NewTableFromSlice(schema, cols)
	defer split.Release()
	require.Equal(t, chunks, len(split.Column(0).Data().Chunks()))

	wholeFile := writeCDCTable(t, mem, whole, rows, false, parquet.DataPageV1)
	splitFile := writeCDCTable(t, mem, split, rows, false, parquet.DataPageV1)
	for col := 0; col < 2; col++ {
		expected := columnPageLengths(t, wholeFile, col)
		require.Greater(t, len(expected[0]), 1)
		assert.Equal(t, expected, columnPageLengths(t, splitFile, col), "column %d", col)
	}
}

// assertIndependentOfRowGroupBoundaries asserts, as Arrow C++'s
// IndependentOfRowGroupBoundaries, that splitting the data into row groups moves no
// page end of any column, only adds one at the end of each row group. For example if
// the pages of the single row group file end at levels 100, 250 and 400, then with row
// groups of 200 levels they end at 100, 200, 250 and 400.
func assertIndependentOfRowGroupBoundaries(t *testing.T, single, multi []byte, rowGroups int) {
	t.Helper()
	for col := range openParquet(t, single).MetaData().Schema.NumColumns() {
		singlePages, multiPages := columnPageLengths(t, single, col), columnPageLengths(t, multi, col)
		require.Len(t, singlePages, 1)
		require.Len(t, multiPages, rowGroups)
		require.Greater(t, len(singlePages[0]), 1, "column %d", col)

		// the levels where the pages end, and where the row groups end
		var expected, actual []int64
		var end int64
		for _, length := range singlePages[0] {
			end += length
			expected = append(expected, end)
		}
		end = 0
		for _, rowGroup := range multiPages {
			for _, length := range rowGroup {
				end += length
				actual = append(actual, end)
			}
			expected = append(expected, end)
		}
		slices.Sort(expected)
		assert.Equal(t, slices.Compact(expected), actual, "column %d", col)
	}
}

func TestCDCMultipleRowGroups(t *testing.T) {
	const (
		partLength     = 128 * 1024
		editLength     = 128
		rowGroupLength = 64 * 1024
	)
	nullable := func(name string, typ arrow.DataType) arrow.Field {
		return arrow.Field{Name: name, Type: typ, Nullable: true}
	}
	schema := arrow.NewSchema([]arrow.Field{
		nullable("int32", arrow.PrimitiveTypes.Int32),
		nullable("float64", arrow.PrimitiveTypes.Float64),
		{Name: "bool", Type: arrow.FixedWidthTypes.Boolean},
		nullable("int64", arrow.PrimitiveTypes.Int64),
		nullable("float32", arrow.PrimitiveTypes.Float32),
		nullable("fixed_size_binary", &arrow.FixedSizeBinaryType{ByteWidth: 8}),
	}, nil)

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	var generated []arrow.Table
	for _, spec := range []struct{ length, seed int64 }{
		{partLength, 0}, {partLength, 2}, {partLength, 4}, {editLength, 1}, {editLength, 3}, {editLength, 5},
	} {
		tbl := generateTable(t, mem, schema, spec.length, uint64(spec.seed))
		defer tbl.Release()
		generated = append(generated, tbl)
	}
	part1, part2, part3, edit1, edit2, edit3 := generated[0], generated[1], generated[2], generated[3], generated[4], generated[5]

	// write writes the parts into row groups of rowGroupLength rows
	write := func(t *testing.T, parts ...arrow.Table) []byte {
		t.Helper()
		tbl := concatTables(t, mem, parts...)
		defer tbl.Release()
		return writeCDCTable(t, mem, tbl, rowGroupLength, false, parquet.DataPageV1)
	}

	// the levels of an edit part, one per row
	const e = editLength
	for _, s := range []struct {
		name          string
		before, after []arrow.Table
		// the levels each run of changed pages of a column gains after the edit, in each
		// of the 7 row groups; the first two hold part 1 alone, so they are the same
		differences [7][]int64
	}{
		// the insertion makes a larger run of changed pages in its row group and, as the
		// row groups have a fixed length, a smaller one at its end; the later row groups
		// shift likewise, and the last one grows
		{"InsertOnce", tables(part1, edit1, part2, part3), tables(part1, edit1, edit2, part2, part3),
			[7][]int64{2: {e, -e}, 3: {e, -e}, 4: {e, -e}, 5: {e, -e}, 6: {e}}},
		// the deletion makes a smaller run of changed pages, and the shift a larger one at
		// the end of each row group; the last one shrinks
		{"DeleteOnce", tables(part1, edit1, part2, part3, edit2), tables(part1, part2, part3, edit2),
			[7][]int64{2: {-e, e}, 3: {-e, e}, 4: {-e, e}, 5: {-e, e}, 6: {-e}}},
		// the update shifts no value, so it changes the pages of its row group only
		{"UpdateOnce", tables(part1, edit1, part2, part3, edit2), tables(part1, edit3, part2, part3, edit2),
			[7][]int64{2: {0}}},
	} {
		t.Run(s.name, func(t *testing.T) {
			before, after := write(t, s.before...), write(t, s.after...)
			for col, field := range schema.Fields() {
				t.Run(field.Name, func(t *testing.T) {
					beforePages, afterPages := columnPages(t, before, col), columnPages(t, after, col)
					require.Len(t, beforePages, 7)
					require.Len(t, afterPages, 7)
					for i, differences := range s.differences {
						assert.Equal(t, differences, lengthDifferences(t, beforePages[i], afterPages[i]), "row group %d", i)
					}
				})
			}
		})
	}

	// the pages of the last row group up to its last one stay
	t.Run("Append", func(t *testing.T) {
		before, after := write(t, part1, edit1, part2, part3), write(t, part1, edit1, part2, part3, edit2)
		for col := range schema.NumFields() {
			beforePages, afterPages := columnPages(t, before, col), columnPages(t, after, col)
			require.Len(t, beforePages, 7)
			require.Len(t, afterPages, 7)
			assert.Equal(t, beforePages[:6], afterPages[:6], "column %d", col)
			require.LessOrEqual(t, len(beforePages[6]), len(afterPages[6]), "column %d", col)
			last := len(beforePages[6]) - 1
			assert.Equal(t, beforePages[6][:last], afterPages[6][:last], "column %d", col)
			assert.GreaterOrEqual(t, afterPages[6][last].length, beforePages[6][last].length, "column %d", col)
		}
	})

	// the parts written into a single row group
	table := concatTables(t, mem, part1, part2, part3)
	defer table.Release()
	single := writeCDCTable(t, mem, table, table.NumRows(), false, parquet.DataPageV1)

	// The 400 rows long row groups are shorter than the minimum chunk size of all the
	// columns, so the chunks span multiple row groups. With row groups as long as the
	// first page of the first column, the second row group starts at a content defined
	// boundary of that column, so its column writer receives an empty first chunk, which
	// must not produce an empty page.
	t.Run("IndependentOfRowGroupBoundaries", func(t *testing.T) {
		firstPageLength := columnPageLengths(t, single, 0)[0][0]
		for _, length := range []int64{rowGroupLength, 400, firstPageLength} {
			multi := writeCDCTable(t, mem, table, length, false, parquet.DataPageV1)
			assertIndependentOfRowGroupBoundaries(t, single, multi, int((table.NumRows()+length-1)/length))
		}
	})

	// Every leaf column of a nested schema has its own chunker which must be carried over
	// between the row groups: struct.a, struct.b and map.key only have definition levels,
	// while list.item and map.value have repetition levels too, so their chunks only end
	// at record boundaries. The records never cross the row groups, but the chunks do.
	t.Run("NestedIndependentOfRowGroupBoundaries", func(t *testing.T) {
		const nestedRowGroupLength = 16 * 1024
		nestedSchema := arrow.NewSchema([]arrow.Field{
			nullable("struct", arrow.StructOf(nullable("a", arrow.PrimitiveTypes.Int32), nullable("b", arrow.BinaryTypes.String))),
			nullable("list", arrow.ListOf(arrow.PrimitiveTypes.Int32)),
			nullable("map", arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)),
		}, nil)
		table := generateTable(t, mem, nestedSchema, 4*nestedRowGroupLength, 0)
		defer table.Release()
		for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
			single := writeCDCTable(t, mem, table, table.NumRows(), false, version)
			multi := writeCDCTable(t, mem, table, nestedRowGroupLength, false, version)
			// the leaf columns struct.a, struct.b, list.item, map.key and map.value
			require.Equal(t, 5, openParquet(t, single).MetaData().Schema.NumColumns())
			assertIndependentOfRowGroupBoundaries(t, single, multi, 4)
		}
	})

	// The dictionary arrays are chunked by their indices. The column writers write the
	// dictionary and the indices directly if dictionary encoding is enabled and the
	// values are binary-like, otherwise they convert the dictionary arrays to dense
	// arrays. The chunker state must be carried over between the row groups in every
	// case.
	t.Run("DictionaryIndependentOfRowGroupBoundaries", func(t *testing.T) {
		const dictionaryRowGroupLength = 16 * 1024
		dictionarySchema := arrow.NewSchema([]arrow.Field{
			{Name: "string", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String}},
			{Name: "int64", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int64}},
			{Name: "list", Type: arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String})},
		}, nil)
		table := generateTable(t, mem, dictionarySchema, 4*dictionaryRowGroupLength, 0)
		defer table.Release()
		for _, dictionary := range []bool{false, true} {
			single := writeCDCTable(t, mem, table, table.NumRows(), dictionary, parquet.DataPageV1)
			multi := writeCDCTable(t, mem, table, dictionaryRowGroupLength, dictionary, parquet.DataPageV1)
			// dictionary encoding writes a dictionary page into every column chunk
			for _, data := range [][]byte{single, multi} {
				rdr := openParquet(t, data)
				for rg := 0; rg < rdr.NumRowGroups(); rg++ {
					for col := 0; col < rdr.MetaData().Schema.NumColumns(); col++ {
						chunk, err := rdr.MetaData().RowGroup(rg).ColumnChunk(col)
						require.NoError(t, err)
						require.Equal(t, dictionary, chunk.HasDictionaryPage(), "dictionary=%v row group %d column %d", dictionary, rg, col)
					}
				}
			}
			assertIndependentOfRowGroupBoundaries(t, single, multi, 4)
		}
	})

	// Writing record batches buffers the row groups, which create their column writers
	// upfront. The chunker state must be carried over between these row groups as well,
	// including the record batches split by the row group boundaries.
	t.Run("BufferedIndependentOfRowGroupBoundaries", func(t *testing.T) {
		props := cdcTableProps(t, mem, schema, rowGroupLength, false, parquet.DataPageV1)
		tr := array.NewTableReader(table, 10007)
		defer tr.Release()
		var recs []arrow.RecordBatch
		for tr.Next() {
			rec := tr.RecordBatch()
			rec.Retain()
			defer rec.Release()
			recs = append(recs, rec)
		}
		buffered := writeRecords(t, mem, props, true, recs...)
		assertIndependentOfRowGroupBoundaries(t, single, buffered, 6)
	})
}

// The chunker hashes the indices of the dictionary arrays rather than their values, so
// the pages follow the indices even if the dictionary changes between the write calls.
// Unlike in C++ the writer falls back to plain encoding at the first change without
// ending the page, so the pages are the ones of the same indices with one dictionary:
//
//	indices:      |     page 0     |      page 1      |     page 2     |
//	write calls:  |    dictionary 0    |   dictionary 1   | dictionary 2 |
//	pages:        |     page 0     |      page 1      |     page 2     |
//	                                    ^^ fallback to plain encoding
func TestCDCDictionaryChangesBetweenWriteCalls(t *testing.T) {
	const length = 64 * 1024
	callEnds := []int64{length/3 + 1, 2*length/3 + 3, length}

	for _, valueType := range []arrow.DataType{arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64} {
		t.Run(valueType.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valueType}
			field := arrow.Field{Name: "f0", Type: dictType, Nullable: true}
			schema := arrow.NewSchema([]arrow.Field{field}, nil)
			arr := generateArray(t, mem, field, length, 0).(*array.Dictionary)
			defer arr.Release()

			// records of the same indices, with the dictionary of the seed of each record
			records := func(seeds []uint64) []arrow.RecordBatch {
				var recs []arrow.RecordBatch
				begin := int64(0)
				for i, end := range callEnds {
					dictionary := generateArray(t, mem, arrow.Field{Name: "dictionary", Type: valueType}, int64(arr.Dictionary().Len()), seeds[i])
					indices := array.NewSlice(arr.Indices(), begin, end)
					chunk := array.NewDictionaryArray(dictType, indices, dictionary)
					recs = append(recs, array.NewRecordBatch(schema, []arrow.Array{chunk}, end-begin))
					chunk.Release()
					indices.Release()
					dictionary.Release()
					begin = end
				}
				return recs
			}
			changing, constant := records([]uint64{0, 1, 2}), records([]uint64{0, 0, 0})
			defer func() {
				for _, rec := range append(changing, constant...) {
					rec.Release()
				}
			}()

			for _, dictionary := range []bool{false, true} {
				props := cdcTableProps(t, mem, schema, length, dictionary, parquet.DataPageV1)
				changed := writeRecords(t, mem, props, true, changing...)
				unchanged := writeRecords(t, mem, props, true, constant...)

				pages := columnPageLengths(t, changed, 0)
				require.Len(t, pages, 1)
				require.Greater(t, len(pages[0]), 1)
				assert.Equal(t, columnPageLengths(t, unchanged, 0), pages, "dictionary=%v", dictionary)

				// the data pages of the changed dictionary arrays are plain encoded after
				// the fallback, unlike the ones of the same dictionary
				if dictionary {
					assert.True(t, hasPlainDataPage(t, changed))
					assert.False(t, hasPlainDataPage(t, unchanged))
				}
			}
		})
	}
}

// TestCDCDictionaryWithNaNStaysEncoded checks that the chunks of one dictionary
// array keep its dictionary encoding. They share its dictionary, which is not
// compared again: a float dictionary with NaN never compares equal to itself and
// would fall back to plain encoding at the second chunk.
func TestCDCDictionaryWithNaNStaysEncoded(t *testing.T) {
	const length = 64 * 1024
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	db := array.NewFloat64Builder(mem)
	defer db.Release()
	db.Append(math.NaN())
	for i := 1; i < 100; i++ {
		db.Append(float64(i))
	}
	dictionary := db.NewArray()
	defer dictionary.Release()
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Float64}
	generated := generateArray(t, mem, arrow.Field{Name: "f0", Type: dictType}, length, 0).(*array.Dictionary)
	defer generated.Release()
	arr := array.NewDictionaryArray(dictType, generated.Indices(), dictionary)
	defer arr.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "f0", Type: dictType}}, nil)
	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, length)
	defer rec.Release()

	data := writeRecords(t, mem, cdcTableProps(t, mem, schema, length, true, parquet.DataPageV1), false, rec)
	require.Greater(t, len(columnPageLengths(t, data, 0)[0]), 1)
	assert.False(t, hasPlainDataPage(t, data))
}

// hasPlainDataPage reports whether a V1 data page of the first column is plain encoded.
func hasPlainDataPage(t *testing.T, data []byte) bool {
	t.Helper()
	chunk, err := openParquet(t, data).MetaData().RowGroup(0).ColumnChunk(0)
	require.NoError(t, err)
	return slices.Contains(chunk.EncodingStats(), metadata.PageEncodingStats{Encoding: parquet.Encodings.Plain, PageType: file.PageTypeDataPage})
}

// TestCDCChunkEndingBeforeAPageStarts checks that a chunk ending before the first value
// of a page writes no empty page: 16-byte values end a chunk of at most 16 bytes before
// each value, so row groups of 5 values make 5 pages of 1 value.
func TestCDCChunkEndingBeforeAPageStarts(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "f0", Type: &arrow.FixedSizeBinaryType{ByteWidth: 16}}}, nil)
	arr := generateArray(t, mem, schema.Field(0), 10, 0)
	defer arr.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 10)
	defer rec.Release()

	props := parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(false),
		parquet.WithMaxRowGroupLength(5),
		parquet.WithContentDefinedChunking(parquet.CDCOptions{MinChunkSize: 0, MaxChunkSize: 16, NormLevel: -1}),
	)
	data := writeRecords(t, mem, props, false, rec)
	assert.Equal(t, [][]int64{{1, 1, 1, 1, 1}, {1, 1, 1, 1, 1}}, columnPageLengths(t, data, 0))
}

func BenchmarkWriteContentDefinedChunking(b *testing.B) {
	const numRows = 1 << 20
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(b, 0)

	for _, dt := range []arrow.DataType{arrow.PrimitiveTypes.Int64, arrow.BinaryTypes.String} {
		field := arrow.Field{Name: "c", Type: dt}
		arr := generateArray(b, mem, field, numRows, 42)
		defer arr.Release()
		rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Array{arr}, numRows)
		defer rec.Release()

		size := util.TotalArraySize(arr)

		for _, cdc := range []bool{false, true} {
			opts := []parquet.WriterProperty{parquet.WithDictionaryDefault(false)}
			if cdc {
				opts = append(opts, parquet.WithContentDefinedChunking(parquet.DefaultCDCOptions()))
			}
			props := parquet.NewWriterProperties(opts...)
			b.Run(fmt.Sprintf("%s/cdc=%t", dt, cdc), func(b *testing.B) {
				b.SetBytes(size)
				b.ReportAllocs()
				for b.Loop() {
					fw, err := pqarrow.NewFileWriter(rec.Schema(), io.Discard, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
					require.NoError(b, err)
					require.NoError(b, fw.Write(rec))
					require.NoError(b, fw.Close())
				}
			})
		}
	}
}
