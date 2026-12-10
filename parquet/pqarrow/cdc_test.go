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
	"slices"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/util"
	"github.com/apache/arrow-go/v18/internal/testing/gen"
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
		defer pr.Close()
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

func cdcProps() *parquet.WriterProperties {
	return parquet.NewWriterProperties(parquet.WithDictionaryDefault(false), parquet.WithContentDefinedChunking(cdcOptions))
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

func TestCDCFileWriterValidatesOptionsOnOpen(t *testing.T) {
	var buf bytes.Buffer
	schema := arrow.NewSchema([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int64}}, nil)
	props := parquet.NewWriterProperties(parquet.WithContentDefinedChunking(parquet.CDCOptions{MinChunkSize: 1024 * 1024, MaxChunkSize: 256 * 1024}))
	_, err := pqarrow.NewFileWriter(schema, &buf, props, pqarrow.DefaultWriterProps())
	require.ErrorContains(t, err, "max chunk size")
	assert.Equal(t, 0, buf.Len())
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
	props := cdcProps()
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

	data := writeRecords(t, mem, cdcProps(), false, rec)
	pages := columnPageLengths(t, data, 0)
	require.Len(t, pages, 1)
	assert.Greater(t, len(pages[0]), 1)
}

func TestCDCEmptyAndAllNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	props := cdcProps()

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

// generateTable generates length rows of the schema from the seed, about a tenth of the
// values of its nullable fields null.
func generateTable(mem memory.Allocator, schema *arrow.Schema, length int64, seed uint64) arrow.Table {
	rng := gen.NewRandomArrayGenerator(seed, mem)
	cols := make([][]arrow.Array, schema.NumFields())
	for i, field := range schema.Fields() {
		nullprob := 0.0
		if field.Nullable {
			nullprob = 0.1
		}
		arr := rng.ArrayOf(field.Type, length, nullprob)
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
	// keep the dictionaries of dictionary encoding regardless of their size, so the
	// pages follow them
	sc, err := pqarrow.ToParquet(schema, parquet.NewWriterProperties(opts...), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	for i := 0; i < sc.NumColumns(); i++ {
		opts = append(opts, parquet.WithDictionaryCostFallbackFor(sc.Column(i).Path(), false))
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
	// the size the CDC chunker counts for a fixed width value, or 0 for the binary
	// values counting their bytes, and the largest size it counts for a value
	var width, largest int64
	switch typ := column.DataType().(type) {
	case arrow.FixedWidthDataType:
		width = int64(typ.Bytes())
		largest = width
	case *arrow.StringType, *arrow.LargeStringType, *arrow.BinaryType, *arrow.LargeBinaryType:
		for _, chunk := range column.Chunks() {
			for i := range chunk.Len() {
				largest = max(largest, int64(chunk.(array.BinaryLike).ValueLen(i)))
			}
		}
	default:
		// the size of the other types isn't tracked
		return
	}
	if nullable {
		// plus 2 bytes per definition level
		largest += 2
	}

	var offset int64
	for i, p := range pages {
		// the chunking is applied on the logical values before any parquet encoding,
		// so slice the column to get the logical values of the page
		slice := array.NewChunkedSlice(column, offset, offset+p.length)
		var size int64
		for _, chunk := range slice.Chunks() {
			if width > 0 {
				size += int64(chunk.Len()-chunk.NullN()) * width
			} else {
				size += int64(len(chunk.(array.BinaryLike).ValueBytes()))
			}
		}
		slice.Release()
		if nullable {
			size += 2 * p.length
		}
		offset += p.length

		// the value ending a chunk counts towards it but starts the next page, so a
		// page can be a value larger or smaller than the chunk sizes allow
		assert.LessOrEqual(t, size, cdcOptions.MaxChunkSize+largest)
		// the min chunk size is not guaranteed for the last page
		if i < len(pages)-1 {
			assert.GreaterOrEqual(t, size, cdcOptions.MinChunkSize-largest)
		}
	}
	// the sum of the page lengths should be equal to the length of the column
	assert.Equal(t, int64(column.Len()), offset)
}

// levelEnds returns the number of levels of the leaf column before each row and in
// total: a list takes a level per element, or a single level if it is null or empty,
// while the other types of the test cases take a single level per row.
func levelEnds(arr arrow.Array) []int64 {
	ends := []int64{0}
	list, isList := arr.(*array.List)
	for i := 0; i < arr.Len(); i++ {
		levels := int64(1)
		if isList && list.IsValid(i) {
			start, end := list.ValueOffsets(i)
			levels = max(1, end-start)
		}
		ends = append(ends, ends[i]+levels)
	}
	return ends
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
	// a type of each physical type and shape
	cases := []cdcCase{
		{dtype: arrow.FixedWidthTypes.Boolean},
		{dtype: arrow.PrimitiveTypes.Int8},
		{dtype: arrow.PrimitiveTypes.Int64, nullable: true},
		{dtype: arrow.PrimitiveTypes.Float32},
		{dtype: arrow.PrimitiveTypes.Float64, nullable: true},
		{dtype: &arrow.Decimal128Type{Precision: 18, Scale: 6}},
		{dtype: arrow.BinaryTypes.String}, {dtype: arrow.BinaryTypes.Binary, nullable: true},
		{dtype: arrow.BinaryTypes.LargeBinary, version: parquet.DataPageV2},
		{dtype: &arrow.FixedSizeBinaryType{ByteWidth: 16}, nullable: true},
		{dtype: arrow.ListOf(arrow.PrimitiveTypes.Int32), nullable: true},
		{dtype: arrow.ListOf(arrow.BinaryTypes.String), nullable: true, version: parquet.DataPageV2},
		{dtype: structOf(arrow.PrimitiveTypes.Float64), nullable: true},
		// the column writers write the dictionary of binary-like values directly and
		// convert the other dictionary arrays to dense arrays
		{dtype: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int64, ValueType: arrow.BinaryTypes.String}},
		{dtype: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int64}, nullable: true},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%s/nullable=%v/V%d", c.dtype, c.nullable, c.version+1), func(t *testing.T) {
			t.Parallel()
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			schema := arrow.NewSchema([]arrow.Field{{Name: "f0", Type: c.dtype, Nullable: c.nullable}}, nil)

			// the chunk sizes are constant, so derive the number of rows from the size
			// of the type, unless it is nested or variable length where a hand picked
			// value avoids generating too large tables
			bytesPerRecord := int64(16)
			if typ, ok := c.dtype.(arrow.FixedWidthDataType); ok {
				bytesPerRecord = int64(typ.Bytes())
				if c.nullable {
					bytesPerRecord += 2
				}
			}
			partLength, editLength := partSize/bytesPerRecord, editSize/bytesPerRecord

			// the parts are slices of one table, so that they share the dictionary of a
			// dictionary column and concatenate without renumbering its values
			whole := generateTable(mem, schema, 3*partLength+4*editLength, 0)
			defer whole.Release()
			var parts []arrow.Table
			var offset int64
			for _, length := range []int64{partLength, editLength, partLength, editLength, partLength, editLength, editLength} {
				column := array.NewSlice(whole.Column(0).Data().Chunk(0), offset, offset+length)
				defer column.Release()
				part := array.NewTableFromSlice(schema, [][]arrow.Array{{column}})
				defer part.Release()
				parts = append(parts, part)
				offset += length
			}
			// numbered as in the C++ test
			p1, p2, p3, p4, p5, p6, p7 := parts[0], parts[1], parts[2], parts[3], parts[4], parts[5], parts[6]
			table := concatTables(t, mem, p1, p2, p3)
			defer table.Release()
			// the levels of an edit part, which the page lengths count
			levels := func(part arrow.Table) int64 {
				ends := levelEnds(part.Column(0).Data().Chunk(0))
				return ends[len(ends)-1]
			}
			e2, e4, e6, e7 := levels(p2), levels(p4), levels(p6), levels(p7)

			// write writes the parts into a single row group of more than one page, checks
			// the chunk sizes of its pages, and that dictionary encoding, which Arrow C++
			// runs the edit tests with too, ends the same pages and encodes them unless the
			// values are booleans. It returns the pages without dictionary encoding, as an
			// edit could renumber the dictionary values after it.
			write := func(t *testing.T, parts ...arrow.Table) []page {
				t.Helper()
				tbl := concatTables(t, mem, parts...)
				defer tbl.Release()
				plain := writeCDCTable(t, mem, tbl, rowGroupLength, false, c.version)
				pages := columnPages(t, plain, 0)
				require.Len(t, pages, 1)
				require.Greater(t, len(pages[0]), 1)
				assertPageSizes(t, tbl.Column(0).Data(), pages[0], c.nullable)
				dictionary := writeCDCTable(t, mem, tbl, rowGroupLength, true, c.version)
				assert.Equal(t, columnPageLengths(t, plain, 0), columnPageLengths(t, dictionary, 0))
				assert.Equal(t, c.dtype.ID() == arrow.BOOL, hasPlainDataPage(t, dictionary))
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
				{"DeleteOnce", tables(p1, p2, p3), tables(p1, p3), []int64{-e2}},
				{"DeleteTwice", tables(p1, p2, p3, p4, p5), tables(p1, p3, p5), []int64{-e2, -e4}},
				{"UpdateOnce", tables(p1, p2, p3), tables(p1, p4, p3), []int64{e4 - e2}},
				{"UpdateTwice", tables(p1, p2, p3, p4, p5), tables(p1, p6, p3, p7, p5), []int64{e6 - e2, e7 - e4}},
				{"InsertOnce", tables(p1, p3), tables(p1, p2, p3), []int64{e2}},
				{"InsertTwice", tables(p1, p3, p5), tables(p1, p2, p3, p4, p5), []int64{e2, e4}},
				{"Prepend", tables(p1, p2, p3), tables(p4, p1, p2, p3), []int64{e4}},
			} {
				t.Run(s.name, func(t *testing.T) {
					before, after := write(t, s.before...), write(t, s.after...)
					assert.Equal(t, s.differences, lengthDifferences(t, before, after))
					// the pages realign after the edits, so the last one is the same
					assert.Equal(t, before[len(before)-1], after[len(after)-1])
				})
			}

			// more pages or a larger last page, every other page is the same
			t.Run("Append", func(t *testing.T) {
				before, after := write(t, p1, p2, p3), write(t, p1, p2, p3, p4)
				require.LessOrEqual(t, len(before), len(after))
				last := len(before) - 1
				assert.Equal(t, before[:last], after[:last])
				assert.GreaterOrEqual(t, after[last].length, before[last].length)
			})

			t.Run("EmptyTable", func(t *testing.T) {
				empty := generateTable(mem, schema, 0, 0)
				defer empty.Release()
				for _, dictionary := range []bool{false, true} {
					data := writeCDCTable(t, mem, empty, rowGroupLength, dictionary, c.version)
					pages := columnPageLengths(t, data, 0)
					// a single row group without data pages
					require.Len(t, pages, 1)
					assert.Empty(t, pages[0])
				}
			})

			// a sliced array is chunked like a copy of its values
			t.Run("ArrayOffsets", func(t *testing.T) {
				for _, offset := range []int64{512, 1024} {
					chunked := array.NewChunkedSlice(table.Column(0).Data(), offset, table.NumRows())
					sliced := array.NewTableFromSlice(schema, [][]arrow.Array{chunked.Chunks()})
					chunked.Release()
					defer sliced.Release()
					copied := concatTables(t, mem, sliced)
					defer copied.Release()
					require.EqualValues(t, offset, sliced.Column(0).Data().Chunk(0).Data().Offset())
					require.Zero(t, copied.Column(0).Data().Chunk(0).Data().Offset())
					expected := writeCDCTable(t, mem, copied, rowGroupLength, true, c.version)
					actual := writeCDCTable(t, mem, sliced, rowGroupLength, true, c.version)
					assert.Equal(t, columnPages(t, expected, 0), columnPages(t, actual, 0))
				}
			})
		})
	}
}

func TestCDCColumnByColumnMatchesWrite(t *testing.T) {
	const rows = 64 * 1024
	props := cdcProps()

	// the second column of the identical variant has the same content as the first, so
	// a column writer using the chunker of another column cuts other pages
	for _, identical := range []bool{false, true} {
		t.Run(fmt.Sprintf("identical=%v", identical), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			rng := gen.NewRandomArrayGenerator(0, mem)
			first := rng.ArrayOf(arrow.PrimitiveTypes.Int32, rows, 0.1)
			defer first.Release()
			other := first
			if !identical {
				other = rng.ArrayOf(arrow.BinaryTypes.String, rows, 0.1)
				defer other.Release()
			}
			schema := arrow.NewSchema([]arrow.Field{
				{Name: "a", Type: first.DataType(), Nullable: true},
				{Name: "b", Type: other.DataType(), Nullable: true},
			}, nil)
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
				assert.Equal(t, columnPageLengths(t, written, 0), columnPageLengths(t, written, 1))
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
	whole := generateTable(mem, schema, rows, 0)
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
		tbl := generateTable(mem, schema, spec.length, uint64(spec.seed))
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
	// while list.item, map.value and dict_list.item have repetition levels too, so their
	// chunks only end at record boundaries. The records never cross the row groups, but
	// the chunks do. The dictionary arrays are chunked by their indices, whether the
	// column writers write the dictionary and the indices directly, as for binary-like
	// values with dictionary encoding, or convert them to dense arrays.
	t.Run("NestedIndependentOfRowGroupBoundaries", func(t *testing.T) {
		const nestedRowGroupLength = 16 * 1024
		nestedSchema := arrow.NewSchema([]arrow.Field{
			nullable("struct", arrow.StructOf(nullable("a", arrow.PrimitiveTypes.Int32), nullable("b", arrow.BinaryTypes.String))),
			nullable("list", arrow.ListOf(arrow.PrimitiveTypes.Int32)),
			nullable("map", arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32)),
			{Name: "dict_string", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int16, ValueType: arrow.BinaryTypes.String}},
			{Name: "dict_int64", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int64}},
			{Name: "dict_list", Type: arrow.ListOf(&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String})},
		}, nil)
		table := generateTable(mem, nestedSchema, 4*nestedRowGroupLength, 0)
		defer table.Release()
		for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
			// dictionary encoding with the second version only
			dictionary := version == parquet.DataPageV2
			single := writeCDCTable(t, mem, table, table.NumRows(), dictionary, version)
			multi := writeCDCTable(t, mem, table, nestedRowGroupLength, dictionary, version)
			// the leaf columns struct.a, struct.b, list.item, map.key, map.value,
			// dict_string, dict_int64 and dict_list.item
			require.Equal(t, 8, openParquet(t, single).MetaData().Schema.NumColumns())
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
	rng := gen.NewRandomArrayGenerator(0, mem)
	indices := rng.Int32(length, 0, int32(dictionary.Len())-1, 0)
	defer indices.Release()
	arr := array.NewDictionaryArray(dictType, indices, dictionary)
	defer arr.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "f0", Type: dictType}}, nil)
	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, length)
	defer rec.Release()

	data := writeRecords(t, mem, cdcTableProps(t, mem, schema, length, true, parquet.DataPageV1), false, rec)
	require.Greater(t, len(columnPageLengths(t, data, 0)[0]), 1)
	assert.False(t, hasPlainDataPage(t, data))
}

// hasPlainDataPage reports whether a data page of the first column is plain encoded.
func hasPlainDataPage(t *testing.T, data []byte) bool {
	t.Helper()
	chunk, err := openParquet(t, data).MetaData().RowGroup(0).ColumnChunk(0)
	require.NoError(t, err)
	return slices.ContainsFunc(chunk.EncodingStats(), func(stats metadata.PageEncodingStats) bool {
		return stats.Encoding == parquet.Encodings.Plain && stats.PageType != file.PageTypeDictionaryPage
	})
}

// cppTestHash is the hash of the Arrow C++ CDC tests: the tables generated from it
// match theirs, and so do the pages written from them.
func cppTestHash(seed, index uint64) uint64 {
	h := (index + seed) * 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return h
}

// generateCppTestArray generates the values of the Arrow C++ CDC tests for the
// types of TestCDCPageLengthsMatchArrowCpp, about a tenth of them null if the field
// is nullable. A list repeats null, empty, 1 element and 3 elements.
func generateCppTestArray(t *testing.T, mem memory.Allocator, field arrow.Field, length int64, seed uint64) arrow.Array {
	t.Helper()
	if typ, ok := field.Type.(*arrow.ListType); ok {
		require.Zero(t, length%4)
		values := generateCppTestArray(t, mem, arrow.Field{Name: "item", Type: typ.Elem(), Nullable: true}, length*4, seed)
		defer values.Release()
		offsets := make([]int32, 1, length+1)
		validity := make([]byte, bitutil.BytesForBits(length))
		nulls := 0
		for offset := int32(0); offset < int32(length); offset += 4 {
			if field.Nullable {
				nulls++
			} else {
				bitutil.SetBit(validity, len(offsets)-1)
			}
			offsets = append(offsets, offset)
			bitutil.SetBit(validity, len(offsets)-1)
			offsets = append(offsets, offset)
			bitutil.SetBit(validity, len(offsets)-1)
			offsets = append(offsets, offset+1)
			bitutil.SetBit(validity, len(offsets)-1)
			offsets = append(offsets, offset+4)
		}
		data := array.NewData(typ, int(length),
			[]*memory.Buffer{memory.NewBufferBytes(validity), memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))},
			[]arrow.ArrayData{values.Data()}, nulls, 0)
		defer data.Release()
		return array.MakeFromData(data)
	}

	bldr := array.NewBuilder(mem, field.Type)
	defer bldr.Release()
	for i := range uint64(length) {
		val := cppTestHash(seed, i)
		if field.Nullable && val%10 == 0 {
			bldr.AppendNull()
			continue
		}
		switch b := bldr.(type) {
		case *array.BooleanBuilder:
			b.Append(val%2 == 0)
		case *array.Int32Builder:
			b.Append(int32(val))
		case *array.Float64Builder:
			b.Append(float64(val%100000) / 1000.0)
		case *array.StringBuilder:
			b.Append("str_" + strconv.FormatUint(val, 10))
		case *array.FixedSizeBinaryBuilder:
			width := field.Type.(*arrow.FixedSizeBinaryType).ByteWidth
			b.Append([]byte("bin_" + strconv.FormatUint(val, 10)[:width-4]))
		default:
			t.Fatalf("unsupported type %s", field.Type)
		}
	}
	return bldr.NewArray()
}

// generateCppTestTable generates a column per field of the schema like the Arrow
// C++ CDC tests, each from its own seed.
func generateCppTestTable(t *testing.T, mem memory.Allocator, schema *arrow.Schema, length int64, seed uint64) arrow.Table {
	t.Helper()
	cols := make([][]arrow.Array, schema.NumFields())
	for i, field := range schema.Fields() {
		seed++
		arr := generateCppTestArray(t, mem, field, length, seed)
		defer arr.Release()
		cols[i] = []arrow.Array{arr}
	}
	return array.NewTableFromSlice(schema, cols)
}

// TestCDCPageLengthsMatchArrowCpp pins the exact page lengths, in levels, that
// Arrow C++ writes for the tables of its test data generator: WriteTable without
// dictionary encoding and with V1 pages. Without a page size limit, pages end only
// at chunk and row group ends, as parquet-java pins as well.
func TestCDCPageLengthsMatchArrowCpp(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	write := func(tbl arrow.Table, opts parquet.CDCOptions, rowGroupLength int64, extra ...parquet.WriterProperty) []byte {
		props := parquet.NewWriterProperties(append([]parquet.WriterProperty{
			parquet.WithContentDefinedChunking(opts),
			parquet.WithMaxRowGroupLength(rowGroupLength),
			parquet.WithDictionaryDefault(false),
			parquet.WithDataPageVersion(parquet.DataPageV1),
			parquet.WithDataPageSize(math.MaxInt32),
			parquet.WithAllocator(mem),
		}, extra...)...)
		var buf bytes.Buffer
		require.NoError(t, pqarrow.WriteTable(tbl, &buf, rowGroupLength, props, pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))))
		return buf.Bytes()
	}

	t.Run("MultipleRowGroups", func(t *testing.T) {
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "int32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			{Name: "float64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
			{Name: "bool", Type: arrow.FixedWidthTypes.Boolean},
		}, nil)
		var parts []arrow.Table
		for _, spec := range []struct{ length, seed int64 }{{128 * 1024, 0}, {128, 1}, {128 * 1024, 2}, {128 * 1024, 4}} {
			part := generateCppTestTable(t, mem, schema, spec.length, uint64(spec.seed))
			defer part.Release()
			parts = append(parts, part)
		}
		tbl := concatTables(t, mem, parts...)
		defer tbl.Release()

		data := write(tbl, parquet.CDCOptions{MinChunkSize: 64 * 1024, MaxChunkSize: 256 * 1024}, 64*1024)
		assert.Equal(t, [][]int64{
			{28446, 22751, 14339},
			{8214, 23968, 20647, 12707},
			{14647, 33235, 17654},
			{2454, 29854, 20647, 12581},
			{14645, 33235, 17656},
			{2452, 29854, 20647, 12583},
			{128},
		}, columnPageLengths(t, data, 0), "int32")
		assert.Equal(t, [][]int64{
			{13867, 13300, 9396, 10801, 15077, 3095},
			{14371, 15918, 20443, 14285, 519},
			{10507, 13212, 12970, 10801, 15077, 2969},
			{14497, 15918, 20443, 14285, 393},
			{13991, 13300, 9396, 10801, 15077, 2971},
			{14495, 15918, 20443, 14285, 395},
			{128},
		}, columnPageLengths(t, data, 1), "float64")
		assert.Equal(t, [][]int64{
			{65536}, {65536}, {16580, 48956}, {65536}, {16578, 48958}, {65536}, {128},
		}, columnPageLengths(t, data, 2), "bool")
	})

	t.Run("ListOfStrings", func(t *testing.T) {
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "strings", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
		}, nil)
		tbl := generateCppTestTable(t, mem, schema, 2048, 0)
		defer tbl.Release()

		data := write(tbl, parquet.CDCOptions{MinChunkSize: 1024, MaxChunkSize: 2048, NormLevel: -1}, 2048)
		assert.Equal(t, [][]int64{{
			116, 60, 115, 87, 114, 63, 114, 63, 108, 120, 84, 116, 60, 115, 57, 120, 66, 108, 72, 86, 106,
			116, 88, 116, 70, 116, 79, 117, 84, 111, 81, 111, 33,
		}}, columnPageLengths(t, data, 0))
	})

	t.Run("ChunkEndingBeforeAPageStarts", func(t *testing.T) {
		// 16-byte values end a chunk of at most 16 bytes before each value, so row
		// groups of 5 values make 5 pages of 1 value and no empty page.
		schema := arrow.NewSchema([]arrow.Field{{Name: "f0", Type: &arrow.FixedSizeBinaryType{ByteWidth: 16}}}, nil)
		tbl := generateCppTestTable(t, mem, schema, 10, 0)
		defer tbl.Release()

		data := write(tbl, parquet.CDCOptions{MinChunkSize: 0, MaxChunkSize: 16, NormLevel: -1}, 5)
		assert.Equal(t, [][]int64{{1, 1, 1, 1, 1}, {1, 1, 1, 1, 1}}, columnPageLengths(t, data, 0))
	})

	t.Run("PageSizeInsideChunks", func(t *testing.T) {
		// Pages also end inside the chunks, after the first batch of 50 levels that
		// fills 1 KiB. Every chunk and every Arrow chunk is a write call of its own,
		// which starts the batches over.
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "int32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true},
		}, nil)
		whole := generateCppTestTable(t, mem, schema, 700, 0)
		defer whole.Release()
		cols := make([][]arrow.Array, schema.NumFields())
		for i := range cols {
			arr := whole.Column(i).Data().Chunk(0)
			head, tail := array.NewSlice(arr, 0, 333), array.NewSlice(arr, 333, 700)
			defer head.Release()
			defer tail.Release()
			cols[i] = []arrow.Array{head, tail}
		}
		tbl := array.NewTableFromSlice(schema, cols)
		defer tbl.Release()

		opts := parquet.CDCOptions{MinChunkSize: 2 * 1024, MaxChunkSize: 8 * 1024}
		data := write(tbl, opts, 700, parquet.WithDataPageSize(1024), parquet.WithBatchSize(50))
		assert.Equal(t, [][]int64{{300, 283, 15, 102}}, columnPageLengths(t, data, 0), "int32")
		assert.Equal(t, [][]int64{{50, 50, 50, 36, 50, 50, 47, 50, 50, 32, 50, 50, 50, 50, 35}}, columnPageLengths(t, data, 1), "string")

		// The page size limit only adds page ends: every chunk still ends a page.
		pageEnds := func(data []byte, col int) []int64 {
			var ends []int64
			var end int64
			for _, length := range columnPageLengths(t, data, col)[0] {
				end += length
				ends = append(ends, end)
			}
			return ends
		}
		chunked := write(tbl, opts, 700)
		for col := range schema.NumFields() {
			chunkEnds := pageEnds(chunked, col)
			require.Greater(t, len(chunkEnds), 1)
			assert.Subset(t, pageEnds(data, col), chunkEnds, "column %d", col)
		}
	})
}

func BenchmarkWriteContentDefinedChunking(b *testing.B) {
	const numRows = 1 << 20
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(b, 0)

	for _, dt := range []arrow.DataType{arrow.PrimitiveTypes.Int64, arrow.BinaryTypes.String} {
		rng := gen.NewRandomArrayGenerator(42, mem)
		arr := rng.ArrayOf(dt, numRows, 0)
		defer arr.Release()
		rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "c", Type: dt}}, nil), []arrow.Array{arr}, numRows)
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
