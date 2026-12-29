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

package ipc_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestArrow12072(t *testing.T) {
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "idx", Type: arrow.PrimitiveTypes.Int64},
			{Name: "A", Type: arrow.PrimitiveTypes.Int64},
			{Name: "B", Type: arrow.PrimitiveTypes.Int64},
			{Name: "C", Type: arrow.BinaryTypes.String},
		},
		nil, // no metadata
	)
	mem := memory.NewGoAllocator()
	counter := int64(0)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	const size = 3
	for i := 0; i < size; i++ {
		b.Field(0).(*array.Int64Builder).AppendValues([]int64{counter}, nil)
		counter++
		b.Field(1).(*array.Int64Builder).AppendValues(
			[]int64{int64(rand.Intn(100))}, nil)
		b.Field(2).(*array.Int64Builder).AppendValues(
			[]int64{int64(rand.Intn(100))}, nil)
		b.Field(3).(*array.StringBuilder).AppendValues(
			[]string{strconv.Itoa(rand.Intn(100))}, nil)
	}

	rec := b.NewRecordBatch()
	defer rec.Release()

	tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec})
	defer tbl.Release()

	tr := array.NewTableReader(tbl, 1)
	defer tr.Release()

	data := []arrow.RecordBatch{}
	for tr.Next() {
		rec := tr.RecordBatch()
		rec.Retain()
		defer rec.Release()
		data = append(data, rec)
	}

	// tests writing out and then reading back in slices of the same record of length 1 each
	// testing the bug that was reported in ARROW-12072 involving offsets for string arrays
	// and correct truncation of slices when writing ipc FixedWidthDataType
	for _, rec := range data {
		var buf []byte
		assert.NotPanics(t, func() {
			var output bytes.Buffer
			w := ipc.NewWriter(&output, ipc.WithSchema(rec.Schema()))
			assert.NoError(t, w.Write(rec))
			assert.NoError(t, w.Close())
			buf = output.Bytes()
		})

		assert.NotPanics(t, func() {
			rdr, err := ipc.NewReader(bytes.NewReader(buf))
			assert.NoError(t, err)
			for rdr.Next() {
				out := rdr.RecordBatch()
				assert.Truef(t, array.RecordEqual(rec, out), "expected: %s\ngot: %s\n", rec, out)
			}
			assert.NoError(t, rdr.Err())
		})
	}
}

type testMessageReader struct {
	counter int
}

func (r *testMessageReader) Message() (*ipc.Message, error) {
	if r.counter == 0 {
		r.counter++
		// return schema message
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "f1", Type: arrow.PrimitiveTypes.Int32},
		}, nil)
		var buf bytes.Buffer
		writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
		if err := writer.Close(); err != nil {
			return nil, err
		}
		reader := ipc.NewMessageReader(&buf)
		return reader.Message()
	}
	// return error
	return nil, errors.New("Error!")
}
func (r *testMessageReader) Release() {}
func (r *testMessageReader) Retain()  {}

type releaseCountingMessageReader struct {
	releases int
}

func (r *releaseCountingMessageReader) Message() (*ipc.Message, error) {
	return nil, errors.New("schema read failed")
}

func (r *releaseCountingMessageReader) Release() { r.releases++ }
func (r *releaseCountingMessageReader) Retain()  {}

func TestNewReaderFromMessageReaderReleasesOnSchemaError(t *testing.T) {
	msgReader := &releaseCountingMessageReader{}
	_, err := ipc.NewReaderFromMessageReader(msgReader)
	require.Error(t, err)
	assert.Equal(t, 1, msgReader.releases)
}

type panicMessageReader struct {
	releases int
}

func (r *panicMessageReader) Message() (*ipc.Message, error) { panic("schema read panicked") }
func (r *panicMessageReader) Release()                       { r.releases++ }
func (r *panicMessageReader) Retain()                        {}

func TestNewReaderFromMessageReaderReleasesOnSchemaPanic(t *testing.T) {
	msgReader := &panicMessageReader{}
	_, err := ipc.NewReaderFromMessageReader(msgReader)
	require.Error(t, err)
	assert.Equal(t, 1, msgReader.releases)
}

// Ensure that if the MessageReader errors, we get the error from Read
func TestArrow14769(t *testing.T) {
	reader, err := ipc.NewReaderFromMessageReader(&testMessageReader{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = reader.Read()
	if err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("Expected an error, got %s", err)
	}
	if err.Error() != "Error!" {
		t.Fatalf("Expected an error, not %s", err)
	}
}

func makeTestCol(t *testing.T, alloc memory.Allocator, vals []int32, nulls []bool) (arrow.Field, *arrow.Column) {
	t.Helper()
	fld := arrow.Field{Name: "test", Type: arrow.PrimitiveTypes.Int32, Nullable: nulls != nil}

	b := array.NewInt32Builder(alloc)
	defer b.Release()
	b.AppendValues(vals, nulls)

	arr := b.NewArray()
	defer arr.Release()

	chk := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{arr})
	defer chk.Release()

	return fld, arrow.NewColumn(fld, chk)
}

func makeTestTable(t *testing.T, fld arrow.Field, col *arrow.Column) arrow.Table {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{fld}, nil)
	return array.NewTable(schema, []arrow.Column{*col}, -1)
}

func writeThenReadTable(t *testing.T, alloc memory.Allocator, table arrow.Table) arrow.Table {
	t.Helper()

	// write the table into a buffer
	buf := new(bytes.Buffer)
	writer := ipc.NewWriter(buf, ipc.WithAllocator(alloc), ipc.WithSchema(table.Schema()))
	tr := array.NewTableReader(table, 0)
	defer tr.Release()
	for tr.Next() {
		require.NoError(t, writer.Write(tr.RecordBatch()))
	}
	require.NoError(t, writer.Close())

	// read the table from the buffer
	reader, err := ipc.NewReader(buf, ipc.WithAllocator(alloc))
	require.NoError(t, err)
	defer reader.Release()
	records := make([]arrow.RecordBatch, 0)
	for reader.Next() {
		rec := reader.RecordBatch()
		rec.Retain()
		defer rec.Release()
		records = append(records, rec)
	}
	require.NoError(t, reader.Err())
	return array.NewTableFromRecords(reader.Schema(), records)
}

func TestWriteColumnWithOffset(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	t.Run("some nulls", func(t *testing.T) {
		vals := []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		nulls := []bool{true, false, true, false, true, false, true, false, true, false, true}
		fld, col := makeTestCol(t, alloc, vals, nulls)
		defer col.Release()

		// slice the column so there are offsets
		col = array.NewColumnSlice(col, 3, 8)
		defer col.Release()

		table := makeTestTable(t, fld, col)
		defer table.Release()

		table = writeThenReadTable(t, alloc, table)
		defer table.Release()

		require.EqualValues(t, 1, table.NumCols())
		col = table.Column(0)
		colArr := col.Data().Chunk(0).(*array.Int32)
		require.EqualValues(t, 5, colArr.Len())
		assert.True(t, colArr.IsNull(0))
		assert.False(t, colArr.IsNull(1))
		assert.True(t, colArr.IsNull(2))
		assert.False(t, colArr.IsNull(3))
		assert.True(t, colArr.IsNull(4))
	})

	t.Run("all nulls", func(t *testing.T) {
		vals := []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		nulls := []bool{false, false, false, false, false, false, false, false, false, false, false}
		fld, col := makeTestCol(t, alloc, vals, nulls)
		defer col.Release()

		// slice the column so there are offsets
		col = array.NewColumnSlice(col, 3, 8)
		defer col.Release()

		table := makeTestTable(t, fld, col)
		defer table.Release()

		table = writeThenReadTable(t, alloc, table)
		defer table.Release()

		require.EqualValues(t, 1, table.NumCols())
		col = table.Column(0)
		colArr := col.Data().Chunk(0).(*array.Int32)
		require.EqualValues(t, 5, colArr.Len())
		for i := 0; i < colArr.Len(); i++ {
			assert.True(t, colArr.IsNull(i))
		}
	})

	t.Run("no nulls", func(t *testing.T) {
		vals := []int32{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
		nulls := []bool{true, true, true, true, true, true, true, true, true, true, true}
		fld, col := makeTestCol(t, alloc, vals, nulls)
		defer col.Release()

		// slice the column so there are offsets
		col = array.NewColumnSlice(col, 3, 8)
		defer col.Release()

		table := makeTestTable(t, fld, col)
		defer table.Release()

		table = writeThenReadTable(t, alloc, table)
		defer table.Release()

		require.EqualValues(t, 1, table.NumCols())
		col = table.Column(0)
		colArr := col.Data().Chunk(0).(*array.Int32)
		require.EqualValues(t, 5, colArr.Len())
		for i := 0; i < colArr.Len(); i++ {
			assert.False(t, colArr.IsNull(i))
		}
	})
}

func TestIPCTable(t *testing.T) {
	pool := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{{Name: "f1", Type: arrow.PrimitiveTypes.Int32}}, nil)
	b := array.NewRecordBuilder(pool, schema)
	defer b.Release()
	b.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3, 4}, []bool{true, true, false, true})

	rec1 := b.NewRecordBatch()
	defer rec1.Release()

	tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec1})
	defer tbl.Release()

	var buf bytes.Buffer
	ipcWriter := ipc.NewWriter(&buf, ipc.WithAllocator(pool), ipc.WithSchema(schema))
	defer func(ipcWriter *ipc.Writer) {
		err := ipcWriter.Close()
		if err != nil {
			t.Fatalf("error closing ipc writer: %s", err.Error())
		}
	}(ipcWriter)

	t.Log("Reading data before")
	tr := array.NewTableReader(tbl, 2)
	defer tr.Release()

	n := 0
	for tr.Next() {
		rec := tr.RecordBatch()
		for i, col := range rec.Columns() {
			t.Logf("rec[%d][%q]: %v nulls:%v\n", n,
				rec.ColumnName(i), col, col.NullBitmapBytes())
		}
		n++
		err := ipcWriter.Write(rec)
		if err != nil {
			panic(err)
		}
	}

	t.Log("Reading data after")
	ipcReader, err := ipc.NewReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(pool))
	if err != nil {
		panic(err)
	}
	n = 0
	for ipcReader.Next() {
		rec := ipcReader.RecordBatch()
		for i, col := range rec.Columns() {
			t.Logf("rec[%d][%q]: %v nulls:%v\n", n,
				rec.ColumnName(i), col, col.NullBitmapBytes())
		}
		n++
	}
}

// ARROW-18317
func TestDictionary(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	// A schema with a single dictionary field
	schema := arrow.NewSchema([]arrow.Field{{Name: "field", Type: &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Uint16,
		ValueType: arrow.BinaryTypes.String,
		Ordered:   false,
	}}}, nil)

	// IPC writer and reader
	var bufWriter bytes.Buffer
	ipcWriter := ipc.NewWriter(&bufWriter, ipc.WithSchema(schema), ipc.WithAllocator(pool), ipc.WithDictionaryDeltas(false))
	defer ipcWriter.Close()

	bufReader := bytes.NewReader([]byte{})
	var ipcReader *ipc.Reader

	bldr := array.NewBuilder(pool, schema.Field(0).Type)
	defer bldr.Release()
	require.NoError(t, bldr.UnmarshalJSON([]byte(`["value_0"]`)))

	arr := bldr.NewArray()
	defer arr.Release()
	// Create a first record with field = "value_0"
	record := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer record.Release()

	expectedJson, err := record.MarshalJSON()
	require.NoError(t, err)
	// Serialize and deserialize the record via an IPC stream
	json, ipcReader, err := encodeDecodeIpcStream(t, record, &bufWriter, ipcWriter, bufReader, ipcReader)
	require.NoError(t, err)
	// Compare the expected JSON with the actual JSON
	require.JSONEq(t, string(expectedJson), string(json))

	// Create a second record with field = "value_1"
	require.NoError(t, bldr.UnmarshalJSON([]byte(`["value_1"]`)))
	arr = bldr.NewArray()
	defer arr.Release()
	record = array.NewRecordBatch(schema, []arrow.Array{arr}, 1)

	// record, _, err = array.RecordFromJSON(pool, schema, strings.NewReader(`[{"field": ["value_1"]}]`))
	// require.NoError(t, err)
	defer record.Release()

	expectedJson, err = record.MarshalJSON()
	require.NoError(t, err)
	// Serialize and deserialize the record via an IPC stream
	json, ipcReader, err = encodeDecodeIpcStream(t, record, &bufWriter, ipcWriter, bufReader, ipcReader)
	require.NoError(t, err)
	// Compare the expected JSON with the actual JSON
	// field = "value_0" but should be "value_1"
	require.JSONEq(t, string(expectedJson), string(json))
	require.NoError(t, ipcReader.Err())
	ipcReader.Release()
}

func TestFileWriterRejectsWriteAfterClose(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "field", Type: &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}}}, nil)
	bldr := array.NewBuilder(pool, schema.Field(0).Type)
	defer bldr.Release()
	require.NoError(t, bldr.UnmarshalJSON([]byte(`["value"]`)))
	arr := bldr.NewArray()
	defer arr.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer record.Release()

	writer, err := ipc.NewFileWriter(&bytes.Buffer{}, ipc.WithSchema(schema), ipc.WithAllocator(pool))
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	require.ErrorContains(t, writer.Write(record), "already closed")
}

// ARROW-18326
func TestDictionaryDeltas(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	// A schema with a single dictionary field
	schema := arrow.NewSchema([]arrow.Field{{Name: "field", Type: &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Uint16,
		ValueType: arrow.BinaryTypes.String,
		Ordered:   false,
	}}}, nil)

	// IPC writer and reader
	var bufWriter bytes.Buffer
	ipcWriter := ipc.NewWriter(&bufWriter, ipc.WithSchema(schema), ipc.WithAllocator(pool), ipc.WithDictionaryDeltas(true))
	defer ipcWriter.Close()

	bufReader := bytes.NewReader([]byte{})
	var ipcReader *ipc.Reader

	bldr := array.NewBuilder(pool, schema.Field(0).Type)
	defer bldr.Release()
	require.NoError(t, bldr.UnmarshalJSON([]byte(`["value_0"]`)))

	arr := bldr.NewArray()
	defer arr.Release()
	// Create a first record with field = "value_0"
	record := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer record.Release()

	expectedJson, err := record.MarshalJSON()
	require.NoError(t, err)
	// Serialize and deserialize the record via an IPC stream
	json, ipcReader, err := encodeDecodeIpcStream(t, record, &bufWriter, ipcWriter, bufReader, ipcReader)
	require.NoError(t, err)
	// Compare the expected JSON with the actual JSON
	require.JSONEq(t, string(expectedJson), string(json))

	// Create a second record with field = "value_1"
	require.NoError(t, bldr.UnmarshalJSON([]byte(`["value_1"]`)))
	arr = bldr.NewArray()
	defer arr.Release()
	record = array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer record.Release()

	expectedJson, err = record.MarshalJSON()
	require.NoError(t, err)
	// Serialize and deserialize the record via an IPC stream
	json, ipcReader, err = encodeDecodeIpcStream(t, record, &bufWriter, ipcWriter, bufReader, ipcReader)
	require.NoError(t, err)
	// Compare the expected JSON with the actual JSON
	// field = "value_0" but should be "value_1"
	require.JSONEq(t, string(expectedJson), string(json))
	require.NoError(t, ipcReader.Err())
	ipcReader.Release()
}

// Encode and decode a record over a tuple of IPC writer and reader.
// IPC writer and reader are the same from one call to another.
func encodeDecodeIpcStream(t *testing.T,
	record arrow.RecordBatch,
	bufWriter *bytes.Buffer, ipcWriter *ipc.Writer,
	bufReader *bytes.Reader, ipcReader *ipc.Reader) ([]byte, *ipc.Reader, error) {

	// Serialize the record via an ipc writer
	if err := ipcWriter.Write(record); err != nil {
		return nil, ipcReader, err
	}
	serializedRecord := bufWriter.Bytes()
	bufWriter.Reset()

	// Deserialize the record via an ipc reader
	bufReader.Reset(serializedRecord)
	if ipcReader == nil {
		newIpcReader, err := ipc.NewReader(bufReader)
		if err != nil {
			return nil, newIpcReader, err
		}
		ipcReader = newIpcReader
	}
	ipcReader.Next()
	record = ipcReader.RecordBatch()

	// Return the decoded record as a json string
	json, err := record.MarshalJSON()
	if err != nil {
		return nil, ipcReader, err
	}
	return json, ipcReader, nil
}

func Example_mapSlice() {
	mem := memory.DefaultAllocator
	dt := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "map",
		Type: dt,
	}}, nil)

	arr, _, err := array.FromJSON(mem, dt, strings.NewReader(`[
		[{"key": "index1", "value": "main2"}],
		[{"key": "index3", "value": "main4"}, {"key": "tag_int", "value": ""}],
		[{"key":"index5","value":"main6"},{"key":"tag_int","value":""}],
		[{"key":"index6","value":"main7"},{"key":"tag_int","value":""}],
		[{"key":"index7","value":"main8"},{"key":"tag_int","value":""}],
		[{"key":"index8","value":"main9"}]
	]`))
	if err != nil {
		panic(err)
	}
	defer arr.Release()

	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
	defer rec.Release()
	rec2 := rec.NewSlice(1, 2)
	defer rec2.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(rec.Schema()))
	if err := w.Write(rec2); err != nil {
		panic(err)
	}
	if err := w.Close(); err != nil {
		panic(err)
	}

	r, err := ipc.NewReader(&buf)
	if err != nil {
		panic(err)
	}
	defer r.Release()

	r.Next()
	fmt.Println(r.RecordBatch())

	// Output:
	// record:
	//   schema:
	//   fields: 1
	//     - map: type=map<utf8, utf8, items_nullable>
	//   rows: 1
	//   col[0][map]: [{["index3" "tag_int"] ["main4" ""]}]
}

func Example_listSlice() {
	mem := memory.DefaultAllocator
	dt := arrow.ListOf(arrow.BinaryTypes.String)
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "list",
		Type: dt,
	}}, nil)

	arr, _, err := array.FromJSON(mem, dt, strings.NewReader(`[
		["index1"], 
		["index3", "tag_int"], ["index5", "tag_int"],
		["index6", "tag_int"], ["index7", "tag_int"], 
		["index7", "tag_int"],
		["index8"]
	]`))
	if err != nil {
		panic(err)
	}
	defer arr.Release()

	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
	defer rec.Release()
	rec2 := rec.NewSlice(1, 2)
	defer rec2.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(rec.Schema()))
	if err := w.Write(rec2); err != nil {
		panic(err)
	}
	if err := w.Close(); err != nil {
		panic(err)
	}

	r, err := ipc.NewReader(&buf)
	if err != nil {
		panic(err)
	}
	defer r.Release()

	r.Next()
	fmt.Println(r.RecordBatch())

	// Output:
	// record:
	//   schema:
	//   fields: 1
	//     - list: type=list<item: utf8, nullable>
	//   rows: 1
	//   col[0][list]: [["index3" "tag_int"]]
}

func TestIpcEmptyMap(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dt := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "map",
		Type: dt,
	}}, nil)

	arr, _, err := array.FromJSON(mem, dt, strings.NewReader(`[]`))
	require.NoError(t, err)
	defer arr.Release()

	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
	defer rec.Release()

	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(rec.Schema()))
	require.NoError(t, w.Write(rec))
	assert.NoError(t, w.Close())

	r, err := ipc.NewReader(&buf)
	require.NoError(t, err)
	defer r.Release()

	assert.True(t, r.Next())
	assert.Zero(t, r.RecordBatch().NumRows())
	assert.True(t, arrow.TypeEqual(dt, r.RecordBatch().Column(0).DataType()))
}

// GH-41993
func TestArrowBinaryIPCWriterTruncatedVOffsets(t *testing.T) {
	var buf bytes.Buffer
	buf.WriteString("apple")
	buf.WriteString("pear")
	buf.WriteString("banana")
	values := buf.Bytes()

	offsets := []int32{5, 9, 15} // <-- only "pear" and "banana"
	voffsets := arrow.Int32Traits.CastToBytes(offsets)

	validity := []byte{0}
	bitutil.SetBit(validity, 0)
	bitutil.SetBit(validity, 1)

	data := array.NewData(
		arrow.BinaryTypes.String,
		2, // <-- only "pear" and "banana"
		[]*memory.Buffer{
			memory.NewBufferBytes(validity),
			memory.NewBufferBytes(voffsets),
			memory.NewBufferBytes(values),
		},
		nil,
		0,
		0,
	)

	str := array.NewStringData(data)
	require.Equal(t, 2, str.Len())
	require.Equal(t, "pear", str.Value(0))
	require.Equal(t, "banana", str.Value(1))

	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "string",
			Type:     arrow.BinaryTypes.String,
			Nullable: true,
		},
	}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{str}, 2)

	var output bytes.Buffer
	writer := ipc.NewWriter(&output, ipc.WithSchema(schema))

	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	reader, err := ipc.NewReader(bytes.NewReader(output.Bytes()), ipc.WithSchema(schema))
	require.NoError(t, err)
	defer reader.Release()

	require.True(t, reader.Next())
	require.NoError(t, reader.Err())

	rec := reader.RecordBatch()
	require.EqualValues(t, 1, rec.NumCols())
	require.EqualValues(t, 2, rec.NumRows())

	col, ok := rec.Column(0).(*array.String)
	require.True(t, ok)
	require.Equal(t, "pear", col.Value(0))
	require.Equal(t, "banana", col.Value(1))

	require.False(t, reader.Next())
}

func TestZeroSizeFixedSizeListRoundTrip(t *testing.T) {
	for _, element := range []arrow.DataType{arrow.Null, arrow.PrimitiveTypes.Int64, arrow.ListOf(arrow.BinaryTypes.String)} {
		t.Run(element.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			schema := arrow.NewSchema([]arrow.Field{{Name: "lists", Type: arrow.FixedSizeListOf(0, element), Nullable: true}}, nil)
			builder := array.NewRecordBuilder(mem, schema)
			defer builder.Release()
			lists := builder.Field(0).(*array.FixedSizeListBuilder)
			lists.AppendEmptyValue()
			lists.AppendNull()
			lists.AppendEmptyValues(2)
			record := builder.NewRecordBatch()
			defer record.Release()
			sliced := record.NewSlice(1, 4)
			defer sliced.Release()

			var buf bytes.Buffer
			writer := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
			defer writer.Close()
			require.NoError(t, writer.Write(sliced))
			require.NoError(t, writer.Close())

			reader, err := ipc.NewReader(&buf, ipc.WithAllocator(mem))
			require.NoError(t, err)
			defer reader.Release()
			require.True(t, reader.Next())
			got := reader.RecordBatch()
			require.NoError(t, got.Column(0).(*array.FixedSizeList).ValidateFull())
			assert.True(t, array.RecordEqual(sliced, got))
			require.False(t, reader.Next())
			require.NoError(t, reader.Err())
		})
	}
}

func TestNullArrayRoundTripValidateFull(t *testing.T) {
	for _, dt := range []arrow.DataType{
		arrow.Null,
		arrow.StructOf(arrow.Field{Name: "n", Type: arrow.Null, Nullable: true}),
		arrow.ListOf(arrow.Null),
	} {
		t.Run(dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			arr, _, err := array.FromJSON(mem, dt, strings.NewReader(`[null, null, null]`))
			require.NoError(t, err)
			defer arr.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: dt, Nullable: true}}, nil)
			rec := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
			defer rec.Release()

			var buf bytes.Buffer
			writer := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
			defer writer.Close()
			require.NoError(t, writer.Write(rec))
			require.NoError(t, writer.Close())

			reader, err := ipc.NewReader(&buf, ipc.WithAllocator(mem))
			require.NoError(t, err)
			defer reader.Release()
			require.True(t, reader.Next())
			got := reader.RecordBatch()
			require.NoError(t, array.ValidateFull(got.Column(0)))
			assert.True(t, array.RecordEqual(rec, got))
		})
	}
}

func TestRecordBatchCustomMetadataRoundtrip(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(
		[]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32}},
		nil,
	)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues([]int32{1, 2, 3}, nil)
	col := bldr.NewArray()
	defer col.Release()

	meta := arrow.NewMetadata([]string{"k1", "k2"}, []string{"v1", "v2"})
	rec := array.NewRecordBatchWithMetadata(schema, []arrow.Array{col}, 3, meta)
	defer rec.Release()

	// Write to IPC stream
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	// Read back
	reader, err := ipc.NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer reader.Release()

	require.True(t, reader.Next())
	got := reader.RecordBatch()

	rm, ok := got.(arrow.RecordBatchWithMetadata)
	require.True(t, ok, "record batch should implement RecordBatchWithMetadata")

	require.Equal(t, meta.Keys(), rm.Metadata().Keys())
	require.Equal(t, meta.Values(), rm.Metadata().Values())
}

func TestRecordBatchCustomMetadataFileRoundtrip(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(
		[]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32}},
		nil,
	)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues([]int32{10, 20}, nil)
	col := bldr.NewArray()
	defer col.Release()

	meta := arrow.NewMetadata([]string{"file_key"}, []string{"file_value"})
	rec := array.NewRecordBatchWithMetadata(schema, []arrow.Array{col}, 2, meta)
	defer rec.Release()

	// Write to IPC file
	var buf bytes.Buffer
	writer, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	// Read back
	reader, err := ipc.NewFileReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer reader.Close()

	require.Equal(t, 1, reader.NumRecords())
	got, err := reader.RecordBatchAt(0)
	require.NoError(t, err)
	defer got.Release()

	rm, ok := got.(arrow.RecordBatchWithMetadata)
	require.True(t, ok, "record batch should implement RecordBatchWithMetadata")

	require.Equal(t, meta.Keys(), rm.Metadata().Keys())
	require.Equal(t, meta.Values(), rm.Metadata().Values())
}

func TestFileReaderRecordBatchIndexErrors(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(
		[]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32}},
		nil,
	)

	builder := array.NewInt32Builder(mem)
	builder.Append(1)
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
	column.Release()

	var buf bytes.Buffer
	writer, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	record.Release()

	reader, err := ipc.NewFileReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer reader.Close()

	_, err = reader.RecordBatchAt(-1)
	require.ErrorIs(t, err, arrow.ErrIndex)
	_, err = reader.RecordBatchAt(reader.NumRecords())
	require.ErrorIs(t, err, arrow.ErrIndex)

	_, err = reader.ReadAt(-1)
	require.ErrorIs(t, err, arrow.ErrIndex)
	_, err = reader.ReadAt(math.MaxInt64)
	require.ErrorIs(t, err, arrow.ErrIndex)
	_, err = reader.ReadAt(int64(reader.NumRecords()))
	require.ErrorIs(t, err, arrow.ErrIndex)

	batch, err := reader.RecordBatchAt(0)
	require.NoError(t, err)
	batch.Release()
}

func TestRecordBatchCustomMetadataInterop(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		f, err := os.Open("testdata/custom_metadata.arrow")
		require.NoError(t, err)
		defer f.Close()

		reader, err := ipc.NewFileReader(f)
		require.NoError(t, err)
		defer reader.Close()

		// Verify schema metadata
		schemaMeta := reader.Schema().Metadata()
		idx := schemaMeta.FindKey("schema_key")
		require.GreaterOrEqual(t, idx, 0)
		require.Equal(t, "schema_value", schemaMeta.Values()[idx])

		require.Equal(t, 2, reader.NumRecords())

		// Batch 1
		rec0, err := reader.RecordBatchAt(0)
		require.NoError(t, err)
		defer rec0.Release()
		rm0, ok := rec0.(arrow.RecordBatchWithMetadata)
		require.True(t, ok)
		m0 := rm0.Metadata()
		require.Equal(t, "1", m0.Values()[m0.FindKey("batch_num")])
		require.Equal(t, "value1", m0.Values()[m0.FindKey("key1")])

		// Batch 2
		rec1, err := reader.RecordBatchAt(1)
		require.NoError(t, err)
		defer rec1.Release()
		rm1, ok := rec1.(arrow.RecordBatchWithMetadata)
		require.True(t, ok)
		m1 := rm1.Metadata()
		require.Equal(t, "2", m1.Values()[m1.FindKey("batch_num")])
		require.Equal(t, "value2", m1.Values()[m1.FindKey("key2")])
	})

	t.Run("stream", func(t *testing.T) {
		data, err := os.ReadFile("testdata/custom_metadata_stream.arrows")
		require.NoError(t, err)

		reader, err := ipc.NewReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer reader.Release()

		// Verify schema metadata
		schemaMeta := reader.Schema().Metadata()
		idx := schemaMeta.FindKey("schema_key")
		require.GreaterOrEqual(t, idx, 0)
		require.Equal(t, "schema_value", schemaMeta.Values()[idx])

		// Batch 1
		require.True(t, reader.Next())
		rec0 := reader.RecordBatch()
		rm0, ok := rec0.(arrow.RecordBatchWithMetadata)
		require.True(t, ok)
		m0 := rm0.Metadata()
		require.Equal(t, "1", m0.Values()[m0.FindKey("batch_num")])
		require.Equal(t, "value1", m0.Values()[m0.FindKey("key1")])

		// Batch 2
		require.True(t, reader.Next())
		rec1 := reader.RecordBatch()
		rm1, ok := rec1.(arrow.RecordBatchWithMetadata)
		require.True(t, ok)
		m1 := rm1.Metadata()
		require.Equal(t, "2", m1.Values()[m1.FindKey("batch_num")])
		require.Equal(t, "value2", m1.Values()[m1.FindKey("key2")])

		require.False(t, reader.Next())
	})
}

func TestRecordBatchCustomMetadataSlice(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(
		[]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32}},
		nil,
	)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues([]int32{1, 2, 3, 4}, nil)
	col := bldr.NewArray()
	defer col.Release()

	meta := arrow.NewMetadata([]string{"slice_key"}, []string{"slice_value"})
	rec := array.NewRecordBatchWithMetadata(schema, []arrow.Array{col}, 4, meta)
	defer rec.Release()

	sliced := rec.NewSlice(1, 3)
	defer sliced.Release()

	rm, ok := sliced.(arrow.RecordBatchWithMetadata)
	require.True(t, ok, "sliced record should implement RecordBatchWithMetadata")
	require.Equal(t, meta.Keys(), rm.Metadata().Keys())
	require.Equal(t, meta.Values(), rm.Metadata().Values())
	require.EqualValues(t, 2, sliced.NumRows())
}

func TestRecordBatchCustomMetadataSetColumn(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "x", Type: arrow.PrimitiveTypes.Int32},
			{Name: "y", Type: arrow.PrimitiveTypes.Int32},
		},
		nil,
	)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues([]int32{1, 2}, nil)
	col1 := bldr.NewArray()
	defer col1.Release()

	bldr.AppendValues([]int32{3, 4}, nil)
	col2 := bldr.NewArray()
	defer col2.Release()

	meta := arrow.NewMetadata([]string{"set_key"}, []string{"set_value"})
	rec := array.NewRecordBatchWithMetadata(schema, []arrow.Array{col1, col2}, 2, meta)
	defer rec.Release()

	bldr.AppendValues([]int32{5, 6}, nil)
	newCol := bldr.NewArray()
	defer newCol.Release()

	updated, err := rec.SetColumn(0, newCol)
	require.NoError(t, err)
	defer updated.Release()

	rm, ok := updated.(arrow.RecordBatchWithMetadata)
	require.True(t, ok, "updated record should implement RecordBatchWithMetadata")
	require.Equal(t, meta.Keys(), rm.Metadata().Keys())
	require.Equal(t, meta.Values(), rm.Metadata().Values())
}

func TestRecordBatchNoMetadataRoundtrip(t *testing.T) {
	mem := memory.NewGoAllocator()
	schema := arrow.NewSchema(
		[]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Int32}},
		nil,
	)

	bldr := array.NewInt32Builder(mem)
	defer bldr.Release()
	bldr.AppendValues([]int32{1, 2, 3}, nil)
	col := bldr.NewArray()
	defer col.Release()

	rec := array.NewRecordBatch(schema, []arrow.Array{col}, 3)
	defer rec.Release()

	// Write to IPC stream
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	// Read back
	reader, err := ipc.NewReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer reader.Release()

	require.True(t, reader.Next())
	got := reader.RecordBatch()

	rm, ok := got.(arrow.RecordBatchWithMetadata)
	require.True(t, ok, "record batch should implement RecordBatchWithMetadata")

	// Metadata should be empty, not nil
	require.Equal(t, 0, rm.Metadata().Len())
}

func TestListOfUnionSliceRoundTrip(t *testing.T) {
	fields := []arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "b", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}
	codes := []arrow.UnionTypeCode{3, 7}
	for _, unionType := range []arrow.UnionType{
		arrow.DenseUnionOf(fields, codes), arrow.SparseUnionOf(fields, codes),
	} {
		for _, listType := range []arrow.DataType{arrow.ListOf(unionType), arrow.LargeListOf(unionType)} {
			t.Run(listType.String(), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				arr, _, err := array.FromJSON(mem, listType, strings.NewReader(`[[[3,11]],[[7,101],[3,null]],[[7,202],[3,33]]]`))
				require.NoError(t, err)
				defer arr.Release()
				list := arr.(array.ListLike)
				require.NoError(t, array.ValidateFull(arr))
				require.NoError(t, list.ListValues().(array.Union).ValidateFull())
				schema := arrow.NewSchema([]arrow.Field{{Name: "list", Type: listType}}, nil)
				for _, bounds := range [][2]int64{{0, 3}, {1, 2}, {2, 2}} {
					t.Run(fmt.Sprint(bounds), func(t *testing.T) {
						slice := array.NewSlice(arr, bounds[0], bounds[1])
						defer slice.Release()
						rec := array.NewRecordBatch(schema, []arrow.Array{slice}, int64(slice.Len()))
						defer rec.Release()
						t.Run("stream", func(t *testing.T) {
							var buf bytes.Buffer
							w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
							defer w.Close()
							require.NoError(t, w.Write(rec))
							require.NoError(t, w.Close())
							r, err := ipc.NewReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(mem))
							require.NoError(t, err)
							defer r.Release()
							require.True(t, r.Next())
							assert.True(t, array.RecordEqual(rec, r.RecordBatch()))
							require.NoError(t, array.ValidateFull(r.RecordBatch().Column(0)))
							assert.False(t, r.Next())
							assert.NoError(t, r.Err())
						})
						t.Run("file", func(t *testing.T) {
							var buf bytes.Buffer
							w, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
							require.NoError(t, err)
							defer w.Close()
							require.NotPanics(t, func() { require.NoError(t, w.Write(rec)) })
							require.NoError(t, w.Close())
							r, err := ipc.NewFileReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(mem))
							require.NoError(t, err)
							defer r.Close()
							require.Equal(t, 1, r.NumRecords())
							out, err := r.RecordBatch(0)
							require.NoError(t, err)
							assert.True(t, array.RecordEqual(rec, out))
							require.NoError(t, array.ValidateFull(out.Column(0)))
						})
					})
				}
			})
		}
	}
}

func TestDictionaryMetadataV5NoValidityTypesRoundTrip(t *testing.T) {
	unionFields := []arrow.Field{
		{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
	}
	unionCodes := []arrow.UnionTypeCode{2, 5}
	denseUnionType := arrow.DenseUnionOf(unionFields, unionCodes)
	sparseUnionType := arrow.SparseUnionOf(unionFields, unionCodes)
	reeType := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)
	nestedStructType := arrow.StructOf(
		arrow.Field{Name: "u", Type: denseUnionType, Nullable: true},
		arrow.Field{Name: "ree", Type: reeType, Nullable: true},
	)

	makeIndices := func(mem memory.Allocator, vals []int32, valid []bool) arrow.Array {
		b := array.NewInt32Builder(mem)
		defer b.Release()
		b.AppendValues(vals, valid)
		return b.NewArray()
	}

	makeREE := func(mem memory.Allocator, runEnds []int32, values []string) arrow.Array {
		b := array.NewRunEndEncodedBuilder(mem, arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.String)
		defer b.Release()
		vb := b.ValueBuilder().(*array.StringBuilder)
		prev := int64(0)
		for i, end := range runEnds {
			b.Append(uint64(int64(end) - prev))
			vb.Append(values[i])
			prev = int64(end)
		}
		return b.NewArray()
	}

	cases := []struct {
		name      string
		valueType arrow.DataType
		buildDict func(t *testing.T, mem memory.Allocator) arrow.Array
	}{
		{
			name:      "dense_union",
			valueType: denseUnionType,
			buildDict: func(t *testing.T, mem memory.Allocator) arrow.Array {
				arr, _, err := array.FromJSON(mem, denseUnionType, strings.NewReader(`[[2, 10], [5, "alpha"], [2, null]]`))
				require.NoError(t, err)
				return arr
			},
		},
		{
			name:      "sparse_union",
			valueType: sparseUnionType,
			buildDict: func(t *testing.T, mem memory.Allocator) arrow.Array {
				arr, _, err := array.FromJSON(mem, sparseUnionType, strings.NewReader(`[[2, 10], [5, "beta"], [5, null]]`))
				require.NoError(t, err)
				return arr
			},
		},
		{
			name:      "run_end_encoded",
			valueType: reeType,
			buildDict: func(t *testing.T, mem memory.Allocator) arrow.Array {
				return makeREE(mem, []int32{2, 5}, []string{"x", "y"})
			},
		},
		{
			name:      "struct_of_union_and_ree",
			valueType: nestedStructType,
			buildDict: func(t *testing.T, mem memory.Allocator) arrow.Array {
				uArr, _, err := array.FromJSON(mem, denseUnionType, strings.NewReader(`[[2, 42], [5, "gamma"]]`))
				require.NoError(t, err)
				defer uArr.Release()
				rArr := makeREE(mem, []int32{1, 2}, []string{"p", "q"})
				defer rArr.Release()
				stArr, err := array.NewStructArray([]arrow.Array{uArr, rArr}, []string{"u", "ree"})
				require.NoError(t, err)
				return stArr
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			dictVals := tc.buildDict(t, mem)
			defer dictVals.Release()
			require.NotZero(t, dictVals.Len())
			require.NoError(t, array.ValidateFull(dictVals))

			indices := makeIndices(mem, []int32{0, 1, 0, int32(dictVals.Len() - 1)}, []bool{true, true, false, true})
			defer indices.Release()

			dictType := &arrow.DictionaryType{
				IndexType: arrow.PrimitiveTypes.Int32,
				ValueType: tc.valueType,
			}
			dictCol := array.NewDictionaryArray(dictType, indices, dictVals)
			defer dictCol.Release()
			require.NoError(t, array.ValidateFull(dictCol))

			schema := arrow.NewSchema([]arrow.Field{{Name: "dict_col", Type: dictType, Nullable: true}}, nil)
			rec := array.NewRecordBatch(schema, []arrow.Array{dictCol}, int64(dictCol.Len()))
			defer rec.Release()

			t.Run("stream", func(t *testing.T) {
				var buf bytes.Buffer
				w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
				require.NoError(t, w.Write(rec))
				require.NoError(t, w.Close())

				r, err := ipc.NewReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(mem))
				require.NoError(t, err)
				defer r.Release()

				if !r.Next() {
					require.NoError(t, r.Err())
					t.Fatal("expected a record batch")
				}
				require.NoError(t, array.ValidateFull(r.RecordBatch().Column(0)))
				assert.True(t, array.RecordEqual(rec, r.RecordBatch()))
				assert.False(t, r.Next())
				assert.NoError(t, r.Err())
			})

			t.Run("stream_replacement", func(t *testing.T) {
				replacedDict := array.NewSlice(dictVals, 1, int64(dictVals.Len()))
				defer replacedDict.Release()

				idx2 := makeIndices(mem, []int32{0, int32(replacedDict.Len() - 1)}, []bool{true, true})
				defer idx2.Release()
				dictCol2 := array.NewDictionaryArray(dictType, idx2, replacedDict)
				defer dictCol2.Release()
				rec2 := array.NewRecordBatch(schema, []arrow.Array{dictCol2}, int64(dictCol2.Len()))
				defer rec2.Release()

				var buf bytes.Buffer
				w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem), ipc.WithDictionaryDeltas(false))
				require.NoError(t, w.Write(rec))
				require.NoError(t, w.Write(rec2))
				require.NoError(t, w.Close())

				// Count DictionaryBatch messages to verify replacement was emitted.
				mr := ipc.NewMessageReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(mem))
				defer mr.Release()
				dictBatchCount := 0
				for {
					m, err := mr.Message()
					if err != nil {
						break
					}
					if m.Type() == ipc.MessageDictionaryBatch {
						dictBatchCount++
					}
				}
				assert.Equal(t, 2, dictBatchCount)

				r, err := ipc.NewReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(mem))
				require.NoError(t, err)
				defer r.Release()

				if !r.Next() {
					require.NoError(t, r.Err())
					t.Fatal("expected first record batch")
				}
				assert.True(t, array.RecordEqual(rec, r.RecordBatch()))
				if !r.Next() {
					require.NoError(t, r.Err())
					t.Fatal("expected second record batch")
				}
				assert.Equal(t, replacedDict.Len(), r.RecordBatch().Column(0).(*array.Dictionary).Dictionary().Len())
				assert.True(t, array.RecordEqual(rec2, r.RecordBatch()))
				assert.False(t, r.Next())
				assert.NoError(t, r.Err())
			})

			t.Run("file", func(t *testing.T) {
				var buf bytes.Buffer
				w, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
				require.NoError(t, err)
				require.NoError(t, w.Write(rec))
				require.NoError(t, w.Close())

				r, err := ipc.NewFileReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(mem))
				require.NoError(t, err)
				defer r.Close()

				require.Equal(t, 1, r.NumRecords())
				out, err := r.RecordBatch(0)
				require.NoError(t, err)
				require.NoError(t, array.ValidateFull(out.Column(0)))
				assert.True(t, array.RecordEqual(rec, out))

				mr, err := ipc.NewMappedFileReader(buf.Bytes(), ipc.WithAllocator(mem))
				require.NoError(t, err)
				defer mr.Close()

				mout, err := mr.RecordBatch(0)
				require.NoError(t, err)
				require.NoError(t, array.ValidateFull(mout.Column(0)))
				assert.True(t, array.RecordEqual(rec, mout))
			})
		})
	}
}

func TestEmptyBinaryJSONAfterRoundTrip(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	const want = `["",null,""]`
	for _, dt := range []arrow.DataType{
		arrow.BinaryTypes.Binary,
		arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.BinaryView,
		&arrow.FixedSizeBinaryType{ByteWidth: 0},
		&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.Binary},
	} {
		t.Run(dt.String(), func(t *testing.T) {
			arr, _, err := array.FromJSON(mem, dt, strings.NewReader(want))
			require.NoError(t, err)
			defer arr.Release()

			schema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: dt, Nullable: true}}, nil)
			rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 3)
			defer rec.Release()

			var buf bytes.Buffer
			w := ipc.NewWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
			require.NoError(t, w.Write(rec))
			require.NoError(t, w.Close())

			r, err := ipc.NewReader(&buf, ipc.WithAllocator(mem))
			require.NoError(t, err)
			defer r.Release()
			require.True(t, r.Next())

			got, err := r.RecordBatch().Column(0).MarshalJSON()
			require.NoError(t, err)
			require.Equal(t, want, string(got))

			got, err = r.RecordBatch().MarshalJSON()
			require.NoError(t, err)
			require.JSONEq(t, `[{"c":""},{"c":null},{"c":""}]`, string(got))
		})
	}
}
