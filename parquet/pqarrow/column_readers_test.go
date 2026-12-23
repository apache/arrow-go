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

package pqarrow

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChunksToSingle(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("empty chunked array", func(t *testing.T) {
		chunked := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{})
		defer chunked.Release()

		result, err := chunksToSingle(chunked, mem)
		require.NoError(t, err)
		defer result.Release()

		assert.Equal(t, 0, result.Len())
	})

	t.Run("single chunk", func(t *testing.T) {
		bldr := array.NewInt32Builder(mem)
		defer bldr.Release()
		bldr.AppendValues([]int32{1, 2, 3, 4, 5}, nil)
		arr := bldr.NewInt32Array()
		defer arr.Release()

		chunked := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{arr})
		defer chunked.Release()

		result, err := chunksToSingle(chunked, mem)
		require.NoError(t, err)
		defer result.Release()

		assert.Equal(t, 5, result.Len())
	})

	t.Run("multiple chunks", func(t *testing.T) {
		bldr := array.NewInt32Builder(mem)
		defer bldr.Release()

		bldr.AppendValues([]int32{1, 2, 3}, nil)
		chunk1 := bldr.NewInt32Array()
		defer chunk1.Release()

		bldr.AppendValues([]int32{4, 5, 6}, nil)
		chunk2 := bldr.NewInt32Array()
		defer chunk2.Release()

		bldr.AppendValues([]int32{7, 8, 9, 10}, nil)
		chunk3 := bldr.NewInt32Array()
		defer chunk3.Release()

		chunked := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{chunk1, chunk2, chunk3})
		defer chunked.Release()

		result, err := chunksToSingle(chunked, mem)
		require.NoError(t, err)
		defer result.Release()

		assert.Equal(t, 10, result.Len())

		// Verify concatenated values
		resultArr := array.MakeFromData(result).(*array.Int32)
		defer resultArr.Release()
		for i, expected := range []int32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10} {
			assert.Equal(t, expected, resultArr.Value(i))
		}
	})

	t.Run("multiple chunks with nulls", func(t *testing.T) {
		bldr := array.NewInt32Builder(mem)
		defer bldr.Release()

		bldr.AppendValues([]int32{1, 0, 3}, []bool{true, false, true})
		chunk1 := bldr.NewInt32Array()
		defer chunk1.Release()

		bldr.AppendValues([]int32{4, 0, 6}, []bool{true, false, true})
		chunk2 := bldr.NewInt32Array()
		defer chunk2.Release()

		chunked := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{chunk1, chunk2})
		defer chunked.Release()

		result, err := chunksToSingle(chunked, mem)
		require.NoError(t, err)
		defer result.Release()

		assert.Equal(t, 6, result.Len())
		assert.Equal(t, 2, result.NullN())

		resultArr := array.MakeFromData(result).(*array.Int32)
		defer resultArr.Release()
		assert.False(t, resultArr.IsValid(1))
		assert.False(t, resultArr.IsValid(4))
		assert.Equal(t, int32(1), resultArr.Value(0))
		assert.Equal(t, int32(3), resultArr.Value(2))
	})

	t.Run("multiple chunks string type", func(t *testing.T) {
		bldr := array.NewStringBuilder(mem)
		defer bldr.Release()

		bldr.AppendValues([]string{"hello", "world"}, nil)
		chunk1 := bldr.NewStringArray()
		defer chunk1.Release()

		bldr.AppendValues([]string{"arrow", "parquet"}, nil)
		chunk2 := bldr.NewStringArray()
		defer chunk2.Release()

		chunked := arrow.NewChunked(arrow.BinaryTypes.String, []arrow.Array{chunk1, chunk2})
		defer chunked.Release()

		result, err := chunksToSingle(chunked, mem)
		require.NoError(t, err)
		defer result.Release()

		assert.Equal(t, 4, result.Len())

		resultArr := array.MakeFromData(result).(*array.String)
		defer resultArr.Release()
		assert.Equal(t, "hello", resultArr.Value(0))
		assert.Equal(t, "parquet", resultArr.Value(3))
	})
}

func TestBuildFixedSizeListArrayRequiresExactChildSpan(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	tests := []struct {
		name        string
		length      int
		offsets     []int32
		nullCount   int64
		validity    byte
		itemLen     int
		errContains string
	}{
		{name: "nonzero first offset", length: 1, offsets: []int32{1, 3}, itemLen: 3,
			errContains: "first offset must be zero"},
		{name: "trailing child values", length: 1, offsets: []int32{0, 2}, itemLen: 3,
			errContains: "final offset 2 does not match decoded child length 3"},
		{name: "final offset beyond child values", length: 1, offsets: []int32{0, 3}, itemLen: 2,
			errContains: "final offset 3 does not match decoded child length 2"},
		{name: "nullable trailing child values", length: 2, offsets: []int32{0, 2, 2}, nullCount: 1, validity: 0x01, itemLen: 3,
			errContains: "final offset 2 does not match decoded child length 3"},
		{name: "valid parent with wrong child span", length: 2, offsets: []int32{0, 1, 2}, itemLen: 2,
			errContains: "index 0 had size=1"},
		{name: "null parent consumes child values", length: 2, offsets: []int32{0, 1, 1}, nullCount: 2, itemLen: 1,
			errContains: "null fixed-size list at index 0 consumed 1 child values"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			listType := arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Int32)
			field := arrow.Field{Type: listType, Nullable: true}
			lr := &listReader{rctx: &readerCtx{mem: mem}, field: &field}

			builder := array.NewInt32Builder(mem)
			builder.AppendValues(make([]int32, tc.itemLen), nil)
			item := builder.NewArray()
			defer item.Release()
			builder.Release()

			var validity *memory.Buffer
			if tc.nullCount > 0 {
				validity = memory.NewBufferBytes([]byte{tc.validity})
				defer validity.Release()
			}

			out, err := lr.buildFixedSizeListArray(tc.length, tc.offsets, validity, tc.nullCount, item)
			if out != nil {
				out.Release()
			}
			require.ErrorContains(t, err, tc.errContains)
		})
	}
}

func TestBuildFixedSizeListArrayConcatenatesSpecializedChildren(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	build := func(t *testing.T, item arrow.Array) arrow.Array {
		t.Helper()
		listType := arrow.FixedSizeListOf(2, item.DataType())
		field := arrow.Field{Type: listType, Nullable: true}
		lr := &listReader{rctx: &readerCtx{mem: mem}, field: &field}
		validity := memory.NewBufferBytes([]byte{0x01})
		defer validity.Release()

		out, err := lr.buildFixedSizeListArray(2, []int32{0, 2, 2}, validity, 1, item)
		require.NoError(t, err)
		t.Cleanup(out.Release)

		list := out.Chunk(0).(*array.FixedSizeList)
		assert.False(t, list.IsNull(0))
		assert.True(t, list.IsNull(1))
		require.Equal(t, 4, list.ListValues().Len())
		return list.ListValues()
	}

	t.Run("dictionary", func(t *testing.T) {
		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
		item, err := array.DictArrayFromJSON(mem, dictType, `[0, 1]`, `["one", "two"]`)
		require.NoError(t, err)
		defer item.Release()

		values := build(t, item).(*array.Dictionary)
		assert.Equal(t, "one", values.ValueStr(0))
		assert.Equal(t, "two", values.ValueStr(1))
		assert.True(t, values.IsNull(2))
		assert.True(t, values.IsNull(3))
	})

	t.Run("extension", func(t *testing.T) {
		extType, err := extensions.NewJSONType(arrow.BinaryTypes.String)
		require.NoError(t, err)
		builder := array.NewExtensionBuilder(mem, extType)
		defer builder.Release()
		builder.StorageBuilder().(*array.StringBuilder).AppendValues([]string{`{"one": 1}`, `{"two": 2}`}, nil)
		item := builder.NewArray()
		defer item.Release()

		values := build(t, item).(array.ExtensionArray)
		assert.True(t, arrow.TypeEqual(extType, values.DataType()))
		storage := values.Storage().(*array.String)
		assert.Equal(t, `{"one": 1}`, storage.Value(0))
		assert.Equal(t, `{"two": 2}`, storage.Value(1))
		assert.True(t, storage.IsNull(2))
		assert.True(t, storage.IsNull(3))
	})
}

func TestFixedSizeListPaddingKeepsDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	item, err := array.DictArrayFromJSON(mem, dictType, `[0, 1]`, `["one", "two"]`)
	require.NoError(t, err)
	defer item.Release()

	padding := makeValidListPadding(mem, item, 3).(*array.Dictionary)
	defer padding.Release()
	require.Same(t, item.Data().Dictionary(), padding.Data().Dictionary())
	require.Zero(t, padding.NullN())
	for i := range padding.Len() {
		require.Equal(t, 0, padding.GetValueIndex(i))
	}
}

func TestBuildFixedSizeListArrayDirectChildren(t *testing.T) {
	const listSize = 2
	for _, tc := range []struct {
		name         string
		length       int
		nullableElem bool
		allNull      bool
	}{
		{name: "concatenate required elements", length: 4},
		{name: "take required elements", length: 2048},
		{name: "take nullable elements", length: 2048, nullableElem: true},
		{name: "all null lists with required elements", length: 4, allNull: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			validityBytes := make([]byte, bitutil.BytesForBits(int64(tc.length)))
			offsets := make([]int32, tc.length+1)
			validCount := 0
			for i := range tc.length {
				offsets[i] = int32(validCount * listSize)
				if !tc.allNull && i%2 == 0 {
					bitutil.SetBit(validityBytes, i)
					validCount++
				}
			}
			offsets[tc.length] = int32(validCount * listSize)

			builder := array.NewInt32Builder(mem)
			defer builder.Release()
			values := make([]int32, validCount*listSize)
			for i := range values {
				values[i] = int32(i + 1)
			}
			builder.AppendValues(values, nil)
			item := builder.NewArray()
			defer item.Release()

			validity := memory.NewBufferBytes(validityBytes)
			defer validity.Release()
			listType := arrow.FixedSizeListOfField(listSize, arrow.Field{
				Name: "element", Type: arrow.PrimitiveTypes.Int32, Nullable: tc.nullableElem,
			})
			field := arrow.Field{Type: listType, Nullable: true}
			lr := &listReader{rctx: &readerCtx{mem: mem}, field: &field}

			nullCount := tc.length - validCount
			out, err := lr.buildFixedSizeListArray(tc.length, offsets, validity, int64(nullCount), item)
			require.NoError(t, err)
			defer out.Release()

			list := out.Chunk(0).(*array.FixedSizeList)
			child := list.ListValues().(*array.Int32)
			require.Equal(t, tc.length*listSize, child.Len())
			require.Equal(t, nullCount, list.NullN())
			if tc.nullableElem {
				require.Equal(t, nullCount*listSize, child.NullN())
			} else {
				require.Zero(t, child.NullN())
				require.Nil(t, child.Data().Buffers()[0])
			}
			for i := range tc.length {
				start := i * listSize
				if !tc.allNull && i%2 == 0 {
					require.True(t, list.IsValid(i))
					require.Equal(t, values[offsets[i]:offsets[i+1]], child.Int32Values()[start:start+listSize])
				} else {
					require.True(t, list.IsNull(i))
					for j := range listSize {
						if tc.nullableElem {
							require.True(t, child.IsNull(start+j))
						} else {
							require.Zero(t, child.Value(start+j))
						}
					}
				}
			}
		})
	}
}

func BenchmarkBuildFixedSizeListArray(b *testing.B) {
	const (
		length   = 1 << 16
		listSize = 4
	)

	tests := []struct {
		name  string
		valid func(int) bool
	}{
		{name: "no_nulls", valid: func(int) bool { return true }},
		{name: "ten_percent_nulls", valid: func(i int) bool { return i%10 != 0 }},
		{name: "clustered_half_null", valid: func(i int) bool { return i < length/2 }},
		{name: "alternating", valid: func(i int) bool { return i%2 == 0 }},
	}

	for _, tt := range tests {
		b.Run(fmt.Sprintf("%s/length=%d", tt.name, length), func(b *testing.B) {
			mem := memory.NewGoAllocator()
			offsets := make([]int32, length+1)
			validityBytes := make([]byte, bitutil.BytesForBits(length))
			validCount := 0
			for i := 0; i < length; i++ {
				offsets[i] = int32(validCount * listSize)
				if tt.valid(i) {
					bitutil.SetBit(validityBytes, i)
					validCount++
				}
			}
			offsets[length] = int32(validCount * listSize)

			builder := array.NewInt32Builder(mem)
			builder.AppendValues(make([]int32, validCount*listSize), nil)
			item := builder.NewArray()
			builder.Release()
			defer item.Release()

			var validity *memory.Buffer
			nullCount := int64(length - validCount)
			if nullCount > 0 {
				validity = memory.NewBufferBytes(validityBytes)
				defer validity.Release()
			}

			listType := arrow.FixedSizeListOf(listSize, arrow.PrimitiveTypes.Int32)
			field := arrow.Field{Type: listType, Nullable: true}
			lr := &listReader{rctx: &readerCtx{mem: mem}, field: &field}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				out, err := lr.buildFixedSizeListArray(length, offsets, validity, nullCount, item)
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}

func TestChunkedTableRoundTrip(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "int64_col", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
			{Name: "string_col", Type: arrow.BinaryTypes.String, Nullable: true},
		},
		nil,
	)

	// Test data across 3 chunks: 5 + 3 + 2 = 10 rows
	allInt64Values := []int64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	allStringValues := []string{"hello", "world", "arrow", "parquet", "go", "chunked", "table", "test", "final", "chunk"}

	var buf bytes.Buffer
	props := parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithAllocator(mem),
	)

	writerProps := NewArrowWriterProperties(
		WithAllocator(mem),
	)

	writer, err := NewFileWriter(schema, &buf, props, writerProps)
	require.NoError(t, err)

	// Write three chunks: 5 rows, 3 rows, 2 rows
	chunks := []struct{ start, end int }{
		{0, 5},  // First chunk: 5 rows
		{5, 8},  // Second chunk: 3 rows
		{8, 10}, // Third chunk: 2 rows
	}

	for _, chunk := range chunks {
		int64Builder := array.NewInt64Builder(mem)
		int64Builder.AppendValues(allInt64Values[chunk.start:chunk.end], nil)
		int64Arr := int64Builder.NewInt64Array()
		int64Builder.Release()

		stringBuilder := array.NewStringBuilder(mem)
		stringBuilder.AppendValues(allStringValues[chunk.start:chunk.end], nil)
		stringArr := stringBuilder.NewStringArray()
		stringBuilder.Release()

		rec := array.NewRecordBatch(schema, []arrow.Array{int64Arr, stringArr}, int64(chunk.end-chunk.start))

		err = writer.Write(rec)
		require.NoError(t, err)

		rec.Release()
		int64Arr.Release()
		stringArr.Release()
	}

	err = writer.Close()
	require.NoError(t, err)

	// Read back from parquet
	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()

	reader, err := NewFileReader(pf, ArrowReadProperties{}, mem)
	require.NoError(t, err)

	rr, err := reader.GetRecordReader(context.Background(), nil, nil)
	require.NoError(t, err)
	defer rr.Release()

	var records []arrow.RecordBatch
	for {
		rec, err := rr.Read()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		rec.Retain()
		records = append(records, rec)
	}

	readTable := array.NewTableFromRecords(schema, records)
	defer readTable.Release()

	for _, rec := range records {
		rec.Release()
	}

	// Verify the read table
	require.Equal(t, int64(10), readTable.NumRows())
	require.Equal(t, int64(2), readTable.NumCols())

	// Verify int64 column values
	int64Col := readTable.Column(0).Data()
	int64Single, err := chunksToSingle(int64Col, mem)
	require.NoError(t, err)
	defer int64Single.Release()
	int64Arr := array.MakeFromData(int64Single).(*array.Int64)
	defer int64Arr.Release()
	for i := 0; i < int64Arr.Len(); i++ {
		assert.Equal(t, allInt64Values[i], int64Arr.Value(i))
	}

	// Verify string column values
	stringCol := readTable.Column(1).Data()
	stringSingle, err := chunksToSingle(stringCol, mem)
	require.NoError(t, err)
	defer stringSingle.Release()
	stringArr := array.MakeFromData(stringSingle).(*array.String)
	defer stringArr.Release()
	for i := 0; i < stringArr.Len(); i++ {
		assert.Equal(t, allStringValues[i], stringArr.Value(i))
	}
}

type dirtyAllocator struct {
	memory.Allocator
}

func (d dirtyAllocator) Allocate(size int) []byte {
	b := d.Allocator.Allocate(size)
	for i := range b {
		b[i] = 0xAB
	}
	return b
}

func (d dirtyAllocator) Reallocate(size int, b []byte) []byte {
	old := len(b)
	nb := d.Allocator.Reallocate(size, b)
	for i := old; i < len(nb); i++ {
		nb[i] = 0xAB
	}
	return nb
}

func TestListReaderInitializesOffsetsWithDirtyAllocator(t *testing.T) {
	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)

	cases := []struct {
		name string
		typ  arrow.DataType
		json string
	}{
		{"list", arrow.ListOf(arrow.PrimitiveTypes.Int32), `[[1,2],[],null,[3]]`},
		{"large_list", arrow.LargeListOf(arrow.PrimitiveTypes.Int32), `[[1,2],[],null,[3]]`},
		{"fixed_size_list", arrow.FixedSizeListOfNonNullable(2, arrow.PrimitiveTypes.Int32), `[[1,2],null,[3,4]]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Name: "l", Type: tc.typ, Nullable: true}}, nil)
			arr, _, err := array.FromJSON(checked, tc.typ, strings.NewReader(tc.json))
			require.NoError(t, err)
			defer arr.Release()
			rec := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
			defer rec.Release()

			var buf bytes.Buffer
			w, err := NewFileWriter(schema, &buf, parquet.NewWriterProperties(parquet.WithDictionaryDefault(false)),
				NewArrowWriterProperties(WithStoreSchema()))
			require.NoError(t, err)
			require.NoError(t, w.Write(rec))
			require.NoError(t, w.Close())

			pr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer pr.Close()
			fr, err := NewFileReader(pr, ArrowReadProperties{}, dirtyAllocator{checked})
			require.NoError(t, err)
			tbl, err := fr.ReadTable(context.Background())
			require.NoError(t, err)
			defer tbl.Release()
			require.EqualValues(t, 1, tbl.NumCols())
			col := tbl.Column(0).Data().Chunk(0)
			require.Equal(t, tc.typ.ID(), col.DataType().ID())
			require.NoError(t, array.ValidateFull(col))
			require.Equal(t, arr.String(), col.String())
		})
	}
}
