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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

type dictBatchCase struct {
	indices []int32
	valid   []bool
}

func makeDictBatches(t *testing.T, mem memory.Allocator, idxType arrow.DataType, dict arrow.Array, cases []dictBatchCase) []arrow.RecordBatch {
	t.Helper()
	dictType := &arrow.DictionaryType{IndexType: idxType, ValueType: dict.DataType()}
	sc := arrow.NewSchema([]arrow.Field{{Name: "s", Type: dictType, Nullable: true}}, nil)
	batches := make([]arrow.RecordBatch, len(cases))
	for i, c := range cases {
		b := array.NewBuilder(mem, idxType)
		appendValues(b, c.indices, c.valid)
		idx := b.NewArray()
		b.Release()
		da := array.NewDictionaryArray(dictType, idx, dict)
		idx.Release()
		batches[i] = array.NewRecordBatch(sc, []arrow.Array{da}, int64(len(c.indices)))
		da.Release()
	}
	return batches
}

func appendValues(b array.Builder, vals []int32, valid []bool) {
	switch bb := b.(type) {
	case *array.Int8Builder:
		out := make([]int8, len(vals))
		for i, v := range vals {
			out[i] = int8(v)
		}
		bb.AppendValues(out, valid)
	case *array.Int16Builder:
		out := make([]int16, len(vals))
		for i, v := range vals {
			out[i] = int16(v)
		}
		bb.AppendValues(out, valid)
	case *array.Int32Builder:
		bb.AppendValues(vals, valid)
	case *array.Int64Builder:
		out := make([]int64, len(vals))
		for i, v := range vals {
			out[i] = int64(v)
		}
		bb.AppendValues(out, valid)
	case *array.Uint8Builder:
		out := make([]uint8, len(vals))
		for i, v := range vals {
			out[i] = uint8(v)
		}
		bb.AppendValues(out, valid)
	case *array.Uint16Builder:
		out := make([]uint16, len(vals))
		for i, v := range vals {
			out[i] = uint16(v)
		}
		bb.AppendValues(out, valid)
	case *array.Uint32Builder:
		out := make([]uint32, len(vals))
		for i, v := range vals {
			out[i] = uint32(v)
		}
		bb.AppendValues(out, valid)
	case *array.Uint64Builder:
		out := make([]uint64, len(vals))
		for i, v := range vals {
			out[i] = uint64(v)
		}
		bb.AppendValues(out, valid)
	default:
		panic("unsupported index builder")
	}
}

func readColumnStats(t *testing.T, data []byte) [][2][]byte {
	t.Helper()
	pf, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer pf.Close()
	rgCount := pf.NumRowGroups()
	out := make([][2][]byte, rgCount)
	for i := 0; i < rgCount; i++ {
		col, err := pf.MetaData().RowGroup(i).ColumnChunk(0)
		require.NoError(t, err)
		st, err := col.Statistics()
		require.NoError(t, err)
		if st.HasMinMax() {
			out[i] = [2][]byte{st.EncodeMin(), st.EncodeMax()}
		}
	}
	return out
}

func TestWriteDictionaryBatchesStatistics(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Include values outside the referenced subset so statistics must stay
	// scoped to the values the batches actually reference.
	dictCases := []struct {
		name string
		dict arrow.Array
	}{
		{"string", func() arrow.Array {
			b := array.NewStringBuilder(mem)
			b.AppendValues([]string{"zz-unused", "b", "c", "aa-unused", "a", ""}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}()},
		{"binary", func() arrow.Array {
			b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
			b.AppendValues([][]byte{{0xff}, {0x20, 0x21}, {0x30}, {0x40, 0x41}, {0x10}, {}}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}()},
		{"large_string", func() arrow.Array {
			b := array.NewLargeStringBuilder(mem)
			b.AppendValues([]string{"zz-unused", "b", "c", "aa-unused", "a", ""}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}()},
		{"large_binary", func() arrow.Array {
			b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.LargeBinary)
			b.AppendValues([][]byte{{0xff}, {0x20, 0x21}, {0x30}, {0x40, 0x41}, {0x10}, {}}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}()},
	}
	for _, dc := range dictCases {
		t.Run(dc.name, func(t *testing.T) {
			defer dc.dict.Release()
			idxCases := []dictBatchCase{
				{indices: []int32{1, 2, 4, 5, 1}, valid: []bool{true, true, true, true, false}},
				{indices: []int32{2, 1, 1, 4}, valid: []bool{true, true, true, true}},
			}
			for _, idxType := range []arrow.DataType{
				arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int16,
				arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
				arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint16,
				arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Uint64,
			} {
				t.Run(idxType.Name(), func(t *testing.T) {
					batches := makeDictBatches(t, mem, idxType, dc.dict, idxCases)
					for _, mode := range []string{"buffered", "write"} {
						props := parquet.NewWriterProperties(
							parquet.WithDictionaryDefault(true),
							parquet.WithDictionaryPageSizeLimit(64<<20),
							parquet.WithStats(true),
						)
						var buf bytes.Buffer
						fw, err := pqarrow.NewFileWriter(batches[0].Schema(), &buf, props, pqarrow.DefaultWriterProps())
						require.NoError(t, err)
						for _, rec := range batches {
							if mode == "buffered" {
								require.NoError(t, fw.WriteBuffered(rec))
							} else {
								require.NoError(t, fw.Write(rec))
							}
						}
						require.NoError(t, fw.Close())
						stats := readColumnStats(t, buf.Bytes())

						if dc.name == "binary" || dc.name == "large_binary" {
							require.Equal(t, [2][]byte{{}, {0x30}}, stats[0])
						} else {
							// referenced values are "", "a", "b", "c"; unsigned order.
							require.Equal(t, [2][]byte{{}, []byte("c")}, stats[0])
						}
						if mode == "write" {
							require.Len(t, stats, 2)
							if dc.name == "binary" || dc.name == "large_binary" {
								require.Equal(t, [2][]byte{{0x10}, {0x30}}, stats[1])
							} else {
								require.Equal(t, [2][]byte{[]byte("a"), []byte("c")}, stats[1])
							}
						} else {
							require.Len(t, stats, 1)
							st, err := fileStats(t, buf.Bytes(), 0)
							require.NoError(t, err)
							require.EqualValues(t, 1, st.NullCount())
							require.EqualValues(t, 8, st.NumValues())
						}
					}
					for _, rec := range batches {
						rec.Release()
					}
				})
			}
		})
	}
}

func fileStats(t *testing.T, data []byte, rg int) (interface {
	NullCount() int64
	NumValues() int64
	HasMinMax() bool
}, error) {
	pf, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer pf.Close()
	col, err := pf.MetaData().RowGroup(rg).ColumnChunk(0)
	if err != nil {
		return nil, err
	}
	return col.Statistics()
}

func TestWriteDictionaryBatchesAllNullAndEmpty(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictB := array.NewStringBuilder(mem)
	dictB.AppendValues([]string{"", "z-unused"}, nil)
	dict := dictB.NewArray()
	dictB.Release()
	defer dict.Release()

	batches := makeDictBatches(t, mem, arrow.PrimitiveTypes.Int32, dict, []dictBatchCase{
		{indices: []int32{0, 0}, valid: []bool{true, true}},
		{indices: []int32{0, 0}, valid: []bool{false, false}},
	})
	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true), parquet.WithDictionaryPageSizeLimit(64<<20))
	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(batches[0].Schema(), &buf, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	for _, rec := range batches {
		require.NoError(t, fw.WriteBuffered(rec))
	}
	require.NoError(t, fw.Close())
	st, err := fileStats(t, buf.Bytes(), 0)
	require.NoError(t, err)
	require.Equal(t, [2][]byte{{}, {}}, readColumnStats(t, buf.Bytes())[0])
	require.EqualValues(t, 2, st.NullCount())
	require.EqualValues(t, 2, st.NumValues())

	// All-null row groups keep unset min/max as before.
	var buf2 bytes.Buffer
	fw, err = pqarrow.NewFileWriter(batches[0].Schema(), &buf2, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, fw.Write(batches[1]))
	require.NoError(t, fw.Close())
	require.Nil(t, readColumnStats(t, buf2.Bytes())[0][0])
	st2, err := fileStats(t, buf2.Bytes(), 0)
	require.NoError(t, err)
	require.False(t, st2.HasMinMax())
	require.EqualValues(t, 2, st2.NullCount())

	for _, rec := range batches {
		rec.Release()
	}
}

func TestWriteDictionaryBatchesSharedDictionaryObject(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictB := array.NewStringBuilder(mem)
	dictB.AppendValues([]string{"b", "c", "a", "zz-unused"}, nil)
	dict := dictB.NewArray()
	dictB.Release()
	defer dict.Release()
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	idxB := array.NewInt32Builder(mem)
	idxB.AppendValues([]int32{0, 2, 2, 1}, nil)
	idx := idxB.NewArray()
	idxB.Release()
	defer idx.Release()
	da := array.NewDictionaryArray(dictType, idx, dict)
	defer da.Release()
	sc := arrow.NewSchema([]arrow.Field{{Name: "s", Type: dictType, Nullable: true}}, nil)
	rec := array.NewRecordBatch(sc, []arrow.Array{da}, 4)
	defer rec.Release()

	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true), parquet.WithDictionaryPageSizeLimit(64<<20))
	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &buf, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, fw.WriteBuffered(rec))
	require.NoError(t, fw.Close())
	require.Equal(t, [2][]byte{[]byte("a"), []byte("c")}, readColumnStats(t, buf.Bytes())[0])
}

func TestWriteDictionaryBatchesSlicedDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictCases := []struct {
		name  string
		plain arrow.Array
		full  arrow.Array
		want  [2][]byte
	}{
		{"string", func() arrow.Array {
			b := array.NewStringBuilder(mem)
			b.AppendValues([]string{"a", "b", "c"}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}(), func() arrow.Array {
			b := array.NewStringBuilder(mem)
			b.AppendValues([]string{"zz-unused", "a", "b", "c", "aa-unused"}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}(), [2][]byte{[]byte("a"), []byte("a")}},
		{"binary", func() arrow.Array {
			b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
			b.AppendValues([][]byte{{0x20}, {0x30}, {0x40}}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}(), func() arrow.Array {
			b := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
			b.AppendValues([][]byte{{0xff}, {0x20}, {0x30}, {0x40}, {0x41}}, nil)
			a := b.NewArray()
			b.Release()
			return a
		}(), [2][]byte{{0x20}, {0x20}}},
	}
	for _, dc := range dictCases {
		t.Run(dc.name, func(t *testing.T) {
			defer dc.plain.Release()
			defer dc.full.Release()
			// A slice keeps the original offsets, so the dictionary's first
			// value starts at a nonzero offset into the shared value buffer.
			// The first batch seeds the dictionary encoder with the same
			// logical values without a slice, then the second batch uses the
			// sliced dictionary so statistics must account for offsets[0].
			dict := array.NewSlice(dc.full, 1, 4)
			defer dict.Release()
			batches := makeDictBatches(t, mem, arrow.PrimitiveTypes.Int32, dc.plain, []dictBatchCase{
				{indices: []int32{0, 0}, valid: []bool{true, true}},
			})
			slicedBatch := makeDictBatches(t, mem, arrow.PrimitiveTypes.Int32, dict, []dictBatchCase{
				{indices: []int32{0, 0}, valid: []bool{true, true}},
			})
			batches = append(batches, slicedBatch...)
			defer func() {
				for _, rec := range batches {
					rec.Release()
				}
			}()
			props := parquet.NewWriterProperties(
				parquet.WithDictionaryDefault(true),
				parquet.WithDictionaryPageSizeLimit(64<<20),
				parquet.WithStats(true),
			)
			var buf bytes.Buffer
			fw, err := pqarrow.NewFileWriter(batches[0].Schema(), &buf, props, pqarrow.DefaultWriterProps())
			require.NoError(t, err)
			for _, rec := range batches {
				require.NoError(t, fw.WriteBuffered(rec))
			}
			require.NoError(t, fw.Close())
			stats := readColumnStats(t, buf.Bytes())
			require.Len(t, stats, 1)
			require.Equal(t, dc.want, stats[0])
		})
	}
}

func TestWriteDictionaryBatchesNarrowIndexLimit(t *testing.T) {
	for _, tc := range []struct {
		indexType arrow.DataType
		size      int
	}{
		{arrow.PrimitiveTypes.Int8, 128},
		{arrow.PrimitiveTypes.Int16, 32768},
	} {
		t.Run(tc.indexType.Name(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			b := array.NewStringBuilder(mem)
			defer b.Release()
			for i := 0; i < tc.size; i++ {
				b.Append(fmt.Sprintf("%05d", i))
			}
			dict := b.NewArray()
			defer dict.Release()
			// Keep the bitmap within the fast path's one-byte-per-row bound.
			indices := make([]int32, tc.size/8)
			indices[0] = int32(tc.size - 1)
			batches := makeDictBatches(t, mem, tc.indexType, dict, []dictBatchCase{
				{indices: []int32{0}}, {indices: indices},
			})
			defer batches[0].Release()
			defer batches[1].Release()
			var buf bytes.Buffer
			props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true), parquet.WithStats(true))
			fw, err := pqarrow.NewFileWriter(batches[0].Schema(), &buf, props, pqarrow.DefaultWriterProps())
			require.NoError(t, err)
			for _, rec := range batches {
				require.NoError(t, fw.WriteBuffered(rec))
			}
			require.NoError(t, fw.Close())
			stats := readColumnStats(t, buf.Bytes())
			require.Len(t, stats, 1)
			require.Equal(t, [2][]byte{[]byte("00000"), []byte(fmt.Sprintf("%05d", tc.size-1))}, stats[0])
		})
	}
}

func TestWriteDictionaryBatchesInvalidIndexError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictB := array.NewStringBuilder(mem)
	dictB.AppendValues([]string{"a", "b"}, nil)
	dict := dictB.NewArray()
	dictB.Release()
	defer dict.Release()
	batches := makeDictBatches(t, mem, arrow.PrimitiveTypes.Int32, dict, []dictBatchCase{
		{indices: []int32{0, 3}, valid: []bool{true, true}},
	})
	defer batches[0].Release()
	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true))
	fw, err := pqarrow.NewFileWriter(batches[0].Schema(), &bytes.Buffer{}, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.Error(t, fw.WriteBuffered(batches[0]))
	_ = fw.Close()
}

func TestWriteDictionaryBatchesDuplicateDictionaryFallback(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictB := array.NewStringBuilder(mem)
	dictB.AppendValues([]string{"a", "a", "b"}, nil)
	dict := dictB.NewArray()
	dictB.Release()
	defer dict.Release()
	batches := makeDictBatches(t, mem, arrow.PrimitiveTypes.Int32, dict, []dictBatchCase{
		{indices: []int32{0, 2, 2}, valid: []bool{true, true, true}},
	})
	defer batches[0].Release()
	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true), parquet.WithStats(true))
	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(batches[0].Schema(), &buf, props, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, fw.Write(batches[0]))
	require.NoError(t, fw.Close())
	require.Equal(t, [2][]byte{[]byte("a"), []byte("b")}, readColumnStats(t, buf.Bytes())[0])
}
