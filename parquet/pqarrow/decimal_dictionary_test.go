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

//go:build !pqarrow_read_only

package pqarrow_test

import (
	"bytes"
	"context"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

func TestWriteDecimalDictionary(t *testing.T) {
	for _, tc := range []struct {
		name               string
		dt                 arrow.DecimalType
		integer, direct    bool
		dictEnd, batchSize int64
	}{
		{"Decimal32_INT32", &arrow.Decimal32Type{Precision: 9, Scale: 2}, true, true, 3, 5},
		{"Decimal64_INT64", &arrow.Decimal64Type{Precision: 18, Scale: 2}, true, true, 3, 5},
		{"Decimal64_INT32", &arrow.Decimal64Type{Precision: 9, Scale: 2}, true, false, 3, 5},
		{"Decimal32_FLBA", &arrow.Decimal32Type{Precision: 9, Scale: 2}, false, false, 3, 5},
		{"unreferenced", &arrow.Decimal32Type{Precision: 9, Scale: 2}, true, false, 4, 5},
		{"first batch too small", &arrow.Decimal32Type{Precision: 9, Scale: 2}, true, false, 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			fromJSON := func(dt arrow.DataType, s string) arrow.Array {
				a, _, err := array.FromJSON(mem, dt, strings.NewReader(s))
				require.NoError(t, err)
				return a
			}
			// Slice both buffers. Only the first two dictionary entries are referenced.
			fullDict := fromJSON(tc.dt, `["-100","-1.23","4.56","99.99"]`)
			defer fullDict.Release()
			dict := array.NewSlice(fullDict, 1, tc.dictEnd)
			defer dict.Release()
			fullIdx := fromJSON(arrow.PrimitiveTypes.Int8, `[2,1,0,null,0,1]`)
			defer fullIdx.Release()
			idx := array.NewSlice(fullIdx, 1, 6)
			defer idx.Release()
			dt := &arrow.DictionaryType{IndexType: idx.DataType(), ValueType: tc.dt}
			arr := array.NewDictionaryArray(dt, idx, dict)
			defer arr.Release()

			props := parquet.NewWriterProperties(
				parquet.WithAllocator(mem),
				parquet.WithStoreDecimalAsInteger(tc.integer),
				parquet.WithBatchSize(tc.batchSize),
				parquet.WithDictionaryCostFallbackFor("v", false),
			)
			aw := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))
			schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: dt, Nullable: true}}, nil)
			sc, err := pqarrow.ToParquet(schema, props, aw)
			require.NoError(t, err)
			var out bytes.Buffer
			w, err := file.NewParquetWriterWithError(&out, sc.Root(), file.WithWriterProps(props))
			require.NoError(t, err)
			rg, err := w.AppendRowGroupChecked()
			require.NoError(t, err)
			col, err := rg.NextColumn()
			require.NoError(t, err)
			ctx := pqarrow.NewArrowWriteContext(context.Background(), &aw)
			require.NoError(t, pqarrow.WriteArrowToColumn(ctx, col, arr, []int16{1, 1, 0, 1, 1}, nil, true))
			preserved := col.CurrentEncoder().(encoding.DictEncoder).PreservedDictionary()
			if preserved != nil {
				require.Same(t, dict.Data().Buffers()[1], preserved.Data().Buffers()[1])
			}
			require.NoError(t, w.Close())
			require.Equal(t, tc.direct, preserved != nil)

			pf, err := file.NewParquetReader(bytes.NewReader(out.Bytes()))
			require.NoError(t, err)
			defer pf.Close()
			chunk, err := pf.MetaData().RowGroup(0).ColumnChunk(0)
			require.NoError(t, err)
			stats, err := chunk.Statistics()
			require.NoError(t, err)
			require.EqualValues(t, 1, stats.NullCount())
			switch s := stats.(type) {
			case *metadata.Int32Statistics:
				require.EqualValues(t, -123, s.Min())
				require.EqualValues(t, 456, s.Max())
			case *metadata.Int64Statistics:
				require.EqualValues(t, -123, s.Min())
				require.EqualValues(t, 456, s.Max())
			}
			reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
			require.NoError(t, err)
			tbl, err := reader.ReadTable(context.Background())
			require.NoError(t, err)
			defer tbl.Release()
			want := fromJSON(&arrow.Decimal128Type{Precision: tc.dt.GetPrecision(), Scale: 2}, `["4.56","-1.23",null,"-1.23","4.56"]`)
			defer want.Release()
			require.Len(t, tbl.Column(0).Data().Chunks(), 1)
			got := tbl.Column(0).Data().Chunk(0)
			require.Truef(t, array.Equal(want, got), "want %s, got %s", want, got)
		})
	}
}

func TestWriteDecimalDictionaryPrecision(t *testing.T) {
	dt := &arrow.Decimal32Type{Precision: 4}
	b := array.NewDecimal32Builder(memory.DefaultAllocator, dt)
	b.AppendValues([]decimal.Decimal32{-9999, 10000}, nil)
	dict := b.NewArray()
	b.Release()
	defer dict.Release()
	for _, tc := range []struct {
		indices  string
		overflow bool
	}{
		{`[0,0,0]`, false},
		{`[0,0,1]`, true},
	} {
		idx, _, err := array.FromJSON(memory.DefaultAllocator, arrow.PrimitiveTypes.Int8, strings.NewReader(tc.indices))
		require.NoError(t, err)
		arr := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: idx.DataType(), ValueType: dt}, idx, dict)
		idx.Release()
		err = writeDecimalInteger(arr, parquet.Types.Int32, 4)
		arr.Release()
		if tc.overflow {
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.ErrorContains(t, err, "index 2")
		} else {
			require.NoError(t, err)
		}
	}
}

func TestWriteDecimalDictionaryAfterDenseBatch(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	dt := &arrow.Decimal64Type{Precision: 12, Scale: 2}
	dict, _, err := array.FromJSON(mem, dt, strings.NewReader(`["-1.23","4.56"]`))
	require.NoError(t, err)
	defer dict.Release()
	// The first batch seeds the encoder with 4.56 at index 0. The next
	// batch must not reuse that index for -1.23.
	batches := makeDictBatches(t, mem, arrow.PrimitiveTypes.Int32, dict, []dictBatchCase{
		{indices: []int32{1, 1, 1}},
		{indices: []int32{0, 1, 0}},
	})
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(batches[0].Schema(), &buf, parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithDictionaryCostFallbackFor("s", false),
		parquet.WithStoreDecimalAsInteger(true),
	), pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem)))
	require.NoError(t, err)
	for _, batch := range batches {
		defer batch.Release()
		require.NoError(t, w.WriteBuffered(batch))
	}
	require.NoError(t, w.Close())
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(buf.Bytes()),
		parquet.NewReaderProperties(mem), pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	defer tbl.Release()
	want, _, err := array.FromJSON(mem, &arrow.Decimal128Type{Precision: 12, Scale: 2},
		strings.NewReader(`["4.56","4.56","4.56","-1.23","4.56","-1.23"]`))
	require.NoError(t, err)
	defer want.Release()
	require.Len(t, tbl.Column(0).Data().Chunks(), 1)
	got := tbl.Column(0).Data().Chunk(0)
	require.Truef(t, array.Equal(want, got), "want %s, got %s", want, got)
}

func BenchmarkWriteDecimalDictionary(b *testing.B) {
	const rows, size = 65_536, 256
	mem := memory.DefaultAllocator
	for _, dt := range []arrow.DecimalType{&arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal64Type{Precision: 18, Scale: 2}} {
		b.Run(dt.Name(), func(b *testing.B) {
			db := array.NewBuilder(mem, dt)
			for i := 0; i < size; i++ {
				require.NoError(b, db.AppendValueFromString(strconv.Itoa(i-size/2)))
			}
			dict := db.NewArray()
			db.Release()
			defer dict.Release()
			ib := array.NewInt32Builder(mem)
			ib.Reserve(rows)
			for i := 0; i < rows; i++ {
				ib.UnsafeAppend(int32(i % size))
			}
			idx := ib.NewArray()
			ib.Release()
			defer idx.Release()
			typ := &arrow.DictionaryType{IndexType: idx.DataType(), ValueType: dt}
			values := array.NewDictionaryArray(typ, idx, dict)
			defer values.Release()
			sc := arrow.NewSchema([]arrow.Field{{Name: "price", Type: typ}}, nil)
			rec := array.NewRecordBatch(sc, []arrow.Array{values}, rows)
			defer rec.Release()
			props := parquet.NewWriterProperties(parquet.WithStoreDecimalAsInteger(true))
			b.ReportAllocs()
			for b.Loop() {
				w, err := pqarrow.NewFileWriter(sc, io.Discard, props, pqarrow.DefaultWriterProps())
				if err != nil {
					b.Fatal(err)
				}
				if err = w.Write(rec); err != nil {
					b.Fatal(err)
				}
				if err = w.Close(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
