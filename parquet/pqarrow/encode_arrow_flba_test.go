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
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func assertRoundTripFLBA(t *testing.T, tbl arrow.Table, props *parquet.WriterProperties) []byte {
	t.Helper()
	raw := writeParquetTable(t, tbl, tbl.NumRows(), props)
	got := readParquetTable(t, raw, pqarrow.ArrowReadProperties{})
	defer got.Release()
	assertTableColumnsEqual(t, tbl, got)
	return raw
}

func makeFLBATestRecord(t *testing.T, mem memory.Allocator, n int, nullable bool) arrow.RecordBatch {
	t.Helper()
	sch := arrow.NewSchema([]arrow.Field{
		{Name: "d128_2", Type: &arrow.Decimal128Type{Precision: 2, Scale: 2}, Nullable: nullable},
		{Name: "d128_18", Type: &arrow.Decimal128Type{Precision: 18, Scale: 2}, Nullable: nullable},
		{Name: "d128_28", Type: &arrow.Decimal128Type{Precision: 28, Scale: 2}, Nullable: nullable},
		{Name: "d128_38", Type: &arrow.Decimal128Type{Precision: 38, Scale: 2}, Nullable: nullable},
		{Name: "d256_40", Type: &arrow.Decimal256Type{Precision: 40, Scale: 2}, Nullable: nullable},
		{Name: "d256_57", Type: &arrow.Decimal256Type{Precision: 57, Scale: 2}, Nullable: nullable},
		{Name: "d256_76", Type: &arrow.Decimal256Type{Precision: 76, Scale: 2}, Nullable: nullable},
		{Name: "f16", Type: arrow.FixedWidthTypes.Float16, Nullable: nullable},
		{Name: "fsb8", Type: &arrow.FixedSizeBinaryType{ByteWidth: 8}, Nullable: nullable},
	}, nil)
	rb := array.NewRecordBuilder(mem, sch)
	defer rb.Release()

	d128Max, err := decimal128.FromString("999999999999999999999999999999999999.99", 38, 2)
	require.NoError(t, err)
	seed28, err := decimal128.FromString("87654321098765432109876543.21", 28, 2)
	require.NoError(t, err)
	seed40, err := decimal256.FromString("87654321098765432109876543210987654321.09", 40, 2)
	require.NoError(t, err)
	seed57, err := decimal256.FromString("8765432109876543210987654321098765432109876543210987654.32", 57, 2)
	require.NoError(t, err)
	d256Max, err := decimal256.FromString("99999999999999999999999999999999999999999999999999999999999999999999999999.99", 76, 2)
	require.NoError(t, err)

	for i := range n {
		if nullable && i%5 == 0 {
			for c := range sch.NumFields() {
				rb.Field(c).AppendNull()
			}
			continue
		}
		sign := int64(1 - 2*(i%2))
		neg := sign < 0
		rb.Field(0).(*array.Decimal128Builder).Append(decimal128.FromI64(sign * int64((i%49)+1)))
		rb.Field(1).(*array.Decimal128Builder).Append(decimal128.FromI64(sign * (999_999_999_999_999_999 - int64(i)*17)))
		v28, v38 := seed28.Add(decimal128.FromI64(int64(i)*1009)), d128Max.Sub(decimal128.FromI64(int64(i)*131))
		v40, v57, v76 := seed40.Add(decimal256.FromI64(int64(i)*2003)), seed57.Add(decimal256.FromI64(int64(i)*3001)), d256Max.Sub(decimal256.FromI64(int64(i)*4007))
		if neg {
			v28, v38, v40, v57, v76 = v28.Negate(), v38.Negate(), v40.Negate(), v57.Negate(), v76.Negate()
		}
		rb.Field(2).(*array.Decimal128Builder).Append(v28)
		rb.Field(3).(*array.Decimal128Builder).Append(v38)
		rb.Field(4).(*array.Decimal256Builder).Append(v40)
		rb.Field(5).(*array.Decimal256Builder).Append(v57)
		rb.Field(6).(*array.Decimal256Builder).Append(v76)

		f16Val := float16.New(float32(i) - 20.5)
		switch i % 11 {
		case 1:
			f16Val = float16.NaN()
		case 2:
			f16Val = float16.FromBits(0x8000)
		case 3:
			f16Val = float16.New(0)
		}
		rb.Field(7).(*array.Float16Builder).Append(f16Val)
		rb.Field(8).(*array.FixedSizeBinaryBuilder).Append([]byte("val" + strconv.Itoa(10000+i)))
	}
	return rb.NewRecordBatch()
}

func TestWriteFixedLenArrowRoundTrip(t *testing.T) {
	modes := []struct {
		name           string
		props          *parquet.WriterProperties
		expectFallback bool
	}{
		{"dict", parquet.NewWriterProperties(parquet.WithDictionaryDefault(true)), false},
		{"dict_fallback", parquet.NewWriterProperties(parquet.WithDictionaryDefault(true), parquet.WithDictionaryPageSizeLimit(32), parquet.WithBatchSize(8)), true},
		{"plain", parquet.NewWriterProperties(parquet.WithDictionaryDefault(false)), false},
		{"delta_byte_array", parquet.NewWriterProperties(parquet.WithDictionaryDefault(false), parquet.WithEncoding(parquet.Encodings.DeltaByteArray)), false},
	}

	for _, nullable := range []bool{false, true} {
		for _, mode := range modes {
			t.Run(mode.name+"/nullable="+strconv.FormatBool(nullable), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)

				rec := makeFLBATestRecord(t, mem, 48, nullable)
				defer rec.Release()
				full := array.NewTableFromRecords(rec.Schema(), []arrow.RecordBatch{rec})
				defer full.Release()

				raw := assertRoundTripFLBA(t, full, mode.props)
				if mode.expectFallback {
					pf, err := file.NewParquetReader(bytes.NewReader(raw))
					require.NoError(t, err)
					defer pf.Close()
					cc, err := pf.MetaData().RowGroup(0).ColumnChunk(3)
					require.NoError(t, err)
					require.True(t, slices.ContainsFunc(cc.EncodingStats(), func(s metadata.PageEncodingStats) bool {
						return s.Encoding == parquet.Encodings.Plain && (s.PageType == file.PageTypeDataPage || s.PageType == file.PageTypeDataPageV2)
					}))
				}

				slc := rec.NewSlice(7, 31)
				defer slc.Release()
				sliced := array.NewTableFromRecords(slc.Schema(), []arrow.RecordBatch{slc})
				defer sliced.Release()
				assertRoundTripFLBA(t, sliced, mode.props)
			})
		}
	}
}

func TestWriteFixedLenArrowTypeLenAndErrors(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	a128, _, err := array.FromJSON(mem, &arrow.Decimal128Type{Precision: 18, Scale: 2}, strings.NewReader(`["-1234.56", "9876.54"]`))
	require.NoError(t, err)
	defer a128.Release()
	a256, _, err := array.FromJSON(mem, &arrow.Decimal256Type{Precision: 40, Scale: 2}, strings.NewReader(`["-99999999999999999999999999999999999999.99", "12345678901234567890123456789012345678.90"]`))
	require.NoError(t, err)
	defer a256.Release()
	aFSB, _, err := array.FromJSON(mem, &arrow.FixedSizeBinaryType{ByteWidth: 8}, strings.NewReader(`["MTIzNDU2Nzg="]`))
	require.NoError(t, err)
	defer aFSB.Release()
	f16b := array.NewFloat16Builder(mem)
	f16b.Append(float16.New(1.5))
	aF16 := f16b.NewArray()
	f16b.Release()
	defer aF16.Release()
	nilBufData := array.NewData(&arrow.FixedSizeBinaryType{ByteWidth: 8}, 2, []*memory.Buffer{nil, nil}, nil, 0, 0)
	aMissingBuf := array.MakeFromData(nilBufData)
	nilBufData.Release()
	defer aMissingBuf.Release()
	shortRaw := memory.NewBufferBytes(make([]byte, 16)[:8])
	shortBufData := array.NewData(&arrow.FixedSizeBinaryType{ByteWidth: 8}, 2, []*memory.Buffer{nil, shortRaw}, nil, 0, 0)
	aShortFSB := array.MakeFromData(shortBufData)
	shortBufData.Release()
	defer aShortFSB.Release()

	for _, tc := range []struct {
		name    string
		typeLen int
		logical schema.LogicalType
		arr     arrow.Array
		wantErr bool
	}{
		{"d128_wider_12", 12, schema.NewDecimalLogicalType(18, 2), a128, false},
		{"d128_wider_16", 16, schema.NewDecimalLogicalType(18, 2), a128, false},
		{"d256_wider_24", 24, schema.NewDecimalLogicalType(40, 2), a256, false},
		{"d256_wider_32", 32, schema.NewDecimalLogicalType(40, 2), a256, false},
		{"d128_narrow_7", 7, schema.NoLogicalType{}, a128, true},
		{"d128_too_wide_17", 17, schema.NewDecimalLogicalType(18, 2), a128, true},
		{"d256_narrow_16", 16, schema.NoLogicalType{}, a256, true},
		{"d256_too_wide_33", 33, schema.NewDecimalLogicalType(40, 2), a256, true},
		{"fsb_mismatch", 4, schema.NoLogicalType{}, aFSB, true},
		{"fsb_short_buf", 8, schema.NoLogicalType{}, aShortFSB, true},
		{"f16_mismatch", 4, schema.NoLogicalType{}, aF16, true},
		{"missing_value_buf", 8, schema.NoLogicalType{}, aMissingBuf, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node, err := schema.NewPrimitiveNodeLogical("v", parquet.Repetitions.Required, tc.logical, parquet.Types.FixedLenByteArray, tc.typeLen, -1)
			require.NoError(t, err)
			root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{node}, -1)
			require.NoError(t, err)
			var buf bytes.Buffer
			pw := file.NewParquetWriter(&buf, root, file.WithWriterProps(parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))))
			rgw, err := pw.AppendRowGroupChecked()
			require.NoError(t, err)
			cw, err := rgw.NextColumn()
			require.NoError(t, err)
			arrProps := pqarrow.DefaultWriterProps()
			err = pqarrow.WriteArrowToColumn(pqarrow.NewArrowWriteContext(context.Background(), &arrProps), cw, tc.arr, nil, nil, false)
			if tc.wantErr {
				require.ErrorIs(t, err, arrow.ErrInvalid)
				_ = pw.Close()
				return
			}
			require.NoError(t, err)
			require.NoError(t, pw.Close())
			got := readParquetTable(t, buf.Bytes(), pqarrow.ArrowReadProperties{})
			defer got.Release()
			require.True(t, array.Equal(tc.arr, got.Column(0).Data().Chunk(0)))
		})
	}
}

func TestWriteFixedLenArrowParentNulls(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	d128Type := &arrow.Decimal128Type{Precision: 18, Scale: 2}
	structType := arrow.StructOf(
		arrow.Field{Name: "d128", Type: d128Type, Nullable: false},
		arrow.Field{Name: "d256", Type: &arrow.Decimal256Type{Precision: 40, Scale: 2}, Nullable: false},
		arrow.Field{Name: "f16", Type: arrow.FixedWidthTypes.Float16, Nullable: false},
	)
	listType := arrow.ListOfNonNullable(d128Type)

	sb := array.NewStructBuilder(mem, structType)
	defer sb.Release()
	sb.AppendValues([]bool{false, false, true, false, true, false})
	for i := range 6 {
		sb.FieldBuilder(0).(*array.Decimal128Builder).Append(decimal128.FromI64(int64((i + 1) * 100)))
		sb.FieldBuilder(1).(*array.Decimal256Builder).Append(decimal256.FromI64(int64((i + 1) * 200)))
		sb.FieldBuilder(2).(*array.Float16Builder).Append(float16.New(float32(i + 1)))
	}
	sArr := sb.NewArray()
	defer sArr.Release()
	for i := range 3 {
		require.Equal(t, 0, sArr.(*array.Struct).Field(i).NullN())
	}

	lArr, _, err := array.FromJSON(mem, listType, strings.NewReader(`[["0.10"], [], null, ["0.40"], [], ["0.60"]]`))
	require.NoError(t, err)
	defer lArr.Release()

	sch := arrow.NewSchema([]arrow.Field{{Name: "s", Type: structType, Nullable: true}, {Name: "l", Type: listType, Nullable: true}}, nil)
	c0, c1 := arrow.NewColumnFromArr(sch.Field(0), sArr), arrow.NewColumnFromArr(sch.Field(1), lArr)
	defer c0.Release()
	defer c1.Release()
	tbl := array.NewTable(sch, []arrow.Column{c0, c1}, 6)
	defer tbl.Release()

	props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true), parquet.WithStats(true), parquet.WithBatchSize(2))
	raw := assertRoundTripFLBA(t, tbl, props)

	pf, err := file.NewParquetReader(bytes.NewReader(raw))
	require.NoError(t, err)
	defer pf.Close()
	for colIdx := range 3 {
		cc, err := pf.MetaData().RowGroup(0).ColumnChunk(colIdx)
		require.NoError(t, err)
		st, err := cc.Statistics()
		require.NoError(t, err)
		require.Equal(t, int64(4), st.NullCount())
		require.True(t, st.HasMinMax())
		if f16st, ok := st.(*metadata.Float16Statistics); ok {
			require.Equal(t, float16.New(3), float16.FromLEBytes(f16st.Min()))
			require.Equal(t, float16.New(5), float16.FromLEBytes(f16st.Max()))
		}
	}

	// Larger chunk 0 followed by smaller nullable chunk 1 (reuses ctx.dataBuffer).
	rec1, rec2 := makeFLBATestRecord(t, mem, 12, false), makeFLBATestRecord(t, mem, 5, true)
	defer rec1.Release()
	defer rec2.Release()
	chunked := arrow.NewChunked(d128Type, []arrow.Array{rec1.Column(1), rec2.Column(1)})
	defer chunked.Release()
	multiCol := arrow.NewColumn(arrow.Field{Name: "d128", Type: d128Type, Nullable: true}, chunked)
	defer multiCol.Release()
	multiTbl := array.NewTable(arrow.NewSchema([]arrow.Field{multiCol.Field()}, nil), []arrow.Column{*multiCol}, 17)
	defer multiTbl.Release()
	assertRoundTripFLBA(t, multiTbl, props)
}

func TestWriteFixedLenArrowAllNullNilBuffer(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const n = 8
	nullBuf := memory.NewResizableBuffer(mem)
	nullBuf.Resize(1)
	defer nullBuf.Release()

	types := []arrow.DataType{
		&arrow.FixedSizeBinaryType{ByteWidth: 8},
		arrow.FixedWidthTypes.Float16,
		&arrow.Decimal128Type{Precision: 18, Scale: 2},
		&arrow.Decimal256Type{Precision: 40, Scale: 2},
	}
	fields, cols := make([]arrow.Field, len(types)), make([]arrow.Column, len(types))
	for i, dt := range types {
		data := array.NewData(dt, n, []*memory.Buffer{nullBuf, nil}, nil, n, 0)
		arr := array.MakeFromData(data)
		data.Release()
		fields[i] = arrow.Field{Name: "c" + strconv.Itoa(i), Type: dt, Nullable: true}
		cols[i] = arrow.NewColumnFromArr(fields[i], arr)
		arr.Release()
	}
	tbl := array.NewTable(arrow.NewSchema(fields, nil), cols, n)
	for i := range cols {
		cols[i].Release()
	}
	defer tbl.Release()

	for _, props := range []*parquet.WriterProperties{
		parquet.NewWriterProperties(parquet.WithDictionaryDefault(true)),
		parquet.NewWriterProperties(parquet.WithDictionaryDefault(false), parquet.WithEncoding(parquet.Encodings.DeltaByteArray)),
	} {
		assertRoundTripFLBA(t, tbl, props)
	}
}

// A required column may be given an all-valid array with UnknownNullCount and
// no validity bitmap; writing it must not compute nulls from the nil bitmap.
func TestWriteFixedLenArrowRequiredUnknownNullCount(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const n = 4
	rec := makeFLBATestRecord(t, mem, n, false)
	defer rec.Release()
	wantTbl := array.NewTableFromRecords(rec.Schema(), []arrow.RecordBatch{rec})
	defer wantTbl.Release()

	cols := make([]arrow.Array, rec.NumCols())
	for i := range cols {
		data := rec.Column(i).Data()
		nd := array.NewData(data.DataType(), int(rec.NumRows()), []*memory.Buffer{nil, data.Buffers()[1]}, nil, array.UnknownNullCount, 0)
		cols[i] = array.MakeFromData(nd)
		nd.Release()
		defer cols[i].Release()
		require.Equal(t, array.UnknownNullCount, cols[i].Data().NullN())
	}

	for _, dict := range []bool{false, true} {
		arrProps := pqarrow.DefaultWriterProps()
		psch, err := pqarrow.ToParquet(rec.Schema(), parquet.NewWriterProperties(parquet.WithDictionaryDefault(dict)), arrProps)
		require.NoError(t, err)
		var buf bytes.Buffer
		pw := file.NewParquetWriter(&buf, psch.Root(), file.WithWriterProps(parquet.NewWriterProperties(parquet.WithDictionaryDefault(dict))))
		rgw, err := pw.AppendRowGroupChecked()
		require.NoError(t, err)
		for _, col := range cols {
			cw, err := rgw.NextColumn()
			require.NoError(t, err)
			require.NoError(t, pqarrow.WriteArrowToColumn(pqarrow.NewArrowWriteContext(context.Background(), &arrProps), cw, col, nil, nil, false), "dict=%v", dict)
		}
		require.NoError(t, pw.Close())

		got := readParquetTable(t, buf.Bytes(), pqarrow.ArrowReadProperties{})
		assertTableColumnsEqual(t, wantTbl, got)
		got.Release()
	}

	// A required child under an all-null optional struct may have an all-zero
	// validity bitmap and no value buffer; it holds no values, not an error.
	t.Run("all_null_struct", func(t *testing.T) {
		fsbType := &arrow.FixedSizeBinaryType{ByteWidth: 8}
		structType := arrow.StructOf(arrow.Field{Name: "v", Type: fsbType, Nullable: false})
		zeroValidity := func() *memory.Buffer { return memory.NewBufferBytes(make([]byte, 1)) }
		childData := array.NewData(fsbType, n, []*memory.Buffer{zeroValidity(), nil}, nil, n, 0)
		parentData := array.NewData(structType, n, []*memory.Buffer{zeroValidity(), nil}, []arrow.ArrayData{childData}, n, 0)
		childData.Release()
		sArr := array.MakeFromData(parentData)
		parentData.Release()
		defer sArr.Release()

		f := arrow.Field{Name: "s", Type: structType, Nullable: true}
		col := arrow.NewColumnFromArr(f, sArr)
		defer col.Release()
		tbl := array.NewTable(arrow.NewSchema([]arrow.Field{f}, nil), []arrow.Column{col}, n)
		defer tbl.Release()

		for _, props := range []*parquet.WriterProperties{
			parquet.NewWriterProperties(parquet.WithDictionaryDefault(true)),
			parquet.NewWriterProperties(parquet.WithDictionaryDefault(false)),
		} {
			got := readParquetTable(t, writeParquetTable(t, tbl, n, props), pqarrow.ArrowReadProperties{})
			require.Equal(t, n, int(got.NumRows()))
			arr := got.Column(0).Data().Chunk(0)
			require.Equal(t, n, arr.NullN())
			got.Release()
		}
	})
}

// Low-cardinality values must keep dictionary encoding for every fixed-length
// byte-array Arrow type instead of falling back to plain.
func TestWriteFixedLenArrowDictionaryPages(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const n = 5
	for _, nullable := range []bool{false, true} {
		t.Run("nullable="+strconv.FormatBool(nullable), func(t *testing.T) {
			rec := makeFLBATestRecord(t, mem, n, nullable)
			defer rec.Release()
			tbl := array.NewTableFromRecords(rec.Schema(), slices.Repeat([]arrow.RecordBatch{rec}, 8))
			defer tbl.Release()

			// The pre-first-page cost fallback only runs without page compression;
			// compressed, every fixed-length type keeps its dictionary page.
			raw := assertRoundTripFLBA(t, tbl, parquet.NewWriterProperties(
				parquet.WithDictionaryDefault(true), parquet.WithCompression(compress.Codecs.Snappy)))
			pf, err := file.NewParquetReader(bytes.NewReader(raw))
			require.NoError(t, err)
			defer pf.Close()
			for i := range int(tbl.NumCols()) {
				cc, err := pf.MetaData().RowGroup(0).ColumnChunk(i)
				require.NoError(t, err)
				stats := cc.EncodingStats()
				require.True(t, slices.ContainsFunc(stats, func(s metadata.PageEncodingStats) bool {
					return s.PageType == file.PageTypeDictionaryPage
				}), "column %d wrote no dictionary page: %v", i, stats)
				require.True(t, slices.ContainsFunc(stats, func(s metadata.PageEncodingStats) bool {
					return s.Encoding == parquet.Encodings.RLEDict && (s.PageType == file.PageTypeDataPage || s.PageType == file.PageTypeDataPageV2)
				}), "column %d has no RLE dictionary data page: %v", i, stats)
			}
		})
	}
}

func BenchmarkWriteFixedLenArrow(b *testing.B) {
	const n = 64 * 1024
	mem := memory.DefaultAllocator
	makeTable := func(dt arrow.DataType, nullable bool, build func(array.Builder, int)) arrow.Table {
		ab := array.NewBuilder(mem, dt)
		ab.Reserve(n)
		for i := range n {
			if nullable && i%10 == 0 {
				ab.AppendNull()
			} else {
				build(ab, i)
			}
		}
		arr := ab.NewArray()
		ab.Release()
		f := arrow.Field{Name: "v", Type: dt, Nullable: nullable}
		col := arrow.NewColumnFromArr(f, arr)
		arr.Release()
		tbl := array.NewTable(arrow.NewSchema([]arrow.Field{f}, nil), []arrow.Column{col}, n)
		col.Release()
		return tbl
	}
	d128 := func(ab array.Builder, i int) {
		ab.(*array.Decimal128Builder).Append(decimal128.FromI64(int64(i % 256)))
	}
	d256 := func(ab array.Builder, i int) {
		ab.(*array.Decimal256Builder).Append(decimal256.FromI64(int64(i % 256)))
	}
	f16 := func(ab array.Builder, i int) { ab.(*array.Float16Builder).Append(float16.New(float32(i % 256))) }

	for _, tc := range []struct {
		name     string
		rowBytes int
		dict     bool
		tbl      func() arrow.Table
	}{
		{"Decimal128_FLBA16/Plain/Dense", 16, false, func() arrow.Table { return makeTable(&arrow.Decimal128Type{Precision: 38, Scale: 2}, false, d128) }},
		{"Decimal128_FLBA16/Dict/Dense", 16, true, func() arrow.Table { return makeTable(&arrow.Decimal128Type{Precision: 38, Scale: 2}, false, d128) }},
		{"Decimal128_FLBA16/Plain/Nullable", 16, false, func() arrow.Table { return makeTable(&arrow.Decimal128Type{Precision: 38, Scale: 2}, true, d128) }},
		{"Decimal128_FLBA16/Dict/Nullable", 16, true, func() arrow.Table { return makeTable(&arrow.Decimal128Type{Precision: 38, Scale: 2}, true, d128) }},
		{"Decimal128_FLBA8/Plain/Dense", 8, false, func() arrow.Table { return makeTable(&arrow.Decimal128Type{Precision: 18, Scale: 2}, false, d128) }},
		{"Decimal256_FLBA32/Plain/Dense", 32, false, func() arrow.Table { return makeTable(&arrow.Decimal256Type{Precision: 76, Scale: 2}, false, d256) }},
		{"Decimal256_FLBA32/Dict/Dense", 32, true, func() arrow.Table { return makeTable(&arrow.Decimal256Type{Precision: 76, Scale: 2}, false, d256) }},
		{"Float16/Plain/Dense", 2, false, func() arrow.Table { return makeTable(arrow.FixedWidthTypes.Float16, false, f16) }},
		{"Float16/Dict/Dense", 2, true, func() arrow.Table { return makeTable(arrow.FixedWidthTypes.Float16, false, f16) }},
		{"Float16/Plain/Nullable", 2, false, func() arrow.Table { return makeTable(arrow.FixedWidthTypes.Float16, true, f16) }},
		{"Float16/Dict/Nullable", 2, true, func() arrow.Table { return makeTable(arrow.FixedWidthTypes.Float16, true, f16) }},
		{"FixedSizeBinary16/Dict/Dense", 16, true, func() arrow.Table { tbl, _ := benchmarkFixedSizeBinaryTable(mem, n, 16, 0, false); return tbl }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			tbl := tc.tbl()
			defer tbl.Release()
			props := parquet.NewWriterProperties(parquet.WithDictionaryDefault(tc.dict), parquet.WithCompression(compress.Codecs.Uncompressed))
			b.SetBytes(int64(n * tc.rowBytes))
			b.ReportAllocs()
			for b.Loop() {
				var buf bytes.Buffer
				if err := pqarrow.WriteTable(tbl, &buf, n, props, pqarrow.DefaultWriterProps()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
