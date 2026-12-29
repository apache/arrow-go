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
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestWriteFiniteVector(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	for _, tc := range []struct {
		elem arrow.DataType
		rows string
	}{
		{arrow.FixedWidthTypes.Boolean, `[[true, false, true], null]`},
		{arrow.PrimitiveTypes.Int8, `[[-128, 0, 127], null]`},
		{arrow.PrimitiveTypes.Int16, `[[-32768, 0, 32767], null]`},
		{arrow.PrimitiveTypes.Int32, `[[-2147483648, 0, 2147483647], null]`},
		{arrow.PrimitiveTypes.Int64, `[[-9223372036854775808, 0, 9223372036854775807], null]`},
		{arrow.PrimitiveTypes.Uint8, `[[0, 128, 255], null]`},
		{arrow.PrimitiveTypes.Uint16, `[[0, 32768, 65535], null]`},
		{arrow.PrimitiveTypes.Uint32, `[[0, 2147483648, 4294967295], null]`},
		{arrow.PrimitiveTypes.Uint64, `[[0, 9223372036854775808, 18446744073709551615], null]`},
		{arrow.FixedWidthTypes.Float16, `[[1.5, -2, 3], null]`},
		{arrow.PrimitiveTypes.Float32, `[[1.5, -2, 3], null]`},
		{arrow.PrimitiveTypes.Float64, `[[1.5, -2, 3], null]`},
		{&arrow.Decimal128Type{Precision: 38, Scale: 2}, `[["1.25", "-2.50", "3.00"], null]`},
		{&arrow.Decimal256Type{Precision: 60, Scale: 2}, `[["1.25", "-2.50", "3.00"], null]`},
	} {
		t.Run(tc.elem.Name(), func(t *testing.T) {
			typ := arrow.FixedSizeListOfField(3, arrow.Field{Name: "element", Type: tc.elem, Nullable: true})
			values, _, err := array.FromJSON(mem, typ, strings.NewReader(tc.rows))
			require.NoError(t, err)
			defer values.Release()
			// A null vector can have nulls in every one of its unused child slots.
			require.Equal(t, 3, values.(*array.FixedSizeList).ListValues().NullN())
			for _, storeSchema := range []bool{false, true} {
				opts := []pqarrow.WriterOption{pqarrow.WithFiniteVectorLogicalType()}
				if storeSchema {
					opts = append(opts, pqarrow.WithStoreSchema())
				}
				encoded, err := writeListTestColumn(mem, values, opts...)
				require.NoError(t, err)
				reader, err := file.NewParquetReader(bytes.NewReader(encoded))
				require.NoError(t, err)
				node := reader.MetaData().Schema.Root().Field(0)
				require.NoError(t, reader.Close())
				logical, ok := node.LogicalType().(schema.FiniteVectorLogicalType)
				require.True(t, ok)
				require.Equal(t, int32(3), logical.NumElements())
				require.Equal(t, schema.ConvertedTypes.List, node.ConvertedType())

				got := readListTestColumn(t, mem, encoded)
				defer got.Release()
				elem := typ.ElemField()
				elem.Nullable = storeSchema
				wantType := arrow.FixedSizeListOfField(3, elem)
				require.True(t, arrow.TypeEqual(wantType, got.DataType()), "got %s, want %s", got.DataType(), wantType)
				want, _, err := array.FromJSON(mem, wantType, strings.NewReader(tc.rows))
				require.NoError(t, err)
				defer want.Release()
				require.True(t, array.Equal(want, got), "got %s, want %s", got, want)
			}
		})
	}
}

func TestWriteFiniteVectorRejectsInvalidElements(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	for _, tc := range []struct {
		name string
		kind arrow.DataType
	}{
		{"float16", arrow.FixedWidthTypes.Float16},
		{"float32", arrow.PrimitiveTypes.Float32},
		{"float64", arrow.PrimitiveTypes.Float64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := array.NewFixedSizeListBuilder(mem, 1, tc.kind)
			defer b.Release()
			for _, invalid := range []struct {
				name    string
				value   float64
				message string
			}{
				{"null", 0, "contains a null element"},
				{"NaN", math.NaN(), "contains a non-finite element"},
				{"infinity", math.Inf(1), "contains a non-finite element"},
			} {
				t.Run(invalid.name, func(t *testing.T) {
					b.Append(true)
					if invalid.name == "null" {
						b.ValueBuilder().AppendNull()
					} else {
						switch items := b.ValueBuilder().(type) {
						case *array.Float16Builder:
							items.Append(float16.New(float32(invalid.value)))
						case *array.Float32Builder:
							items.Append(float32(invalid.value))
						case *array.Float64Builder:
							items.Append(invalid.value)
						}
					}
					bad := b.NewArray()
					defer bad.Release()
					_, err := writeListTestColumn(mem, bad, pqarrow.WithFiniteVectorLogicalType())
					require.ErrorContains(t, err, invalid.message)
					_, err = writeListTestColumn(mem, bad)
					require.NoError(t, err, "ordinary lists allow these values")
				})
			}
		})
	}
}

func TestWriteFiniteVectorValidatesBinaryFloat16Extension(t *testing.T) {
	// Reuse the extension fixture that provides a custom Parquet annotation.
	extension := newTestGeometryType(schema.Float16LogicalType{})
	extension.Storage = &arrow.FixedSizeBinaryType{ByteWidth: arrow.Float16SizeBytes}

	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	builder := array.NewFixedSizeListBuilder(mem, 1, extension)
	defer builder.Release()
	values := builder.ValueBuilder().(*array.ExtensionBuilder).StorageBuilder().(*array.FixedSizeBinaryBuilder)

	builder.Append(true)
	values.Append([]byte{0x00, 0x3c}) // 1.0, encoded as little-endian Float16.
	finite := builder.NewArray()
	defer finite.Release()
	encoded, err := writeListTestColumn(mem, finite, pqarrow.WithFiniteVectorLogicalType())
	require.NoError(t, err)
	reader, err := file.NewParquetReader(bytes.NewReader(encoded))
	require.NoError(t, err)
	require.IsType(t, schema.FiniteVectorLogicalType{}, reader.MetaData().Schema.Root().Field(0).LogicalType())
	require.NoError(t, reader.Close())

	for _, bits := range [][]byte{{0x00, 0x7e}, {0x00, 0x7c}} { // NaN and +Inf.
		builder.Append(true)
		values.Append(bits)
		nonFinite := builder.NewArray()
		_, err := writeListTestColumn(mem, nonFinite, pqarrow.WithFiniteVectorLogicalType())
		nonFinite.Release()
		require.ErrorIs(t, err, arrow.ErrInvalid)
		require.ErrorContains(t, err, "contains a non-finite element")
	}
}

func TestFiniteVectorValidationPreservesEarlierRows(t *testing.T) {
	recordSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32},
		{Name: "vector", Type: arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Float32), Nullable: true},
	}, nil)
	for _, tc := range []struct {
		name  string
		write func(*pqarrow.FileWriter, arrow.RecordBatch) error
	}{
		{"write", (*pqarrow.FileWriter).Write},
		{"buffered", (*pqarrow.FileWriter).WriteBuffered},
		{"table", func(w *pqarrow.FileWriter, batch arrow.RecordBatch) error {
			tbl := array.NewTableFromRecords(batch.Schema(), []arrow.RecordBatch{batch})
			defer tbl.Release()
			return w.WriteTable(tbl, 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			builder := array.NewRecordBuilder(mem, recordSchema)
			defer builder.Release()
			ids := builder.Field(0).(*array.Int32Builder)
			vectors := builder.Field(1).(*array.FixedSizeListBuilder)
			values := vectors.ValueBuilder().(*array.Float32Builder)
			nan := float32(math.NaN())

			ids.AppendValues([]int32{1, 2}, nil)
			vectors.Append(true)
			values.AppendValues([]float32{1, 2}, nil)
			vectors.Append(false)
			values.Append(nan)
			values.AppendNull()
			valid := builder.NewRecordBatch()
			defer valid.Release()

			ids.AppendValues([]int32{3, 4}, nil)
			vectors.AppendValues([]bool{true, true})
			values.AppendValues([]float32{3, 4, 5, nan}, nil)
			invalid := builder.NewRecordBatch()
			defer invalid.Release()

			var sink bytes.Buffer
			writer, err := pqarrow.NewFileWriter(recordSchema, &sink,
				parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(1)),
				pqarrow.NewArrowWriterProperties(
					pqarrow.WithAllocator(mem),
					pqarrow.WithFiniteVectorLogicalType(),
					pqarrow.WithMaxConcurrency(2)))
			require.NoError(t, err)
			defer writer.Close()
			require.NoError(t, tc.write(writer, valid))

			before := sink.Len()
			err = tc.write(writer, invalid)
			require.ErrorIs(t, err, arrow.ErrInvalid)
			require.ErrorContains(t, err, "contains a non-finite element")
			require.Equal(t, before, sink.Len(), "an invalid batch must write no data")

			require.NoError(t, writer.Close())
			got, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(sink.Bytes()),
				nil, pqarrow.ArrowReadProperties{}, mem)
			require.NoError(t, err)
			defer got.Release()

			require.EqualValues(t, 2, got.NumRows())
			gotIDs, err := array.Concatenate(got.Column(0).Data().Chunks(), mem)
			require.NoError(t, err)
			defer gotIDs.Release()
			require.True(t, array.Equal(valid.Column(0), gotIDs))
			require.Equal(t, 1, got.Column(1).Data().NullN())
		})
	}
}

func TestFiniteVectorUnderNullStruct(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	vector := arrow.FixedSizeListOfField(3, arrow.Field{Name: "element", Type: arrow.PrimitiveTypes.Float32})
	typ := arrow.StructOf(
		arrow.Field{Name: "score", Type: arrow.PrimitiveTypes.Int32},
		arrow.Field{Name: "v", Type: vector},
	)
	values, _, err := array.FromJSON(mem, typ, strings.NewReader(`[{"score":1,"v":[1,2,3]},null,{"score":2,"v":[4,5,6]}]`))
	require.NoError(t, err)
	defer values.Release()
	for _, tc := range []struct {
		name string
		opts []pqarrow.WriterOption
	}{
		{"finite_vector", []pqarrow.WriterOption{pqarrow.WithFiniteVectorLogicalType()}},
		{"plain_list", []pqarrow.WriterOption{pqarrow.WithStoreSchema()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := writeListTestColumn(mem, values, tc.opts...)
			require.NoError(t, err)
			got := readListTestColumn(t, mem, encoded)
			defer got.Release()
			parent := got.(*array.Struct)
			require.Equal(t, values.Len(), parent.Len())
			require.Equal(t, 1, parent.NullN())
			require.True(t, parent.IsNull(1))
			// Compare the visible rows separately from the padded children of the null struct.
			require.True(t, array.SliceEqual(values, 0, 1, parent, 0, 1))
			require.True(t, array.SliceEqual(values, 2, 3, parent, 2, 3))
			list := parent.Field(1)
			require.Zero(t, list.NullN())
			require.Nil(t, list.Data().Buffers()[0])
		})
	}
}

func TestReadStoredListElementMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	item := arrow.Field{
		Name: "element", Type: arrow.PrimitiveTypes.Int32, Nullable: true,
		Metadata: arrow.MetadataFrom(map[string]string{"k": "v"}),
	}
	for _, typ := range []arrow.ListLikeType{
		arrow.ListOfField(item), arrow.LargeListOfField(item), arrow.FixedSizeListOfField(2, item),
	} {
		t.Run(typ.Name(), func(t *testing.T) {
			values, _, err := array.FromJSON(mem, typ, strings.NewReader(`[[1, 2], null]`))
			require.NoError(t, err)
			defer values.Release()
			encoded, err := writeListTestColumn(mem, values, pqarrow.WithStoreSchema())
			require.NoError(t, err)
			got := readListTestColumn(t, mem, encoded)
			defer got.Release()
			require.Equal(t, typ.ID(), got.DataType().ID())
			value, ok := got.DataType().(arrow.ListLikeType).ElemField().Metadata.GetValue("k")
			require.True(t, ok)
			require.Equal(t, "v", value)
		})
	}
}

func TestWriteNestedFiniteVector(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	vector := arrow.FixedSizeListOfField(2, arrow.Field{Name: "element", Type: arrow.PrimitiveTypes.Int32})
	for _, tc := range []struct {
		typ      arrow.DataType
		rows     string
		childIdx int
	}{
		{arrow.ListOf(vector), `[[[1, 2], null, [3, 4]], [], null]`, 0},
		{arrow.MapOf(arrow.BinaryTypes.String, vector), `[[{"key":"a","value":[1, 2]},{"key":"b","value":null}], [], null]`, 1},
	} {
		t.Run(tc.typ.Name(), func(t *testing.T) {
			values, _, err := array.FromJSON(mem, tc.typ, strings.NewReader(tc.rows))
			require.NoError(t, err)
			defer values.Release()
			encoded, err := writeListTestColumn(mem, values, pqarrow.WithFiniteVectorLogicalType())
			require.NoError(t, err)
			reader, err := file.NewParquetReader(bytes.NewReader(encoded))
			require.NoError(t, err)
			node := reader.MetaData().Schema.Root().Field(0).(*schema.GroupNode)
			require.NoError(t, reader.Close())
			logical, ok := node.Field(0).(*schema.GroupNode).Field(tc.childIdx).LogicalType().(schema.FiniteVectorLogicalType)
			require.True(t, ok)
			require.Equal(t, int32(2), logical.NumElements())
			got := readListTestColumn(t, mem, encoded)
			defer got.Release()
			require.True(t, array.Equal(values, got), "got %s, want %s", got, values)
		})
	}
}

func TestWriteFiniteVectorRecordPrefix(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	typ := arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Float32)
	sc := arrow.NewSchema([]arrow.Field{{Name: "v", Type: typ}}, nil)
	values, _, err := array.FromJSON(mem, typ, strings.NewReader(`[[0, 0], [1, 2], [3, 4], [5, "NaN"], [7, 8]]`))
	require.NoError(t, err)
	defer values.Release()
	col := array.NewSlice(values, 1, 5)
	defer col.Release()
	want := array.NewSlice(values, 1, 3)
	defer want.Release()

	for _, tc := range []struct {
		name  string
		write func(*pqarrow.FileWriter, arrow.RecordBatch) error
	}{
		{"Write", (*pqarrow.FileWriter).Write},
		{"WriteBuffered", (*pqarrow.FileWriter).WriteBuffered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sink bytes.Buffer
			props := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem),
				pqarrow.WithMaxConcurrency(1), pqarrow.WithFiniteVectorLogicalType(), pqarrow.WithStoreSchema())
			writer, err := pqarrow.NewFileWriter(sc, &sink, nil, props)
			require.NoError(t, err)
			defer writer.Close()

			write := func(rows int64) error {
				rec := array.NewRecordBatch(sc, []arrow.Array{col}, rows)
				defer rec.Release()
				return tc.write(writer, rec)
			}
			require.NoError(t, write(0))
			require.NoError(t, write(2))
			require.ErrorContains(t, write(3), "contains a non-finite element")
			require.NoError(t, writer.Close())

			got := readListTestColumn(t, mem, sink.Bytes())
			defer got.Release()
			require.True(t, array.Equal(want, got), "got %s, want %s", got, want)
		})
	}
}

func TestWriteSlicedFiniteVector(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	typ := arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Float32)
	values, _, err := array.FromJSON(mem, typ, strings.NewReader(`[[null, 0], [1, 2], null, [3, 4], [0, null]]`))
	require.NoError(t, err)
	defer values.Release()
	sliced := array.NewSlice(values, 1, 4)
	defer sliced.Release()
	encoded, err := writeListTestColumn(mem, sliced, pqarrow.WithFiniteVectorLogicalType(), pqarrow.WithStoreSchema())
	require.NoError(t, err)
	got := readListTestColumn(t, mem, encoded)
	defer got.Release()
	require.True(t, array.Equal(sliced, got), "got %s, want %s", got, sliced)
}

func TestWriteFiniteVectorFallsBackToList(t *testing.T) {
	for _, typ := range []*arrow.FixedSizeListType{
		arrow.FixedSizeListOf(3, arrow.BinaryTypes.String),
		arrow.FixedSizeListOf(3, arrow.FixedWidthTypes.Date32),
		arrow.FixedSizeListOf(3, arrow.FixedWidthTypes.Time32ms),
		arrow.FixedSizeListOf(3, arrow.FixedWidthTypes.Timestamp_us),
		arrow.FixedSizeListOf(3, &arrow.FixedSizeBinaryType{ByteWidth: 2}),
		arrow.FixedSizeListOf(3, arrow.Null),
		arrow.FixedSizeListOf(3, arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Float32)),
		arrow.FixedSizeListOf(3, &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Float32,
		}),
		arrow.FixedSizeListOf(0, arrow.PrimitiveTypes.Float32),
	} {
		t.Run(typ.String(), func(t *testing.T) {
			var sink bytes.Buffer
			sc := arrow.NewSchema([]arrow.Field{{Name: "v", Type: typ}}, nil)
			writer, err := pqarrow.NewFileWriter(sc, &sink, nil,
				pqarrow.NewArrowWriterProperties(pqarrow.WithFiniteVectorLogicalType()))
			require.NoError(t, err)
			require.NoError(t, writer.Close())
			reader, err := file.NewParquetReader(bytes.NewReader(sink.Bytes()))
			require.NoError(t, err)
			node := reader.MetaData().Schema.Root().Field(0)
			require.NoError(t, reader.Close())
			require.IsType(t, schema.ListLogicalType{}, node.LogicalType())
			require.Equal(t, schema.ConvertedTypes.List, node.ConvertedType())
		})
	}
}

func writeListTestColumn(mem memory.Allocator, values arrow.Array, opts ...pqarrow.WriterOption) ([]byte, error) {
	field := arrow.Field{Name: "v", Type: values.DataType(), Nullable: true}
	col := arrow.NewColumnFromArr(field, values)
	defer col.Release()
	table := array.NewTable(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Column{col}, int64(values.Len()))
	defer table.Release()
	var sink bytes.Buffer
	opts = append(opts, pqarrow.WithAllocator(mem))
	err := pqarrow.WriteTable(table, &sink, 2, parquet.NewWriterProperties(parquet.WithAllocator(mem)), pqarrow.NewArrowWriterProperties(opts...))
	return sink.Bytes(), err
}

func readListTestColumn(t *testing.T, mem memory.Allocator, encoded []byte) arrow.Array {
	t.Helper()
	result, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(encoded),
		parquet.NewReaderProperties(mem), pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	defer result.Release()
	values, err := array.Concatenate(result.Column(0).Data().Chunks(), mem)
	require.NoError(t, err)
	return values
}

func TestWriteFiniteVectorRejectsDictionaryArray(t *testing.T) {
	element := schema.NewFloat32Node("element", parquet.Repetitions.Required, -1)
	vector := schema.MustGroup(schema.FiniteVectorOf("v", element, parquet.Repetitions.Required, 2, -1))
	root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{vector}, -1))

	var sink bytes.Buffer
	writer := file.NewParquetWriter(&sink, root,
		file.WithWriterProps(parquet.NewWriterProperties(parquet.WithDictionaryDefault(false))))
	defer func() { require.NoError(t, writer.Close()) }()
	group, err := writer.AppendRowGroupChecked()
	require.NoError(t, err)
	column, err := group.NextColumn()
	require.NoError(t, err)

	mem := memory.DefaultAllocator
	indexBuilder := array.NewInt32Builder(mem)
	defer indexBuilder.Release()
	indexBuilder.AppendValues([]int32{0, 1}, nil)
	indices := indexBuilder.NewArray()
	defer indices.Release()
	valueBuilder := array.NewFloat32Builder(mem)
	defer valueBuilder.Release()
	valueBuilder.AppendValues([]float32{1, float32(math.NaN())}, nil)
	values := valueBuilder.NewArray()
	defer values.Release()
	dictionary := array.NewDictionaryArray(
		&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Float32},
		indices, values)
	defer dictionary.Release()

	props := pqarrow.DefaultWriterProps()
	ctx := pqarrow.NewArrowWriteContext(context.Background(), &props)
	err = pqarrow.WriteArrowToColumn(ctx, column, dictionary, []int16{1, 1}, []int16{0, 1}, false)
	require.ErrorIs(t, err, arrow.ErrInvalid)
	require.ErrorContains(t, err, "dictionary arrays are not supported for FINITE_VECTOR elements")
}
