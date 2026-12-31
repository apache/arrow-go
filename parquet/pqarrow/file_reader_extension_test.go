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
	"encoding/base64"
	"reflect"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/stretchr/testify/require"
)

type mismatchingExtensionType struct {
	arrow.ExtensionBase
	storageTypeCalls int
}

type mismatchingExtensionArray struct {
	array.ExtensionArrayBase
}

type stableExtensionType struct {
	arrow.ExtensionBase
}

type stableExtensionArray struct {
	array.ExtensionArrayBase
}

type panickingExtensionType struct {
	arrow.ExtensionBase
	beforePanic func()
}

func (t *panickingExtensionType) ArrayType() reflect.Type {
	if t.beforePanic != nil {
		t.beforePanic()
	}
	panic("malformed extension array type")
}

func (*panickingExtensionType) ExtensionName() string { return "test.panicking" }

func (*panickingExtensionType) ExtensionEquals(other arrow.ExtensionType) bool {
	_, ok := other.(*panickingExtensionType)
	return ok
}

func (*panickingExtensionType) Serialize() string { return "" }

func (*panickingExtensionType) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) {
	return &panickingExtensionType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32},
	}, nil
}

func (*stableExtensionType) ArrayType() reflect.Type {
	return reflect.TypeFor[stableExtensionArray]()
}

func (*stableExtensionType) ExtensionName() string { return "test.stable" }

func (t *stableExtensionType) ExtensionEquals(other arrow.ExtensionType) bool {
	o, ok := other.(*stableExtensionType)
	return ok && arrow.TypeEqual(t.StorageType(), o.StorageType())
}

func (*stableExtensionType) Serialize() string { return "" }

func (*stableExtensionType) Deserialize(storage arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return &stableExtensionType{
		ExtensionBase: arrow.ExtensionBase{Storage: storage},
	}, nil
}

func (t *mismatchingExtensionType) StorageType() arrow.DataType {
	t.storageTypeCalls++
	if t.storageTypeCalls > 2 {
		return arrow.PrimitiveTypes.Int64
	}
	return arrow.PrimitiveTypes.Int32
}

func (*mismatchingExtensionType) ArrayType() reflect.Type {
	return reflect.TypeFor[mismatchingExtensionArray]()
}

func (*mismatchingExtensionType) ExtensionName() string { return "test.mismatching" }

func (*mismatchingExtensionType) ExtensionEquals(other arrow.ExtensionType) bool {
	_, ok := other.(*mismatchingExtensionType)
	return ok
}

func (*mismatchingExtensionType) Serialize() string { return "" }

func (*mismatchingExtensionType) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) {
	return &mismatchingExtensionType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32},
	}, nil
}

type chunkedColumnReader struct {
	colReaderImpl
	chunks *arrow.Chunked
}

func (r *chunkedColumnReader) BuildArray(int64) (*arrow.Chunked, error) {
	return r.chunks, nil
}

func TestReadFiniteVectorRestoresStoredExtension(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	element := arrow.Field{Name: "element", Type: arrow.PrimitiveTypes.Int32}
	storage := arrow.FixedSizeListOfField(3, element)
	field := arrow.Field{Name: "v", Type: storage}
	physicalSchema := arrow.NewSchema([]arrow.Field{field}, nil)
	values, _, err := array.FromJSON(mem, storage, bytes.NewBufferString("[[1, 2, 3], [4, 5, 6]]"))
	require.NoError(t, err)
	defer values.Release()
	batch := array.NewRecordBatch(physicalSchema, []arrow.Array{values}, int64(values.Len()))
	defer batch.Release()

	vectorExt := &stableExtensionType{ExtensionBase: arrow.ExtensionBase{Storage: storage}}
	elementExt := &stableExtensionType{ExtensionBase: arrow.ExtensionBase{Storage: element.Type}}
	vectorWithExtensionElement := arrow.FixedSizeListOfField(3, arrow.Field{Name: element.Name, Type: elementExt})
	incompatibleExt := &stableExtensionType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.FixedSizeListOfField(2, element)},
	}
	require.NoError(t, arrow.RegisterExtensionType(vectorExt))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(vectorExt.ExtensionName()))
	}()

	for _, tc := range []struct {
		name   string
		stored arrow.DataType
		want   arrow.DataType
	}{
		{"vector extension", vectorExt, vectorExt},
		{"extension element", vectorWithExtensionElement, vectorWithExtensionElement},
		{"incompatible extension storage", incompatibleExt, storage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sink bytes.Buffer
			writer, err := NewFileWriter(physicalSchema, &sink, nil,
				NewArrowWriterProperties(WithFiniteVectorLogicalType(), WithAllocator(mem)))
			require.NoError(t, err)
			defer writer.Close()

			// Simulate a file whose Parquet column describes the storage and whose
			// saved Arrow schema describes the original extension.
			storedField := field
			storedField.Type = tc.stored
			storedSchema := arrow.NewSchema([]arrow.Field{storedField}, nil)
			serialized := flight.SerializeSchema(storedSchema, mem)
			require.NoError(t, writer.AppendKeyValueMetadata("ARROW:schema",
				base64.StdEncoding.EncodeToString(serialized)))
			require.NoError(t, writer.Write(batch))
			require.NoError(t, writer.Close())

			table, err := ReadTable(context.Background(), bytes.NewReader(sink.Bytes()), nil, ArrowReadProperties{}, mem)
			require.NoError(t, err)
			defer table.Release()
			got := table.Column(0).Data().Chunk(0)
			require.True(t, arrow.TypeEqual(tc.want, got.DataType()), "got %s, want %s", got.DataType(), tc.want)

			if ext, ok := got.(array.ExtensionArray); ok {
				got = ext.Storage()
			}
			gotElements := got.(*array.FixedSizeList).ListValues()
			if ext, ok := gotElements.(array.ExtensionArray); ok {
				gotElements = ext.Storage()
			}
			require.True(t, array.Equal(values.(*array.FixedSizeList).ListValues(), gotElements))
		})
	}
}

func TestExtensionReaderBuildArrayReleasesPartialChunksOnPanic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	b := array.NewInt32Builder(mem)
	b.Append(1)
	first := b.NewInt32Array()
	b.Append(2)
	second := b.NewInt32Array()
	b.Release()

	chunks := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{first, second})
	first.Release()
	second.Release()

	extType := &mismatchingExtensionType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32},
	}
	r := extensionReader{
		colReaderImpl: &chunkedColumnReader{chunks: chunks},
		fieldWithExt:  arrow.Field{Name: "extension", Type: extType},
	}

	require.Panics(t, func() {
		_, _ = r.BuildArray(0)
	})
	require.Zero(t, mem.CurrentAlloc())
}

func TestExtensionReaderBuildArrayReleasesChunks(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	b := array.NewInt32Builder(mem)
	b.Append(1)
	first := b.NewInt32Array()
	b.Append(2)
	second := b.NewInt32Array()
	b.Release()

	chunks := arrow.NewChunked(arrow.PrimitiveTypes.Int32, []arrow.Array{first, second})
	first.Release()
	second.Release()

	extType := &stableExtensionType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32},
	}
	r := extensionReader{
		colReaderImpl: &chunkedColumnReader{chunks: chunks},
		fieldWithExt:  arrow.Field{Name: "extension", Type: extType},
	}

	out, err := r.BuildArray(0)
	require.NoError(t, err)
	out.Release()
}

func TestReadRowGroupsSerialRecoversFromPanic(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewInt32Builder(mem)
	builder.Append(1)
	values := builder.NewInt32Array()
	builder.Release()
	defer values.Release()

	record := array.NewRecordBatch(schema, []arrow.Array{values}, 1)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := NewFileWriter(schema, &buf, nil, DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	parquetReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
		file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer parquetReader.Close()

	reader, err := NewFileReader(parquetReader, ArrowReadProperties{Parallel: false}, mem)
	require.NoError(t, err)
	reader.Manifest.Fields[0].Field.Type = &panickingExtensionType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32},
	}

	var table arrow.Table
	var readErr error
	require.NotPanics(t, func() {
		table, readErr = reader.ReadRowGroups(context.Background(), []int{0}, []int{0})
	})
	require.Nil(t, table)
	require.ErrorContains(t, readErr, "panic while reading")
	require.ErrorContains(t, readErr, "malformed extension array type")
}

func TestReadRowGroupsRecoversFromMultiplePanics(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		name := "serial"
		if parallel {
			name = "parallel"
		}
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			schema := arrow.NewSchema([]arrow.Field{
				{Name: "valid", Type: arrow.PrimitiveTypes.Int32},
				{Name: "invalid1", Type: arrow.PrimitiveTypes.Int32},
				{Name: "invalid2", Type: arrow.PrimitiveTypes.Int32},
			}, nil)
			builder := array.NewInt32Builder(mem)
			builder.Append(1)
			values := builder.NewInt32Array()
			builder.Release()
			defer values.Release()
			record := array.NewRecordBatch(schema, []arrow.Array{values, values, values}, 1)
			defer record.Release()

			var buf bytes.Buffer
			writer, err := NewFileWriter(schema, &buf, nil, DefaultWriterProps())
			require.NoError(t, err)
			require.NoError(t, writer.Write(record))
			require.NoError(t, writer.Close())

			parquetReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
				file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer parquetReader.Close()
			reader, err := NewFileReader(parquetReader, ArrowReadProperties{Parallel: parallel}, mem)
			require.NoError(t, err)

			var ready sync.WaitGroup
			ready.Add(2)
			typ := &panickingExtensionType{
				ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32},
			}
			if parallel {
				typ.beforePanic = func() {
					ready.Done()
					ready.Wait()
				}
			}
			reader.Manifest.Fields[1].Field.Type = typ
			reader.Manifest.Fields[2].Field.Type = typ

			var table arrow.Table
			var readErr error
			require.NotPanics(t, func() {
				table, readErr = reader.ReadTable(context.Background())
			})
			require.Nil(t, table)
			require.ErrorContains(t, readErr, "panic while reading")
			require.ErrorContains(t, readErr, "malformed extension array type")
		})
	}
}

type cancelingExtensionType struct {
	stableExtensionType
	cancel context.CancelFunc
}

func (t *cancelingExtensionType) ArrayType() reflect.Type {
	t.cancel()
	return reflect.TypeFor[stableExtensionArray]()
}

func TestReadRowGroupsCanceledDuringFinalColumn(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewInt32Builder(mem)
	builder.Append(1)
	values := builder.NewInt32Array()
	builder.Release()
	defer values.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{values}, 1)
	defer record.Release()

	var buf bytes.Buffer
	writer, err := NewFileWriter(schema, &buf, nil, DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	for _, parallel := range []bool{false, true} {
		name := "serial"
		if parallel {
			name = "parallel"
		}
		t.Run(name, func(t *testing.T) {
			parquetReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
				file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer parquetReader.Close()
			reader, err := NewFileReader(parquetReader, ArrowReadProperties{Parallel: parallel}, mem)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reader.Manifest.Fields[0].Field.Type = &cancelingExtensionType{
				stableExtensionType: stableExtensionType{
					ExtensionBase: arrow.ExtensionBase{Storage: arrow.PrimitiveTypes.Int32},
				},
				cancel: cancel,
			}

			table, err := reader.ReadTable(ctx)
			if table != nil {
				defer table.Release()
			}
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, table)
		})
	}
}

func TestReadProjectedStructExcludingExtensionChild(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	vt := extensions.NewDefaultVariantType()
	schema := arrow.NewSchema([]arrow.Field{
		{
			Name: "wrapper",
			Type: arrow.StructOf(
				arrow.Field{Name: "ext", Type: vt, Nullable: true},
				arrow.Field{Name: "keep1", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
				arrow.Field{Name: "ext_list", Type: arrow.ListOf(vt), Nullable: true},
				arrow.Field{Name: "keep2", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			),
			Nullable: true,
		},
	}, nil)

	rb := array.NewRecordBuilder(mem, schema)
	defer rb.Release()

	wrapperB := rb.Field(0).(*array.StructBuilder)
	wrapperB.Append(true)
	wrapperB.FieldBuilder(0).(*extensions.VariantBuilder).AppendNull()
	wrapperB.FieldBuilder(1).(*array.Int32Builder).Append(42)

	extListB := wrapperB.FieldBuilder(2).(*array.ListBuilder)
	extListB.Append(true)
	extListB.ValueBuilder().(*extensions.VariantBuilder).AppendNull()
	wrapperB.FieldBuilder(3).(*array.Int32Builder).Append(99)

	rec := rb.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	writer, err := NewFileWriter(schema, &buf, nil, NewArrowWriterProperties(WithStoreSchema()))
	require.NoError(t, err)
	require.NoError(t, writer.Write(rec))
	require.NoError(t, writer.Close())

	for _, parallel := range []bool{false, true} {
		name := "serial"
		props := ArrowReadProperties{Parallel: false}
		if parallel {
			name = "parallel"
			props = ArrowReadProperties{Parallel: true, MaxConcurrency: 2}
		}
		t.Run(name, func(t *testing.T) {
			pqReader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
				file.WithReadProps(parquet.NewReaderProperties(mem)))
			require.NoError(t, err)
			defer pqReader.Close()

			reader, err := NewFileReader(pqReader, props, mem)
			require.NoError(t, err)

			// Columns 2 and 5 are wrapper.keep1 and wrapper.keep2;
			// wrapper.ext (0, 1) and wrapper.ext_list (3, 4) are excluded.
			selectedCols := []int{2, 5}

			tbl, err := reader.ReadRowGroups(context.Background(), selectedCols, []int{0})
			require.NoError(t, err)
			defer tbl.Release()

			require.EqualValues(t, 1, tbl.NumRows())
			require.EqualValues(t, 1, tbl.NumCols())
			wrapperField := tbl.Schema().Field(0)
			wrapperType, ok := wrapperField.Type.(*arrow.StructType)
			require.True(t, ok)
			require.Equal(t, 2, wrapperType.NumFields())
			require.Equal(t, "keep1", wrapperType.Field(0).Name)
			require.Equal(t, "keep2", wrapperType.Field(1).Name)

			tblStruct := tbl.Column(0).Data().Chunk(0).(*array.Struct)
			require.Equal(t, int32(42), tblStruct.Field(0).(*array.Int32).Value(0))
			require.Equal(t, int32(99), tblStruct.Field(1).(*array.Int32).Value(0))

			rr, err := reader.GetRecordReader(context.Background(), selectedCols, []int{0})
			require.NoError(t, err)
			defer rr.Release()

			require.True(t, rr.Next())
			batch := rr.RecordBatch()
			require.EqualValues(t, 1, batch.NumRows())
			require.EqualValues(t, 1, batch.NumCols())
			batchStruct := batch.Column(0).(*array.Struct)
			require.Equal(t, int32(42), batchStruct.Field(0).(*array.Int32).Value(0))
			require.Equal(t, int32(99), batchStruct.Field(1).(*array.Int32).Value(0))
			require.False(t, rr.Next())
			require.NoError(t, rr.Err())
		})
	}
}

func TestReadDictInExtensionStorage(t *testing.T) {
	// A stored annotation on the child should not turn an explicit dictionary
	// read into a storage type mismatch when the index types differ.
	stored := arrow.Field{
		Name:     "label",
		Type:     &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String},
		Metadata: arrow.MetadataFrom(map[string]string{"codebook": "v2"}),
	}
	ext := &stableExtensionType{arrow.ExtensionBase{Storage: arrow.StructOf(stored)}}
	child := arrow.Field{Name: "label", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}}
	requested := arrow.StructOf(child)
	inferred := &SchemaField{
		Field:    &arrow.Field{Type: requested},
		Children: []SchemaField{{Field: &child}},
	}

	_, err := applyOriginalMetadata(arrow.Field{Type: ext}, inferred)
	require.NoError(t, err)
	require.True(t, arrow.TypeEqual(requested, inferred.Field.Type))
}
