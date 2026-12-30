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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

const (
	manifestTestRows = 64
	manifestTestCols = 4
)

func buildManifestTestParquet(t *testing.T, mem memory.Allocator) []byte {
	t.Helper()

	meta := arrow.NewMetadata([]string{"custom_key"}, []string{"custom_value"})
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
		{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
		{
			Name:     "tags",
			Type:     arrow.ListOf(arrow.BinaryTypes.String),
			Nullable: true,
		},
		{
			Name: "details",
			Type: arrow.StructOf(
				arrow.Field{Name: "score", Type: arrow.PrimitiveTypes.Float64, Nullable: false},
				arrow.Field{Name: "active", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
			),
			Nullable: true,
		},
	}, &meta)

	rb := array.NewRecordBuilder(mem, sc)
	defer rb.Release()

	idBuilder := rb.Field(0).(*array.Int64Builder)
	labelBuilder := rb.Field(1).(*array.StringBuilder)
	tagsBuilder := rb.Field(2).(*array.ListBuilder)
	tagValues := tagsBuilder.ValueBuilder().(*array.StringBuilder)
	detailsBuilder := rb.Field(3).(*array.StructBuilder)
	scoreBuilder := detailsBuilder.FieldBuilder(0).(*array.Float64Builder)
	activeBuilder := detailsBuilder.FieldBuilder(1).(*array.BooleanBuilder)

	labels := []string{"alpha", "beta", "gamma", "delta"}
	for i := range manifestTestRows {
		idBuilder.Append(int64(i))
		if i%5 == 0 {
			labelBuilder.AppendNull()
		} else {
			labelBuilder.Append(labels[i%len(labels)])
		}

		tagsBuilder.Append(true)
		tagValues.Append(fmt.Sprintf("tag_%d", i%3))
		tagValues.Append(fmt.Sprintf("tag_%d", (i+1)%3))

		detailsBuilder.Append(true)
		scoreBuilder.Append(float64(i) * 1.5)
		activeBuilder.Append(i%2 == 0)
	}

	rec := rb.NewRecordBatch()
	defer rec.Release()

	tbl := array.NewTableFromRecords(sc, []arrow.RecordBatch{rec})
	defer tbl.Release()

	var buf bytes.Buffer
	writerProps := parquet.NewWriterProperties(parquet.WithDictionaryDefault(true))
	arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema())
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, 32, writerProps, arrowProps))

	return buf.Bytes()
}

func openSchemaParquet(t *testing.T, sc *arrow.Schema) *file.Reader {
	t.Helper()

	var buf bytes.Buffer
	fw, err := pqarrow.NewFileWriter(sc, &buf, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, fw.Close())

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = pf.Close() })
	return pf
}

func TestSchemaManifestSchemaNilAndEmpty(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	var nilManifest *pqarrow.SchemaManifest
	assert.Nil(t, nilManifest.Schema())

	emptyManifest := &pqarrow.SchemaManifest{}
	emptySchema := emptyManifest.Schema()
	require.NotNil(t, emptySchema)
	assert.Equal(t, 0, emptySchema.NumFields())

	t.Run("uninitialized field entries return nil", func(t *testing.T) {
		nilFieldManifest := &pqarrow.SchemaManifest{Fields: []pqarrow.SchemaField{{}}}
		assert.Nil(t, nilFieldManifest.Schema())

		nilTypeManifest := &pqarrow.SchemaManifest{
			Fields: []pqarrow.SchemaField{{Field: &arrow.Field{Name: "bad"}}},
		}
		assert.Nil(t, nilTypeManifest.Schema())
	})

	t.Run("FileReader.Schema falls back on malformed manifest", func(t *testing.T) {
		data := buildManifestTestParquet(t, mem)
		pf, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer pf.Close()

		fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
		require.NoError(t, err)

		wantSchema, err := fr.Schema()
		require.NoError(t, err)

		fr.Manifest = &pqarrow.SchemaManifest{Fields: []pqarrow.SchemaField{{}}}
		gotSchema, err := fr.Schema()
		require.NoError(t, err)
		assert.Truef(t, wantSchema.Equal(gotSchema), "schemas differ:\nwant: %s\ngot:  %s", wantSchema, gotSchema)
	})
}

func TestNewFileReaderWithManifestParity(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	data := buildManifestTestParquet(t, mem)

	dictProps := pqarrow.ArrowReadProperties{BatchSize: 16}
	dictProps.SetReadDict(1, true) // "label" string column

	cases := []struct {
		name           string
		baseProps      pqarrow.ArrowReadProperties
		reopenProps    pqarrow.ArrowReadProperties
		expectDictCol1 bool
	}{
		{
			name:        "default",
			baseProps:   pqarrow.ArrowReadProperties{BatchSize: 16},
			reopenProps: pqarrow.ArrowReadProperties{BatchSize: 16},
		},
		{
			name:           "read_dict",
			baseProps:      dictProps,
			reopenProps:    pqarrow.ArrowReadProperties{BatchSize: 16},
			expectDictCol1: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pf1, err := file.NewParquetReader(bytes.NewReader(data))
			require.NoError(t, err)
			defer pf1.Close()

			fr1, err := pqarrow.NewFileReader(pf1, tc.baseProps, mem)
			require.NoError(t, err)

			pf2, err := file.NewParquetReader(bytes.NewReader(data), file.WithMetadata(pf1.MetaData()))
			require.NoError(t, err)
			defer pf2.Close()

			fr2, err := pqarrow.NewFileReaderWithManifest(pf2, fr1.Manifest, tc.reopenProps, mem)
			require.NoError(t, err)

			sc1, err := fr1.Schema()
			require.NoError(t, err)
			sc2, err := fr2.Schema()
			require.NoError(t, err)
			if tc.expectDictCol1 {
				assert.Equal(t, arrow.DICTIONARY, sc1.Field(1).Type.ID())
			}
			assert.Truef(t, sc1.Equal(sc2), "schemas differ:\nwant: %s\ngot:  %s", sc1, sc2)
			assert.Equal(t, sc1.Metadata().ToMap(), sc2.Metadata().ToMap())
			assert.True(t, sc2.Equal(fr1.Manifest.Schema()))

			ctx := context.Background()
			tbl1, err := fr1.ReadTable(ctx)
			require.NoError(t, err)
			defer tbl1.Release()

			tbl2, err := fr2.ReadTable(ctx)
			require.NoError(t, err)
			defer tbl2.Release()

			assert.Truef(t, array.TableEqual(tbl1, tbl2), "ReadTable mismatch:\nwant: %s\ngot:  %s", tbl1, tbl2)
			assert.Equal(t, int64(manifestTestRows), tbl2.NumRows())
			assert.Equal(t, int64(manifestTestCols), tbl2.NumCols())

			rr1, err := fr1.GetRecordReader(ctx, nil, nil)
			require.NoError(t, err)
			defer rr1.Release()

			rr2, err := fr2.GetRecordReader(ctx, nil, nil)
			require.NoError(t, err)
			defer rr2.Release()

			recTbl1, err := readAllBatchesAsTable(rr1)
			require.NoError(t, err)
			defer recTbl1.Release()

			recTbl2, err := readAllBatchesAsTable(rr2)
			require.NoError(t, err)
			defer recTbl2.Release()

			assert.Truef(t, array.TableEqual(recTbl1, recTbl2), "GetRecordReader mismatch:\nwant: %s\ngot:  %s", recTbl1, recTbl2)
		})
	}
}

func TestProjectedSchemaMetadata(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	data := buildManifestTestParquet(t, mem)
	pf, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer pf.Close()

	ctx := context.Background()
	want := map[string]string{"custom_key": "custom_value"}
	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprintf("parallel=%t", parallel), func(t *testing.T) {
			reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{Parallel: parallel}, mem)
			require.NoError(t, err)
			sc, err := reader.Schema()
			require.NoError(t, err)
			require.Equal(t, want, sc.Metadata().ToMap())

			tbl, err := reader.ReadRowGroups(ctx, []int{0, 1}, []int{0})
			require.NoError(t, err)
			defer tbl.Release()
			assert.EqualValues(t, 2, tbl.NumCols())
			assert.Equal(t, want, tbl.Schema().Metadata().ToMap())

			rr, err := reader.GetRecordReader(ctx, []int{0, 1}, []int{0})
			require.NoError(t, err)
			defer rr.Release()
			assert.Equal(t, want, rr.Schema().Metadata().ToMap())
			require.True(t, rr.Next())
			assert.Equal(t, want, rr.RecordBatch().Schema().Metadata().ToMap())
		})
	}
}

func TestNewFileReaderWithManifestNilAllocator(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	data := buildManifestTestParquet(t, mem)

	pf, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer pf.Close()

	manifest, err := pqarrow.NewSchemaManifest(pf.MetaData().Schema, pf.MetaData().KeyValueMetadata(), nil)
	require.NoError(t, err)

	fr, err := pqarrow.NewFileReaderWithManifest(pf, manifest, pqarrow.ArrowReadProperties{}, nil)
	require.NoError(t, err)

	tbl, err := fr.ReadTable(context.Background())
	require.NoError(t, err)
	defer tbl.Release()
	assert.Equal(t, int64(manifestTestRows), tbl.NumRows())
	assert.Equal(t, int64(manifestTestCols), tbl.NumCols())
}

func TestNewFileReaderWithManifestValidation(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	data := buildManifestTestParquet(t, mem)

	pf, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer pf.Close()

	manifest, err := pqarrow.NewSchemaManifest(pf.MetaData().Schema, pf.MetaData().KeyValueMetadata(), nil)
	require.NoError(t, err)

	pfOther := openSchemaParquet(t, arrow.NewSchema([]arrow.Field{
		{Name: "other", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
	}, nil))

	pfFlat := openSchemaParquet(t, arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "b", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
	}, nil))
	flatManifest, err := pqarrow.NewSchemaManifest(pfFlat.MetaData().Schema, pfFlat.MetaData().KeyValueMetadata(), nil)
	require.NoError(t, err)

	pfStruct := openSchemaParquet(t, arrow.NewSchema([]arrow.Field{
		{
			Name: "s",
			Type: arrow.StructOf(
				arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
				arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
			),
			Nullable: false,
		},
	}, nil))

	invalidCases := []struct {
		name     string
		rdr      *file.Reader
		manifest *pqarrow.SchemaManifest
	}{
		{name: "nil reader", rdr: nil, manifest: manifest},
		{name: "nil manifest", rdr: pf, manifest: nil},
		{name: "uninitialized manifest", rdr: pf, manifest: &pqarrow.SchemaManifest{}},
		{name: "mismatched schema", rdr: pfOther, manifest: manifest},
		{name: "same leaves different group structure", rdr: pfStruct, manifest: flatManifest},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			fr, err := pqarrow.NewFileReaderWithManifest(tc.rdr, tc.manifest, pqarrow.ArrowReadProperties{}, mem)
			assert.Nil(t, fr)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
		})
	}

	t.Run("distinct but equal FileMetaData schema accepted", func(t *testing.T) {
		frBase, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
		require.NoError(t, err)
		wantTbl, err := frBase.ReadTable(context.Background())
		require.NoError(t, err)
		defer wantTbl.Release()

		pfDistinct, err := file.NewParquetReader(bytes.NewReader(data))
		require.NoError(t, err)
		defer pfDistinct.Close()

		require.NotSame(t, pf.MetaData().Schema, pfDistinct.MetaData().Schema)

		fr, err := pqarrow.NewFileReaderWithManifest(pfDistinct, manifest, pqarrow.ArrowReadProperties{}, mem)
		require.NoError(t, err)

		tbl, err := fr.ReadTable(context.Background())
		require.NoError(t, err)
		defer tbl.Release()
		assert.Truef(t, array.TableEqual(wantTbl, tbl), "table mismatch:\nwant: %s\ngot:  %s", wantTbl, tbl)
	})
}

func TestNewFileReaderWithManifestConcurrent(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	data := buildManifestTestParquet(t, mem)

	pfInit, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	cachedMeta := pfInit.MetaData()
	frInit, err := pqarrow.NewFileReader(pfInit, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)
	wantSchema, err := frInit.Schema()
	require.NoError(t, err)
	wantTable, err := frInit.ReadTable(context.Background())
	require.NoError(t, err)
	defer wantTable.Release()
	sharedManifest := frInit.Manifest
	require.NoError(t, pfInit.Close())

	const workers = 8
	g, ctx := errgroup.WithContext(context.Background())
	for workerIdx := range workers {
		g.Go(func() error {
			pf, err := file.NewParquetReader(bytes.NewReader(data), file.WithMetadata(cachedMeta))
			if err != nil {
				return err
			}
			defer pf.Close()

			props := pqarrow.ArrowReadProperties{
				Parallel:  workerIdx%2 == 0,
				BatchSize: 16,
			}
			fr, err := pqarrow.NewFileReaderWithManifest(pf, sharedManifest, props, mem)
			if err != nil {
				return err
			}

			sc, err := fr.Schema()
			if err != nil {
				return err
			}
			if !sc.Equal(wantSchema) {
				return fmt.Errorf("worker %d: schema mismatch", workerIdx)
			}

			colField, err := fr.Manifest.GetColumnField(0)
			if err != nil {
				return err
			}
			_ = fr.Manifest.GetParent(colField)
			if _, err := fr.Manifest.GetFieldIndices([]int{0, 1}); err != nil {
				return err
			}

			tbl, err := fr.ReadTable(ctx)
			if err != nil {
				return err
			}
			defer tbl.Release()
			if !array.TableEqual(wantTable, tbl) {
				return fmt.Errorf("worker %d: table mismatch", workerIdx)
			}

			rr, err := fr.GetRecordReader(ctx, []int{0, 1}, nil)
			if err != nil {
				return err
			}
			defer rr.Release()

			var totalRows int64
			for rr.Next() {
				totalRows += rr.RecordBatch().NumRows()
			}
			if err := rr.Err(); err != nil {
				return err
			}
			if totalRows != wantTable.NumRows() {
				return fmt.Errorf("worker %d: got %d rows, want %d", workerIdx, totalRows, wantTable.NumRows())
			}

			return nil
		})
	}

	require.NoError(t, g.Wait())
}
