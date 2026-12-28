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
	"encoding/base64"
	"errors"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testGeometryType struct {
	arrow.ExtensionBase
	logical schema.LogicalType
}

type testGeometryArray struct {
	array.ExtensionArrayBase
}

type testFailingGeometryType struct {
	arrow.ExtensionBase
}

func newTestGeometryType(logical schema.LogicalType) *testGeometryType {
	return &testGeometryType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.BinaryTypes.Binary},
		logical:       logical,
	}
}

func newTestFailingGeometryType() *testFailingGeometryType {
	return &testFailingGeometryType{
		ExtensionBase: arrow.ExtensionBase{Storage: arrow.BinaryTypes.Binary},
	}
}

func (*testGeometryType) ArrayType() reflect.Type {
	return reflect.TypeFor[testGeometryArray]()
}

func (*testFailingGeometryType) ArrayType() reflect.Type {
	return reflect.TypeFor[testGeometryArray]()
}

func (*testGeometryType) ExtensionName() string {
	return "test.geospatial"
}

func (*testFailingGeometryType) ExtensionName() string {
	return "test.failing_geospatial"
}

func (t *testGeometryType) ExtensionEquals(other arrow.ExtensionType) bool {
	rhs, ok := other.(*testGeometryType)
	return ok && t.ExtensionName() == rhs.ExtensionName() && t.logical.Equals(rhs.logical)
}

func (t *testFailingGeometryType) ExtensionEquals(other arrow.ExtensionType) bool {
	_, ok := other.(*testFailingGeometryType)
	return ok
}

func (*testGeometryType) Serialize() string {
	return ""
}

func (*testFailingGeometryType) Serialize() string {
	return ""
}

func (*testGeometryType) Deserialize(storageType arrow.DataType, data string) (arrow.ExtensionType, error) {
	return newTestGeometryType(schema.GeometryLogicalType{}), nil
}

func (*testFailingGeometryType) Deserialize(storageType arrow.DataType, data string) (arrow.ExtensionType, error) {
	return newTestFailingGeometryType(), nil
}

func (*testGeometryType) ArrowTypeFromParquet(logical schema.LogicalType, storageType arrow.DataType) (arrow.ExtensionType, error) {
	if !arrow.TypeEqual(storageType, arrow.BinaryTypes.Binary) {
		return nil, nil
	}
	switch logical.(type) {
	case schema.GeometryLogicalType, schema.GeographyLogicalType:
		return newTestGeometryType(logical), nil
	default:
		return nil, nil
	}
}

func (*testFailingGeometryType) ArrowTypeFromParquet(logical schema.LogicalType, storageType arrow.DataType) (arrow.ExtensionType, error) {
	return nil, errors.New("not my geospatial logical type")
}

func (t *testGeometryType) ParquetLogicalType() schema.LogicalType {
	return t.logical
}

var (
	_ pqarrow.ExtensionCustomParquetType   = (*testGeometryType)(nil)
	_ pqarrow.ExtensionCustomArrowReadType = (*testGeometryType)(nil)
	_ pqarrow.ExtensionCustomArrowReadType = (*testFailingGeometryType)(nil)
)

func TestGetOriginSchemaBase64(t *testing.T) {
	uuidType := extensions.NewUUIDType()
	md := arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"-1"})
	extMd := arrow.NewMetadata([]string{ipc.ExtensionMetadataKeyName, ipc.ExtensionTypeKeyName, "PARQUET:field_id"}, []string{uuidType.Serialize(), uuidType.ExtensionName(), "-1"})
	origArrSc := arrow.NewSchema([]arrow.Field{
		{Name: "f1", Type: arrow.BinaryTypes.String, Metadata: md},
		{Name: "f2", Type: arrow.PrimitiveTypes.Int64, Metadata: md},
		{Name: "uuid", Type: uuidType, Metadata: extMd},
	}, nil)

	arrSerializedSc := flight.SerializeSchema(origArrSc, memory.DefaultAllocator)
	pqschema, err := pqarrow.ToParquet(origArrSc, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	tests := []struct {
		name string
		enc  *base64.Encoding
	}{
		{"raw", base64.RawStdEncoding},
		{"std", base64.StdEncoding},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kv := metadata.NewKeyValueMetadata()
			kv.Append("ARROW:schema", tt.enc.EncodeToString(arrSerializedSc))
			arrsc, err := pqarrow.FromParquet(pqschema, nil, kv)
			assert.NoError(t, err)
			assert.True(t, origArrSc.Equal(arrsc))
		})
	}
}

func TestRestoreDurationFromStoredSchema(t *testing.T) {
	pqNode := schema.MustPrimitive(schema.NewPrimitiveNode(
		"duration", parquet.Repetitions.Optional, parquet.Types.Int64, -1, -1,
	))
	pqSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode(
		"schema", parquet.Repetitions.Required, schema.FieldList{pqNode}, -1,
	)))

	for _, unit := range []arrow.TimeUnit{
		arrow.Second,
		arrow.Millisecond,
		arrow.Microsecond,
		arrow.Nanosecond,
	} {
		t.Run(unit.String(), func(t *testing.T) {
			origin := arrow.NewSchema([]arrow.Field{{
				Name:     "duration",
				Type:     &arrow.DurationType{Unit: unit},
				Nullable: true,
			}}, nil)
			serialized := flight.SerializeSchema(origin, memory.DefaultAllocator)
			kv := metadata.NewKeyValueMetadata()
			kv.Append("ARROW:schema", base64.StdEncoding.EncodeToString(serialized))

			got, err := pqarrow.FromParquet(pqSchema, nil, kv)
			require.NoError(t, err)
			require.Equal(t, 1, got.NumFields())
			assert.True(t, arrow.TypeEqual(origin.Field(0).Type, got.Field(0).Type),
				"expected %s, got %s", origin.Field(0).Type, got.Field(0).Type)
		})
	}
}

// The writer coerces seconds to milliseconds, and nanoseconds to microseconds for
// Parquet 1.0. Reading back must keep the stored unit and restore the original time zone.
func TestRestoreTimestampTimeZoneWithCoercedUnit(t *testing.T) {
	const tz = "America/New_York"
	tests := []struct {
		name  string
		unit  arrow.TimeUnit
		props *parquet.WriterProperties
		want  arrow.DataType
		vals  []arrow.Timestamp
	}{
		{"seconds", arrow.Second, nil,
			&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: tz}, []arrow.Timestamp{0, 1000000}},
		{"milliseconds", arrow.Millisecond, nil,
			&arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: tz}, []arrow.Timestamp{0, 1000}},
		{"nanoseconds v1", arrow.Nanosecond, parquet.NewWriterProperties(parquet.WithVersion(parquet.V1_0)),
			&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: tz}, []arrow.Timestamp{0, 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			dt := &arrow.TimestampType{Unit: tt.unit, TimeZone: tz}
			sc := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: dt, Nullable: true}}, nil)
			bldr := array.NewRecordBuilder(mem, sc)
			defer bldr.Release()
			bldr.Field(0).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{0, 1000}, nil)
			rec := bldr.NewRecordBatch()
			defer rec.Release()

			var buf bytes.Buffer
			w, err := pqarrow.NewFileWriter(sc, &buf, tt.props, pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
			require.NoError(t, err)
			require.NoError(t, w.Write(rec))
			require.NoError(t, w.Close())

			tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(buf.Bytes()), nil, pqarrow.ArrowReadProperties{}, mem)
			require.NoError(t, err)
			defer tbl.Release()

			require.True(t, arrow.TypeEqual(tt.want, tbl.Column(0).DataType()), "got %s", tbl.Column(0).DataType())
			col := tbl.Column(0).Data().Chunk(0).(*array.Timestamp)
			assert.Equal(t, tt.vals, col.TimestampValues())
		})
	}
}

// Parquet has no duration type. pyarrow, pandas timedelta64 columns and arrow-rs store a
// duration as a plain INT64 column and keep the Arrow type in the ARROW:schema metadata,
// which the reader uses to restore it. Build a file with that layout and read it back.
func TestReadDurationFromStoredSchema(t *testing.T) {
	for _, unit := range []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond} {
		t.Run(unit.String(), func(t *testing.T) {
			dtype := &arrow.DurationType{Unit: unit}
			stored := arrow.NewSchema([]arrow.Field{{Name: "d", Type: dtype, Nullable: true}}, nil)
			kv := metadata.NewKeyValueMetadata()
			kv.Append("ARROW:schema", base64.StdEncoding.EncodeToString(flight.SerializeSchema(stored, memory.DefaultAllocator)))

			root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
				schema.MustPrimitive(schema.NewPrimitiveNode("d", parquet.Repetitions.Optional, parquet.Types.Int64, -1, -1)),
			}, -1))
			var buf bytes.Buffer
			writer := file.NewParquetWriter(&buf, root, file.WithWriteMetadata(kv))
			rgw, err := writer.AppendRowGroupChecked()
			require.NoError(t, err)
			cw, err := rgw.NextColumn()
			require.NoError(t, err)
			_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 3}, []int16{1, 0, 1}, nil)
			require.NoError(t, err)
			require.NoError(t, cw.Close())
			require.NoError(t, rgw.Close())
			require.NoError(t, writer.Close())

			rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			defer rdr.Close()
			fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
			require.NoError(t, err)
			tbl, err := fr.ReadTable(context.Background())
			require.NoError(t, err)
			defer tbl.Release()

			require.True(t, arrow.TypeEqual(dtype, tbl.Column(0).DataType()), "got %s", tbl.Column(0).DataType())
			col := tbl.Column(0).Data().Chunk(0).(*array.Duration)
			require.Equal(t, 3, col.Len())
			assert.Equal(t, arrow.Duration(1), col.Value(0))
			assert.True(t, col.IsNull(1))
			assert.Equal(t, arrow.Duration(3), col.Value(2))
		})
	}
}

func TestGetOriginSchemaUnregisteredExtension(t *testing.T) {
	uuidType := extensions.NewUUIDType()
	md := arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"-1"})
	origArrSc := arrow.NewSchema([]arrow.Field{
		{Name: "f1", Type: arrow.BinaryTypes.String, Metadata: md},
		{Name: "f2", Type: arrow.PrimitiveTypes.Int64, Metadata: md},
		{Name: "uuid", Type: uuidType, Metadata: md},
	}, nil)
	pqschema, err := pqarrow.ToParquet(origArrSc, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	arrSerializedSc := flight.SerializeSchema(origArrSc, memory.DefaultAllocator)
	kv := metadata.NewKeyValueMetadata()
	kv.Append("ARROW:schema", base64.StdEncoding.EncodeToString(arrSerializedSc))

	arrow.UnregisterExtensionType(uuidType.ExtensionName())
	defer arrow.RegisterExtensionType(uuidType)
	arrsc, err := pqarrow.FromParquet(pqschema, nil, kv)
	require.NoError(t, err)

	extMd := arrow.NewMetadata([]string{ipc.ExtensionMetadataKeyName, ipc.ExtensionTypeKeyName, "PARQUET:field_id"},
		[]string{uuidType.Serialize(), uuidType.ExtensionName(), "-1"})
	expArrSc := arrow.NewSchema([]arrow.Field{
		{Name: "f1", Type: arrow.BinaryTypes.String, Metadata: md},
		{Name: "f2", Type: arrow.PrimitiveTypes.Int64, Metadata: md},
		{Name: "uuid", Type: uuidType.StorageType(), Metadata: extMd},
	}, nil)

	assert.Truef(t, expArrSc.Equal(arrsc), "expected: %s\ngot: %s", expArrSc, arrsc)
}

// TestFromParquetGeospatialRegisteredExtension verifies that Parquet Geometry and
// Geography logical byte-array columns are mapped to a registered Arrow extension
// type when the extension opts into Parquet logical type conversion.
func TestFromParquetGeospatialRegisteredExtension(t *testing.T) {
	geoType := newTestGeometryType(schema.GeometryLogicalType{})
	require.NoError(t, arrow.RegisterExtensionType(geoType))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(geoType.ExtensionName()))
	}()

	geometryLogical := schema.GeometryLogicalType{Crs: "EPSG:4326"}
	geographyLogical := schema.GeographyLogicalType{Crs: "OGC:CRS84", Algorithm: schema.GeographyEdgeKarney}
	geomNode := schema.Must(schema.NewPrimitiveNodeLogical("geometry", parquet.Repetitions.Optional,
		geometryLogical, parquet.Types.ByteArray, -1, -1))
	geogNode := schema.Must(schema.NewPrimitiveNodeLogical("geography", parquet.Repetitions.Optional,
		geographyLogical, parquet.Types.ByteArray, -1, -1))
	pqschema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{geomNode, geogNode}, -1)))

	arrsc, err := pqarrow.FromParquet(pqschema, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 2, arrsc.NumFields())

	for i, logical := range []schema.LogicalType{geometryLogical, geographyLogical} {
		require.Equal(t, arrow.EXTENSION, arrsc.Field(i).Type.ID())
		extType, ok := arrsc.Field(i).Type.(*testGeometryType)
		require.True(t, ok)
		assert.True(t, logical.Equals(extType.logical))
		assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.Binary, extType.StorageType()))
	}
}

func TestFromParquetGeospatialNoRegisteredExtensionFallsBackToBinary(t *testing.T) {
	geometryLogical := schema.GeometryLogicalType{Crs: "EPSG:4326"}
	geomNode := schema.Must(schema.NewPrimitiveNodeLogical("geometry", parquet.Repetitions.Optional,
		geometryLogical, parquet.Types.ByteArray, -1, -1))
	pqschema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{geomNode}, -1)))

	arrsc, err := pqarrow.FromParquet(pqschema, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, arrsc.NumFields())
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.Binary, arrsc.Field(0).Type))
}

func TestFromParquetGeospatialRegisteredExtensionContinuesAfterConverterError(t *testing.T) {
	failingType := newTestFailingGeometryType()
	require.NoError(t, arrow.RegisterExtensionType(failingType))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(failingType.ExtensionName()))
	}()

	geoType := newTestGeometryType(schema.GeometryLogicalType{})
	require.NoError(t, arrow.RegisterExtensionType(geoType))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(geoType.ExtensionName()))
	}()

	geometryLogical := schema.GeometryLogicalType{Crs: "EPSG:4326"}
	geomNode := schema.Must(schema.NewPrimitiveNodeLogical("geometry", parquet.Repetitions.Optional,
		geometryLogical, parquet.Types.ByteArray, -1, -1))
	pqschema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{geomNode}, -1)))

	arrsc, err := pqarrow.FromParquet(pqschema, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, arrsc.NumFields())

	extType, ok := arrsc.Field(0).Type.(*testGeometryType)
	require.True(t, ok)
	assert.True(t, geometryLogical.Equals(extType.logical))
}

func TestFromParquetGeospatialRegisteredExtensionReturnsConverterErrorWhenNoMatch(t *testing.T) {
	failingType := newTestFailingGeometryType()
	require.NoError(t, arrow.RegisterExtensionType(failingType))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(failingType.ExtensionName()))
	}()

	geometryLogical := schema.GeometryLogicalType{Crs: "EPSG:4326"}
	geomNode := schema.Must(schema.NewPrimitiveNodeLogical("geometry", parquet.Repetitions.Optional,
		geometryLogical, parquet.Types.ByteArray, -1, -1))
	pqschema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{geomNode}, -1)))

	_, err := pqarrow.FromParquet(pqschema, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not my geospatial logical type")
}

// TestReadWriteGeospatialRegisteredExtensionWithoutStoredSchema verifies that a
// registered extension type can round trip using only the Parquet logical type.
// Keeping StoreSchema disabled ensures the reader reconstructs the extension via
// ExtensionCustomArrowReadType interface logic instead of restoring it from
// ARROW:schema metadata.
func TestReadWriteGeospatialRegisteredExtensionWithoutStoredSchema(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// Register the extension type so the reader can discover its Parquet mapping.
	logical := schema.GeometryLogicalType{Crs: "EPSG:4326"}
	geoType := newTestGeometryType(logical)
	require.NoError(t, arrow.RegisterExtensionType(geoType))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(geoType.ExtensionName()))
	}()

	// Build an extension array whose storage is the byte array written to Parquet.
	bldr := array.NewExtensionBuilder(mem, geoType)
	defer bldr.Release()
	binaryBldr := bldr.StorageBuilder().(*array.BinaryBuilder)
	binaryBldr.AppendValues([][]byte{
		{1, 2, 3},
		nil,
		{4, 5, 6, 7},
	}, []bool{true, false, true})

	arr := bldr.NewArray()
	defer arr.Release()

	field := arrow.Field{Name: "geometry", Type: geoType, Nullable: true}
	col := arrow.NewColumnFromArr(field, arr)
	defer col.Release()
	tbl := array.NewTable(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Column{col}, -1)
	defer tbl.Release()

	var buf bytes.Buffer
	arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem))
	// Write without using WithStoreSchema so the file does not embed the original Arrow
	// extension type in ARROW:schema metadata. This forces the read path to infer the
	// extension from the Parquet logical type and the registered extension interface.
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, tbl.NumRows(),
		parquet.NewWriterProperties(parquet.WithAllocator(mem)), arrowProps))

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()

	// Confirm the extension type can be recovered from the Parquet logical type.
	require.Nil(t, pf.MetaData().KeyValueMetadata().FindValue("ARROW:schema"))
	require.True(t, pf.MetaData().Schema.Column(0).LogicalType().Equals(logical))

	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)

	readTbl, err := reader.ReadTable(context.Background())
	require.NoError(t, err)
	defer readTbl.Release()

	// Validate that the read path restored the extension type and preserved values.
	require.Equal(t, tbl.NumRows(), readTbl.NumRows())
	require.Equal(t, tbl.NumCols(), readTbl.NumCols())
	require.Equal(t, arrow.EXTENSION, readTbl.Column(0).DataType().ID())

	readType, ok := readTbl.Column(0).DataType().(*testGeometryType)
	require.True(t, ok)
	assert.True(t, logical.Equals(readType.logical))
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.Binary, readType.StorageType()))

	expected := tbl.Column(0).Data().Chunk(0)
	actual := readTbl.Column(0).Data().Chunk(0)
	assert.Truef(t, array.Equal(expected, actual), "expected: %T %s\ngot: %T %s", expected, expected, actual, actual)
}

// TestReadWriteGeospatialRegisteredExtensionWithStoredSchema verifies that a
// file carrying both a stored ARROW:schema and a Parquet logical type reads
// back successfully when the extension recovered from the logical type differs
// from the one stored in ARROW:schema. The stored schema is authoritative, so
// the reader must prefer it instead of reporting a storage type mismatch.
func TestReadWriteGeospatialRegisteredExtensionWithStoredSchema(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	logical := schema.GeometryLogicalType{Crs: "EPSG:4326"}
	geoType := newTestGeometryType(logical)
	require.NoError(t, arrow.RegisterExtensionType(geoType))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(geoType.ExtensionName()))
	}()

	bldr := array.NewExtensionBuilder(mem, geoType)
	defer bldr.Release()
	binaryBldr := bldr.StorageBuilder().(*array.BinaryBuilder)
	binaryBldr.AppendValues([][]byte{
		{1, 2, 3},
		nil,
		{4, 5, 6, 7},
	}, []bool{true, false, true})

	arr := bldr.NewArray()
	defer arr.Release()

	// Field metadata makes the stored schema authoritative for this field, so the
	// reader reconciles it against the type inferred from the Parquet logical type.
	field := arrow.Field{
		Name: "geometry", Type: geoType, Nullable: true,
		Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"1"}),
	}
	col := arrow.NewColumnFromArr(field, arr)
	defer col.Release()
	tbl := array.NewTable(arrow.NewSchema([]arrow.Field{field}, nil), []arrow.Column{col}, -1)
	defer tbl.Release()

	var buf bytes.Buffer
	// WithStoreSchema embeds the Arrow extension type in ARROW:schema. On read
	// the extension is also inferred from the Parquet logical type, so the read
	// path reconciles two distinct instances of the same extension.
	arrowProps := pqarrow.NewArrowWriterProperties(pqarrow.WithAllocator(mem), pqarrow.WithStoreSchema())
	require.NoError(t, pqarrow.WriteTable(tbl, &buf, tbl.NumRows(),
		parquet.NewWriterProperties(parquet.WithAllocator(mem)), arrowProps))

	pf, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer pf.Close()

	require.NotNil(t, pf.MetaData().KeyValueMetadata().FindValue("ARROW:schema"))

	reader, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, mem)
	require.NoError(t, err)

	readTbl, err := reader.ReadTable(context.Background())
	require.NoError(t, err)
	defer readTbl.Release()

	require.Equal(t, tbl.NumRows(), readTbl.NumRows())
	require.Equal(t, arrow.EXTENSION, readTbl.Column(0).DataType().ID())

	readType, ok := readTbl.Column(0).DataType().(*testGeometryType)
	require.True(t, ok)
	// The stored schema is authoritative: Deserialize yields an empty logical
	// type, which must win over the CRS-bearing type inferred from Parquet.
	assert.True(t, schema.GeometryLogicalType{}.Equals(readType.logical))
	assert.True(t, arrow.TypeEqual(arrow.BinaryTypes.Binary, readType.StorageType()))

	expected := tbl.Column(0).Data().Chunk(0).(array.ExtensionArray).Storage()
	actual := readTbl.Column(0).Data().Chunk(0).(array.ExtensionArray).Storage()
	assert.Truef(t, array.Equal(expected, actual), "expected: %T %s\ngot: %T %s", expected, expected, actual, actual)
}

func TestToParquetWriterConfig(t *testing.T) {
	origSc := arrow.NewSchema([]arrow.Field{
		{Name: "f1", Type: arrow.BinaryTypes.String},
		{Name: "f2", Type: arrow.PrimitiveTypes.Int64},
	}, nil)

	tests := []struct {
		name           string
		rootRepetition parquet.Repetition
	}{
		{"test1", parquet.Repetitions.Required},
		{"test2", parquet.Repetitions.Repeated},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			pqschema, err := pqarrow.ToParquet(origSc,
				parquet.NewWriterProperties(
					parquet.WithRootName(tt.name),
					parquet.WithRootRepetition(tt.rootRepetition),
				),
				pqarrow.DefaultWriterProps())
			require.NoError(t, err)

			assert.Equal(t, tt.name, pqschema.Root().Name())
			assert.Equal(t, tt.rootRepetition, pqschema.Root().RepetitionType())
		})
	}
}

func TestConvertArrowFlatPrimitives(t *testing.T) {
	parquetFields := make(schema.FieldList, 0)
	arrowFields := make([]arrow.Field, 0)

	parquetFields = append(parquetFields, schema.NewBooleanNode("boolean", parquet.Repetitions.Required, -1))
	arrowFields = append(arrowFields, arrow.Field{Name: "boolean", Type: arrow.FixedWidthTypes.Boolean, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("int8", parquet.Repetitions.Required,
		schema.NewIntLogicalType(8, true), parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "int8", Type: arrow.PrimitiveTypes.Int8, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("uint8", parquet.Repetitions.Required,
		schema.NewIntLogicalType(8, false), parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "uint8", Type: arrow.PrimitiveTypes.Uint8, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("int16", parquet.Repetitions.Required,
		schema.NewIntLogicalType(16, true), parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "int16", Type: arrow.PrimitiveTypes.Int16, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("uint16", parquet.Repetitions.Required,
		schema.NewIntLogicalType(16, false), parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "uint16", Type: arrow.PrimitiveTypes.Uint16, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("int32", parquet.Repetitions.Required,
		schema.NewIntLogicalType(32, true), parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "int32", Type: arrow.PrimitiveTypes.Int32, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("uint32", parquet.Repetitions.Required,
		schema.NewIntLogicalType(32, false), parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "uint32", Type: arrow.PrimitiveTypes.Uint32, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("int64", parquet.Repetitions.Required,
		schema.NewIntLogicalType(64, true), parquet.Types.Int64, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "int64", Type: arrow.PrimitiveTypes.Int64, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("uint64", parquet.Repetitions.Required,
		schema.NewIntLogicalType(64, false), parquet.Types.Int64, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "uint64", Type: arrow.PrimitiveTypes.Uint64, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeConverted("timestamp", parquet.Repetitions.Required,
		parquet.Types.Int64, schema.ConvertedTypes.TimestampMillis, 0, 0, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "timestamp", Type: arrow.FixedWidthTypes.Timestamp_ms, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeConverted("timestamp[us]", parquet.Repetitions.Required,
		parquet.Types.Int64, schema.ConvertedTypes.TimestampMicros, 0, 0, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "timestamp[us]", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("date", parquet.Repetitions.Required,
		schema.DateLogicalType{}, parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "date", Type: arrow.FixedWidthTypes.Date32, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("date64", parquet.Repetitions.Required,
		schema.DateLogicalType{}, parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "date64", Type: arrow.FixedWidthTypes.Date64, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("time32", parquet.Repetitions.Required,
		schema.NewTimeLogicalType(false, schema.TimeUnitMillis), parquet.Types.Int32, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "time32", Type: arrow.FixedWidthTypes.Time32ms, Nullable: false})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("time64", parquet.Repetitions.Required,
		schema.NewTimeLogicalType(false, schema.TimeUnitMicros), parquet.Types.Int64, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "time64", Type: arrow.FixedWidthTypes.Time64us, Nullable: false})

	parquetFields = append(parquetFields, schema.NewInt96Node("timestamp96", parquet.Repetitions.Required, -1))
	arrowFields = append(arrowFields, arrow.Field{Name: "timestamp96", Type: arrow.FixedWidthTypes.Timestamp_ns, Nullable: false})

	parquetFields = append(parquetFields, schema.NewFloat32Node("float", parquet.Repetitions.Optional, -1))
	arrowFields = append(arrowFields, arrow.Field{Name: "float", Type: arrow.PrimitiveTypes.Float32, Nullable: true})

	parquetFields = append(parquetFields, schema.NewFloat64Node("double", parquet.Repetitions.Optional, -1))
	arrowFields = append(arrowFields, arrow.Field{Name: "double", Type: arrow.PrimitiveTypes.Float64, Nullable: true})

	parquetFields = append(parquetFields, schema.NewByteArrayNode("binary", parquet.Repetitions.Optional, -1))
	arrowFields = append(arrowFields, arrow.Field{Name: "binary", Type: arrow.BinaryTypes.Binary, Nullable: true})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("string", parquet.Repetitions.Optional,
		schema.StringLogicalType{}, parquet.Types.ByteArray, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "string", Type: arrow.BinaryTypes.String, Nullable: true})

	parquetFields = append(parquetFields, schema.NewFixedLenByteArrayNode("flba-binary", parquet.Repetitions.Optional, 12, -1))
	arrowFields = append(arrowFields, arrow.Field{Name: "flba-binary", Type: &arrow.FixedSizeBinaryType{ByteWidth: 12}, Nullable: true})

	arrowSchema := arrow.NewSchema(arrowFields, nil)
	parquetSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, parquetFields, -1)))

	result, err := pqarrow.ToParquet(arrowSchema, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(true)))
	assert.NoError(t, err)
	assert.True(t, parquetSchema.Equals(result))
	for i := 0; i < parquetSchema.NumColumns(); i++ {
		assert.Truef(t, parquetSchema.Column(i).Equals(result.Column(i)), "Column %d didn't match: %s", i, parquetSchema.Column(i).Name())
	}
}

func TestConvertArrowParquetLists(t *testing.T) {
	parquetFields := make(schema.FieldList, 0)
	arrowFields := make([]arrow.Field, 0)

	parquetFields = append(parquetFields, schema.MustGroup(schema.ListOf(schema.Must(schema.NewPrimitiveNodeLogical("my_list",
		parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, 0, -1)), parquet.Repetitions.Required, -1)))

	arrowFields = append(arrowFields, arrow.Field{Name: "my_list", Type: arrow.ListOf(arrow.BinaryTypes.String)})

	parquetFields = append(parquetFields, schema.MustGroup(schema.ListOf(schema.Must(schema.NewPrimitiveNodeLogical("my_list",
		parquet.Repetitions.Optional, schema.StringLogicalType{}, parquet.Types.ByteArray, 0, -1)), parquet.Repetitions.Optional, -1)))

	arrowFields = append(arrowFields, arrow.Field{Name: "my_list", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true})

	arrowSchema := arrow.NewSchema(arrowFields, nil)
	parquetSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, parquetFields, -1)))

	result, err := pqarrow.ToParquet(arrowSchema, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(true)))
	assert.NoError(t, err)
	assert.True(t, parquetSchema.Equals(result), parquetSchema.String(), result.String())
	for i := 0; i < parquetSchema.NumColumns(); i++ {
		assert.Truef(t, parquetSchema.Column(i).Equals(result.Column(i)), "Column %d didn't match: %s", i, parquetSchema.Column(i).Name())
	}
}

func TestConvertArrowDecimals(t *testing.T) {
	parquetFields := make(schema.FieldList, 0)
	arrowFields := make([]arrow.Field, 0)

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("decimal_8_4", parquet.Repetitions.Required,
		schema.NewDecimalLogicalType(8, 4), parquet.Types.FixedLenByteArray, 4, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "decimal_8_4", Type: &arrow.Decimal128Type{Precision: 8, Scale: 4}})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("decimal_20_4", parquet.Repetitions.Required,
		schema.NewDecimalLogicalType(20, 4), parquet.Types.FixedLenByteArray, 9, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "decimal_20_4", Type: &arrow.Decimal128Type{Precision: 20, Scale: 4}})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("decimal_77_4", parquet.Repetitions.Required,
		schema.NewDecimalLogicalType(77, 4), parquet.Types.FixedLenByteArray, 33, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "decimal_77_4", Type: &arrow.Decimal128Type{Precision: 77, Scale: 4}})

	arrowSchema := arrow.NewSchema(arrowFields, nil)
	parquetSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, parquetFields, -1)))

	result, err := pqarrow.ToParquet(arrowSchema, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(true)))
	assert.NoError(t, err)
	assert.True(t, parquetSchema.Equals(result))
	for i := 0; i < parquetSchema.NumColumns(); i++ {
		assert.Truef(t, parquetSchema.Column(i).Equals(result.Column(i)), "Column %d didn't match: %s", i, parquetSchema.Column(i).Name())
	}
}

func TestDecimalSizeAboveDecimal256Precision(t *testing.T) {
	for _, tt := range []struct {
		precision int32
		want      int32
	}{
		{precision: 77, want: 33},
		{precision: 80, want: 34},
		{precision: 100, want: 42},
	} {
		assert.Equal(t, tt.want, pqarrow.DecimalSize(tt.precision))
	}
}

func TestConvertArrowFloat16(t *testing.T) {
	parquetFields := make(schema.FieldList, 0)
	arrowFields := make([]arrow.Field, 0)

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("float16", parquet.Repetitions.Required,
		schema.Float16LogicalType{}, parquet.Types.FixedLenByteArray, 2, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "float16", Type: &arrow.Float16Type{}})

	arrowSchema := arrow.NewSchema(arrowFields, nil)
	parquetSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, parquetFields, -1)))

	result, err := pqarrow.ToParquet(arrowSchema, nil, pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(true)))
	assert.NoError(t, err)
	assert.True(t, parquetSchema.Equals(result))
	for i := 0; i < parquetSchema.NumColumns(); i++ {
		assert.Truef(t, parquetSchema.Column(i).Equals(result.Column(i)), "Column %d didn't match: %s", i, parquetSchema.Column(i).Name())
	}
}

func TestCoerceTimestampV1(t *testing.T) {
	parquetFields := make(schema.FieldList, 0)
	arrowFields := make([]arrow.Field, 0)

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("timestamp", parquet.Repetitions.Required,
		schema.NewTimestampLogicalTypeForce(true, schema.TimeUnitMicros), parquet.Types.Int64, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "timestamp", Type: &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "EST"}})

	arrowSchema := arrow.NewSchema(arrowFields, nil)
	parquetSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, parquetFields, -1)))

	result, err := pqarrow.ToParquet(arrowSchema, parquet.NewWriterProperties(parquet.WithVersion(parquet.V1_0)), pqarrow.NewArrowWriterProperties(pqarrow.WithCoerceTimestamps(arrow.Microsecond)))
	assert.NoError(t, err)
	assert.True(t, parquetSchema.Equals(result))
	for i := 0; i < parquetSchema.NumColumns(); i++ {
		assert.Truef(t, parquetSchema.Column(i).Equals(result.Column(i)), "Column %d didn't match: %s", i, parquetSchema.Column(i).Name())
	}
}

func TestAutoCoerceTimestampV1(t *testing.T) {
	parquetFields := make(schema.FieldList, 0)
	arrowFields := make([]arrow.Field, 0)

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("timestamp", parquet.Repetitions.Required,
		schema.NewTimestampLogicalTypeForce(true, schema.TimeUnitMicros), parquet.Types.Int64, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "timestamp", Type: &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "EST"}})

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("timestamp[ms]", parquet.Repetitions.Required,
		schema.NewTimestampLogicalTypeForce(false, schema.TimeUnitMillis), parquet.Types.Int64, 0, -1)))
	arrowFields = append(arrowFields, arrow.Field{Name: "timestamp[ms]", Type: &arrow.TimestampType{Unit: arrow.Second}})

	arrowSchema := arrow.NewSchema(arrowFields, nil)
	parquetSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, parquetFields, -1)))

	result, err := pqarrow.ToParquet(arrowSchema, parquet.NewWriterProperties(parquet.WithVersion(parquet.V1_0)), pqarrow.NewArrowWriterProperties())
	assert.NoError(t, err)
	assert.True(t, parquetSchema.Equals(result))
	for i := 0; i < parquetSchema.NumColumns(); i++ {
		assert.Truef(t, parquetSchema.Column(i).Equals(result.Column(i)), "Column %d didn't match: %s", i, parquetSchema.Column(i).Name())
	}
}

func TestConvertArrowStruct(t *testing.T) {
	parquetFields := make(schema.FieldList, 0)
	arrowFields := make([]arrow.Field, 0)

	parquetFields = append(parquetFields, schema.Must(schema.NewPrimitiveNodeLogical("leaf1", parquet.Repetitions.Optional, schema.NewIntLogicalType(32, true), parquet.Types.Int32, 0, -1)))
	parquetFields = append(parquetFields, schema.Must(schema.NewGroupNode("outerGroup", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNodeLogical("leaf2", parquet.Repetitions.Optional, schema.NewIntLogicalType(32, true), parquet.Types.Int32, 0, -1)),
		schema.Must(schema.NewGroupNode("innerGroup", parquet.Repetitions.Required, schema.FieldList{
			schema.Must(schema.NewPrimitiveNodeLogical("leaf3", parquet.Repetitions.Optional, schema.NewIntLogicalType(32, true), parquet.Types.Int32, 0, -1)),
		}, -1)),
	}, -1)))

	arrowFields = append(arrowFields, arrow.Field{Name: "leaf1", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
	arrowFields = append(arrowFields, arrow.Field{Name: "outerGroup", Type: arrow.StructOf(
		arrow.Field{Name: "leaf2", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "innerGroup", Type: arrow.StructOf(
			arrow.Field{Name: "leaf3", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		)},
	)})

	arrowSchema := arrow.NewSchema(arrowFields, nil)
	parquetSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, parquetFields, -1)))

	result, err := pqarrow.ToParquet(arrowSchema, nil, pqarrow.NewArrowWriterProperties())
	assert.NoError(t, err)
	assert.True(t, parquetSchema.Equals(result))
	for i := 0; i < parquetSchema.NumColumns(); i++ {
		assert.Truef(t, parquetSchema.Column(i).Equals(result.Column(i)), "Column %d didn't match: %s", i, parquetSchema.Column(i).Name())
	}
}

func TestListStructBackwardCompatible(t *testing.T) {
	// Set up old construction for list of struct, not using
	// the 3-level encoding. Schema looks like:
	//
	//     required group field_id=-1 root {
	//       optional group field_id=1 answers (List) {
	//		   repeated group field_id=-1 array {
	//           optional byte_array field_id=2 type (String);
	//           optional byte_array field_id=3 rdata (String);
	//           optional byte_array field_id=4 class (String);
	//         }
	//       }
	//     }
	//
	// Instead of the proper 3-level encoding which would be:
	//
	//     repeated group field_id=-1 schema {
	//       optional group field_id=1 answers (List) {
	//         repeated group field_id=-1 list {
	//           optional group field_id=-1 element {
	//             optional byte_array field_id=2 type (String);
	//             optional byte_array field_id=3 rdata (String);
	//             optional byte_array field_id=4 class (String);
	//           }
	//         }
	//       }
	//     }
	//
	pqSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewGroupNodeLogical("answers", parquet.Repetitions.Optional, schema.FieldList{
			schema.Must(schema.NewGroupNode("array", parquet.Repetitions.Repeated, schema.FieldList{
				schema.MustPrimitive(schema.NewPrimitiveNodeLogical("type", parquet.Repetitions.Optional,
					schema.StringLogicalType{}, parquet.Types.ByteArray, -1, 2)),
				schema.MustPrimitive(schema.NewPrimitiveNodeLogical("rdata", parquet.Repetitions.Optional,
					schema.StringLogicalType{}, parquet.Types.ByteArray, -1, 3)),
				schema.MustPrimitive(schema.NewPrimitiveNodeLogical("class", parquet.Repetitions.Optional,
					schema.StringLogicalType{}, parquet.Types.ByteArray, -1, 4)),
			}, 5)),
		}, schema.NewListLogicalType(), 1)),
	}, -1)))

	// desired equivalent arrow schema would be list<item: struct<type: utf8, rdata: utf8, class: utf8>>
	arrowSchema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "answers", Type: arrow.ListOfField(arrow.Field{
				Name: "array", Type: arrow.StructOf(
					arrow.Field{Name: "type", Type: arrow.BinaryTypes.String, Nullable: true,
						Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"2"})},
					arrow.Field{Name: "rdata", Type: arrow.BinaryTypes.String, Nullable: true,
						Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"3"})},
					arrow.Field{Name: "class", Type: arrow.BinaryTypes.String, Nullable: true,
						Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"4"})},
				), Nullable: true, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"5"})}),
				Nullable: true, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"1"})},
		}, nil)

	arrsc, err := pqarrow.FromParquet(pqSchema, nil, metadata.KeyValueMetadata{})
	assert.NoError(t, err)
	assert.True(t, arrowSchema.Equal(arrsc), arrowSchema.String(), arrsc.String())
}

func TestNestedFieldIndex(t *testing.T) {
	cases := []struct {
		name string
		s    *schema.Schema
	}{
		{
			name: "RepeatedPrimitive",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.Must(schema.NewPrimitiveNodeLogical(
						"tags",
						parquet.Repetitions.Repeated,
						schema.StringLogicalType{},
						parquet.Types.ByteArray,
						0,
						-1,
					)),
				}, -1),
			)),
		}, {
			name: "SimpleList",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.ListOf(
						schema.Must(schema.NewPrimitiveNodeLogical(
							"element",
							parquet.Repetitions.Required,
							schema.StringLogicalType{},
							parquet.Types.ByteArray,
							0,
							-1,
						)),
						parquet.Repetitions.Required,
						-1,
					)),
				}, -1),
			)),
		},
		{
			name: "ListOfOptionalElements",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.ListOf(
						schema.Must(schema.NewPrimitiveNodeLogical(
							"element",
							parquet.Repetitions.Optional,
							schema.StringLogicalType{},
							parquet.Types.ByteArray,
							1,
							-1,
						)),
						parquet.Repetitions.Required,
						-1,
					)),
				}, -1),
			)),
		},
		{
			name: "NestedStruct",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.Must(schema.NewPrimitiveNodeLogical(
						"name",
						parquet.Repetitions.Required,
						schema.StringLogicalType{},
						parquet.Types.ByteArray,
						0,
						-1,
					)),
					schema.MustGroup(schema.NewGroupNode("address", parquet.Repetitions.Required, schema.FieldList{
						schema.Must(schema.NewPrimitiveNodeLogical(
							"city",
							parquet.Repetitions.Required,
							schema.StringLogicalType{},
							parquet.Types.ByteArray,
							1,
							-1,
						)),
						schema.Must(schema.NewPrimitiveNodeLogical(
							"street",
							parquet.Repetitions.Optional,
							schema.StringLogicalType{},
							parquet.Types.ByteArray,
							2,
							-1,
						)),
					}, 3)),
				}, -1),
			)),
		},
		{
			name: "ListOfStructs",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.ListOf(
						schema.MustGroup(schema.NewGroupNode("contact", parquet.Repetitions.Required, schema.FieldList{
							schema.Must(schema.NewPrimitiveNodeLogical(
								"email",
								parquet.Repetitions.Required,
								schema.StringLogicalType{},
								parquet.Types.ByteArray,
								1,
								-1,
							)),
						}, 2)),
						parquet.Repetitions.Required,
						-1,
					)),
				}, -1),
			)),
		},
		{
			name: "MapRequiredValues",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.MapOf(
						"attrs",
						schema.Must(schema.NewPrimitiveNodeLogical(
							"key",
							parquet.Repetitions.Required,
							schema.StringLogicalType{},
							parquet.Types.ByteArray,
							1,
							-1,
						)),
						schema.Must(schema.NewPrimitiveNodeLogical(
							"value",
							parquet.Repetitions.Required,
							schema.StringLogicalType{},
							parquet.Types.ByteArray,
							2,
							-1,
						)),
						parquet.Repetitions.Required,
						0,
					)),
				}, -1),
			)),
		},
		{
			name: "RepeatedGroup",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.NewGroupNode("items", parquet.Repetitions.Repeated, schema.FieldList{
						schema.Must(schema.NewPrimitiveNode(
							"id",
							parquet.Repetitions.Required,
							parquet.Types.Int32,
							0,
							-1,
						)),
						schema.Must(schema.NewPrimitiveNodeLogical(
							"tag",
							parquet.Repetitions.Optional,
							schema.StringLogicalType{},
							parquet.Types.ByteArray,
							1,
							-1,
						)),
					}, 2)),
				}, -1),
			)),
		},
		{
			name: "DeeplyNested",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.NewGroupNode("level1", parquet.Repetitions.Required, schema.FieldList{
						schema.MustGroup(schema.NewGroupNode("level2", parquet.Repetitions.Required, schema.FieldList{
							schema.MustGroup(schema.ListOf(
								schema.Must(schema.NewPrimitiveNode(
									"element",
									parquet.Repetitions.Required,
									parquet.Types.Int32,
									2,
									-1,
								)),
								parquet.Repetitions.Required,
								-1,
							)),
						}, 1)),
					}, 0)),
				}, -1),
			)),
		},
		{
			name: "ListOfMaps",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.ListOf(
						schema.MustGroup(schema.MapOf(
							"map_item",
							schema.Must(schema.NewPrimitiveNodeLogical(
								"key",
								parquet.Repetitions.Required,
								schema.StringLogicalType{},
								parquet.Types.ByteArray,
								1,
								-1,
							)),
							schema.Must(schema.NewPrimitiveNode(
								"value",
								parquet.Repetitions.Required,
								parquet.Types.Int32,
								2,
								-1,
							)),
							parquet.Repetitions.Required,
							0,
						)),
						parquet.Repetitions.Required,
						-1,
					)),
				}, -1),
			)),
		},
		{
			name: "RepeatedVariant",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.NewGroupNodeLogical(
						"variant_list",
						parquet.Repetitions.Repeated,
						schema.FieldList{
							schema.Must(schema.NewPrimitiveNode(
								"metadata",
								parquet.Repetitions.Required,
								parquet.Types.ByteArray,
								1,
								-1,
							)),
							schema.Must(schema.NewPrimitiveNode(
								"value",
								parquet.Repetitions.Optional,
								parquet.Types.ByteArray,
								2,
								-1,
							)),
						},
						schema.VariantLogicalType{},
						0,
					)),
				}, -1),
			)),
		},
		{
			name: "MapNestedKeyAndValue",
			s: schema.NewSchema(schema.MustGroup(
				schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
					schema.MustGroup(schema.MapOf(
						"attrs",
						// Nested key: struct with id and name
						schema.MustGroup(schema.NewGroupNode("key_struct", parquet.Repetitions.Required, schema.FieldList{
							schema.Must(schema.NewPrimitiveNode(
								"id",
								parquet.Repetitions.Required,
								parquet.Types.Int32,
								1,
								-1,
							)),
							schema.Must(schema.NewPrimitiveNodeLogical(
								"name",
								parquet.Repetitions.Required,
								schema.StringLogicalType{},
								parquet.Types.ByteArray,
								2,
								-1,
							)),
						}, 3)),
						// Nested value: list of strings
						schema.MustGroup(schema.ListOf(
							schema.Must(schema.NewPrimitiveNodeLogical(
								"element",
								parquet.Repetitions.Required,
								schema.StringLogicalType{},
								parquet.Types.ByteArray,
								5,
								-1,
							)),
							parquet.Repetitions.Required,
							-1,
						)),
						parquet.Repetitions.Required,
						0,
					)),
				}, -1),
			)),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			manifest, err := pqarrow.NewSchemaManifest(tc.s, metadata.KeyValueMetadata{}, nil)
			assert.NoError(t, err)
			assertFieldColIndexCorrect(t, manifest.Fields)
		})
	}
}

func assertFieldColIndexCorrect(t *testing.T, fields []pqarrow.SchemaField) {
	for _, field := range fields {
		if field.Children != nil {
			assert.Equal(t, -1, field.ColIndex)
			assertFieldColIndexCorrect(t, field.Children)
		} else {
			assert.NotEqual(t, -1, field.Children)
		}
	}
}

// TestUnsupportedTypes tests the error message for unsupported types. This test should be updated
// when support for these types is added.
func TestUnsupportedTypes(t *testing.T) {
	unsupportedTypes := []struct {
		typ arrow.DataType
	}{
		// Non-exhaustive list of unsupported types
		{typ: &arrow.DurationType{}},
		{typ: &arrow.DayTimeIntervalType{}},
		{typ: &arrow.MonthIntervalType{}},
		{typ: &arrow.MonthDayNanoIntervalType{}},
		{typ: &arrow.DenseUnionType{}},
		{typ: &arrow.SparseUnionType{}},
	}
	for _, tc := range unsupportedTypes {
		t.Run(tc.typ.ID().String(), func(t *testing.T) {
			arrowFields := make([]arrow.Field, 0)
			arrowFields = append(arrowFields, arrow.Field{Name: "unsupported", Type: tc.typ, Nullable: true})
			arrowSchema := arrow.NewSchema(arrowFields, nil)
			_, err := pqarrow.ToParquet(arrowSchema, nil, pqarrow.NewArrowWriterProperties())
			assert.ErrorIs(t, err, arrow.ErrNotImplemented)
			assert.ErrorContains(t, err, "support for "+tc.typ.ID().String())
		})
	}
}

func TestProperListElementNullability(t *testing.T) {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "qux", Type: arrow.ListOfField(
			arrow.Field{
				Name:     "element",
				Type:     arrow.BinaryTypes.String,
				Nullable: false,
				Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"-1"})}),
			Nullable: false, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"-1"})},
	}, nil)

	pqSchema, err := pqarrow.ToParquet(arrSchema, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	assert.EqualValues(t, 1, pqSchema.Column(0).MaxDefinitionLevel())
	assert.Equal(t, parquet.Repetitions.Required, pqSchema.Column(0).SchemaNode().RepetitionType())

	outSchema, err := pqarrow.FromParquet(pqSchema, nil, metadata.KeyValueMetadata{})
	require.NoError(t, err)
	assert.True(t, arrSchema.Equal(outSchema), "expected: %s, got: %s", arrSchema, outSchema)
}

func TestFieldNestedPropagate(t *testing.T) {
	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "transformations", Type: arrow.ListOfField(
			arrow.Field{
				Name: "element",
				Type: arrow.StructOf(
					arrow.Field{Name: "destination", Type: arrow.BinaryTypes.String,
						Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"6"})},
					arrow.Field{Name: "transform_type", Type: arrow.BinaryTypes.String,
						Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"7"})},
					arrow.Field{Name: "transform_value", Type: arrow.BinaryTypes.String,
						Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"8"})},
					arrow.Field{Name: "source_cols", Type: arrow.ListOfField(
						arrow.Field{Name: "element", Type: arrow.BinaryTypes.String, Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"10"})}),
						Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"9"})},
				),
				Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"5"}),
			},
		), Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"4"})},
	}, nil)

	pqSchema, err := pqarrow.ToParquet(arrSchema, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	result, err := pqarrow.FromParquet(pqSchema, nil, metadata.KeyValueMetadata{})
	require.NoError(t, err)

	assert.True(t, arrSchema.Equal(result), "expected: %s, got: %s", arrSchema, result)
}

func TestConvertSchemaParquetVariant(t *testing.T) {
	// unshredded variant:
	// optional group variant_col {
	//   required binary metadata;
	//   required binary value;
	// }
	//
	// shredded variants will be added later
	parquetFields := make(schema.FieldList, 0)
	metadata := schema.NewByteArrayNode("metadata", parquet.Repetitions.Required, -1)
	value := schema.NewByteArrayNode("value", parquet.Repetitions.Required, -1)

	variant, err := schema.NewGroupNodeLogical("variant_unshredded", parquet.Repetitions.Optional,
		schema.FieldList{metadata, value}, schema.VariantLogicalType{}, -1)
	require.NoError(t, err)
	parquetFields = append(parquetFields, variant)

	pqschema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, parquetFields, -1)))
	outSchema, err := pqarrow.FromParquet(pqschema, nil, nil)
	require.NoError(t, err)

	assert.EqualValues(t, 1, outSchema.NumFields())
	assert.Equal(t, "variant_unshredded", outSchema.Field(0).Name)
	assert.Equal(t, arrow.EXTENSION, outSchema.Field(0).Type.ID())

	assert.Equal(t, "arrow.parquet.variant", outSchema.Field(0).Type.(arrow.ExtensionType).ExtensionName())

	sc, err := pqarrow.ToParquet(outSchema, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	assert.True(t, pqschema.Equals(sc), pqschema.String(), sc.String())
}

func TestConvertSchemaRejectsUnsignedVariantTypedValue(t *testing.T) {
	metadata := schema.NewByteArrayNode("metadata", parquet.Repetitions.Required, -1)
	value := schema.NewByteArrayNode("value", parquet.Repetitions.Optional, -1)
	typed := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("typed_value", parquet.Repetitions.Optional,
		schema.NewIntLogicalType(32, false), parquet.Types.Int32, -1, -1))
	variant, err := schema.NewGroupNodeLogical("variant_col", parquet.Repetitions.Optional,
		schema.FieldList{metadata, value, typed}, schema.VariantLogicalType{}, -1)
	require.NoError(t, err)

	pqschema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required,
		schema.FieldList{variant}, -1)))
	_, err = pqarrow.FromParquet(pqschema, nil, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "unsigned typed_value uint32 is not a valid shredded variant type")
}

func TestToParquetLegacyRegistryVariantType(t *testing.T) {
	ext := arrow.GetExtensionType(extensions.LegacyVariantExtensionName)
	require.NotNil(t, ext)
	require.Equal(t, extensions.LegacyVariantExtensionName, ext.ExtensionName())
	_, isCanonical := ext.(*extensions.VariantType)
	require.False(t, isCanonical, "registry type must be the legacy wrapper, not *VariantType")

	legacySchema := arrow.NewSchema([]arrow.Field{{
		Name:     "variant_col",
		Type:     ext,
		Nullable: true,
	}}, nil)
	canonicalSchema := arrow.NewSchema([]arrow.Field{{
		Name:     "variant_col",
		Type:     extensions.NewDefaultVariantType(),
		Nullable: true,
	}}, nil)

	got, err := pqarrow.ToParquet(legacySchema, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	want, err := pqarrow.ToParquet(canonicalSchema, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	assert.True(t, want.Equals(got), "expected: %s\ngot: %s", want, got)
}

func TestShreddedVariantSchema(t *testing.T) {
	metaNoFieldID := arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{"-1"})

	s := arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Metadata: metaNoFieldID},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true, Metadata: metaNoFieldID},
		arrow.Field{Name: "typed_value", Type: arrow.StructOf(
			arrow.Field{Name: "tsmicro", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true, Metadata: metaNoFieldID},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true, Metadata: metaNoFieldID},
			), Metadata: metaNoFieldID},
			arrow.Field{Name: "strval", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true, Metadata: metaNoFieldID},
				arrow.Field{Name: "typed_value", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: metaNoFieldID},
			), Metadata: metaNoFieldID},
			arrow.Field{Name: "bool", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true, Metadata: metaNoFieldID},
				arrow.Field{Name: "typed_value", Type: arrow.FixedWidthTypes.Boolean, Nullable: true, Metadata: metaNoFieldID},
			), Metadata: metaNoFieldID},
			arrow.Field{Name: "uuid", Type: arrow.StructOf(
				arrow.Field{Name: "value", Type: arrow.BinaryTypes.Binary, Nullable: true, Metadata: metaNoFieldID},
				arrow.Field{Name: "typed_value", Type: extensions.NewUUIDType(), Nullable: true, Metadata: metaNoFieldID},
			), Metadata: metaNoFieldID},
		), Nullable: true, Metadata: metaNoFieldID})

	vt, err := extensions.NewVariantType(s)
	require.NoError(t, err)

	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "variant_col", Type: vt, Nullable: true, Metadata: metaNoFieldID},
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: false, Metadata: metaNoFieldID},
	}, nil)

	sc, err := pqarrow.ToParquet(arrSchema, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)

	// the equivalent shredded variant parquet schema looks like this:
	// repeated group field_id=-1 schema {
	//   optional group field_id=-1 variant_col (Variant) {
	//     required byte_array field_id=-1 metadata;
	//     optional byte_array field_id=-1 value;
	//     optional group field_id=-1 typed_value {
	//       required group field_id=-1 tsmicro {
	//         optional byte_array field_id=-1 value;
	//         optional int64 field_id=-1 typed_value (Timestamp(isAdjustedToUTC=true, timeUnit=microseconds, is_from_converted_type=false, force_set_converted_type=true));
	//       }
	//       required group field_id=-1 strval {
	//         optional byte_array field_id=-1 value;
	//         optional byte_array field_id=-1 typed_value (String);
	//       }
	//       required group field_id=-1 bool {
	//         optional byte_array field_id=-1 value;
	//         optional boolean field_id=-1 typed_value;
	//       }
	//       required group field_id=-1 uuid {
	//         optional byte_array field_id=-1 value;
	//         optional fixed_len_byte_array field_id=-1 typed_value (UUID);
	//       }
	//     }
	//   }
	//   required int64 field_id=-1 id (Int(bitWidth=64, isSigned=true));
	// }

	expected := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema",
		parquet.Repetitions.Repeated, schema.FieldList{
			schema.Must(schema.NewGroupNodeLogical("variant_col", parquet.Repetitions.Optional, schema.FieldList{
				schema.MustPrimitive(schema.NewPrimitiveNode("metadata", parquet.Repetitions.Required, parquet.Types.ByteArray, -1, -1)),
				schema.MustPrimitive(schema.NewPrimitiveNode("value", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
				schema.MustGroup(schema.NewGroupNode("typed_value", parquet.Repetitions.Optional, schema.FieldList{
					schema.MustGroup(schema.NewGroupNode("tsmicro", parquet.Repetitions.Required, schema.FieldList{
						schema.MustPrimitive(schema.NewPrimitiveNode("value", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
						schema.MustPrimitive(schema.NewPrimitiveNodeLogical("typed_value", parquet.Repetitions.Optional, schema.NewTimestampLogicalTypeWithOpts(
							schema.WithTSTimeUnitType(schema.TimeUnitMicros), schema.WithTSIsAdjustedToUTC(), schema.WithTSForceConverted(),
						), parquet.Types.Int64, -1, -1)),
					}, -1)),
					schema.MustGroup(schema.NewGroupNode("strval", parquet.Repetitions.Required, schema.FieldList{
						schema.MustPrimitive(schema.NewPrimitiveNode("value", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
						schema.MustPrimitive(schema.NewPrimitiveNodeLogical("typed_value", parquet.Repetitions.Optional,
							schema.StringLogicalType{}, parquet.Types.ByteArray, -1, -1)),
					}, -1)),
					schema.MustGroup(schema.NewGroupNode("bool", parquet.Repetitions.Required, schema.FieldList{
						schema.MustPrimitive(schema.NewPrimitiveNode("value", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
						schema.MustPrimitive(schema.NewPrimitiveNode("typed_value", parquet.Repetitions.Optional,
							parquet.Types.Boolean, -1, -1)),
					}, -1)),
					schema.MustGroup(schema.NewGroupNode("uuid", parquet.Repetitions.Required, schema.FieldList{
						schema.MustPrimitive(schema.NewPrimitiveNode("value", parquet.Repetitions.Optional, parquet.Types.ByteArray, -1, -1)),
						schema.MustPrimitive(schema.NewPrimitiveNodeLogical("typed_value", parquet.Repetitions.Optional,
							schema.UUIDLogicalType{}, parquet.Types.FixedLenByteArray, 16, -1)),
					}, -1)),
				}, -1)),
			}, schema.VariantLogicalType{}, -1)),
			schema.MustPrimitive(schema.NewPrimitiveNodeLogical("id", parquet.Repetitions.Required,
				schema.NewIntLogicalType(64, true), parquet.Types.Int64, -1, -1)),
		}, -1)))

	assert.True(t, sc.Equals(expected), "expected: %s\ngot: %s", expected, sc)

	arrsc, err := pqarrow.FromParquet(sc, nil, metadata.KeyValueMetadata{})
	require.NoError(t, err)

	assert.True(t, arrSchema.Equal(arrsc), "expected: %s\ngot: %s", arrSchema, arrsc)
}

func TestVariantValueRequiredOnWrite(t *testing.T) {
	vt, err := extensions.NewVariantType(arrow.StructOf(
		arrow.Field{Name: "metadata", Type: arrow.BinaryTypes.Binary, Nullable: false},
		arrow.Field{Name: "typed_value", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	))
	require.NoError(t, err)

	arrSchema := arrow.NewSchema([]arrow.Field{
		{Name: "variant_col", Type: vt, Nullable: true},
	}, nil)
	_, err = pqarrow.ToParquet(arrSchema, nil, pqarrow.DefaultWriterProps())
	require.Error(t, err)
	assert.ErrorIs(t, err, arrow.ErrInvalid)
	assert.ErrorContains(t, err, "variant 'value' field is required when writing Parquet")
}

func TestReadVariantWithoutValueField(t *testing.T) {
	metadata := schema.NewByteArrayNode("metadata", parquet.Repetitions.Required, -1)
	typed := schema.MustPrimitive(schema.NewPrimitiveNodeLogical("typed_value", parquet.Repetitions.Optional,
		schema.NewIntLogicalType(32, true), parquet.Types.Int32, 0, -1))
	variant, err := schema.NewGroupNodeLogical("var", parquet.Repetitions.Optional,
		schema.FieldList{metadata, typed}, schema.VariantLogicalType{}, -1)
	require.NoError(t, err)

	pqschema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{variant}, -1)))
	outSchema, err := pqarrow.FromParquet(pqschema, nil, nil)
	require.NoError(t, err)

	vt, ok := outSchema.Field(0).Type.(*extensions.VariantType)
	require.True(t, ok)
	assert.Nil(t, vt.Value().Type)
	assert.Equal(t, arrow.PrimitiveTypes.Int32, vt.TypedValue().Type)
}

func TestUseNarrowDecimalsSchemaMapping(t *testing.T) {
	tests := []struct {
		name       string
		physical   parquet.Type
		typeLen    int
		precision  int32
		scale      int32
		wantNarrow arrow.DataType
		wantWide   arrow.DataType
	}{
		{"int32_p9", parquet.Types.Int32, -1, 9, 2, &arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal128Type{Precision: 9, Scale: 2}},
		{"int64_p9", parquet.Types.Int64, -1, 9, 2, &arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal128Type{Precision: 9, Scale: 2}},
		{"int64_p18", parquet.Types.Int64, -1, 18, 4, &arrow.Decimal64Type{Precision: 18, Scale: 4}, &arrow.Decimal128Type{Precision: 18, Scale: 4}},
		{"byte_array_p9", parquet.Types.ByteArray, -1, 9, 2, &arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal128Type{Precision: 9, Scale: 2}},
		{"byte_array_p18", parquet.Types.ByteArray, -1, 18, 4, &arrow.Decimal64Type{Precision: 18, Scale: 4}, &arrow.Decimal128Type{Precision: 18, Scale: 4}},
		{"flba4_p9", parquet.Types.FixedLenByteArray, 4, 9, 2, &arrow.Decimal32Type{Precision: 9, Scale: 2}, &arrow.Decimal128Type{Precision: 9, Scale: 2}},
		{"flba8_p9_narrows_to_dec64", parquet.Types.FixedLenByteArray, 8, 9, 2, &arrow.Decimal64Type{Precision: 9, Scale: 2}, &arrow.Decimal128Type{Precision: 9, Scale: 2}},
		{"flba16_p9_stays_dec128", parquet.Types.FixedLenByteArray, 16, 9, 2, &arrow.Decimal128Type{Precision: 9, Scale: 2}, &arrow.Decimal128Type{Precision: 9, Scale: 2}},
		{"flba8_p18", parquet.Types.FixedLenByteArray, 8, 18, 4, &arrow.Decimal64Type{Precision: 18, Scale: 4}, &arrow.Decimal128Type{Precision: 18, Scale: 4}},
		{"flba16_p18_stays_dec128", parquet.Types.FixedLenByteArray, 16, 18, 4, &arrow.Decimal128Type{Precision: 18, Scale: 4}, &arrow.Decimal128Type{Precision: 18, Scale: 4}},
		{"flba16_p19", parquet.Types.FixedLenByteArray, 16, 19, 4, &arrow.Decimal128Type{Precision: 19, Scale: 4}, &arrow.Decimal128Type{Precision: 19, Scale: 4}},
		{"flba32_p39", parquet.Types.FixedLenByteArray, 32, 39, 4, &arrow.Decimal256Type{Precision: 39, Scale: 4}, &arrow.Decimal256Type{Precision: 39, Scale: 4}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pqNode := schema.MustPrimitive(schema.NewPrimitiveNodeLogical(
				"dec", parquet.Repetitions.Optional,
				schema.NewDecimalLogicalType(tt.precision, tt.scale),
				tt.physical, tt.typeLen, -1,
			))
			pqSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode(
				"schema", parquet.Repetitions.Required, schema.FieldList{pqNode}, -1,
			)))

			gotNarrow, err := pqarrow.FromParquet(pqSchema, &pqarrow.ArrowReadProperties{UseNarrowDecimals: true}, nil)
			require.NoError(t, err)
			assert.Truef(t, arrow.TypeEqual(tt.wantNarrow, gotNarrow.Field(0).Type),
				"narrow=true: expected %s, got %s", tt.wantNarrow, gotNarrow.Field(0).Type)

			gotWide, err := pqarrow.FromParquet(pqSchema, &pqarrow.ArrowReadProperties{UseNarrowDecimals: false}, nil)
			require.NoError(t, err)
			assert.Truef(t, arrow.TypeEqual(tt.wantWide, gotWide.Field(0).Type),
				"narrow=false: expected %s, got %s", tt.wantWide, gotWide.Field(0).Type)
		})
	}
}

type testDecimalExtType struct{ arrow.ExtensionBase }
type testDecimalExtArray struct{ array.ExtensionArrayBase }

func (*testDecimalExtType) ArrayType() reflect.Type { return reflect.TypeFor[testDecimalExtArray]() }
func (*testDecimalExtType) ExtensionName() string   { return "test.decimal128_ext" }
func (*testDecimalExtType) Serialize() string       { return "" }
func (t *testDecimalExtType) ExtensionEquals(other arrow.ExtensionType) bool {
	rhs, ok := other.(*testDecimalExtType)
	return ok && arrow.TypeEqual(t.StorageType(), rhs.StorageType())
}
func (*testDecimalExtType) Deserialize(storage arrow.DataType, _ string) (arrow.ExtensionType, error) {
	return &testDecimalExtType{ExtensionBase: arrow.ExtensionBase{Storage: storage}}, nil
}

func TestUseNarrowDecimalsRespectsStoredSchema(t *testing.T) {
	decExt := &testDecimalExtType{
		ExtensionBase: arrow.ExtensionBase{Storage: &arrow.Decimal128Type{Precision: 9, Scale: 2}},
	}
	require.NoError(t, arrow.RegisterExtensionType(decExt))
	defer func() {
		require.NoError(t, arrow.UnregisterExtensionType(decExt.ExtensionName()))
	}()

	tests := []struct {
		name       string
		precision  int32
		scale      int32
		storedType arrow.DataType
	}{
		{
			name:       "decimal128_9_2",
			precision:  9,
			scale:      2,
			storedType: &arrow.Decimal128Type{Precision: 9, Scale: 2},
		},
		{
			name:       "decimal128_18_4",
			precision:  18,
			scale:      4,
			storedType: &arrow.Decimal128Type{Precision: 18, Scale: 4},
		},
		{
			name:       "decimal64_9_2",
			precision:  9,
			scale:      2,
			storedType: &arrow.Decimal64Type{Precision: 9, Scale: 2},
		},
		{
			name:       "decimal256_9_2",
			precision:  9,
			scale:      2,
			storedType: &arrow.Decimal256Type{Precision: 9, Scale: 2},
		},
		{
			name:       "extension_decimal128_9_2",
			precision:  9,
			scale:      2,
			storedType: decExt,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pqNode := schema.MustPrimitive(schema.NewPrimitiveNodeLogical(
				"dec",
				parquet.Repetitions.Optional,
				schema.NewDecimalLogicalType(tt.precision, tt.scale),
				parquet.Types.FixedLenByteArray,
				int(pqarrow.DecimalSize(tt.precision)),
				-1,
			))
			pqSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode(
				"schema", parquet.Repetitions.Required, schema.FieldList{pqNode}, -1,
			)))

			origin := arrow.NewSchema([]arrow.Field{{
				Name:     "dec",
				Type:     tt.storedType,
				Nullable: true,
			}}, nil)
			serialized := flight.SerializeSchema(origin, memory.DefaultAllocator)
			kv := metadata.NewKeyValueMetadata()
			kv.Append("ARROW:schema", base64.StdEncoding.EncodeToString(serialized))

			got, err := pqarrow.FromParquet(pqSchema, &pqarrow.ArrowReadProperties{UseNarrowDecimals: true}, kv)
			require.NoError(t, err)
			require.Equal(t, 1, got.NumFields())
			assert.Truef(t, arrow.TypeEqual(tt.storedType, got.Field(0).Type),
				"expected %s, got %s", tt.storedType, got.Field(0).Type)
		})
	}
}

func TestUseNarrowDecimalsTwoLevelList(t *testing.T) {
	list9 := schema.Must(schema.NewGroupNodeLogical("list9", parquet.Repetitions.Optional, schema.FieldList{
		schema.MustPrimitive(schema.NewPrimitiveNodeLogical(
			"element",
			parquet.Repetitions.Repeated,
			schema.NewDecimalLogicalType(9, 2),
			parquet.Types.FixedLenByteArray,
			int(pqarrow.DecimalSize(9)),
			-1,
		)),
	}, schema.NewListLogicalType(), -1))
	list18 := schema.Must(schema.NewGroupNodeLogical("list18", parquet.Repetitions.Optional, schema.FieldList{
		schema.MustPrimitive(schema.NewPrimitiveNodeLogical(
			"element",
			parquet.Repetitions.Repeated,
			schema.NewDecimalLogicalType(18, 4),
			parquet.Types.FixedLenByteArray,
			int(pqarrow.DecimalSize(18)),
			-1,
		)),
	}, schema.NewListLogicalType(), -1))

	pqSchema := schema.NewSchema(schema.MustGroup(schema.NewGroupNode(
		"schema", parquet.Repetitions.Required, schema.FieldList{list9, list18}, -1,
	)))

	tests := []struct {
		name              string
		useNarrowDecimals bool
		want9             arrow.DataType
		want18            arrow.DataType
	}{
		{
			name:              "narrow_true",
			useNarrowDecimals: true,
			want9:             &arrow.Decimal32Type{Precision: 9, Scale: 2},
			want18:            &arrow.Decimal64Type{Precision: 18, Scale: 4},
		},
		{
			name:              "narrow_false",
			useNarrowDecimals: false,
			want9:             &arrow.Decimal128Type{Precision: 9, Scale: 2},
			want18:            &arrow.Decimal128Type{Precision: 18, Scale: 4},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := pqarrow.FromParquet(pqSchema, &pqarrow.ArrowReadProperties{UseNarrowDecimals: tt.useNarrowDecimals}, nil)
			require.NoError(t, err)
			require.Equal(t, 2, got.NumFields())

			got9, ok := got.Field(0).Type.(*arrow.ListType)
			require.True(t, ok)
			assert.Truef(t, arrow.TypeEqual(tt.want9, got9.Elem()), "list9: expected %s, got %s", tt.want9, got9.Elem())

			got18, ok := got.Field(1).Type.(*arrow.ListType)
			require.True(t, ok)
			assert.Truef(t, arrow.TypeEqual(tt.want18, got18.Elem()), "list18: expected %s, got %s", tt.want18, got18.Elem())
		})
	}
}
