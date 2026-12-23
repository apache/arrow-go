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

package ipc

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/internal/dictutils"
	"github.com/apache/arrow-go/v18/arrow/internal/flatbuf"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRWSchema(t *testing.T) {
	meta := arrow.NewMetadata([]string{"k1", "k2", "k3"}, []string{"v1", "v2", "v3"})

	mType := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
	mType.SetItemNullable(false)
	for _, tc := range []struct {
		schema *arrow.Schema
		memo   dictutils.Memo
	}{
		{
			schema: arrow.NewSchema([]arrow.Field{
				{Name: "f1", Type: arrow.PrimitiveTypes.Int64},
				{Name: "f2", Type: arrow.PrimitiveTypes.Uint16},
				{Name: "f3", Type: arrow.PrimitiveTypes.Float64},
				{Name: "f4", Type: mType},
			}, &meta),
			memo: dictutils.Memo{},
		},
	} {
		t.Run("", func(t *testing.T) {
			b := flatbuffers.NewBuilder(0)

			tc.memo.Mapper.ImportSchema(tc.schema)
			offset := schemaToFB(b, tc.schema, &tc.memo.Mapper)
			b.Finish(offset)

			buf := b.FinishedBytes()

			fb := flatbuf.GetRootAsSchema(buf, 0)
			got, err := schemaFromFB(fb, &tc.memo)
			if err != nil {
				t.Fatal(err)
			}

			if !got.Equal(tc.schema) {
				t.Fatalf("r/w schema failed:\ngot = %#v\nwant= %#v\n", got, tc.schema)
			}

			{
				got := got.Metadata()
				want := tc.schema.Metadata()
				if got.Len() != want.Len() {
					t.Fatalf("invalid metadata len: got=%d, want=%d", got.Len(), want.Len())
				}
				if got, want := got.Keys(), want.Keys(); !reflect.DeepEqual(got, want) {
					t.Fatalf("invalid metadata keys:\ngot =%v\nwant=%v\n", got, want)
				}
				if got, want := got.Values(), want.Values(); !reflect.DeepEqual(got, want) {
					t.Fatalf("invalid metadata values:\ngot =%v\nwant=%v\n", got, want)
				}
			}
		})
	}
}

func TestMapFieldMetadataRoundTrip(t *testing.T) {
	keyMeta := arrow.NewMetadata([]string{"my.key.id"}, []string{"100"})
	itemMeta := arrow.NewMetadata([]string{"my.item.id"}, []string{"200"})

	mapType := arrow.MapOfFields(
		arrow.Field{Name: "key", Type: arrow.BinaryTypes.String, Metadata: keyMeta},
		arrow.Field{Name: "value", Type: arrow.PrimitiveTypes.Int32, Nullable: true, Metadata: itemMeta},
	)
	mapType.KeysSorted = true
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "m", Type: mapType, Nullable: true},
	}, nil)

	var buf bytes.Buffer
	w := NewWriter(&buf, WithSchema(schema), WithAllocator(memory.DefaultAllocator))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(bytes.NewReader(buf.Bytes()), WithAllocator(memory.DefaultAllocator))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()

	roundTripped := r.Schema()
	if !roundTripped.Equal(schema) {
		t.Fatalf("schema mismatch after IPC round-trip:\ngot:  %s\nwant: %s", roundTripped, schema)
	}

	rtMap := roundTripped.Field(0).Type.(*arrow.MapType)
	if got, ok := rtMap.KeyField().Metadata.GetValue("my.key.id"); !ok || got != "100" {
		t.Fatalf("key field metadata lost after IPC round-trip: got keys=%v", rtMap.KeyField().Metadata.Keys())
	}
	if got, ok := rtMap.ItemField().Metadata.GetValue("my.item.id"); !ok || got != "200" {
		t.Fatalf("item field metadata lost after IPC round-trip: got keys=%v", rtMap.ItemField().Metadata.Keys())
	}
	assert.True(t, rtMap.ItemField().Nullable)
	assert.True(t, rtMap.KeysSorted)
}

func TestRWFooter(t *testing.T) {
	for _, tc := range []struct {
		schema *arrow.Schema
		dicts  []dataBlock
		recs   []dataBlock
	}{
		{
			schema: arrow.NewSchema([]arrow.Field{
				{Name: "f1", Type: arrow.PrimitiveTypes.Int64},
				{Name: "f2", Type: arrow.PrimitiveTypes.Uint16},
				{Name: "f3", Type: arrow.PrimitiveTypes.Float64},
			}, nil),
			dicts: []dataBlock{
				fileBlock{offset: 1, meta: 2, body: 3},
				fileBlock{offset: 4, meta: 5, body: 6},
				fileBlock{offset: 7, meta: 8, body: 9},
			},
			recs: []dataBlock{
				fileBlock{offset: 0, meta: 10, body: 30},
				fileBlock{offset: 10, meta: 30, body: 60},
				fileBlock{offset: 20, meta: 30, body: 40},
			},
		},
	} {
		t.Run("", func(t *testing.T) {
			o := new(bytes.Buffer)

			err := writeFileFooter(tc.schema, tc.dicts, tc.recs, o)
			if err != nil {
				t.Fatal(err)
			}

			footer := flatbuf.GetRootAsFooter(o.Bytes(), 0)

			if got, want := MetadataVersion(footer.Version()), currentMetadataVersion; got != want {
				t.Errorf("invalid metadata version: got=%[1]d %#[1]x, want=%[2]d %#[2]x", int16(got), int16(want))
			}

			schema, err := schemaFromFB(footer.Schema(nil), nil)
			if err != nil {
				t.Fatal(err)
			}

			if !schema.Equal(tc.schema) {
				t.Fatalf("schema r/w error:\ngot= %v\nwant=%v", schema, tc.schema)
			}

			if got, want := footer.DictionariesLength(), len(tc.dicts); got != want {
				t.Fatalf("dicts len differ: got=%d, want=%d", got, want)
			}

			for i, dict := range tc.dicts {
				var blk flatbuf.Block
				if !footer.Dictionaries(&blk, i) {
					t.Fatalf("could not get dictionary %d", i)
				}
				got := fileBlock{offset: blk.Offset(), meta: blk.MetaDataLength(), body: blk.BodyLength()}
				want := dict
				if got != want {
					t.Errorf("dict[%d] differ:\ngot= %v\nwant=%v", i, got, want)
				}
			}

			if got, want := footer.RecordBatchesLength(), len(tc.recs); got != want {
				t.Fatalf("recs len differ: got=%d, want=%d", got, want)
			}

			for i, rec := range tc.recs {
				var blk flatbuf.Block
				if !footer.RecordBatches(&blk, i) {
					t.Fatalf("could not get record %d", i)
				}
				got := fileBlock{offset: blk.Offset(), meta: blk.MetaDataLength(), body: blk.BodyLength()}
				want := rec
				if got != want {
					t.Errorf("record[%d] differ:\ngot= %v\nwant=%v", i, got, want)
				}
			}
		})
	}
}

func exampleUUID(mem memory.Allocator) arrow.Array {
	extType := extensions.NewUUIDType()
	bldr := array.NewExtensionBuilder(mem, extType)
	defer bldr.Release()

	bldr.Builder.(*array.FixedSizeBinaryBuilder).AppendValues(
		[][]byte{nil, []byte("abcdefghijklmno0"), []byte("abcdefghijklmno1"), []byte("abcdefghijklmno2")},
		[]bool{false, true, true, true})

	return bldr.NewArray()
}

func TestUnrecognizedExtensionType(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	extArr := exampleUUID(pool)
	defer extArr.Release()

	batch := array.NewRecordBatch(
		arrow.NewSchema([]arrow.Field{
			{Name: "f0", Type: extArr.DataType(), Nullable: true}}, nil),
		[]arrow.Array{extArr}, 4)
	defer batch.Release()

	storageArr := extArr.(array.ExtensionArray).Storage()

	var buf bytes.Buffer
	wr := NewWriter(&buf, WithAllocator(pool), WithSchema(batch.Schema()))
	assert.NoError(t, wr.Write(batch))
	wr.Close()

	// unregister the uuid type before we read back the buffer so it is
	// unrecognized when reading back the record batch.
	assert.NoError(t, arrow.UnregisterExtensionType("arrow.uuid"))
	// re-register once the test is complete
	defer arrow.RegisterExtensionType(extensions.NewUUIDType())
	rdr, err := NewReader(&buf, WithAllocator(pool))
	defer rdr.Release()

	assert.NoError(t, err)
	assert.True(t, rdr.Next())

	rec := rdr.Record()
	assert.NotNil(t, rec)

	// create a record batch with the same data, but the field should contain the
	// extension metadata and be of the storage type instead of being the extension type.
	extMetadata := arrow.NewMetadata([]string{ExtensionTypeKeyName, ExtensionMetadataKeyName}, []string{"uuid", "uuid-serialized"})
	batchNoExt := array.NewRecordBatch(
		arrow.NewSchema([]arrow.Field{
			{Name: "f0", Type: storageArr.DataType(), Nullable: true, Metadata: extMetadata},
		}, nil), []arrow.Array{storageArr}, 4)
	defer batchNoExt.Release()

	assert.Truef(t, array.RecordEqual(rec, batchNoExt), "expected: %s\ngot: %s\n", batchNoExt, rec)
}

func TestDecimalFromFBPrecision(t *testing.T) {
	for _, tc := range []struct{ width, max int32 }{{32, 9}, {64, 18}, {128, 38}, {256, 76}} {
		for _, precision := range []int32{-1, 0, 1, tc.max, tc.max + 1} {
			b := flatbuffers.NewBuilder(0)
			flatbuf.DecimalStart(b)
			flatbuf.DecimalAddBitWidth(b, tc.width)
			flatbuf.DecimalAddPrecision(b, precision)
			flatbuf.DecimalAddScale(b, -2)
			b.Finish(flatbuf.DecimalEnd(b))
			data := flatbuf.GetRootAsDecimal(b.FinishedBytes(), 0)
			got, err := decimalFromFB(*data)
			if precision < 1 || precision > tc.max {
				assert.Error(t, err, "width=%d precision=%d", tc.width, precision)
			} else if assert.NoError(t, err, "width=%d precision=%d", tc.width, precision) {
				decimal := got.(arrow.DecimalType)
				assert.Equal(t, int(tc.width), decimal.BitWidth())
				assert.Equal(t, precision, decimal.GetPrecision())
				assert.Equal(t, int32(-2), decimal.GetScale())
			}
		}
	}
}

func TestReadDictionaryHonorsMessageMetadataVersion(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	unionType := arrow.SparseUnionOf(
		[]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true}},
		[]arrow.UnionTypeCode{0},
	)
	expected, _, err := array.FromJSON(mem, unionType, strings.NewReader(`[[0, 10], [0, 20]]`))
	require.NoError(t, err)
	defer expected.Release()

	// Body layout: 8-byte padded type_ids [0, 0] + 8-byte int32 child values [10, 20].
	rawBody := make([]byte, 16)
	arrow.Int32Traits.PutValue(rawBody[8:12], 10)
	arrow.Int32Traits.PutValue(rawBody[12:16], 20)
	bodyBuf := memory.NewBufferBytes(rawBody)
	defer bodyBuf.Release()

	fields := []fieldMetadata{{Len: 2, Nulls: 0}, {Len: 2, Nulls: 0}}
	v5Bufs := []bufferMetadata{
		{Offset: 0, Len: 2}, // union type_ids
		{Offset: 8, Len: 0}, // child validity (0 nulls)
		{Offset: 8, Len: 8}, // child values
	}
	v4Bufs := append([]bufferMetadata{{Offset: 0, Len: 0}}, v5Bufs...) // pre-V5 union validity slot

	buildDictMsg := func(ver flatbuf.MetadataVersion, bufs []bufferMetadata) *memory.Buffer {
		b := flatbuffers.NewBuilder(256)
		recFB := recordToFB(b, 2, int64(len(rawBody)), fields, bufs, -1, nil)
		flatbuf.DictionaryBatchStart(b)
		flatbuf.DictionaryBatchAddId(b, 0)
		flatbuf.DictionaryBatchAddData(b, recFB)
		flatbuf.DictionaryBatchAddIsDelta(b, false)
		dictFB := flatbuf.DictionaryBatchEnd(b)

		flatbuf.MessageStart(b)
		flatbuf.MessageAddVersion(b, ver)
		flatbuf.MessageAddHeaderType(b, flatbuf.MessageHeaderDictionaryBatch)
		flatbuf.MessageAddHeader(b, dictFB)
		flatbuf.MessageAddBodyLength(b, int64(len(rawBody)))
		b.Finish(flatbuf.MessageEnd(b))
		return writeFBBuilder(b, mem)
	}

	for _, tc := range []struct {
		name    string
		ver     flatbuf.MetadataVersion
		bufs    []bufferMetadata
		wantErr bool
	}{
		{name: "V4_with_legacy_union_validity_slot", ver: flatbuf.MetadataVersionV4, bufs: v4Bufs, wantErr: false},
		{name: "V5_without_union_validity_slot", ver: flatbuf.MetadataVersionV5, bufs: v5Bufs, wantErr: false},
		{name: "V4_missing_legacy_union_validity_slot", ver: flatbuf.MetadataVersionV4, bufs: v5Bufs, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dec := ipcDecoder{memo: dictutils.NewMemo(), mem: mem}
			defer dec.memo.Clear()
			require.NoError(t, dec.memo.AddType(0, unionType))

			metaBuf := buildDictMsg(tc.ver, tc.bufs)
			defer metaBuf.Release()

			_, err := dec.readDictionary(metaBuf, bodyBuf)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			gotData, err := dec.memo.Dict(0, mem)
			require.NoError(t, err)
			gotArr := array.MakeFromData(gotData)
			defer gotArr.Release()
			assert.True(t, array.Equal(expected, gotArr))
		})
	}
}

func TestExtensionOverDictionary(t *testing.T) {
	pool := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer pool.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
		Ordered:   true,
	}
	extType := extensions.NewOpaqueType(dictType, "label", "test")

	dictBuilder := array.NewDictionaryBuilder(pool, dictType).(*array.BinaryDictionaryBuilder)
	defer dictBuilder.Release()
	require.NoError(t, dictBuilder.AppendString("a"))
	dictBuilder.AppendNull()
	require.NoError(t, dictBuilder.AppendString("b"))
	require.NoError(t, dictBuilder.AppendString("a"))
	storage := dictBuilder.NewArray()
	defer storage.Release()

	extArr := array.NewExtensionArrayWithStorage(extType, storage)
	defer extArr.Release()

	schema := arrow.NewSchema([]arrow.Field{{Name: "f0", Type: extType, Nullable: true}}, nil)
	batch := array.NewRecordBatch(schema, []arrow.Array{extArr}, int64(extArr.Len()))
	defer batch.Release()

	t.Run("stream", func(t *testing.T) {
		var buf bytes.Buffer
		wr := NewWriter(&buf, WithAllocator(pool), WithSchema(schema))
		require.NoError(t, wr.Write(batch))
		require.NoError(t, wr.Close())

		rdr, err := NewReader(&buf, WithAllocator(pool))
		require.NoError(t, err)
		defer rdr.Release()

		require.True(t, rdr.Next())
		rec := rdr.RecordBatch()
		require.True(t, array.RecordEqual(batch, rec), "expected: %s\ngot: %s", batch, rec)
		assert.True(t, rec.Schema().Field(0).Type.(*extensions.OpaqueType).StorageType().(*arrow.DictionaryType).Ordered)
	})

	t.Run("file", func(t *testing.T) {
		var buf bytes.Buffer
		wr, err := NewFileWriter(&buf, WithAllocator(pool), WithSchema(schema))
		require.NoError(t, err)
		require.NoError(t, wr.Write(batch))
		require.NoError(t, wr.Close())

		rdr, err := NewFileReader(bytes.NewReader(buf.Bytes()), WithAllocator(pool))
		require.NoError(t, err)
		defer rdr.Close()

		rec, err := rdr.RecordBatchAt(0)
		require.NoError(t, err)
		defer rec.Release()
		require.True(t, array.RecordEqual(batch, rec), "expected: %s\ngot: %s", batch, rec)
		assert.True(t, rec.Schema().Field(0).Type.(*extensions.OpaqueType).StorageType().(*arrow.DictionaryType).Ordered)
	})
}
