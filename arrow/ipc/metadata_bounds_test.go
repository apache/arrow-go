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
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/internal/dictutils"
	"github.com/apache/arrow-go/v18/arrow/internal/flatbuf"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schemaBytes serializes schema as a standalone Schema flatbuffer.
func schemaBytes(t *testing.T, schema *arrow.Schema) []byte {
	t.Helper()
	var memo dictutils.Memo
	memo.Mapper.ImportSchema(schema)
	b := flatbuffers.NewBuilder(0)
	b.Finish(schemaToFB(b, schema, &memo.Mapper))
	return b.FinishedBytes()
}

// setVectorLen overwrites the element count of the vector stored in tbl's
// field slot.
func setVectorLen(t *testing.T, tbl flatbuffers.Table, slot flatbuffers.VOffsetT, n uint32) {
	t.Helper()
	o := flatbuffers.UOffsetT(tbl.Offset(slot))
	require.NotZero(t, o, "vector slot %d not present", slot)
	binary.LittleEndian.PutUint32(tbl.Bytes[tbl.Vector(o)-flatbuffers.SizeUOffsetT:], n)
}

func decodeSchema(buf []byte) (*arrow.Schema, error) {
	return schemaFromFB(flatbuf.GetRootAsSchema(buf, 0), &dictutils.Memo{})
}

func TestSchemaFromFBRejectsOversizedVectors(t *testing.T) {
	meta := arrow.NewMetadata([]string{"k"}, []string{"v"})
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Type: arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64})},
	}, &meta)

	const (
		schemaFieldsSlot   = 6
		schemaMetadataSlot = 8
		fieldChildrenSlot  = 14
	)

	tests := []struct {
		name  string
		patch func(t *testing.T, fb *flatbuf.Schema)
		want  string
	}{
		{"schema fields", func(t *testing.T, fb *flatbuf.Schema) {
			setVectorLen(t, fb.Table(), schemaFieldsSlot, 1<<31-1)
		}, "schema field count 2147483647 exceeds metadata size"},
		{"schema metadata", func(t *testing.T, fb *flatbuf.Schema) {
			setVectorLen(t, fb.Table(), schemaMetadataSlot, 1<<31-1)
		}, "custom metadata count 2147483647 exceeds metadata size"},
		{"field children", func(t *testing.T, fb *flatbuf.Schema) {
			var field flatbuf.Field
			require.True(t, fb.Fields(&field, 0))
			setVectorLen(t, field.Table(), fieldChildrenSlot, 1<<31-1)
		}, "field children count 2147483647 exceeds metadata size"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			buf := schemaBytes(t, schema)
			tt.patch(t, flatbuf.GetRootAsSchema(buf, 0))
			_, err := decodeSchema(buf)
			assert.ErrorContains(t, err, tt.want)
		})
	}
}

func nestedStruct(depth int) arrow.DataType {
	var dt = arrow.PrimitiveTypes.Int32
	for range depth {
		dt = arrow.StructOf(arrow.Field{Name: "f", Type: dt, Nullable: true})
	}
	return dt
}

func TestSchemaFromFBNestingDepth(t *testing.T) {
	// The record batch loader reads a top-level field with kMaxNestingDepth
	// levels of children, so the schema decoder must accept that much.
	ok := arrow.NewSchema([]arrow.Field{{Name: "top", Type: nestedStruct(kMaxNestingDepth)}}, nil)
	got, err := decodeSchema(schemaBytes(t, ok))
	require.NoError(t, err)
	assert.True(t, got.Equal(ok))

	deep := arrow.NewSchema([]arrow.Field{{Name: "top", Type: nestedStruct(kMaxNestingDepth + 1)}}, nil)
	_, err = decodeSchema(schemaBytes(t, deep))
	assert.ErrorContains(t, err, "field nesting exceeds maximum depth")
}

func TestSchemaFromFBRejectsSharedFieldTables(t *testing.T) {
	// Every struct level lists the same child table twice, so a buffer of a
	// few hundred bytes describes 2^40 leaf fields.
	b := flatbuffers.NewBuilder(0)
	name := b.CreateString("f")

	flatbuf.IntStart(b)
	flatbuf.IntAddBitWidth(b, 64)
	flatbuf.IntAddIsSigned(b, true)
	intType := flatbuf.IntEnd(b)
	flatbuf.FieldStart(b)
	flatbuf.FieldAddName(b, name)
	flatbuf.FieldAddTypeType(b, flatbuf.TypeInt)
	flatbuf.FieldAddType(b, intType)
	field := flatbuf.FieldEnd(b)

	for range 40 {
		flatbuf.FieldStartChildrenVector(b, 2)
		b.PrependUOffsetT(field)
		b.PrependUOffsetT(field)
		children := b.EndVector(2)
		flatbuf.Struct_Start(b)
		structType := flatbuf.Struct_End(b)
		flatbuf.FieldStart(b)
		flatbuf.FieldAddName(b, name)
		flatbuf.FieldAddTypeType(b, flatbuf.TypeStruct_)
		flatbuf.FieldAddType(b, structType)
		flatbuf.FieldAddChildren(b, children)
		field = flatbuf.FieldEnd(b)
	}

	flatbuf.SchemaStartFieldsVector(b, 1)
	b.PrependUOffsetT(field)
	fields := b.EndVector(1)
	flatbuf.SchemaStart(b)
	flatbuf.SchemaAddFields(b, fields)
	b.Finish(flatbuf.SchemaEnd(b))

	_, err := decodeSchema(b.FinishedBytes())
	assert.ErrorContains(t, err, "schema has more fields than its metadata can hold")
}

// recordBatchFB builds a RecordBatch flatbuffer with the given nodes, buffers
// and variadic buffer counts.
func recordBatchFB(fields []fieldMetadata, bufs []bufferMetadata, codec flatbuf.CompressionType, variadic []int64) *flatbuf.RecordBatch {
	b := flatbuffers.NewBuilder(0)
	b.Finish(recordToFB(b, 1, 0, fields, bufs, codec, variadic))
	return flatbuf.GetRootAsRecordBatch(b.FinishedBytes(), 0)
}

func TestLoadBinaryViewRejectsVariadicCountPastBuffers(t *testing.T) {
	ctx := &arrayLoaderContext{
		src: ipcSource{
			meta:     recordBatchFB([]fieldMetadata{{Len: 0}}, make([]bufferMetadata, 2), -1, []int64{1 << 40}),
			rawBytes: memory.NewBufferBytes(nil),
			mem:      memory.DefaultAllocator,
		},
		max:     kMaxNestingDepth,
		version: MetadataV5,
	}
	assert.PanicsWithError(t, "arrow/ipc: variadic buffer count 1099511627776 exceeds the buffers in the message", func() {
		ctx.loadArray(arrow.BinaryTypes.StringView)
	})
}

func TestCompressedBufferRejectsImpossibleLength(t *testing.T) {
	var zd zstdDecoders
	for _, codec := range []flatbuf.CompressionType{flatbuf.CompressionTypeLZ4_FRAME, flatbuf.CompressionTypeZSTD} {
		for _, size := range []int64{1 << 40, -2} {
			t.Run(codec.String(), func(t *testing.T) {
				body := make([]byte, 16)
				binary.LittleEndian.PutUint64(body, uint64(size))
				dec := getDecompressor(codec, &zd)
				defer dec.Close()
				src := ipcSource{
					meta:     recordBatchFB([]fieldMetadata{{Len: 1}}, []bufferMetadata{{Offset: 0, Len: 16}}, codec, nil),
					rawBytes: memory.NewBufferBytes(body),
					codec:    dec,
					mem:      memory.DefaultAllocator,
				}
				assert.PanicsWithError(t, fmt.Sprintf("arrow/ipc: invalid decompressed length %d for a 8-byte compressed buffer", size), func() {
					src.buffer(0)
				})
			})
		}
	}
}
