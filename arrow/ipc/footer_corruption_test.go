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

package ipc_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

// Every single-byte corruption of a file's footer must surface as an error
// from NewFileReader or from reading the records, never as a panic.
func TestFileReaderCorruptFooter(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "i", Type: arrow.PrimitiveTypes.Int64},
		{Name: "s", Type: arrow.StructOf(arrow.Field{Name: "x", Type: arrow.BinaryTypes.String, Nullable: true})},
		{Name: "d", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}},
	}, nil)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	sb := bldr.Field(1).(*array.StructBuilder)
	sb.AppendValues([]bool{true, true})
	sb.FieldBuilder(0).(*array.StringBuilder).AppendValues([]string{"a", "b"}, nil)
	db := bldr.Field(2).(*array.BinaryDictionaryBuilder)
	require.NoError(t, db.AppendString("x"))
	require.NoError(t, db.AppendString("y"))
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	w, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	file := buf.Bytes()

	const trailer = 4 + len("ARROW1")
	footerLen := int(binary.LittleEndian.Uint32(file[len(file)-trailer:]))
	footerStart := len(file) - trailer - footerLen

	for pos := footerStart; pos < len(file)-trailer; pos++ {
		for _, v := range []byte{0x00, 0x7f, 0x80, 0xff} {
			corrupt := bytes.Clone(file)
			corrupt[pos] ^= v | 1
			require.NotPanics(t, func() {
				r, err := ipc.NewFileReader(bytes.NewReader(corrupt))
				if err != nil {
					return
				}
				defer r.Close()
				for i := range r.NumRecords() {
					if rec, err := r.RecordBatchAt(i); err == nil {
						rec.Release()
					}
				}
			}, "footer byte %d xor %#x", pos-footerStart, v|1)
		}
	}
}
