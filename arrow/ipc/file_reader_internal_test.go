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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package ipc

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileReaderInitFailureReleasesDictionaries(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value",
		Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int8,
			ValueType: arrow.BinaryTypes.String,
		},
	}}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	column := builder.Field(0).(*array.BinaryDictionaryBuilder)
	column.Append([]byte("value"))
	record := builder.NewRecordBatch()
	defer record.Release()
	defer builder.Release()

	var buf bytes.Buffer
	writer, err := NewFileWriter(&buf, WithAllocator(mem), WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	wrongSchema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}}, nil)
	reader, err := NewFileReader(bytes.NewReader(buf.Bytes()), WithAllocator(mem), WithSchema(wrongSchema))
	require.Error(t, err)
	require.Nil(t, reader)
}

func TestLoadRecordBatchReturnsMalformedMetadataErrors(t *testing.T) {
	meta := memory.NewBufferBytes([]byte{0})
	defer meta.Release()
	body := memory.NewBufferBytes(nil)
	defer body.Release()

	d := ipcDecoder{schema: arrow.NewSchema(nil, nil), mem: memory.DefaultAllocator}
	rec, err := d.loadRecordBatch(meta, body)
	require.Error(t, err)
	require.Nil(t, rec)
}

func TestFileReaderConcurrentDictionaryDeltas(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	schema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: dictType}}, nil)

	var buf bytes.Buffer
	// FileWriter doesn't write deltas, but other Arrow implementations do
	pw := &fileWriter{streamWriter: streamWriter{w: &buf}, schema: schema}
	w := NewWriterWithPayloadWriter(pw, WithSchema(schema), WithAllocator(mem), WithDictionaryDeltas(true))
	for _, values := range []string{`["a", "b"]`, `["a", "b", "c"]`, `["a", "b", "c", "d"]`} {
		dict, _, err := array.FromJSON(mem, dictType.ValueType, strings.NewReader(values))
		require.NoError(t, err)
		indices, _, err := array.FromJSON(mem, dictType.IndexType, strings.NewReader(`[1, 0]`))
		require.NoError(t, err)
		arr := array.NewDictionaryArray(dictType, indices, dict)
		rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 2)
		require.NoError(t, w.Write(rec))
		rec.Release()
		arr.Release()
		indices.Release()
		dict.Release()
	}
	require.NoError(t, w.Close())

	for range 200 {
		r, err := NewFileReader(bytes.NewReader(buf.Bytes()), WithAllocator(mem))
		require.NoError(t, err)

		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rec, err := r.RecordBatchAt(2)
				if !assert.NoError(t, err) {
					return
				}
				defer rec.Release()
				assert.Equal(t, `["a" "b" "c" "d"]`, rec.Column(0).(*array.Dictionary).Dictionary().String())
			}()
		}
		wg.Wait()
		require.NoError(t, r.Close())
	}
}
