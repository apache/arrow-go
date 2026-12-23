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
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/internal/arrdata"
	"github.com/apache/arrow-go/v18/arrow/internal/flatbuf"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFile(t *testing.T) {
	tempDir := t.TempDir()

	for name, recs := range arrdata.Records {
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)

			f, err := os.CreateTemp(tempDir, "go-arrow-file-")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()

			arrdata.WriteFile(t, f, mem, recs[0].Schema(), recs)
			arrdata.CheckArrowFile(t, f, mem, recs[0].Schema(), recs)
			arrdata.CheckArrowConcurrentFile(t, f, mem, recs[0].Schema(), recs)
		})
	}
}

func TestFileCompressed(t *testing.T) {
	tempDir := t.TempDir()

	compressTypes := []flatbuf.CompressionType{
		flatbuf.CompressionTypeLZ4_FRAME, flatbuf.CompressionTypeZSTD,
	}

	for _, codec := range compressTypes {
		for name, recs := range arrdata.Records {
			for _, n := range []int{0, 1, 2, 3} {
				t.Run(fmt.Sprintf("%s compress concurrency %d", name, n), func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
					defer mem.AssertSize(t, 0)

					f, err := os.CreateTemp(tempDir, "go-arrow-file-")
					if err != nil {
						t.Fatal(err)
					}
					defer f.Close()

					arrdata.WriteFileCompressed(t, f, mem, recs[0].Schema(), recs, codec, n)
					arrdata.CheckArrowFile(t, f, mem, recs[0].Schema(), recs)
					arrdata.CheckArrowConcurrentFile(t, f, mem, recs[0].Schema(), recs)
				})
			}
		}
	}
}

func TestFileEmbedsStream(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	recs := arrdata.Records["primitives"]
	schema := recs[0].Schema()

	var buf bytes.Buffer
	w, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	require.NoError(t, err)
	defer w.Close()

	for _, rec := range recs {
		require.NoError(t, w.Write(rec))
	}

	require.NoError(t, w.Close())

	// we should be able to read a valid ipc stream within the ipc file

	// create an ipc stream reader, skipping the file magic+padding bytes
	rdr, err := ipc.NewReader(bytes.NewReader(buf.Bytes()[8:]), ipc.WithSchema(schema), ipc.WithAllocator(mem))
	require.NoError(t, err)
	defer rdr.Release()

	// the stream reader should know to stop before the footer if the EOS indicator is properly written
	var i int
	for rdr.Next() {
		rec := rdr.Record()
		require.Truef(t, array.RecordEqual(rec, recs[i]), "records[%d] differ", i)
		i++
	}

	require.NoError(t, rdr.Err())
}

func TestFileReaderConcurrentDictionaries(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	nestedType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.ListOf(dictType)}

	// words returns a dictionary array of n distinct values
	words := func(prefix string, n int) arrow.Array {
		bldr := array.NewDictionaryBuilder(mem, dictType).(*array.BinaryDictionaryBuilder)
		defer bldr.Release()
		for i := range n {
			require.NoError(t, bldr.AppendString(fmt.Sprintf("%s%d", prefix, i)))
		}
		return bldr.NewArray()
	}
	// nested returns a dictionary array whose values are lists of dictionary-encoded strings
	nested := func(prefix string) arrow.Array {
		values := words(prefix, 4)
		defer values.Release()
		offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1, 2, 3, 4}))
		data := array.NewData(nestedType.ValueType, 4, []*memory.Buffer{nil, offsets}, []arrow.ArrayData{values.Data()}, 0, 0)
		defer data.Release()
		dict := array.MakeFromData(data)
		defer dict.Release()
		indices := array.NewInt8Builder(mem)
		defer indices.Release()
		indices.AppendValues([]int8{3, 2, 1, 0}, nil)
		idx := indices.NewArray()
		defer idx.Release()
		return array.NewDictionaryArray(nestedType, idx, dict)
	}

	const numBatches = 4
	fields := make([]arrow.Field, 0, 8)
	for i := range 4 {
		fields = append(fields,
			arrow.Field{Name: fmt.Sprintf("flat%d", i), Type: dictType, Nullable: true},
			arrow.Field{Name: fmt.Sprintf("nested%d", i), Type: nestedType, Nullable: true})
	}
	schema := arrow.NewSchema(fields, nil)

	columns := make([]arrow.Array, len(fields))
	for i, f := range fields {
		if f.Type == arrow.DataType(nestedType) {
			columns[i] = nested(f.Name)
		} else {
			columns[i] = words(f.Name, 4)
		}
		defer columns[i].Release()
	}
	expected := array.NewRecordBatch(schema, columns, 4)
	defer expected.Release()

	var buf bytes.Buffer
	w, err := ipc.NewFileWriter(&buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))
	require.NoError(t, err)
	for range numBatches {
		require.NoError(t, w.Write(expected))
	}
	require.NoError(t, w.Close())

	// a new reader each time, because the first reads set up the dictionaries
	for range 20 {
		r, err := ipc.NewFileReader(bytes.NewReader(buf.Bytes()), ipc.WithAllocator(mem))
		require.NoError(t, err)

		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range 20 {
					rec, err := r.RecordBatchAt((g + i) % numBatches)
					if !assert.NoError(t, err) {
						return
					}
					equal := array.RecordEqual(expected, rec)
					rec.Release()
					if !assert.True(t, equal, "read the wrong values") {
						return
					}
				}
			}()
		}
		wg.Wait()
		require.NoError(t, r.Close())
	}
}
