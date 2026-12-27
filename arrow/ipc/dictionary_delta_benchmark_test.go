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
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func benchmarkDeltaStream(b *testing.B, numBatches, perBatch int, valueType arrow.DataType) []byte {
	b.Helper()
	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valueType}
	schema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: dt}}, nil)
	var buf bytes.Buffer
	w := NewWriter(&buf, WithSchema(schema), WithDictionaryDeltas(true))
	for bi := 0; bi < numBatches; bi++ {
		nvals := (bi + 1) * perBatch
		var dict arrow.Array
		if valueType.ID() == arrow.STRING {
			vb := array.NewStringBuilder(memory.DefaultAllocator)
			vb.Reserve(nvals)
			for i := 0; i < nvals; i++ {
				vb.Append(fmt.Sprintf("value_%d", i))
			}
			dict = vb.NewArray()
			vb.Release()
		} else {
			vb := array.NewInt64Builder(memory.DefaultAllocator)
			vb.Reserve(nvals)
			for i := 0; i < nvals; i++ {
				vb.UnsafeAppend(int64(i))
			}
			dict = vb.NewArray()
			vb.Release()
		}
		ib := array.NewInt32Builder(memory.DefaultAllocator)
		ib.Reserve(perBatch)
		for i := 0; i < perBatch; i++ {
			ib.UnsafeAppend(int32(bi*perBatch + i))
		}
		indices := ib.NewArray()
		ib.Release()
		col := array.NewDictionaryArray(dt, indices, dict)
		indices.Release()
		dict.Release()
		rec := array.NewRecordBatch(schema, []arrow.Array{col}, int64(perBatch))
		col.Release()
		if err := w.Write(rec); err != nil {
			b.Fatal(err)
		}
		rec.Release()
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	return buf.Bytes()
}

func BenchmarkDictionaryDeltaStreamRead(b *testing.B) {
	for _, tc := range []struct {
		name  string
		value arrow.DataType
	}{
		{"int64", arrow.PrimitiveTypes.Int64},
		{"string", arrow.BinaryTypes.String},
	} {
		for _, batches := range []int{50, 200} {
			b.Run(fmt.Sprintf("%s/%dbatches", tc.name, batches), func(b *testing.B) {
				stream := benchmarkDeltaStream(b, batches, 1000, tc.value)
				buf := memory.NewBufferBytes(stream)
				b.ReportAllocs()
				b.SetBytes(int64(len(stream)))
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					r, err := NewReaderFromBuffer(buf)
					if err != nil {
						b.Fatal(err)
					}
					n := 0
					for r.Next() {
						n++
					}
					err = r.Err()
					r.Release()
					if err != nil {
						b.Fatal(err)
					}
					if n != batches {
						b.Fatalf("read %d batches, want %d", n, batches)
					}
				}
			})
		}
	}
}
