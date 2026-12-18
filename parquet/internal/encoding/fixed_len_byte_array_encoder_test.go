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

package encoding

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestPlainFixedLenByteArrayEncoder_Put(t *testing.T) {
	sink := NewPooledBufferWriter(0)
	elem := schema.NewFixedLenByteArrayNode("test", parquet.Repetitions.Required, 4, 0)
	descr := schema.NewColumn(elem, 0, 0)
	encoder := &PlainFixedLenByteArrayEncoder{
		encoder: encoder{
			descr: descr,
			sink:  sink,
		},
	}

	tests := []struct {
		name     string
		input    []parquet.FixedLenByteArray
		expected []byte
	}{
		{
			name: "Normal input",
			input: []parquet.FixedLenByteArray{
				[]byte("abcd"),
				[]byte("efgh"),
				[]byte("ijkl"),
			},
			expected: []byte("abcdefghijkl"),
		},
		{
			name: "Input with nil values",
			input: []parquet.FixedLenByteArray{
				[]byte("abcd"),
				nil,
				[]byte("ijkl"),
			},
			expected: []byte("abcd\x00\x00\x00\x00ijkl"), // Nil replaced with zero bytes
		},
		{
			name:     "Empty input",
			input:    []parquet.FixedLenByteArray{},
			expected: []byte{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Reset the sink before each test
			sink.Reset(0)

			// Perform the encoding
			encoder.Put(tt.input)

			// Assert the result
			require.Equal(t, tt.expected, sink.Bytes(), "Encoded bytes should match expected output")
		})
	}
}

func TestPlainFixedLenByteArrayEncoder_ReusesZeroValue(t *testing.T) {
	sink := NewPooledBufferWriter(0)
	elem := schema.NewFixedLenByteArrayNode("test", parquet.Repetitions.Required, 4, 0)
	descr := schema.NewColumn(elem, 0, 0)
	encoder := &PlainFixedLenByteArrayEncoder{
		encoder: encoder{
			descr: descr,
			sink:  sink,
		},
	}
	defer encoder.Release()

	encoder.Put([]parquet.FixedLenByteArray{[]byte("abcd")})
	require.Nil(t, encoder.zeroValue)
	sink.Reset(0)
	encoder.Put([]parquet.FixedLenByteArray{nil})
	zeroValue := encoder.zeroValue
	require.Equal(t, []byte{0, 0, 0, 0}, zeroValue)

	sink.Reset(0)
	encoder.Put([]parquet.FixedLenByteArray{nil})
	require.Same(t, &zeroValue[0], &encoder.zeroValue[0])
}

func TestPlainFixedLenByteArrayEncoder_PutArrow(t *testing.T) {
	sink := NewPooledBufferWriter(0)
	elem := schema.NewFixedLenByteArrayNode("test", parquet.Repetitions.Required, 4, 0)
	descr := schema.NewColumn(elem, 0, 0)
	encoder := &PlainFixedLenByteArrayEncoder{
		encoder: encoder{
			descr:   descr,
			typeLen: 4,
			sink:    sink,
		},
	}
	defer encoder.Release()

	values := []byte("abcdefghijklmnop")
	encoder.PutArrow(values)
	require.Equal(t, values, sink.Bytes())

	sink.Reset(0)
	encoder.PutArrowSpaced(values, []byte{0b0101}, 0)
	require.Equal(t, []byte("abcdijkl"), sink.Bytes())

	sink.Reset(0)
	encoder.PutArrowSpaced(values, []byte{0b1010}, 1)
	require.Equal(t, []byte("abcdijkl"), sink.Bytes())
}

func TestDictFixedLenByteArrayEncoder_PutArrow(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	descr := schema.NewColumn(schema.NewFixedLenByteArrayNode("test", parquet.Repetitions.Required, 4, 0), 0, 0)
	raw := []byte("abcd" + "efgh" + "abcd" + "ijkl" + "efgh")
	typed := []parquet.FixedLenByteArray{raw[0:4], raw[4:8], raw[8:12], raw[12:16], raw[16:20]}

	for _, tc := range []struct {
		name string
		fn   func(a, b *DictFixedLenByteArrayEncoder)
	}{
		{"PutArrow", func(a, b *DictFixedLenByteArrayEncoder) { a.PutArrow(nil); a.PutArrow(raw); b.Put(typed) }},
		{"PutArrowSpaced_offset", func(a, b *DictFixedLenByteArrayEncoder) {
			a.PutArrowSpaced(raw, []byte{0b010110}, 1)
			b.PutSpaced(typed, []byte{0b010110}, 1)
		}},
		{"PutArrowSpaced_allNull", func(a, b *DictFixedLenByteArrayEncoder) {
			a.PutArrowSpaced(raw, []byte{0}, 0)
			b.PutSpaced(typed, []byte{0}, 0)
		}},
		{"PutArrowSpaced_nilBitmap", func(a, b *DictFixedLenByteArrayEncoder) { a.PutArrowSpaced(raw, nil, 0); b.Put(typed) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			encA := NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, true, descr, mem).(*DictFixedLenByteArrayEncoder)
			encB := NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, true, descr, mem).(*DictFixedLenByteArrayEncoder)
			defer encA.Release()
			defer encB.Release()

			tc.fn(encA, encB)
			require.Equal(t, encB.DictEncodedSize(), encA.DictEncodedSize())
			require.Equal(t, encB.ObservedRawSize(), encA.ObservedRawSize())

			dictA, dictB := make([]byte, encA.DictEncodedSize()), make([]byte, encB.DictEncodedSize())
			encA.WriteDict(dictA)
			encB.WriteDict(dictB)
			require.Equal(t, dictB, dictA)

			bufA, err := encA.FlushValues()
			require.NoError(t, err)
			defer bufA.Release()
			bufB, err := encB.FlushValues()
			require.NoError(t, err)
			defer bufB.Release()
			require.Equal(t, bufB.Bytes(), bufA.Bytes())
		})
	}

	enc := NewEncoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, true, descr, mem).(*DictFixedLenByteArrayEncoder)
	defer enc.Release()
	require.Panics(t, func() { enc.PutArrow([]byte("abc")) })
	require.Panics(t, func() { enc.PutArrowSpaced([]byte("abc"), []byte{1}, 0) })
}
