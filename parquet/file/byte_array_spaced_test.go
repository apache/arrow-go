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

package file

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func writeOptionalByteArrayColumn(t *testing.T, values []parquet.ByteArray, defLevels []int16, opts ...parquet.WriterProperty) []byte {
	t.Helper()
	root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("values", parquet.Repetitions.Optional, -1),
	}, -1))
	var buf bytes.Buffer
	w := NewParquetWriter(&buf, root, WithWriterProps(parquet.NewWriterProperties(opts...)))
	rgw := w.AppendRowGroup()
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw.(*ByteArrayColumnChunkWriter).WriteBatch(values, defLevels, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestByteArrayRecordReaderSpacedAcrossEncodings(t *testing.T) {
	vocab := []string{"", "alpha", "beta", "gamma", "a-slightly-longer-value", "", "delta"}

	encodings := []struct {
		name      string
		streaming bool
		opts      []parquet.WriterProperty
	}{
		{
			name: "RLE_DICTIONARY",
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(true),
				parquet.WithDictionaryCostFallbackFor("values", false),
			},
		},
		{
			name: "PLAIN",
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.Plain),
			},
		},
		{
			name:      "PLAIN_STREAMING",
			streaming: true,
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.Plain),
				parquet.WithCompression(compress.Codecs.Zstd),
			},
		},
		{
			name: "DELTA_LENGTH_BYTE_ARRAY",
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.DeltaLengthByteArray),
			},
		},
		{
			name: "DELTA_BYTE_ARRAY",
			opts: []parquet.WriterProperty{
				parquet.WithDictionaryDefault(false),
				parquet.WithEncoding(parquet.Encodings.DeltaByteArray),
			},
		},
	}

	patterns := []struct {
		name      string
		defLevels func() []int16
		// smallPages forces multiple pages of odd sizes (7 values) so ReadValuesSpaced
		// is invoked with non-byte-aligned validBitsOffset across page boundaries.
		smallPages bool
	}{
		{
			name: "all-null",
			defLevels: func() []int16 {
				return make([]int16, 100)
			},
		},
		{
			name: "alternating-nulls-multipage",
			defLevels: func() []int16 {
				d := make([]int16, 150)
				for i := range d {
					d[i] = int16(i % 2)
				}
				return d
			},
			smallPages: true,
		},
		{
			name: "sparse-90pct-null",
			defLevels: func() []int16 {
				d := make([]int16, 1200)
				for i := range d {
					if i%10 == 4 {
						d[i] = 1
					}
				}
				return d
			},
		},
		{
			name: "dense-90pct-valid",
			defLevels: func() []int16 {
				d := make([]int16, 1200)
				for i := range d {
					if i%10 != 6 {
						d[i] = 1
					}
				}
				return d
			},
		},
		{
			name: "long-runs-over-2048",
			defLevels: func() []int16 {
				// 2300 valid + 17 null + 2300 valid + 5 null
				d := make([]int16, 4622)
				for i := 0; i < 2300; i++ {
					d[i] = 1
				}
				for i := 2317; i < 4617; i++ {
					d[i] = 1
				}
				return d
			},
		},
	}

	dtypes := []arrow.BinaryDataType{
		arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeString,
	}

	for _, enc := range encodings {
		for _, pat := range patterns {
			for _, dt := range dtypes {
				name := fmt.Sprintf("%s/%s/%s", enc.name, pat.name, dt.Name())
				t.Run(name, func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					defLevels := pat.defLevels()
					var nonNullVals []parquet.ByteArray
					wantVals := make([]string, len(defLevels))
					for i, d := range defLevels {
						if d == 1 {
							s := vocab[len(nonNullVals)%len(vocab)]
							nonNullVals = append(nonNullVals, parquet.ByteArray(s))
							wantVals[i] = s
						}
					}

					opts := append([]parquet.WriterProperty(nil), enc.opts...)
					if pat.smallPages {
						opts = append(opts, parquet.WithBatchSize(7), parquet.WithDataPageSize(1))
					}
					data := writeOptionalByteArrayColumn(t, nonNullVals, defLevels, opts...)

					readProps := parquet.NewReaderProperties(mem)
					readProps.PageStreamingEnabled = enc.streaming
					pf, err := NewParquetReader(bytes.NewReader(data), WithReadProps(readProps))
					require.NoError(t, err)
					defer pf.Close()

					descr := pf.MetaData().Schema.Column(0)
					rr := NewRecordReader(descr, LevelInfo{DefLevel: 1, NullSlotUsage: 1}, dt, mem, nil).(BinaryRecordReader)
					defer rr.Release()

					pr, err := pf.RowGroup(0).GetColumnPageReader(0)
					require.NoError(t, err)
					rr.SetPageReader(pr)

					n, err := rr.ReadRecords(int64(len(defLevels)))
					require.NoError(t, err)
					require.EqualValues(t, len(defLevels), n)

					chunks := rr.GetBuilderChunks()
					require.Len(t, chunks, 1)
					defer chunks[0].Release()

					switch arr := chunks[0].(type) {
					case *array.Binary:
						require.Equal(t, len(defLevels), arr.Len())
						for i, d := range defLevels {
							require.Equalf(t, d == 0, arr.IsNull(i), "null mismatch at %d", i)
							if d == 1 {
								require.Equalf(t, wantVals[i], arr.ValueString(i), "value mismatch at %d", i)
							}
						}
					case *array.LargeBinary:
						require.Equal(t, len(defLevels), arr.Len())
						for i, d := range defLevels {
							require.Equalf(t, d == 0, arr.IsNull(i), "null mismatch at %d", i)
							if d == 1 {
								require.Equalf(t, wantVals[i], arr.ValueString(i), "value mismatch at %d", i)
							}
						}
					default:
						t.Fatalf("unexpected chunk type %T", chunks[0])
					}
				})
			}
		}
	}
}

func TestByteArrayRecordReaderSpacedErrorsAndRollback(t *testing.T) {
	newPlainReader := func(t *testing.T, mem memory.Allocator) *byteArrayRecordReader {
		t.Helper()
		defLevels := []int16{1, 1, 1, 1, 0, 0, 0, 0}
		vals := []parquet.ByteArray{
			parquet.ByteArray("one"),
			parquet.ByteArray("two"),
			parquet.ByteArray("three"),
			parquet.ByteArray("four"),
		}
		data := writeOptionalByteArrayColumn(t, vals, defLevels,
			parquet.WithDictionaryDefault(false),
			parquet.WithEncoding(parquet.Encodings.Plain),
		)
		pf, err := NewParquetReader(bytes.NewReader(data), WithReadProps(parquet.NewReaderProperties(mem)))
		require.NoError(t, err)
		t.Cleanup(func() { pf.Close() })

		descr := pf.MetaData().Schema.Column(0)
		rr := newByteArrayRecordReader(descr, LevelInfo{DefLevel: 1, NullSlotUsage: 1}, arrow.BinaryTypes.String, mem, nil).(*binaryRecordReader)
		t.Cleanup(rr.Release)

		pr, err := pf.RowGroup(0).GetColumnPageReader(0)
		require.NoError(t, err)
		rr.SetPageReader(pr)

		// Advance page reader so curDecoder is initialized on the PLAIN page.
		require.True(t, rr.HasNext())

		br := rr.recordReaderImpl.(*byteArrayRecordReader)
		require.NoError(t, br.ReserveValues(8, true))
		return br
	}

	t.Run("invalid-counts", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { mem.AssertSize(t, 0) })

		br := newPlainReader(t, mem)
		require.Error(t, br.ReadValuesSpaced(0, -1))
		require.Error(t, br.ReadValuesSpaced(0, 1))
		require.Error(t, br.ReadValuesSpaced(-1, 0))
		require.Error(t, br.ReadValuesSpaced(4, 5))
	})

	t.Run("non-dict-all-null-bitmap-mismatch", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { mem.AssertSize(t, 0) })

		br := newPlainReader(t, mem)
		bldr := br.bldr.(*array.BinaryBuilder)
		bldr.Append([]byte("keep"))

		br.GetValidBits()[0] = 0xff
		require.Error(t, br.ReadValuesSpaced(8, 8))
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
	})

	t.Run("non-dict-too-many-valid-bits-rollback", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { mem.AssertSize(t, 0) })

		br := newPlainReader(t, mem)
		bldr := br.bldr.(*array.BinaryBuilder)
		bldr.Append([]byte("keep"))

		// Bitmap has 6 set bits (0x3f), but nullCount=4 implies only 4 valid values.
		br.GetValidBits()[0] = 0x3f
		require.Error(t, br.ReadValuesSpaced(8, 4))
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
	})

	t.Run("non-dict-too-few-valid-bits-rollback", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		t.Cleanup(func() { mem.AssertSize(t, 0) })

		br := newPlainReader(t, mem)
		bldr := br.bldr.(*array.BinaryBuilder)
		bldr.Append([]byte("keep"))

		// Bitmap has 2 set bits (0x03), but nullCount=4 implies 4 valid values.
		br.GetValidBits()[0] = 0x03
		require.Error(t, br.ReadValuesSpaced(8, 4))
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
	})
}
