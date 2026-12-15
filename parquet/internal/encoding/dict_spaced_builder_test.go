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
	"fmt"
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func encodeCustomDictIndices(t testing.TB, indices []uint64, bitWidth int) []byte {
	t.Helper()
	buf := make([]byte, 1+utils.MaxRLEBufferSize(bitWidth, len(indices))+utils.MinRLEBufferSize(bitWidth)+32)
	buf[0] = byte(bitWidth)
	enc := utils.NewRleEncoder(utils.NewWriterAtBuffer(buf[1:]), bitWidth)
	for _, idx := range indices {
		require.NoError(t, enc.Put(idx))
	}
	n := enc.Flush()
	return buf[:1+n]
}

func makeSpacedDictDecoder(t testing.TB, mem memory.Allocator, dictValues []string) *DictByteArrayDecoder {
	t.Helper()
	col := schema.NewColumn(schema.NewByteArrayNode("v", parquet.Repetitions.Optional, -1), 1, 0)
	dictDec := NewDecoder(parquet.Types.ByteArray, parquet.Encodings.Plain, col, mem)
	require.NoError(t, dictDec.SetData(len(dictValues), buildPlainByteArrayDict(dictValues)))
	dec := NewDictDecoder(parquet.Types.ByteArray, col, mem).(*DictByteArrayDecoder)
	dec.SetDict(dictDec)
	return dec
}

func assertBinaryArrayEquals(t *testing.T, arr arrow.Array, wantValid []bool, wantVals []string) {
	t.Helper()
	require.Equal(t, len(wantValid), arr.Len())
	switch a := arr.(type) {
	case *array.Binary:
		for i, valid := range wantValid {
			require.Equalf(t, !valid, a.IsNull(i), "null mismatch at %d", i)
			if valid {
				require.Equalf(t, wantVals[i], a.ValueString(i), "value mismatch at %d", i)
			}
		}
	case *array.LargeBinary:
		for i, valid := range wantValid {
			require.Equalf(t, !valid, a.IsNull(i), "null mismatch at %d", i)
			if valid {
				require.Equalf(t, wantVals[i], a.ValueString(i), "value mismatch at %d", i)
			}
		}
	default:
		t.Fatalf("unexpected array type %T", arr)
	}
}

func assertValScratchCleared(t *testing.T, dec *DictByteArrayDecoder) {
	t.Helper()
	for i, v := range dec.valScratch {
		if v != nil {
			t.Fatalf("valScratch[%d] was not cleared", i)
		}
	}
}

func TestDictByteArrayDecoderDecodeSpacedToBinaryBuilderPatterns(t *testing.T) {
	dictValues := []string{"", "alpha", "beta", "gamma", "delta", "", "epsilon", "zeta"}
	builderTypes := []arrow.BinaryDataType{
		arrow.BinaryTypes.Binary,
		arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeBinary,
		arrow.BinaryTypes.LargeString,
	}

	patterns := []struct {
		name  string
		build func() []bool
	}{
		{
			name: "all-null",
			build: func() []bool {
				return make([]bool, 130)
			},
		},
		{
			name: "zero-null",
			build: func() []bool {
				v := make([]bool, 130)
				for i := range v {
					v[i] = true
				}
				return v
			},
		},
		{
			name: "alternating-start-valid",
			build: func() []bool {
				v := make([]bool, 257)
				for i := range v {
					v[i] = i%2 == 0
				}
				return v
			},
		},
		{
			name: "alternating-start-null",
			build: func() []bool {
				v := make([]bool, 257)
				for i := range v {
					v[i] = i%2 == 1
				}
				return v
			},
		},
		{
			name: "sparse-90pct-null",
			build: func() []bool {
				v := make([]bool, 1200)
				for i := range v {
					v[i] = i%10 == 3
				}
				return v
			},
		},
		{
			name: "dense-90pct-valid",
			build: func() []bool {
				v := make([]bool, 1200)
				for i := range v {
					v[i] = i%10 != 7
				}
				return v
			},
		},
		{
			name: "long-runs-crossing-scratch-chunks",
			build: func() []bool {
				// 2500 valid + 100 null + 2500 valid + 13 null + 1 valid
				v := make([]bool, 5114)
				for i := 0; i < 2500; i++ {
					v[i] = true
				}
				for i := 2600; i < 5100; i++ {
					v[i] = true
				}
				v[5113] = true
				return v
			},
		},
	}

	offsets := []int64{0, 1, 3, 7, 13, 65}

	for _, dt := range builderTypes {
		for _, pat := range patterns {
			for _, offset := range offsets {
				name := fmt.Sprintf("%s/%s/offset=%d", dt.Name(), pat.name, offset)
				t.Run(name, func(t *testing.T) {
					mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
					defer mem.AssertSize(t, 0)

					valid := pat.build()
					numValues := len(valid)
					nullCount := 0
					var indices []uint64
					wantVals := make([]string, numValues)

					bitmap := make([]byte, bitutil.BytesForBits(offset+int64(numValues)))
					// Poison bits before offset to catch any offset miscalculation.
					for i := range int(offset) {
						if i%2 == 0 {
							bitutil.SetBit(bitmap, i)
						}
					}
					for i, isValid := range valid {
						if isValid {
							bitutil.SetBit(bitmap, int(offset)+i)
							idx := uint64(len(indices) % len(dictValues))
							indices = append(indices, idx)
							wantVals[i] = dictValues[idx]
						} else {
							nullCount++
						}
					}

					dec := makeSpacedDictDecoder(t, mem, dictValues)
					require.NoError(t, dec.SetData(numValues, encodeCustomDictIndices(t, indices, 3)))

					bldr := array.NewBinaryBuilder(mem, dt)
					defer bldr.Release()
					// Pre-populate builder with non-empty, empty, and null entries.
					bldr.Append([]byte("prefix"))
					bldr.AppendNull()
					bldr.Append([]byte(""))

					n, err := dec.DecodeSpacedToBinaryBuilder(bldr, numValues, nullCount, bitmap, offset)
					require.NoError(t, err)
					require.Equal(t, numValues, n)
					require.Equal(t, numValues-len(indices), dec.ValuesLeft())
					assertValScratchCleared(t, dec)

					arr := bldr.NewArray()
					defer arr.Release()

					fullValid := append([]bool{true, false, true}, valid...)
					fullVals := append([]string{"prefix", "", ""}, wantVals...)
					assertBinaryArrayEquals(t, arr, fullValid, fullVals)
				})
			}
		}
	}
}

func TestDictByteArrayDecoderDecodeSpacedToBinaryBuilderErrorsAndRollback(t *testing.T) {
	t.Run("zero-values", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		dec := makeSpacedDictDecoder(t, mem, []string{"a", "b"})
		bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer bldr.Release()
		bldr.Append([]byte("keep"))

		n, err := dec.DecodeSpacedToBinaryBuilder(bldr, 0, 0, nil, 0)
		require.NoError(t, err)
		require.Zero(t, n)
		require.Equal(t, 1, bldr.Len())
	})

	t.Run("invalid-null-count", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		dec := makeSpacedDictDecoder(t, mem, []string{"a", "b"})
		bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer bldr.Release()

		_, err := dec.DecodeSpacedToBinaryBuilder(bldr, 0, -1, nil, 0)
		require.Error(t, err)
		_, err = dec.DecodeSpacedToBinaryBuilder(bldr, 0, 1, nil, 0)
		require.Error(t, err)
		_, err = dec.DecodeSpacedToBinaryBuilder(bldr, 4, -1, []byte{0xff}, 0)
		require.Error(t, err)
		_, err = dec.DecodeSpacedToBinaryBuilder(bldr, 4, 5, []byte{0xff}, 0)
		require.Error(t, err)
		_, err = dec.DecodeSpacedToBinaryBuilder(bldr, -1, 0, []byte{0xff}, 0)
		require.Error(t, err)
	})

	t.Run("non-null-exceeds-nvals", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		dec := makeSpacedDictDecoder(t, mem, []string{"a", "b"})
		require.NoError(t, dec.SetData(2, encodeCustomDictIndices(t, []uint64{0, 1}, 1)))
		bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer bldr.Release()

		_, err := dec.DecodeSpacedToBinaryBuilder(bldr, 4, 1, []byte{0x07}, 0)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, 2, dec.ValuesLeft())
		require.Zero(t, bldr.Len())
	})

	t.Run("out-of-range-index-mid-batch-rollback", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		dec := makeSpacedDictDecoder(t, mem, []string{"one", "two"})
		// 2100 total values, every 3rd is null -> 1400 non-null indices; corrupt index 1200.
		const total = 2100
		bitmap := make([]byte, bitutil.BytesForBits(total))
		var indices []uint64
		nullCount := 0
		for i := range total {
			if i%3 == 0 {
				nullCount++
			} else {
				bitutil.SetBit(bitmap, i)
				indices = append(indices, uint64(len(indices)%2))
			}
		}
		indices[1200] = 2 // out of range for dict of len 2
		require.NoError(t, dec.SetData(total, encodeCustomDictIndices(t, indices, 2)))

		bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer bldr.Release()
		bldr.Append([]byte("keep"))
		bldr.AppendNull()

		n, err := dec.DecodeSpacedToBinaryBuilder(bldr, total, nullCount, bitmap, 0)
		require.Error(t, err)
		require.Zero(t, n)
		require.Equal(t, 2, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
		assertValScratchCleared(t, dec)

		bldr.Append([]byte("after"))
		arr := bldr.NewBinaryArray()
		defer arr.Release()
		assertBinaryArrayEquals(t, arr, []bool{true, false, true}, []string{"keep", "", "after"})
	})

	t.Run("truncated-rle-stream-rollback", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		dec := makeSpacedDictDecoder(t, mem, []string{"one", "two"})
		// Bitmap claims 20 valid values (out of 30), but RLE stream only has 5 indices.
		const total = 30
		bitmap := make([]byte, bitutil.BytesForBits(total))
		nullCount := 0
		for i := range total {
			if i%3 == 0 {
				nullCount++
			} else {
				bitutil.SetBit(bitmap, i)
			}
		}
		shortIndices := encodeCustomDictIndices(t, []uint64{0, 1, 0, 1, 0}, 1)
		require.NoError(t, dec.SetData(total, shortIndices))

		bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.LargeBinary)
		defer bldr.Release()
		bldr.Append([]byte("keep"))

		n, err := dec.DecodeSpacedToBinaryBuilder(bldr, total, nullCount, bitmap, 0)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Zero(t, n)
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
		assertValScratchCleared(t, dec)
	})

	t.Run("bitmap-nullcount-mismatch-rollback", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		dec := makeSpacedDictDecoder(t, mem, []string{"one", "two"})
		bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
		defer bldr.Release()
		bldr.Append([]byte("keep"))

		// All-null fast path: nullCount == numValues, but validBits has set bits.
		require.NoError(t, dec.SetData(8, encodeCustomDictIndices(t, nil, 1)))
		_, err := dec.DecodeSpacedToBinaryBuilder(bldr, 8, 8, []byte{0xff}, 0)
		require.Error(t, err)
		require.Equal(t, 8, dec.ValuesLeft())
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())

		// Zero-null fast path: nullCount == 0, but validBits has unset bits.
		require.NoError(t, dec.SetData(8, encodeCustomDictIndices(t, []uint64{0, 1, 0, 1, 0, 1, 0, 1}, 1)))
		_, err = dec.DecodeSpacedToBinaryBuilder(bldr, 8, 0, []byte{0x00}, 0)
		require.Error(t, err)
		require.Equal(t, 8, dec.ValuesLeft())
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
		assertValScratchCleared(t, dec)

		// Bitmap has 6 set bits out of 8 (0x3f), but nullCount claims 4 (nonNull=4 -> too many set bits).
		require.NoError(t, dec.SetData(8, encodeCustomDictIndices(t, []uint64{0, 1, 0, 1}, 1)))
		_, err = dec.DecodeSpacedToBinaryBuilder(bldr, 8, 4, []byte{0x3f}, 0)
		require.Error(t, err)
		require.Equal(t, 8, dec.ValuesLeft())
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
		assertValScratchCleared(t, dec)

		// Bitmap has 2 set bits out of 8 (0x03), but nullCount claims 4 (nonNull=4 -> too few set bits).
		require.NoError(t, dec.SetData(8, encodeCustomDictIndices(t, []uint64{0, 1, 0, 1}, 1)))
		_, err = dec.DecodeSpacedToBinaryBuilder(bldr, 8, 4, []byte{0x03}, 0)
		require.Error(t, err)
		require.Equal(t, 4, dec.ValuesLeft())
		require.Equal(t, 1, bldr.Len())
		require.Equal(t, len("keep"), bldr.DataLen())
		assertValScratchCleared(t, dec)
	})
}
