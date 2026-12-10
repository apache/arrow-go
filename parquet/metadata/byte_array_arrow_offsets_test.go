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

package metadata

import (
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func byteArrayArrowMetadataInput() ([]parquet.ByteArray, []byte, []int32, []int64) {
	values := []parquet.ByteArray{
		[]byte("alpha"),
		[]byte("beta"),
		{},
		[]byte("gamma"),
		[]byte("delta"),
		{},
	}
	data := make([]byte, 0, 32)
	offsets32 := []int32{0}
	offsets64 := []int64{0}
	for _, value := range values {
		data = append(data, value...)
		offsets32 = append(offsets32, int32(len(data)))
		offsets64 = append(offsets64, int64(len(data)))
	}
	return values, data, offsets32, offsets64
}

func TestByteArrayStatisticsArrowOffsetsMatchByteArrayInput(t *testing.T) {
	values, data, offsets32, offsets64 := byteArrayArrowMetadataInput()
	validBits := make([]byte, bitutil.BytesForBits(int64(len(values)+4)))
	validBitsOffset := int64(2)
	for _, index := range []int{0, 1, 3, 4} {
		bitutil.SetBit(validBits, int(validBitsOffset)+index)
	}

	column := schema.NewColumn(schema.NewByteArrayNode("value", parquet.Repetitions.Optional, -1), 1, 0)
	want := NewByteArrayStatistics(column, memory.DefaultAllocator)
	wantSpaced := NewByteArrayStatistics(column, memory.DefaultAllocator)
	want.Update(values, 0)
	wantSpaced.UpdateSpaced(values, validBits, validBitsOffset, 2)

	require.Equal(t, parquet.ByteArray{}, want.Min())
	require.Equal(t, parquet.ByteArray("gamma"), want.Max())
	require.Equal(t, parquet.ByteArray("alpha"), wantSpaced.Min())
	require.Equal(t, parquet.ByteArray("gamma"), wantSpaced.Max())

	for _, width := range []string{"int32", "int64"} {
		t.Run(width, func(t *testing.T) {
			got := NewByteArrayStatistics(column, memory.DefaultAllocator)
			gotSpaced := NewByteArrayStatistics(column, memory.DefaultAllocator)
			if width == "int32" {
				got.UpdateFromArrowOffsets(data, offsets32, 0)
				gotSpaced.UpdateFromArrowOffsetsSpaced(data, offsets32, validBits, validBitsOffset, 2)
			} else {
				got.UpdateFromArrowOffsets64(data, offsets64, 0)
				gotSpaced.UpdateFromArrowOffsetsSpaced64(data, offsets64, validBits, validBitsOffset, 2)
			}
			require.Equal(t, want.Min(), got.Min())
			require.Equal(t, want.Max(), got.Max())
			require.Equal(t, want.NumValues(), got.NumValues())
			require.Equal(t, want.NullCount(), got.NullCount())
			require.Equal(t, wantSpaced.Min(), gotSpaced.Min())
			require.Equal(t, wantSpaced.Max(), gotSpaced.Max())
			require.Equal(t, wantSpaced.NumValues(), gotSpaced.NumValues())
			require.Equal(t, wantSpaced.NullCount(), gotSpaced.NullCount())
		})
	}
}

func TestByteArrayStatisticsArrowOffsetsEdgeCases(t *testing.T) {
	unsignedCol := schema.NewColumn(schema.NewByteArrayNode("u", parquet.Repetitions.Optional, -1), 1, 0)
	signedNode, err := schema.NewPrimitiveNodeLogical("s", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(10, 2), parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	signedCol := schema.NewColumn(signedNode, 1, 0)
	require.Equal(t, schema.SortSIGNED, signedCol.SortOrder())

	t.Run("signed_and_unsigned_order", func(t *testing.T) {
		// Signed values: 0x01 (+1), 0x80 (-128), 0x7f (+127), 0xff01 (-255), 0x0010 (+16).
		// Unsigned order: 0x0010 < 0x01 < 0x7f < 0x80 < 0xff01.
		// Skipping index 2 (0x7f) lowers signed max from 0x7f (+127) to 0x0010 (+16).
		vals := []parquet.ByteArray{
			{0x01},
			{0x80},
			{0x7f},
			{0xff, 0x01},
			{0x00, 0x10},
		}
		var data []byte
		offsets32 := []int32{0}
		offsets64 := []int64{0}
		for _, v := range vals {
			data = append(data, v...)
			offsets32 = append(offsets32, int32(len(data)))
			offsets64 = append(offsets64, int64(len(data)))
		}
		validBits := []byte{0b0001_1011} // skip index 2 (0x7f)

		orderCases := []struct {
			col                          *schema.Column
			wantMin, wantMax             parquet.ByteArray
			wantSpacedMin, wantSpacedMax parquet.ByteArray
		}{
			{
				col:           unsignedCol,
				wantMin:       parquet.ByteArray{0x00, 0x10},
				wantMax:       parquet.ByteArray{0xff, 0x01},
				wantSpacedMin: parquet.ByteArray{0x00, 0x10},
				wantSpacedMax: parquet.ByteArray{0xff, 0x01},
			},
			{
				col:           signedCol,
				wantMin:       parquet.ByteArray{0xff, 0x01},
				wantMax:       parquet.ByteArray{0x7f},
				wantSpacedMin: parquet.ByteArray{0xff, 0x01},
				wantSpacedMax: parquet.ByteArray{0x00, 0x10},
			},
		}

		for _, tc := range orderCases {
			dense := NewByteArrayStatistics(tc.col, memory.DefaultAllocator)
			dense.Update(vals, 0)
			require.True(t, dense.HasMinMax())
			require.Equal(t, tc.wantMin, dense.Min())
			require.Equal(t, tc.wantMax, dense.Max())

			spaced := NewByteArrayStatistics(tc.col, memory.DefaultAllocator)
			spaced.UpdateSpaced(vals, validBits, 0, 1)
			require.True(t, spaced.HasMinMax())
			require.Equal(t, tc.wantSpacedMin, spaced.Min())
			require.Equal(t, tc.wantSpacedMax, spaced.Max())

			for _, width := range []string{"int32", "int64"} {
				got := NewByteArrayStatistics(tc.col, memory.DefaultAllocator)
				gotSpaced := NewByteArrayStatistics(tc.col, memory.DefaultAllocator)
				if width == "int32" {
					got.UpdateFromArrowOffsets(data, offsets32, 0)
					gotSpaced.UpdateFromArrowOffsetsSpaced(data, offsets32, validBits, 0, 1)
				} else {
					got.UpdateFromArrowOffsets64(data, offsets64, 0)
					gotSpaced.UpdateFromArrowOffsetsSpaced64(data, offsets64, validBits, 0, 1)
				}
				require.True(t, got.HasMinMax())
				require.Equal(t, tc.wantMin, got.Min())
				require.Equal(t, tc.wantMax, got.Max())
				require.Equal(t, int64(5), got.NumValues())

				require.True(t, gotSpaced.HasMinMax())
				require.Equal(t, tc.wantSpacedMin, gotSpaced.Min())
				require.Equal(t, tc.wantSpacedMax, gotSpaced.Max())
				require.Equal(t, int64(4), gotSpaced.NumValues())
				require.Equal(t, int64(1), gotSpaced.NullCount())
			}
		}
	})

	t.Run("nil_data_buffer_empty_strings", func(t *testing.T) {
		for _, col := range []*schema.Column{unsignedCol, signedCol} {
			s := NewByteArrayStatistics(col, memory.DefaultAllocator)
			s.UpdateFromArrowOffsets(nil, []int32{0, 0, 0}, 0)
			require.True(t, s.HasMinMax())
			require.Equal(t, parquet.ByteArray{}, s.Min())
			require.Equal(t, parquet.ByteArray{}, s.Max())
			require.Equal(t, int64(2), s.NumValues())

			sSpaced := NewByteArrayStatistics(col, memory.DefaultAllocator)
			sSpaced.UpdateFromArrowOffsetsSpaced(nil, []int32{0, 0, 0}, []byte{0b10}, 0, 1)
			require.True(t, sSpaced.HasMinMax())
			require.Equal(t, parquet.ByteArray{}, sSpaced.Min())
			require.Equal(t, parquet.ByteArray{}, sSpaced.Max())
			require.Equal(t, int64(1), sSpaced.NumValues())
			require.Equal(t, int64(1), sSpaced.NullCount())
		}
	})

	t.Run("all_null_spaced_batch", func(t *testing.T) {
		for _, col := range []*schema.Column{unsignedCol, signedCol} {
			s := NewByteArrayStatistics(col, memory.DefaultAllocator)
			s.UpdateFromArrowOffsetsSpaced([]byte("abc"), []int32{0, 1, 2, 3}, []byte{0}, 0, 3)
			require.False(t, s.HasMinMax())
			require.Equal(t, int64(0), s.NumValues())
			require.Equal(t, int64(3), s.NullCount())
		}
	})

	t.Run("update_slice_with_nil_entries", func(t *testing.T) {
		for _, col := range []*schema.Column{unsignedCol, signedCol} {
			s := NewByteArrayStatistics(col, memory.DefaultAllocator)
			s.Update([]parquet.ByteArray{nil, []byte("b"), nil, []byte("a")}, 0)
			require.True(t, s.HasMinMax())
			require.Equal(t, parquet.ByteArray("a"), s.Min())
			require.Equal(t, parquet.ByteArray("b"), s.Max())

			sAllNil := NewByteArrayStatistics(col, memory.DefaultAllocator)
			sAllNil.Update([]parquet.ByteArray{nil, nil}, 0)
			require.False(t, sAllNil.HasMinMax())
		}
	})
}

type sliceDictLookup [][]byte

func (d sliceDictLookup) NumEntries() int        { return len(d) }
func (d sliceDictLookup) DictValue(i int) []byte { return d[i] }

func TestByteArrayStatisticsDictUpdatesAndReset(t *testing.T) {
	unsignedCol := schema.NewColumn(schema.NewByteArrayNode("u", parquet.Repetitions.Optional, -1), 1, 0)
	signedNode, err := schema.NewPrimitiveNodeLogical("s", parquet.Repetitions.Optional, schema.NewDecimalLogicalType(10, 2), parquet.Types.ByteArray, -1, -1)
	require.NoError(t, err)
	signedCol := schema.NewColumn(signedNode, 1, 0)

	// Build > 64 entries so dictSeen grows across multiple uint64 words.
	dict := make(sliceDictLookup, 130)
	for i := range dict {
		dict[i] = []byte(fmt.Sprintf("val-%03d", i))
	}
	dict[0] = []byte{}
	dict[129] = []byte{0x80, 0x01}

	cases := []struct {
		col          *schema.Column
		p1Min, p1Max parquet.ByteArray
		p2Min, p2Max parquet.ByteArray
	}{
		{
			col:   unsignedCol,
			p1Min: parquet.ByteArray{},
			p1Max: parquet.ByteArray("val-069"),
			p2Min: parquet.ByteArray("val-080"),
			p2Max: parquet.ByteArray{0x80, 0x01},
		},
		{
			col:   signedCol,
			p1Min: parquet.ByteArray{},
			p1Max: parquet.ByteArray("val-069"),
			// 0x8001 is negative in signed big-endian two's complement; "val-..." are positive ASCII.
			p2Min: parquet.ByteArray{0x80, 0x01},
			p2Max: parquet.ByteArray("val-100"),
		},
	}

	p1Indices := make([]int32, 70)
	for i := range p1Indices {
		p1Indices[i] = int32(i)
	}

	for _, tc := range cases {
		t.Run(tc.col.Name(), func(t *testing.T) {
			got := NewByteArrayStatistics(tc.col, memory.DefaultAllocator)
			got.UpdateFromDictIndices(p1Indices, dict, 5)
			got.UpdateFromDictIndices([]int32{0, 69}, dict, 2)
			require.True(t, got.HasMinMax())
			require.Equal(t, tc.p1Min, got.Min())
			require.Equal(t, tc.p1Max, got.Max())
			require.Equal(t, int64(72), got.NumValues())
			require.Equal(t, int64(7), got.NullCount())

			// Reset for Page 2: only indices {100, 80, 129} appear; must not inherit Page 1 bounds.
			got.Reset()
			require.False(t, got.HasMinMax())
			got.UpdateFromDictIndices([]int32{100, 80, 100, 129, 80}, dict, 3)
			got.UpdateFromDictIndices([]int32{100, 80}, dict, 1)
			require.True(t, got.HasMinMax())
			require.Equal(t, tc.p2Min, got.Min())
			require.Equal(t, tc.p2Max, got.Max())
			require.Equal(t, int64(7), got.NumValues())
			require.Equal(t, int64(4), got.NullCount())

			// Reset for Page 3: all-null batch.
			got.Reset()
			got.UpdateFromDictIndices(nil, dict, 10)
			require.False(t, got.HasMinMax())
			require.Equal(t, int64(0), got.NumValues())
			require.Equal(t, int64(10), got.NullCount())
		})
	}
}

func TestByteArrayBloomHashesArrowOffsetsMatchByteArrayInput(t *testing.T) {
	values, data, offsets32, offsets64 := byteArrayArrowMetadataInput()
	validBits := make([]byte, bitutil.BytesForBits(int64(len(values)+4)))
	validBitsOffset := int64(2)
	for _, index := range []int{0, 1, 3, 4} {
		bitutil.SetBit(validBits, int(validBitsOffset)+index)
	}

	want := newBatchRecordingBloomFilter(xxhasher{})
	InsertHashes(want, values)
	wantSpaced := newBatchRecordingBloomFilter(xxhasher{})
	InsertSpacedHashes(wantSpaced, 4, values, validBits, validBitsOffset)

	for _, width := range []string{"int32", "int64"} {
		t.Run(width, func(t *testing.T) {
			got := newBatchRecordingBloomFilter(xxhasher{})
			gotSpaced := newBatchRecordingBloomFilter(xxhasher{})
			if width == "int32" {
				InsertArrowOffsetHashes(got, data, offsets32)
				InsertSpacedArrowOffsetHashes(gotSpaced, 4, data, offsets32, validBits, validBitsOffset)
			} else {
				InsertArrowOffsetHashes64(got, data, offsets64)
				InsertSpacedArrowOffsetHashes64(gotSpaced, 4, data, offsets64, validBits, validBitsOffset)
			}
			require.Equal(t, flattenHashBatches(want.batches), flattenHashBatches(got.batches))
			require.Equal(t, flattenHashBatches(wantSpaced.batches), flattenHashBatches(gotSpaced.batches))
		})
	}
}
