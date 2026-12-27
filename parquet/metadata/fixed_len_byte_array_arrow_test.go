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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestFixedLenByteArrayStatisticsUpdateFromArrowFixedWidth(t *testing.T) {
	node, err := schema.NewPrimitiveNode("value", parquet.Repetitions.Optional, parquet.Types.FixedLenByteArray, -1, 3)
	require.NoError(t, err)
	descr := schema.NewColumn(node, 0, 0)
	stats := NewStatistics(descr, memory.DefaultAllocator).(*FixedLenByteArrayStatistics)

	values := []byte("bbb" + "aaa" + "ccc" + "abc")
	stats.UpdateFromArrowFixedWidth(values, 3, 0)

	require.Equal(t, int64(4), stats.NumValues())
	require.Equal(t, int64(0), stats.NullCount())
	require.Equal(t, []byte("aaa"), []byte(stats.Min()))
	require.Equal(t, []byte("ccc"), []byte(stats.Max()))

	validBits := []byte{0b1101}
	stats.Reset()
	stats.UpdateFromArrowFixedWidthSpaced(values, 3, validBits, 0, 1)
	require.Equal(t, int64(3), stats.NumValues())
	require.Equal(t, int64(1), stats.NullCount())
	require.Equal(t, []byte("abc"), []byte(stats.Min()))
	require.Equal(t, []byte("ccc"), []byte(stats.Max()))
}

func TestInsertArrowFixedLenHashes(t *testing.T) {
	values := []byte("aaaa" + "bbbb" + "cccc" + "dddd")
	parquetValues := []parquet.FixedLenByteArray{
		values[0:4], values[4:8], values[8:12], values[12:16],
	}

	bloom := newBatchRecordingBloomFilter(xxhasher{})
	InsertArrowFixedLenHashes(bloom, values, 4)
	require.Equal(t, GetHashes(xxhasher{}, parquetValues), flattenHashBatches(bloom.batches))

	validBits := make([]byte, bitutil.BytesForBits(6))
	bitutil.SetBit(validBits, 2)
	bitutil.SetBit(validBits, 4)
	valid := []parquet.FixedLenByteArray{parquetValues[1], parquetValues[3]}
	bloom = newBatchRecordingBloomFilter(xxhasher{})
	InsertSpacedArrowFixedLenHashes(bloom, 2, values, 4, validBits, 1)
	require.Equal(t, GetHashes(xxhasher{}, valid), flattenHashBatches(bloom.batches))
}

func TestFloat16StatisticsUpdateFromArrowFixedWidth(t *testing.T) {
	node, err := schema.NewPrimitiveNodeLogical("f16", parquet.Repetitions.Optional,
		schema.Float16LogicalType{}, parquet.Types.FixedLenByteArray, arrow.Float16SizeBytes, -1)
	require.NoError(t, err)
	descr := schema.NewColumn(node, 1, 0)

	newStats := func() *Float16Statistics {
		return NewStatistics(descr, memory.DefaultAllocator).(*Float16Statistics)
	}
	pack := func(nums ...float16.Num) ([]byte, []parquet.FixedLenByteArray) {
		raw := make([]byte, 0, len(nums)*2)
		typed := make([]parquet.FixedLenByteArray, len(nums))
		for i, n := range nums {
			le := n.ToLEBytes()
			raw = append(raw, le[:]...)
			typed[i] = raw[i*2 : (i+1)*2]
		}
		return raw, typed
	}

	posZero, negZero, nan := float16.New(0), float16.FromBits(0x8000), float16.NaN()
	for _, tc := range []struct {
		name      string
		nums      []float16.Num
		validBits []byte
		offset    int64
		numNull   int64
		checkZero bool
	}{
		{"normal_and_nan", []float16.Num{float16.New(2.5), nan, float16.New(-1.25), float16.New(4.0)}, nil, 0, 1, false},
		{"all_nan", []float16.Num{nan, nan}, nil, 0, 0, false},
		{"pos_zero_only", []float16.Num{posZero}, nil, 0, 0, true},
		{"neg_zero_only", []float16.Num{negZero}, nil, 0, 0, true},
		{"signed_zeros", []float16.Num{posZero, negZero}, nil, 0, 0, true},
		{"spaced_offset", []float16.Num{float16.New(-10), float16.New(1.5), nan, float16.New(3.5), float16.New(20)}, []byte{0b011100}, 1, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, typed := pack(tc.nums...)
			got, want := newStats(), newStats()
			if tc.validBits == nil {
				got.UpdateFromArrowFixedWidth(raw, 2, tc.numNull)
				want.Update(typed, tc.numNull)
			} else {
				got.UpdateFromArrowFixedWidthSpaced(raw, 2, tc.validBits, tc.offset, tc.numNull)
				want.UpdateSpaced(typed, tc.validBits, tc.offset, tc.numNull)
			}
			require.Equal(t, want.HasMinMax(), got.HasMinMax())
			require.Equal(t, want.NumValues(), got.NumValues())
			require.Equal(t, want.NullCount(), got.NullCount())
			if want.HasMinMax() {
				require.True(t, got.Equals(want))
			}
			if tc.checkZero {
				require.Equal(t, uint16(0x8000), float16.FromLEBytes(got.Min()).Uint16())
				require.Equal(t, uint16(0x0000), float16.FromLEBytes(got.Max()).Uint16())
			}
		})
	}

	// Mutating source buffer and following with all-NaN batch must preserve copied extrema.
	raw, _ := pack(float16.New(-1.5), float16.New(2.5))
	nanRaw, _ := pack(nan, nan)
	st := newStats()
	st.UpdateFromArrowFixedWidth(raw, 2, 0)
	clear(raw)
	st.UpdateFromArrowFixedWidth(nanRaw, 2, 0)
	require.True(t, st.HasMinMax())
	require.Equal(t, float16.New(-1.5), float16.FromLEBytes(st.Min()))
	require.Equal(t, float16.New(2.5), float16.FromLEBytes(st.Max()))

	require.Panics(t, func() { st.UpdateFromArrowFixedWidth([]byte{1, 2, 3, 4}, 4, 0) })
	require.Panics(t, func() { st.UpdateFromArrowFixedWidthSpaced([]byte{1, 2, 3, 4}, 4, []byte{1}, 0, 0) })
}
