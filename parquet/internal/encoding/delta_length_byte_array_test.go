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
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeltaLengthByteArrayEncoderPreservesBatches(t *testing.T) {
	for _, nvalues := range []int{255, 256, 257, 511, 512, 513} {
		nvalues := nvalues
		t.Run(fmt.Sprintf("%d-values", nvalues), func(t *testing.T) {
			values := make([]parquet.ByteArray, nvalues)
			for i := range values {
				values[i] = parquet.ByteArray(fmt.Sprintf("value-%d", i))
			}

			encode := func(batches ...[]parquet.ByteArray) []byte {
				t.Helper()
				enc := NewEncoder(parquet.Types.ByteArray, parquet.Encodings.DeltaLengthByteArray,
					false, nil, memory.DefaultAllocator).(ByteArrayEncoder)
				defer enc.Release()
				for _, batch := range batches {
					enc.Put(batch)
				}
				buf, err := enc.FlushValues()
				require.NoError(t, err)
				defer buf.Release()
				return append([]byte(nil), buf.Bytes()...)
			}

			roundTrip := func(data []byte) {
				t.Helper()
				dec := NewDecoder(parquet.Types.ByteArray, parquet.Encodings.DeltaLengthByteArray,
					nil, memory.DefaultAllocator).(ByteArrayDecoder)
				require.NoError(t, dec.SetData(nvalues, data))
				out := make([]parquet.ByteArray, nvalues)
				decoded, err := dec.Decode(out)
				require.NoError(t, err)
				require.Equal(t, nvalues, decoded)
				require.Equal(t, values, out)
			}

			want := encode(values)
			splits := []int{1, nvalues / 2, nvalues - 1}
			for _, boundary := range []int{deltaByteArrayBatchSize - 1, deltaByteArrayBatchSize, deltaByteArrayBatchSize + 1} {
				if boundary > 0 && boundary < nvalues {
					splits = append(splits, boundary)
				}
			}
			for _, split := range splits {
				split := split
				t.Run(fmt.Sprintf("split-%d", split), func(t *testing.T) {
					got := encode(values[:split], values[split:])
					require.Equal(t, want, got)
					roundTrip(got)
				})
			}
		})
	}
}

func TestDeltaLengthByteArrayDecoderReusesLengthScratch(t *testing.T) {
	firstValues := []parquet.ByteArray{
		parquet.ByteArray("partition/000/value/000"),
		parquet.ByteArray("partition/000/value/001"),
		parquet.ByteArray("partition/001/value/000"),
	}
	secondValues := []parquet.ByteArray{parquet.ByteArray("partition/100/value/000")}
	encode := func(values []parquet.ByteArray) []byte {
		t.Helper()
		enc := NewEncoder(parquet.Types.ByteArray, parquet.Encodings.DeltaLengthByteArray,
			false, nil, memory.DefaultAllocator).(ByteArrayEncoder)
		defer enc.Release()
		enc.Put(values)
		buf, err := enc.FlushValues()
		require.NoError(t, err)
		defer buf.Release()
		return append([]byte(nil), buf.Bytes()...)
	}

	dec := NewDecoder(parquet.Types.ByteArray, parquet.Encodings.DeltaLengthByteArray,
		nil, memory.DefaultAllocator).(*DeltaLengthByteArrayDecoder)
	firstData := encode(firstValues)
	require.NoError(t, dec.SetData(len(firstValues), firstData))
	lengthStart := &dec.lengthScratch[0]
	lengthCap := cap(dec.lengthScratch)

	firstOut := make([]parquet.ByteArray, len(firstValues))
	decoded, err := dec.Decode(firstOut)
	require.NoError(t, err)
	require.Equal(t, len(firstValues), decoded)
	require.Equal(t, firstValues, firstOut)

	secondData := encode(secondValues)
	require.NoError(t, dec.SetData(len(secondValues), secondData))
	require.Equal(t, lengthCap, cap(dec.lengthScratch))
	require.Same(t, lengthStart, &dec.lengthScratch[0])

	secondOut := make([]parquet.ByteArray, len(secondValues))
	decoded, err = dec.Decode(secondOut)
	require.NoError(t, err)
	require.Equal(t, len(secondValues), decoded)
	require.Equal(t, secondValues, secondOut)
}

func TestDeltaLengthByteArrayEstimatedDataEncodedSize(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	enc := NewEncoder(parquet.Types.ByteArray, parquet.Encodings.DeltaLengthByteArray, false, nil, mem).(*DeltaLengthByteArrayEncoder)
	defer enc.Release()

	assert.Zero(t, enc.EstimatedDataEncodedSize())

	const n = 256
	vals := make([]parquet.ByteArray, n)
	var rawBytes int64
	for i := range vals {
		vals[i] = parquet.ByteArray("hello")
		rawBytes += int64(len(vals[i]))
	}
	enc.Put(vals)

	est := enc.EstimatedDataEncodedSize()
	assert.Greater(t, est, rawBytes, "estimate should include both length encoder and raw byte buffers")

	buf, err := enc.FlushValues()
	require.NoError(t, err)
	buf.Release()
	assert.Zero(t, enc.EstimatedDataEncodedSize())

	// Small batch (< 128 values) of empty strings still has buffered lengths.
	enc.Put(make([]parquet.ByteArray, 10))
	assert.Greater(t, enc.EstimatedDataEncodedSize(), int64(0))
	buf, err = enc.FlushValues()
	require.NoError(t, err)
	buf.Release()
	assert.Zero(t, enc.EstimatedDataEncodedSize())
}

func TestDeltaBitPackEstimatedDataEncodedSizeSmallBatch(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	enc := NewEncoder(parquet.Types.Int64, parquet.Encodings.DeltaBinaryPacked, false, nil, mem).(*DeltaBitPackInt64Encoder)
	defer enc.Release()

	assert.Zero(t, enc.EstimatedDataEncodedSize())

	enc.Put([]int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
	assert.Greater(t, enc.EstimatedDataEncodedSize(), int64(0))

	buf, err := enc.FlushValues()
	require.NoError(t, err)
	buf.Release()
	assert.Zero(t, enc.EstimatedDataEncodedSize())
}
