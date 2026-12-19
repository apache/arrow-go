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

package encoding_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type spacedBitmapEncoder interface {
	PutSpacedBitmap(bitmap []byte, bitmapOffset, numValues int64, validBits []byte, validBitsOffset int64) int64
}

func TestPlainBooleanEncoderPutSpacedBitmapOffsetsAndBoundaries(t *testing.T) {
	tests := []struct {
		name           string
		length         int
		bitmapOffset   int
		validityOffset int
		valid          func(int) bool
	}{
		{name: "single value", length: 1, bitmapOffset: 3, validityOffset: 5, valid: func(int) bool { return true }},
		{name: "short runs", length: 257, bitmapOffset: 3, validityOffset: 5, valid: func(i int) bool { return i%10 != 0 }},
		{name: "alternating", length: 1025, bitmapOffset: 7, validityOffset: 3, valid: func(i int) bool { return i%2 == 0 }},
		{name: "long runs", length: 4097, bitmapOffset: 5, validityOffset: 7, valid: func(i int) bool { return i%256 >= 32 }},
		{name: "buffer minus one", length: 8191, bitmapOffset: 1, validityOffset: 2, valid: func(int) bool { return true }},
		{name: "exact buffer", length: 8192, bitmapOffset: 2, validityOffset: 3, valid: func(int) bool { return true }},
		{name: "buffer plus one", length: 8193, bitmapOffset: 3, validityOffset: 4, valid: func(int) bool { return true }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			bitmap, validity, expected := makeSpacedBooleanInput(
				test.length, test.bitmapOffset, test.validityOffset, test.valid,
			)
			actual := encodeSpacedBooleanBitmap(
				t, bitmap, int64(test.bitmapOffset), int64(test.length),
				validity, int64(test.validityOffset),
			)
			assert.Equal(t, expected, actual)
		})
	}
}

func TestPlainBooleanEncoderPutSpacedBitmapMixedRunLengths(t *testing.T) {
	const length = 129
	bitmapOffset := 3
	validityOffset := 5
	bitmap, validity, expected := makeSpacedBooleanInput(
		length, bitmapOffset, validityOffset,
		func(i int) bool {
			switch {
			case i < 17:
				return true
			case i < 20:
				return false
			case i < 84:
				return true
			case i < 89:
				return false
			case i < 96:
				return true
			default:
				return false
			}
		},
	)

	actual := encodeSpacedBooleanBitmap(
		t, bitmap, int64(bitmapOffset), length,
		validity, int64(validityOffset),
	)
	assert.Equal(t, expected, actual)
}

func TestPlainBooleanEncoderPutSpacedBitmapShortRunBoundary(t *testing.T) {
	for _, length := range []int{31, 32, 33} {
		t.Run(fmt.Sprintf("valid_run_%d", length), func(t *testing.T) {
			bitmapOffset := 1
			validityOffset := 2
			bitmap, validity, expected := makeSpacedBooleanInput(
				length, bitmapOffset, validityOffset, func(int) bool { return true },
			)
			actual := encodeSpacedBooleanBitmap(
				t, bitmap, int64(bitmapOffset), int64(length),
				validity, int64(validityOffset),
			)
			assert.Equal(t, expected, actual)
		})
	}
}

func TestPlainBooleanEncoderPutSpacedBitmapMultipleCalls(t *testing.T) {
	encoder := encoding.NewEncoder(
		parquet.Types.Boolean, parquet.Encodings.Plain,
		false, nil, memory.DefaultAllocator,
	).(encoding.BooleanEncoder)
	spaced := encoder.(spacedBitmapEncoder)

	var expected []bool
	for call, length := range []int{31, 9000, 257} {
		bitmapOffset := call + 1
		validityOffset := call + 3
		bitmap, validity, values := makeSpacedBooleanInput(
			length, bitmapOffset, validityOffset,
			func(i int) bool { return (i+call)%5 != 0 },
		)
		expected = append(expected, values...)
		actualValid := spaced.PutSpacedBitmap(
			bitmap, int64(bitmapOffset), int64(length), validity, int64(validityOffset),
		)
		assert.Equal(t, int64(len(values)), actualValid)
	}

	buf, err := encoder.FlushValues()
	require.NoError(t, err)
	defer buf.Release()

	actual := decodeBooleanValues(t, buf.Bytes(), len(expected))
	assert.Equal(t, expected, actual)
}

func TestPlainBooleanEncoderPutSpacedBitmapOffsetMatrixAndPatterns(t *testing.T) {
	patterns := []struct {
		name  string
		valid func(i, n int) bool
	}{
		{"all_null", func(int, int) bool { return false }},
		{"all_valid", func(int, int) bool { return true }},
		{"alternating", func(i, _ int) bool { return i%2 == 0 }},
		{"ten_percent_null", func(i, _ int) bool { return i%10 != 0 }},
		{"fifty_percent_null", func(i, _ int) bool { return (i/3)%2 == 0 }},
		{"leading_only", func(i, _ int) bool { return i == 0 }},
		{"trailing_only", func(i, n int) bool { return i == n-1 }},
	}

	smallLengths := []int{0, 1, 7, 8, 9, 63, 64, 65, 127, 128}
	for _, n := range smallLengths {
		for bOff := range 16 {
			for vOff := range 16 {
				pat := patterns[(bOff*16+vOff)%len(patterns)]
				b, v, exp := makeSpacedBooleanInput(n, bOff, vOff, func(i int) bool { return pat.valid(i, n) })
				require.Equal(t, exp, encodeSpacedBooleanBitmap(t, b, int64(bOff), int64(n), v, int64(vOff)),
					"len=%d bOff=%d vOff=%d pat=%s", n, bOff, vOff, pat.name)
			}
		}
	}

	lengths := append(slices.Clone(smallLengths), 1000, 8191, 8192, 8193, 17000)
	for _, pat := range patterns {
		for _, n := range lengths {
			for _, off := range [][2]int{{0, 0}, {0, 5}, {3, 0}, {7, 9}, {13, 15}} {
				b, v, exp := makeSpacedBooleanInput(n, off[0], off[1], func(i int) bool { return pat.valid(i, n) })
				if pat.name == "all_null" {
					b = nil
				}
				require.Equal(t, exp, encodeSpacedBooleanBitmap(t, b, int64(off[0]), int64(n), v, int64(off[1])),
					"pat=%s len=%d bOff=%d vOff=%d", pat.name, n, off[0], off[1])
			}
		}
	}
}

func TestPlainBooleanEncoderPutSpacedBitmapMixedCallsByteIdentical(t *testing.T) {
	type bitmapEncoder interface {
		PutBitmap(bitmap []byte, offset, length int64)
	}
	gotEnc := encoding.NewEncoder(parquet.Types.Boolean, parquet.Encodings.Plain, false, nil, memory.DefaultAllocator).(encoding.BooleanEncoder)
	spaced, dense := gotEnc.(spacedBitmapEncoder), gotEnc.(bitmapEncoder)

	assertFlushedBytes := func(expected []bool) {
		t.Helper()
		want := makeBooleanBitmap(len(expected), 0, func(i int) bool { return expected[i] })
		assert.Equal(t, int64(len(want)), gotEnc.EstimatedDataEncodedSize())
		gotBuf, err := gotEnc.FlushValues()
		require.NoError(t, err)
		defer gotBuf.Release()
		assert.Equal(t, want, gotBuf.Bytes())
	}

	expected := []bool{true, false, true, true, false}
	gotEnc.Put(expected)
	b1, v1, exp1 := makeSpacedBooleanInput(8200, 3, 5, func(i int) bool { return i%7 != 0 })
	assert.Equal(t, int64(len(exp1)), spaced.PutSpacedBitmap(b1, 3, 8200, v1, 5))
	expected = append(expected, exp1...)

	// Fill to the exact 8192-bit internal buffer boundary before the next PutSpacedBitmap.
	rem := 8192 - (len(expected) % 8192)
	b2, _, exp2 := makeSpacedBooleanInput(rem, 6, 0, func(int) bool { return true })
	dense.PutBitmap(b2, 6, int64(rem))
	expected = append(expected, exp2...)

	b3, v3, exp3 := makeSpacedBooleanInput(137, 9, 11, func(i int) bool { return i%3 != 1 })
	assert.Equal(t, int64(len(exp3)), spaced.PutSpacedBitmap(b3, 9, 137, v3, 11))
	tail := []bool{false, true, false}
	gotEnc.Put(tail)
	assertFlushedBytes(append(append(expected, exp3...), tail...))

	// Poison the reused internal buffer with 0xFF, then verify both FlushValues
	// and Reset clear stale bits at bitPos == 8191.
	allTrue := slices.Repeat([]bool{true}, 8192)
	allFalseBitmap, allFalseValid, _ := makeSpacedBooleanInput(25, 3, 5, func(i int) bool { return i%2 == 0 })
	var allFalseExp []bool
	for i := range 25 {
		if i%2 == 0 {
			bitutil.ClearBit(allFalseBitmap, 3+i)
			allFalseExp = append(allFalseExp, false)
		}
	}
	wantAfterReuse := append(slices.Clone(allTrue[:8191]), allFalseExp...)
	for _, reset := range []bool{false, true} {
		gotEnc.Put(allTrue)
		if reset {
			gotEnc.Reset()
		} else {
			assertFlushedBytes(allTrue)
		}
		gotEnc.Put(allTrue[:8191])
		assert.Equal(t, int64(len(allFalseExp)), spaced.PutSpacedBitmap(allFalseBitmap, 3, 25, allFalseValid, 5))
		assertFlushedBytes(wantAfterReuse)
	}
}

func makeSpacedBooleanInput(
	length, bitmapOffset, validityOffset int, valid func(int) bool,
) (bitmap, validity []byte, expected []bool) {
	bitmap = make([]byte, bitutil.BytesForBits(int64(bitmapOffset+length)))
	validity = make([]byte, bitutil.BytesForBits(int64(validityOffset+length)))
	// Poison all out-of-range bits and null-position value bits to 1.
	for i := range bitmap {
		bitmap[i] = 0xFF
	}
	for i := range validity {
		validity[i] = 0xFF
	}
	expected = make([]bool, 0)
	for i := range length {
		if !valid(i) {
			bitutil.ClearBit(validity, validityOffset+i)
			continue
		}
		value := i%3 != 0
		if !value {
			bitutil.ClearBit(bitmap, bitmapOffset+i)
		}
		expected = append(expected, value)
	}
	return
}

func encodeSpacedBooleanBitmap(
	t *testing.T, bitmap []byte, bitmapOffset, length int64, validity []byte, validityOffset int64,
) []bool {
	t.Helper()
	encoder := encoding.NewEncoder(
		parquet.Types.Boolean, parquet.Encodings.Plain,
		false, nil, memory.DefaultAllocator,
	).(encoding.BooleanEncoder)
	spaced := encoder.(spacedBitmapEncoder)

	numValid := spaced.PutSpacedBitmap(bitmap, bitmapOffset, length, validity, validityOffset)
	buf, err := encoder.FlushValues()
	require.NoError(t, err)
	defer buf.Release()

	return decodeBooleanValues(t, buf.Bytes(), int(numValid))
}

func decodeBooleanValues(t *testing.T, data []byte, length int) []bool {
	t.Helper()
	decoder := encoding.NewDecoder(
		parquet.Types.Boolean, parquet.Encodings.Plain, nil, memory.DefaultAllocator,
	).(encoding.BooleanDecoder)
	require.NoError(t, decoder.SetData(length, data))

	values := make([]bool, length)
	n, err := decoder.Decode(values)
	require.NoError(t, err)
	require.Equal(t, length, n)
	return values
}
