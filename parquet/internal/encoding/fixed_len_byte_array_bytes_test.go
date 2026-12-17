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
	"bytes"
	"fmt"
	"math"
	"runtime/debug"
	"testing"
	"testing/iotest"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding/streaming"
	pqutils "github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func flbaTestIsRace() bool {
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "-race" && s.Value == "true" {
				return true
			}
		}
	}
	return false
}

func makeFLBATestColumn(width int) *schema.Column {
	return schema.NewColumn(schema.NewFixedLenByteArrayNode("flba", parquet.Repetitions.Optional, int32(width), -1), 1, 0)
}

func makeFLBATestValues(n, width int, seed byte) []parquet.FixedLenByteArray {
	vals := make([]parquet.FixedLenByteArray, n)
	for i := range n {
		b := make([]byte, width)
		for j := range width {
			if j < width/2 {
				b[j] = byte((i/8)&0xff) ^ seed ^ byte(j*13)
			} else {
				b[j] = byte((i*31+j*7)&0xff) ^ seed
			}
		}
		vals[i] = b
	}
	return vals
}

type flbaDecoderSetup struct {
	name      string
	enc       parquet.Encoding
	useDict   bool
	streaming bool
}

var flbaAllSetups = []flbaDecoderSetup{
	{"Plain", parquet.Encodings.Plain, false, false},
	{"PlainStreaming", parquet.Encodings.Plain, false, true},
	{"RLEDict", parquet.Encodings.Plain, true, false},
	{"ByteStreamSplit", parquet.Encodings.ByteStreamSplit, false, false},
	{"DeltaByteArray", parquet.Encodings.DeltaByteArray, false, false},
}

func (s flbaDecoderSetup) open(t *testing.T, col *schema.Column, vals []parquet.FixedLenByteArray) (FixedLenByteArrayBytesDecoder, []byte) {
	t.Helper()
	e := NewEncoder(parquet.Types.FixedLenByteArray, s.enc, s.useDict, col, memory.DefaultAllocator)
	e.(FixedLenByteArrayEncoder).Put(vals)
	buf, err := e.FlushValues()
	require.NoError(t, err)
	defer buf.Release()
	data := append([]byte(nil), buf.Bytes()...)

	if s.useDict {
		de := e.(DictEncoder)
		dictData := make([]byte, de.DictEncodedSize())
		de.WriteDict(dictData)
		dictPlain := NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator)
		require.NoError(t, dictPlain.SetData(de.NumEntries(), dictData))
		dec := NewDictDecoder(parquet.Types.FixedLenByteArray, col, memory.DefaultAllocator)
		dec.SetDict(dictPlain)
		require.NoError(t, dec.SetData(len(vals), data))
		return dec.(FixedLenByteArrayBytesDecoder), data
	}
	dec := NewDecoder(parquet.Types.FixedLenByteArray, s.enc, col, memory.DefaultAllocator)
	if s.streaming {
		sb := streaming.NewStreamBuffer(memory.DefaultAllocator, iotest.OneByteReader(bytes.NewReader(data)), len(data), nil)
		t.Cleanup(func() { sb.Close() })
		dec.(streaming.Decoder).SetSource(len(vals), sb)
	} else {
		require.NoError(t, dec.SetData(len(vals), data))
	}
	return dec.(FixedLenByteArrayBytesDecoder), data
}

func makeNullBitmap(length, nullPct int, offset int64) (validBits []byte, nullCount int) {
	validBits = make([]byte, int(bitutil.BytesForBits(offset+int64(length))))
	for i := range int(offset) {
		if i%2 == 0 {
			bitutil.SetBit(validBits, i)
		}
	}
	for i := range length {
		isNull := (nullPct == 10 && i%10 == 0) ||
			(nullPct == 50 && i%2 == 1) ||
			(nullPct == 90 && i%10 != 0) ||
			nullPct == 100
		if isNull {
			nullCount++
		} else {
			bitutil.SetBit(validBits, int(offset)+i)
		}
	}
	return validBits, nullCount
}

func assertFLBAOutput(t *testing.T, out []byte, width, totalLen int, vals []parquet.FixedLenByteArray, validBits []byte, offset int64) {
	t.Helper()
	zero := make([]byte, width)
	valIdx := 0
	for i := range totalLen {
		slot := out[i*width : (i+1)*width]
		if validBits == nil || bitutil.BitIsSet(validBits, int(offset)+i) {
			require.Equal(t, []byte(vals[valIdx]), slot, "row %d", i)
			valIdx++
		} else {
			require.Equal(t, zero, slot, "null row %d must be zeroed", i)
		}
	}
	require.Equal(t, len(vals), valIdx)
}

func decodeAndAssertFLBA(t *testing.T, dec FixedLenByteArrayBytesDecoder, width, totalLen int, vals []parquet.FixedLenByteArray, validBits []byte, nullCount int, off int64, unaligned bool) {
	t.Helper()
	extra := 0
	if unaligned {
		extra = 1
	}
	raw := make([]byte, totalLen*width+extra)
	memory.Set(raw, 0xAA)
	out := raw[extra:]

	var (
		n   int
		err error
	)
	if validBits == nil {
		n, err = dec.DecodeBytes(out, totalLen)
	} else {
		n, err = dec.DecodeSpacedBytes(out, totalLen, nullCount, validBits, off)
	}
	require.NoError(t, err)
	require.Equal(t, totalLen, n)
	require.Zero(t, dec.ValuesLeft())
	assertFLBAOutput(t, out, width, totalLen, vals, validBits, off)
}

func TestFLBABytesDecoderDenseAndSpaced(t *testing.T) {
	const totalLen = 137
	for _, setup := range flbaAllSetups {
		t.Run(setup.name, func(t *testing.T) {
			for _, width := range []int{2, 4, 8, 12, 16} {
				col := makeFLBATestColumn(width)
				t.Run(fmt.Sprintf("width=%d", width), func(t *testing.T) {
					for _, unaligned := range []bool{false, true} {
						vals := makeFLBATestValues(totalLen, width, 0x11)
						dec, _ := setup.open(t, col, vals)
						decodeAndAssertFLBA(t, dec, width, totalLen, vals, nil, 0, 0, unaligned)
					}

					t.Run("PartialMultiCall", func(t *testing.T) {
						vals := makeFLBATestValues(totalLen, width, 0x22)
						dec, _ := setup.open(t, col, vals)
						out := make([]byte, totalLen*width)
						memory.Set(out, 0xAA)
						pos := 0
						for _, ch := range []int{1, 7, 13, 31, 64, totalLen} {
							n, err := dec.DecodeBytes(out[pos*width:], ch)
							require.NoError(t, err)
							pos += n
							if pos == totalLen {
								break
							}
						}
						require.Equal(t, totalLen, pos)
						require.Zero(t, dec.ValuesLeft())
						assertFLBAOutput(t, out, width, totalLen, vals, nil, 0)
					})

					t.Run("DiscardThenDecodeBytes", func(t *testing.T) {
						vals := makeFLBATestValues(totalLen, width, 0x33)
						dec, _ := setup.open(t, col, vals)
						const skip = 29
						discarded, err := dec.Discard(skip)
						require.NoError(t, err)
						require.Equal(t, skip, discarded)
						decodeAndAssertFLBA(t, dec, width, totalLen-skip, vals[skip:], nil, 0, 0, false)
					})

					for _, nullPct := range []int{0, 10, 50, 90, 100} {
						for _, off := range []int64{0, 3, 11} {
							t.Run(fmt.Sprintf("Spaced/nulls=%d%%/off=%d", nullPct, off), func(t *testing.T) {
								validBits, nullCount := makeNullBitmap(totalLen, nullPct, off)
								vals := makeFLBATestValues(totalLen-nullCount, width, 0x44)
								dec, _ := setup.open(t, col, vals)
								decodeAndAssertFLBA(t, dec, width, totalLen, vals, validBits, nullCount, off, off == 3)
							})
						}
					}
				})
			}
		})
	}
}

func TestDeltaByteArrayFLBADecodeBytesThenDecodeInterop(t *testing.T) {
	const width = 8
	// Identical consecutive values exercise suffixLen == 0 across the DecodeBytes -> Decode boundary.
	vals := []parquet.FixedLenByteArray{
		[]byte("abcdefgh"), []byte("abcd1234"), []byte("abcd1234"), []byte("abcd5678"), []byte("zzzz9999"),
	}
	rawDec, _ := flbaAllSetups[4].open(t, makeFLBATestColumn(width), vals)
	dec := rawDec.(*DeltaByteArrayFixedLenByteArrayDecoder)

	firstOut := make([]byte, 2*width)
	n, err := dec.DecodeBytes(firstOut, 2)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, []byte("abcdefghabcd1234"), firstOut)
	memory.Set(firstOut, 0xAA) // prove d.lastVal does not alias caller's buffer

	midOut := make([]parquet.FixedLenByteArray, 1)
	n, err = dec.Decode(midOut)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Equal(t, parquet.FixedLenByteArray("abcd1234"), midOut[0])

	restOut := make([]byte, 2*width)
	n, err = dec.DecodeBytes(restOut, 2)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Equal(t, []byte("abcd5678zzzz9999"), restOut)
	require.Equal(t, parquet.FixedLenByteArray("abcd1234"), midOut[0])
}

func TestFLBABytesDecoderErrors(t *testing.T) {
	const width = 4
	col := makeFLBATestColumn(width)
	vals := makeFLBATestValues(8, width, 0x55)

	spacedErrCases := []struct {
		name      string
		outLen    int
		length    int
		nullCount int
		validBits []byte
		offset    int64
	}{
		{"NegativeLength", 16, -1, 0, []byte{0xff}, 0},
		{"NegativeNullCount", 16, 4, -1, []byte{0xff}, 0},
		{"NullCountExceedsLength", 16, 4, 5, []byte{0xff}, 0},
		{"ShortOut", 4*width - 1, 4, 1, []byte{0x07}, 0},
		{"MismatchMixed", 16, 4, 1, []byte{0x05}, 0},
		{"MismatchAllNulls", 16, 4, 4, []byte{0x01}, 0},
		{"MismatchNoNulls", 16, 4, 0, []byte{0x0e}, 0},
		{"NegativeOffset", 16, 2, 1, []byte{0x01}, -1},
		{"NilBitmapMixed", 16, 2, 1, nil, 0},
		{"NilBitmapDense", 16, 2, 0, nil, 0},
		{"Bit7Overflow", 16, 2, 1, []byte{0x80}, 7},
		{"MaxIntOffsetOverflow", 16, 1, 0, nil, int64(math.MaxInt) - 1},
	}

	for _, setup := range flbaAllSetups {
		t.Run(setup.name, func(t *testing.T) {
			dec, _ := setup.open(t, col, vals)
			_, err := dec.DecodeBytes(make([]byte, 16), -1)
			require.Error(t, err)
			_, err = dec.DecodeBytes(make([]byte, 4*width-1), 4)
			require.Error(t, err)
			for _, tc := range spacedErrCases {
				_, err = dec.DecodeSpacedBytes(make([]byte, tc.outLen), tc.length, tc.nullCount, tc.validBits, tc.offset)
				require.Error(t, err, tc.name)
			}
			require.Equal(t, len(vals), dec.ValuesLeft())
		})
	}

	t.Run("ZeroWidth", func(t *testing.T) {
		dec := &PlainFixedLenByteArrayDecoder{decoder: decoder{nvals: 1, typeLen: 0}}
		_, err := dec.DecodeBytes(make([]byte, 4), 1)
		require.Error(t, err)
	})

	t.Run("PlainTruncatedPage", func(t *testing.T) {
		dec := NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator).(*PlainFixedLenByteArrayDecoder)
		require.NoError(t, dec.SetData(4, make([]byte, 3*width)))
		_, err := dec.DecodeBytes(make([]byte, 4*width), 4)
		require.Error(t, err)
		_, err = dec.DecodeSpacedBytes(make([]byte, 5*width), 5, 1, []byte{0x1e}, 0)
		require.Error(t, err)
	})

	t.Run("PlainStreamingTruncatedPage", func(t *testing.T) {
		dec := NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator).(*PlainFixedLenByteArrayDecoder)
		sb := streaming.NewStreamBuffer(memory.DefaultAllocator, bytes.NewReader(make([]byte, 2*width+1)), 2*width+1, nil)
		defer sb.Close()
		dec.SetSource(4, sb)
		_, err := dec.DecodeBytes(make([]byte, 4*width), 4)
		require.Error(t, err)
	})

	t.Run("DictOutOfRangeIndexStickyRetry", func(t *testing.T) {
		dictPlain := NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, col, memory.DefaultAllocator)
		require.NoError(t, dictPlain.SetData(1, []byte("abcd")))
		dec := NewDictDecoder(parquet.Types.FixedLenByteArray, col, memory.DefaultAllocator).(*DictFixedLenByteArrayDecoder)
		dec.SetDict(dictPlain)
		// bitwidth=1, bit-packed literal group of 8: bit 0 = 1 (out of range), bits 1..7 = 0.
		require.NoError(t, dec.SetData(2, []byte{1, 0x03, 0x01}))
		out := make([]byte, width)
		_, err := dec.DecodeBytes(out, 1)
		require.Error(t, err)
		_, err = dec.DecodeBytes(out, 1)
		require.Error(t, err)
		_, err = dec.DecodeSpacedBytes(out, 1, 0, []byte{0x01}, 0)
		require.Error(t, err)
		// Loading a valid page resets the sticky error.
		require.NoError(t, dec.SetData(1, []byte{1, 0x02, 0x00}))
		n, err := dec.DecodeBytes(out, 1)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.Equal(t, []byte("abcd"), out)
	})

	t.Run("DictMismatchedEntryWidth", func(t *testing.T) {
		dictPlain := NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.Plain, makeFLBATestColumn(width-1), memory.DefaultAllocator)
		require.NoError(t, dictPlain.SetData(2, make([]byte, 2*(width-1))))
		dec := NewDictDecoder(parquet.Types.FixedLenByteArray, col, memory.DefaultAllocator).(*DictFixedLenByteArrayDecoder)
		dec.SetDict(dictPlain)
		for range 2 {
			require.NoError(t, dec.SetData(2, []byte{1, 0x04, 0}))
			_, err := dec.DecodeBytes(make([]byte, 2*width), 2)
			require.Error(t, err)
		}
	})

	t.Run("ByteStreamSplitTruncatedPage", func(t *testing.T) {
		dec := NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.ByteStreamSplit, col, memory.DefaultAllocator).(*ByteStreamSplitFixedLenByteArrayDecoder)
		require.NoError(t, dec.SetData(2, make([]byte, 2*width)))
		dec.data = dec.data[:width]
		_, err := dec.DecodeBytes(make([]byte, 2*width), 2)
		require.Error(t, err)
	})

	t.Run("DeltaByteArrayInvalidLength", func(t *testing.T) {
		baNode, err := schema.NewPrimitiveNode("ba", parquet.Repetitions.Required, parquet.Types.ByteArray, -1, -1)
		require.NoError(t, err)
		enc := NewEncoder(parquet.Types.ByteArray, parquet.Encodings.DeltaByteArray, false, schema.NewColumn(baNode, 0, 0), memory.DefaultAllocator)
		enc.(ByteArrayEncoder).Put([]parquet.ByteArray{[]byte("abc"), []byte("abd")})
		buf, err := enc.FlushValues()
		require.NoError(t, err)
		defer buf.Release()

		dec := NewDecoder(parquet.Types.FixedLenByteArray, parquet.Encodings.DeltaByteArray, col, memory.DefaultAllocator).(*DeltaByteArrayFixedLenByteArrayDecoder)
		require.NoError(t, dec.SetData(2, buf.Bytes()))
		_, err = dec.DecodeBytes(make([]byte, 2*width), 2)
		require.Error(t, err)
	})
}

func TestFLBABytesDecoderLargeBatchBoundaries(t *testing.T) {
	t.Run("DictSpacedRefill", func(t *testing.T) {
		const (
			width    = 16
			totalLen = 2500 // 50% nulls -> 1,250 non-nulls, crossing dictBatchSize (1024)
		)
		validBits, nullCount := makeNullBitmap(totalLen, 50, 3)
		vals := makeFLBATestValues(totalLen-nullCount, width, 0x2B)
		dec, _ := flbaAllSetups[2].open(t, makeFLBATestColumn(width), vals)
		decodeAndAssertFLBA(t, dec, width, totalLen, vals, validBits, nullCount, 3, false)
	})

	t.Run("ByteStreamSplitWidth12MultiTile", func(t *testing.T) {
		const (
			width    = 12
			totalLen = 300 // crosses generic tile blockSize (256)
		)
		vals := makeFLBATestValues(totalLen, width, 0x91)
		dec, _ := flbaAllSetups[3].open(t, makeFLBATestColumn(width), vals)
		decodeAndAssertFLBA(t, dec, width, totalLen, vals, nil, 0, 0, false)
	})
}

func TestFLBABytesDecoderZeroAllocs(t *testing.T) {
	if flbaTestIsRace() {
		t.Skip("skipping allocation count assertion under -race")
	}

	const (
		width     = 16
		batchSize = 256
		runs      = 20
		totalVals = (runs + 2) * batchSize
	)
	col := makeFLBATestColumn(width)
	denseVals := makeFLBATestValues(totalVals, width, 0x66)
	validBits, nullCount := makeNullBitmap(batchSize, 50, 3)
	spacedVals := denseVals[:(runs+2)*(batchSize-nullCount)]
	out := make([]byte, batchSize*width)

	modes := []struct {
		name   string
		vals   []parquet.FixedLenByteArray
		decode func(FixedLenByteArrayBytesDecoder) (int, error)
	}{
		{"Dense", denseVals, func(dec FixedLenByteArrayBytesDecoder) (int, error) { return dec.DecodeBytes(out, batchSize) }},
		{"Spaced", spacedVals, func(dec FixedLenByteArrayBytesDecoder) (int, error) {
			return dec.DecodeSpacedBytes(out, batchSize, nullCount, validBits, 3)
		}},
	}

	for _, setup := range flbaAllSetups {
		if setup.streaming {
			continue
		}
		for _, mode := range modes {
			t.Run(setup.name+"/"+mode.name, func(t *testing.T) {
				if setup.useDict {
					var probeIn [4]byte
					var probeOut [32]uint32
					if pqutils.Unpack32Vectorized(probeIn[:], probeOut[:], 1) == 0 {
						t.Skip("vectorized unpack32 unavailable; scalar unpack32Default allocates per 32-element group")
					}
				}
				dec, data := setup.open(t, col, mode.vals)
				n, err := dec.DecodeBytes(make([]byte, len(mode.vals)*width), len(mode.vals))
				require.NoError(t, err)
				require.Equal(t, len(mode.vals), n)

				require.NoError(t, dec.SetData(len(mode.vals), data))
				n, err = mode.decode(dec)
				require.NoError(t, err)
				require.Equal(t, batchSize, n)

				allocs := testing.AllocsPerRun(runs, func() {
					n, err := mode.decode(dec)
					if err != nil || n != batchSize {
						t.Fatalf("%s = (%d, %v), want (%d, nil)", mode.name, n, err, batchSize)
					}
				})
				require.Zero(t, allocs)
			})
		}
	}
}
