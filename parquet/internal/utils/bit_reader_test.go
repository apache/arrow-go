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

package utils_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"math/bits"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
	"gonum.org/v1/gonum/stat/distuv"
)

func TestBitWriter(t *testing.T) {
	buf := make([]byte, 8)
	bw := utils.NewBitWriter(utils.NewWriterAtBuffer(buf))

	for i := 0; i < 8; i++ {
		assert.Nil(t, bw.WriteValue(uint64(i%2), 1))
	}
	bw.Flush(false)

	assert.Equal(t, byte(0xAA), buf[0])

	for i := 0; i < 8; i++ {
		switch i {
		case 0, 1, 4, 5:
			assert.Nil(t, bw.WriteValue(0, 1))
		default:
			assert.Nil(t, bw.WriteValue(1, 1))
		}
	}
	bw.Flush(false)

	assert.Equal(t, byte(0xAA), buf[0])
	assert.Equal(t, byte(0xCC), buf[1])

	for i := 0; i < 3; i++ {
		assert.True(t, bw.WriteVlqInt(uint64(i)))
	}
	assert.Equal(t, byte(0xAA), buf[0])
	assert.Equal(t, byte(0xCC), buf[1])
	assert.Equal(t, byte(0), buf[2])
	assert.Equal(t, byte(1), buf[3])
	assert.Equal(t, byte(2), buf[4])
}

func BenchmarkBitWriter(b *testing.B) {
	buf := make([]byte, b.N)
	bw := utils.NewBitWriter(utils.NewWriterAtBuffer(buf))
	for i := 0; i < b.N; i++ {
		assert.True(b, bw.WriteVlqInt(uint64(1)))
	}
}

type stalledReader struct {
	*bytes.Reader
}

func (*stalledReader) Read([]byte) (int, error) { return 0, nil }

func TestBitReaderGetBatchBools(t *testing.T) {
	data := []byte{0xAA, 0xCC, 0xF0}
	for length := 0; length <= 17; length++ {
		t.Run(fmt.Sprintf("aligned/%d", length), func(t *testing.T) {
			reader := utils.NewBitReader(bytes.NewReader(data))
			out := make([]bool, length)
			n, err := reader.GetBatchBools(out)
			assert.NoError(t, err)
			assert.Equal(t, length, n)
			for i, got := range out {
				assert.Equal(t, data[i/8]&(1<<uint(i%8)) != 0, got)
			}
		})

		t.Run(fmt.Sprintf("unaligned/%d", length), func(t *testing.T) {
			reader := utils.NewBitReader(bytes.NewReader(data))
			_, ok := reader.GetValue(1)
			assert.True(t, ok)

			out := make([]bool, length)
			n, err := reader.GetBatchBools(out)
			assert.NoError(t, err)
			assert.Equal(t, length, n)
			for i, got := range out {
				bit := i + 1
				assert.Equal(t, data[bit/8]&(1<<uint(bit%8)) != 0, got)
			}
		})
	}

	t.Run("truncated", func(t *testing.T) {
		reader := utils.NewBitReader(bytes.NewReader(data[:1]))
		out := make([]bool, 16)
		n, err := reader.GetBatchBools(out)
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Equal(t, 8, n)
		for i, got := range out[:n] {
			assert.Equal(t, data[0]&(1<<uint(i)) != 0, got)
		}
	})

	t.Run("truncated remainder", func(t *testing.T) {
		for _, tc := range []struct {
			length, inputBytes, expected int
		}{
			{length: 1, inputBytes: 0, expected: 0},
			{length: 7, inputBytes: 0, expected: 0},
			{length: 9, inputBytes: 1, expected: 8},
			{length: 15, inputBytes: 1, expected: 8},
			{length: 17, inputBytes: 2, expected: 16},
		} {
			t.Run(fmt.Sprint(tc.length), func(t *testing.T) {
				reader := utils.NewBitReader(bytes.NewReader(data[:tc.inputBytes]))
				out := make([]bool, tc.length)
				for i := range out {
					out[i] = true
				}

				n, err := reader.GetBatchBools(out)
				assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
				assert.Equal(t, tc.expected, n)
				for i, got := range out[:n] {
					assert.Equal(t, data[i/8]&(1<<uint(i%8)) != 0, got)
				}
				for _, got := range out[n:] {
					assert.True(t, got)
				}
			})
		}
	})

	t.Run("truncated unaligned", func(t *testing.T) {
		reader := utils.NewBitReader(bytes.NewReader(data[:1]))
		_, ok := reader.GetValue(1)
		assert.True(t, ok)

		out := make([]bool, 8)
		n, err := reader.GetBatchBools(out)
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Equal(t, 7, n)
		for i, got := range out[:n] {
			bit := i + 1
			assert.Equal(t, data[bit/8]&(1<<uint(bit%8)) != 0, got)
		}
	})

	t.Run("unaligned across buffer", func(t *testing.T) {
		data := bytes.Repeat([]byte{0xAA, 0xCC, 0xF0}, 4)
		reader := utils.NewBitReader(bytes.NewReader(data))
		_, ok := reader.GetValue(1)
		assert.True(t, ok)

		out := make([]bool, 80)
		n, err := reader.GetBatchBools(out)
		assert.NoError(t, err)
		assert.Equal(t, len(out), n)
		for i, got := range out {
			bit := i + 1
			assert.Equal(t, data[bit/8]&(1<<uint(bit%8)) != 0, got)
		}
	})

	t.Run("no progress", func(t *testing.T) {
		reader := utils.NewBitReader(&stalledReader{bytes.NewReader(nil)})
		n, err := reader.GetBatchBools(make([]bool, 8))
		assert.ErrorIs(t, err, io.ErrNoProgress)
		assert.Zero(t, n)
	})
}

func TestBitReaderGetBatchBitmap(t *testing.T) {
	data := bytes.Repeat([]byte{0xAA, 0xCC, 0xF0}, 128)

	for _, outOffset := range []int{0, 1, 7} {
		t.Run(fmt.Sprintf("aligned/offset=%d", outOffset), func(t *testing.T) {
			const length = 2048
			reader := utils.NewBitReader(bytes.NewReader(data))
			out := bytes.Repeat([]byte{0xa5}, int(bitutil.BytesForBits(int64(outOffset+length+8))))
			before := append([]byte(nil), out...)

			n, err := reader.GetBatchBitmap(out, outOffset, length)
			assert.NoError(t, err)
			assert.Equal(t, length, n)
			for i := 0; i < length; i++ {
				assert.Equal(t, bitutil.BitIsSet(data, i), bitutil.BitIsSet(out, outOffset+i), "bit %d", i)
			}
			for i := 0; i < outOffset; i++ {
				assert.Equal(t, bitutil.BitIsSet(before, i), bitutil.BitIsSet(out, i), "prefix bit %d", i)
			}
			for i := outOffset + length; i < len(out)*8; i++ {
				assert.Equal(t, bitutil.BitIsSet(before, i), bitutil.BitIsSet(out, i), "suffix bit %d", i)
			}
		})
	}

	t.Run("unaligned_input", func(t *testing.T) {
		reader := utils.NewBitReader(bytes.NewReader(data))
		_, ok := reader.GetValue(1)
		assert.True(t, ok)
		const length = 80
		const outOffset = 7
		out := bytes.Repeat([]byte{0xa5}, int(bitutil.BytesForBits(outOffset+length+8)))

		n, err := reader.GetBatchBitmap(out, outOffset, length)
		assert.NoError(t, err)
		assert.Equal(t, length, n)
		for i := 0; i < length; i++ {
			assert.Equal(t, bitutil.BitIsSet(data, i+1), bitutil.BitIsSet(out, outOffset+i), "bit %d", i)
		}
	})

	for _, tc := range []struct {
		name      string
		inputSize int
		length    int
		want      int
		err       error
	}{
		{name: "partial_group", inputSize: 7, length: 64, want: 32, err: io.ErrUnexpectedEOF},
		{name: "group_boundary", inputSize: 4, length: 64, want: 32, err: io.EOF},
		{name: "partial_scalar", inputSize: 1, length: 9, want: 8, err: io.ErrUnexpectedEOF},
	} {
		t.Run("truncated/"+tc.name, func(t *testing.T) {
			input := bytes.Repeat([]byte{0xff}, tc.inputSize)
			reader := utils.NewBitReader(bytes.NewReader(input))
			out := bytes.Repeat([]byte{0xa5}, int(bitutil.BytesForBits(int64(tc.length+8))))
			before := append([]byte(nil), out...)

			n, err := reader.GetBatchBitmap(out, 3, tc.length)
			assert.ErrorIs(t, err, tc.err)
			assert.Equal(t, tc.want, n)
			for i := 0; i < n; i++ {
				assert.True(t, bitutil.BitIsSet(out, 3+i), "decoded bit %d", i)
			}
			for i := n; i < tc.length; i++ {
				assert.Equal(t, bitutil.BitIsSet(before, 3+i), bitutil.BitIsSet(out, 3+i), "unreturned bit %d", i)
			}
		})
	}
}

func TestBitReader(t *testing.T) {
	buf := []byte{0xAA, 0xCC} // 0b10101010 0b11001100

	reader := utils.NewBitReader(bytes.NewReader(buf))
	for i := 0; i < 8; i++ {
		val, ok := reader.GetValue(1)
		assert.True(t, ok)
		assert.Equalf(t, (i%2) != 0, val != 0, "val: %d, i: %d", val, i)
	}

	for i := 0; i < 8; i++ {
		val, ok := reader.GetValue(1)
		assert.True(t, ok)
		switch i {
		case 0, 1, 4, 5:
			assert.EqualValues(t, 0, val)
		default:
			assert.EqualValues(t, 1, val)
		}
	}
}

func TestBitReaderRejectsMissingBits(t *testing.T) {
	t.Run("single value", func(t *testing.T) {
		reader := utils.NewBitReader(bytes.NewReader(nil))
		_, ok := reader.GetValue(1)
		assert.False(t, ok)
	})

	t.Run("partial batch", func(t *testing.T) {
		reader := utils.NewBitReader(bytes.NewReader([]byte{0xAB}))
		out := make([]uint64, 2)
		n, err := reader.GetBatch(8, out)
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Equal(t, 1, n)
		assert.Equal(t, uint64(0xAB), out[0])
	})

	t.Run("crosses buffer", func(t *testing.T) {
		reader := utils.NewBitReader(bytes.NewReader(bytes.Repeat([]byte{0xFF}, 8)))
		out := make([]uint64, 2)
		n, err := reader.GetBatch(63, out)
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.Equal(t, 1, n)
	})

	t.Run("discard", func(t *testing.T) {
		reader := utils.NewBitReader(bytes.NewReader([]byte{0xFF}))
		n, err := reader.Discard(1, 64)
		assert.Error(t, err)
		assert.Zero(t, n)
	})
}

func TestBitReaderAvailableBits(t *testing.T) {
	for width := 1; width <= 64; width++ {
		for byteLen := 0; byteLen <= 16; byteLen++ {
			t.Run(fmt.Sprintf("width=%d/bytes=%d", width, byteLen), func(t *testing.T) {
				reader := utils.NewBitReader(bytes.NewReader(bytes.Repeat([]byte{0xFF}, byteLen)))
				out := make([]uint64, 31)
				n, err := reader.GetBatch(uint(width), out)

				expected := min(len(out), byteLen*8/width)
				assert.Equal(t, expected, n)
				if expected < len(out) {
					assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
				} else {
					assert.NoError(t, err)
				}

				want := uint64(math.MaxUint64)
				if width < 64 {
					want = 1<<uint(width) - 1
				}
				for _, got := range out[:n] {
					assert.Equal(t, want, got)
				}

				if width <= 32 {
					reader = utils.NewBitReader(bytes.NewReader(bytes.Repeat([]byte{0xFF}, byteLen)))
					indices := make([]utils.IndexType, len(out))
					for i := range indices {
						indices[i] = math.MinInt32
					}
					n, err = reader.GetBatchIndex(uint(width), indices)
					assert.Equal(t, expected, n)
					if expected < len(indices) {
						assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
					} else {
						assert.NoError(t, err)
					}
					for _, got := range indices[:n] {
						assert.Equal(t, int32(want), got)
					}
					for _, got := range indices[n:] {
						assert.Equal(t, int32(math.MinInt32), got)
					}
				}
			})
		}
	}

	reader := utils.NewBitReader(bytes.NewReader(nil))
	out := make([]uint64, 31)
	n, err := reader.GetBatch(0, out)
	assert.NoError(t, err)
	assert.Equal(t, len(out), n)

	indices := make([]utils.IndexType, len(out))
	n, err = reader.GetBatchIndex(0, indices)
	assert.NoError(t, err)
	assert.Equal(t, len(indices), n)
}

func TestBitArrayVals(t *testing.T) {
	tests := []struct {
		name  string
		nvals func(uint) int
	}{
		{"1 value", func(uint) int { return 1 }},
		{"2 values", func(uint) int { return 2 }},
		{"larger", func(w uint) int {
			if w < 12 {
				return 1 << w
			}
			return 4096
		}},
		{"1024 values", func(uint) int { return 1024 }},
	}

	for width := uint(1); width < 32; width++ {
		t.Run(fmt.Sprintf("BitWriter Width %d", width), func(t *testing.T) {
			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					var (
						nvals        = tt.nvals(width)
						mod   uint64 = 1
					)
					l := bitutil.BytesForBits(int64(int(width) * nvals))
					assert.Greater(t, l, int64(0))

					if width != 64 {
						mod = uint64(1) << width
					}

					buf := make([]byte, l)
					bw := utils.NewBitWriter(utils.NewWriterAtBuffer(buf))
					for i := 0; i < nvals; i++ {
						assert.Nil(t, bw.WriteValue(uint64(i)%mod, width))
					}
					bw.Flush(false)
					assert.Equal(t, l, int64(bw.Written()))

					br := utils.NewBitReader(bytes.NewReader(buf))
					for i := 0; i < nvals; i++ {
						val, ok := br.GetValue(int(width))
						assert.True(t, ok)
						assert.Equal(t, uint64(i)%mod, val)
					}
				})
			}
		})
	}
}

func TestBitReaderGetBatchWideValues(t *testing.T) {
	for width := uint(33); width <= 64; width++ {
		t.Run(fmt.Sprintf("width=%d", width), func(t *testing.T) {
			const nvalues = 32
			values := make([]uint64, nvalues)
			mask := uint64(math.MaxUint64)
			if width < 64 {
				mask = 1<<width - 1
			}
			for idx := range values {
				values[idx] = uint64(idx) * 0x9e3779b97f4a7c15 & mask
			}

			buf := make([]byte, bitutil.BytesForBits(int64(width*nvalues)))
			writer := utils.NewBitWriter(utils.NewWriterAtBuffer(buf))
			for _, value := range values {
				assert.NoError(t, writer.WriteValue(value, width))
			}
			writer.Flush(false)

			reader := utils.NewBitReader(bytes.NewReader(buf))
			actual := make([]uint64, nvalues)
			n, err := reader.GetBatch(width, actual)
			assert.NoError(t, err)
			assert.Equal(t, nvalues, n)
			assert.Equal(t, values, actual)
		})
	}
}

func TestBitReaderGetBatchKeepsFollowingValues(t *testing.T) {
	for width := uint(1); width <= 64; width++ {
		t.Run(fmt.Sprintf("width=%d", width), func(t *testing.T) {
			const nvalues = 65
			values := make([]uint64, nvalues)
			mask := uint64(math.MaxUint64)
			if width < 64 {
				mask = 1<<width - 1
			}
			for idx := range values {
				values[idx] = (uint64(idx)*0x9e3779b97f4a7c15 + uint64(idx/3)) & mask
			}

			buf := make([]byte, bitutil.BytesForBits(int64(width*nvalues)))
			writer := utils.NewBitWriter(utils.NewWriterAtBuffer(buf))
			for _, value := range values {
				assert.NoError(t, writer.WriteValue(value, width))
			}
			writer.Flush(false)

			reader := utils.NewBitReader(bytes.NewReader(buf))
			actual := make([]uint64, nvalues-1)
			n, err := reader.GetBatch(width, actual)
			assert.NoError(t, err)
			assert.Equal(t, nvalues-1, n)
			assert.Equal(t, values[:nvalues-1], actual)

			value, ok := reader.GetValue(int(width))
			assert.True(t, ok)
			assert.Equal(t, values[nvalues-1], value)
		})
	}
}

func TestBitReaderRejectsTruncatedPackedBatches(t *testing.T) {
	for width := 1; width <= 32; width++ {
		for _, batchSize := range []int{32, 64} {
			t.Run(fmt.Sprintf("width=%d/batch=%d", width, batchSize), func(t *testing.T) {
				input := bytes.Repeat([]byte{0xFF}, width*batchSize/8-1)
				expected := batchSize - 32
				want := uint64(1<<uint(width)) - 1

				values := make([]uint64, batchSize)
				for i := range values {
					values[i] = math.MaxUint64
				}
				reader := utils.NewBitReader(bytes.NewReader(input))
				n, err := reader.GetBatch(uint(width), values)
				assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
				assert.Equal(t, expected, n)
				for _, got := range values[:n] {
					assert.Equal(t, want, got)
				}
				for _, got := range values[n:] {
					assert.Equal(t, uint64(math.MaxUint64), got)
				}

				indices := make([]utils.IndexType, batchSize)
				for i := range indices {
					indices[i] = math.MinInt32
				}
				reader = utils.NewBitReader(bytes.NewReader(input))
				n, err = reader.GetBatchIndex(uint(width), indices)
				assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
				assert.Equal(t, expected, n)
				for _, got := range indices[:n] {
					assert.Equal(t, int32(want), got)
				}
				for _, got := range indices[n:] {
					assert.Equal(t, int32(math.MinInt32), got)
				}
			})
		}
	}
}

func TestBitReaderStopsAtPackedGroupBoundary(t *testing.T) {
	for width := 1; width <= 32; width++ {
		t.Run(fmt.Sprintf("width=%d", width), func(t *testing.T) {
			input := bytes.Repeat([]byte{0xFF}, width*4)

			reader := utils.NewBitReader(bytes.NewReader(input))
			values := make([]uint64, 64)
			n, err := reader.GetBatch(uint(width), values)
			assert.ErrorIs(t, err, io.EOF)
			assert.Equal(t, 32, n)

			reader = utils.NewBitReader(bytes.NewReader(input))
			indices := make([]utils.IndexType, 64)
			n, err = reader.GetBatchIndex(uint(width), indices)
			assert.ErrorIs(t, err, io.EOF)
			assert.Equal(t, 32, n)
		})
	}
}

type identityDictionaryConverter struct{}

func (identityDictionaryConverter) Copy(out []uint64, indices []utils.IndexType) error {
	for i, idx := range indices {
		out[i] = uint64(idx)
	}
	return nil
}

func (identityDictionaryConverter) Fill(out []uint64, index utils.IndexType) error {
	for i := range out {
		out[i] = uint64(index)
	}
	return nil
}

func (identityDictionaryConverter) FillZero(out []uint64) {
	clear(out)
}

func (identityDictionaryConverter) IsValid(...utils.IndexType) bool { return true }

func (identityDictionaryConverter) IsValidSingle(utils.IndexType) bool { return true }

func TestRleDecoderPropagatesTruncatedPackedRun(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload int
		err     error
	}{
		{name: "partial group", payload: 7, err: io.ErrUnexpectedEOF},
		{name: "group boundary", payload: 4, err: io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := append([]byte{17}, bytes.Repeat([]byte{0xFF}, tc.payload)...)
			decoder := utils.NewRleDecoder(bytes.NewReader(input), 1)

			values := make([]uint64, 64)
			n, err := decoder.GetBatch(values)
			assert.ErrorIs(t, err, tc.err)
			assert.Equal(t, 32, n)
			for _, value := range values[:n] {
				assert.Equal(t, uint64(1), value)
			}
		})
	}
}

func TestTypedRleDecoderPropagatesTruncatedPackedRun(t *testing.T) {
	converter := identityDictionaryConverter{}
	for _, tc := range []struct {
		name    string
		payload int
		err     error
	}{
		{name: "partial group", payload: 7, err: io.ErrUnexpectedEOF},
		{name: "group boundary", payload: 4, err: io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := append([]byte{17}, bytes.Repeat([]byte{0xFF}, tc.payload)...)

			t.Run("unspaced", func(t *testing.T) {
				decoder := utils.NewTypedRleDecoder[uint64](bytes.NewReader(input), 1)
				_, err := decoder.GetBatchWithDict(converter, make([]uint64, 64))
				assert.ErrorIs(t, err, tc.err)
			})

			t.Run("spaced", func(t *testing.T) {
				decoder := utils.NewTypedRleDecoder[uint64](bytes.NewReader(input), 1)
				validBits := bytes.Repeat([]byte{0xFF}, 9)
				bitutil.ClearBit(validBits, 0)

				_, err := decoder.GetBatchWithDictSpaced(converter, make([]uint64, 65), 1, validBits, 0)
				assert.ErrorIs(t, err, tc.err)
			})
		})
	}
}

// A repeated run at bit width 0 stores no value byte, so its value is 0 and
// the byte after the run header belongs to whatever follows the run.
func TestRleDecoderZeroBitWidthRepeatedRun(t *testing.T) {
	input := []byte{8 << 1, 0x01}

	t.Run("GetBatch", func(t *testing.T) {
		decoder := utils.NewRleDecoder(bytes.NewReader(input), 0)
		values := []uint64{9, 9, 9, 9, 9, 9, 9, 9}
		n, err := decoder.GetBatch(values)
		assert.NoError(t, err)
		assert.Equal(t, 8, n)
		assert.Equal(t, make([]uint64, 8), values)
	})

	t.Run("GetBatchWithDict", func(t *testing.T) {
		decoder := utils.NewTypedRleDecoder[uint64](bytes.NewReader(input), 0)
		values := []uint64{9, 9, 9, 9, 9, 9, 9, 9}
		n, err := decoder.GetBatchWithDict(identityDictionaryConverter{}, values)
		assert.NoError(t, err)
		assert.Equal(t, 8, n)
		assert.Equal(t, make([]uint64, 8), values)
	})
}

func TestMixedValues(t *testing.T) {
	const buflen = 1024
	buf := make([]byte, buflen)
	parity := true

	bw := utils.NewBitWriter(utils.NewWriterAtBuffer(buf))
	for i := 0; i < buflen; i++ {
		if i%2 == 0 {
			v := uint64(1)
			if !parity {
				v = 0
			}
			assert.Nil(t, bw.WriteValue(v, 1))
			parity = !parity
		} else {
			assert.Nil(t, bw.WriteValue(uint64(i), 10))
		}
	}
	bw.Flush(false)

	parity = true
	br := utils.NewBitReader(bytes.NewReader(buf))
	for i := 0; i < buflen; i++ {
		if i%2 == 0 {
			val, ok := br.GetValue(1)
			assert.True(t, ok)
			exp := uint64(1)
			if !parity {
				exp = 0
			}
			assert.Equal(t, exp, val)
			parity = !parity
		} else {
			val, ok := br.GetValue(10)
			assert.True(t, ok)
			assert.Equal(t, uint64(i), val)
		}
	}
}

func TestZigZag(t *testing.T) {
	testvals := []struct {
		val int64
		exp [10]byte
	}{
		{0, [...]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		{1, [...]byte{2, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		{1234, [...]byte{164, 19, 0, 0, 0, 0, 0, 0, 0, 0}},
		{-1, [...]byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0}},
		{-1234, [...]byte{163, 19, 0, 0, 0, 0, 0, 0, 0, 0}},
		{math.MaxInt32, [...]byte{254, 255, 255, 255, 15, 0, 0, 0, 0, 0}},
		{-math.MaxInt32, [...]byte{253, 255, 255, 255, 15, 0, 0, 0, 0, 0}},
		{math.MinInt32, [...]byte{255, 255, 255, 255, 15, 0, 0, 0, 0, 0}},
		{math.MaxInt64, [...]byte{254, 255, 255, 255, 255, 255, 255, 255, 255, 1}},
		{-math.MaxInt64, [...]byte{253, 255, 255, 255, 255, 255, 255, 255, 255, 1}},
		{math.MinInt64, [...]byte{255, 255, 255, 255, 255, 255, 255, 255, 255, 1}},
	}

	for _, v := range testvals {
		t.Run(strconv.Itoa(int(v.val)), func(t *testing.T) {
			var buf [binary.MaxVarintLen64]byte
			wrtr := utils.NewBitWriter(utils.NewWriterAtBuffer(buf[:]))
			assert.True(t, wrtr.WriteZigZagVlqInt(v.val))
			wrtr.Flush(false)

			assert.Equal(t, v.exp, buf)

			rdr := utils.NewBitReader(bytes.NewReader(buf[:]))
			val, ok := rdr.GetZigZagVlqInt()
			assert.True(t, ok)
			assert.EqualValues(t, v.val, val)
		})
	}
}

const buflen = 1024

type RLETestSuite struct {
	suite.Suite

	expectedBuf []byte
	values      []uint64
}

type RLERandomSuite struct {
	suite.Suite
}

func TestRLE(t *testing.T) {
	suite.Run(t, new(RLETestSuite))
}

func TestRleRandom(t *testing.T) {
	suite.Run(t, new(RLERandomSuite))
}

func TestRleBatchLevelsMatchesScalar(t *testing.T) {
	patterns := map[string][]int16{
		"all defined":      make([]int16, 257),
		"alternating":      make([]int16, 257),
		"long alternating": make([]int16, 63*8+17),
		"literal boundary": make([]int16, 63*8+17),
		"mixed runs":       {},
	}
	for i := range patterns["all defined"] {
		patterns["all defined"][i] = 3
		patterns["alternating"][i] = int16(i % 2)
	}
	for i := range patterns["long alternating"] {
		patterns["long alternating"][i] = int16(i % 2)
	}
	for i := range patterns["literal boundary"] {
		if i < 63*8-3 {
			patterns["literal boundary"][i] = int16(i % 2)
		} else {
			patterns["literal boundary"][i] = 3
		}
	}
	for runLength := 1; runLength <= 32; runLength++ {
		for range runLength {
			patterns["mixed runs"] = append(patterns["mixed runs"], int16(runLength%4))
		}
	}

	for name, levels := range patterns {
		t.Run(name, func(t *testing.T) {
			bufSize := utils.MaxRLEBufferSize(2, len(levels))
			scalarBuf := make([]byte, bufSize)
			scalar := utils.NewRleEncoder(utils.NewWriterAtBuffer(scalarBuf), 2)
			for _, level := range levels {
				if err := scalar.Put(uint64(level)); err != nil {
					t.Fatal(err)
				}
			}
			scalarLen := scalar.Flush()

			batchBuf := make([]byte, bufSize)
			batch := utils.NewRleEncoder(utils.NewWriterAtBuffer(batchBuf), 2)
			chunkSizes := []int{1, 7, 8, 9, 31}
			for offset, chunk := 0, 0; offset < len(levels); chunk++ {
				end := min(offset+chunkSizes[chunk%len(chunkSizes)], len(levels))
				n, err := batch.PutBatchLevels(levels[offset:end])
				if err != nil {
					t.Fatal(err)
				}
				assert.Equal(t, end-offset, n)
				offset = end
			}
			batchLen := batch.Flush()

			assert.Equal(t, scalarBuf[:scalarLen], batchBuf[:batchLen])
		})
	}
}

func (r *RLETestSuite) ValidateRle(vals []uint64, width int, expected []byte, explen int) {
	const buflen = 64 * 1024
	buf := make([]byte, buflen)

	r.Run("test encode", func() {
		r.LessOrEqual(explen, buflen)

		enc := utils.NewRleEncoder(utils.NewWriterAtBuffer(buf), width)
		for _, val := range vals {
			r.NoError(enc.Put(val))
		}
		encoded := enc.Flush()
		if explen != -1 {
			r.Equal(explen, encoded)
		}

		if expected != nil {
			r.Equal(expected, buf[:encoded])
		}
	})

	r.Run("decode read", func() {
		dec := utils.NewRleDecoder(bytes.NewReader(buf), width)
		for _, val := range vals {
			v, ok := dec.GetValue()
			r.True(ok)
			r.Equal(val, v)
		}
	})

	r.Run("decode batch read", func() {
		dec := utils.NewRleDecoder(bytes.NewReader(buf), width)
		check := make([]uint64, len(vals))
		n, err := dec.GetBatch(check)
		r.NoError(err)
		r.Equal(len(vals), n)
		r.Equal(vals, check)
	})
}

func (r *RLETestSuite) SetupTest() {
	r.expectedBuf = make([]byte, 0, buflen)
	r.values = make([]uint64, 100)
}

func (r *RLETestSuite) Test50Zeros50Ones() {
	for i := 0; i < 50; i++ {
		r.values[i] = 0
	}
	for i := 50; i < 100; i++ {
		r.values[i] = 1
	}

	r.expectedBuf = append(r.expectedBuf, []byte{50 << 1, 0, 50 << 1, 1}...)
	for width := 1; width <= 8; width++ {
		r.Run(fmt.Sprintf("bitwidth: %d", width), func() {
			r.ValidateRle(r.values, width, r.expectedBuf, 4)
		})
	}

	for width := 9; width <= 32; width++ {
		r.Run(fmt.Sprintf("bitwidth: %d", width), func() {
			r.ValidateRle(r.values, width, nil, int(2*(1+bitutil.BytesForBits(int64(width)))))
		})
	}
}

func (r *RLETestSuite) Test100ZerosOnesAlternating() {
	for idx := range r.values {
		r.values[idx] = uint64(idx % 2)
	}

	ngroups := bitutil.BytesForBits(100)
	r.expectedBuf = r.expectedBuf[:ngroups+1]
	r.expectedBuf[0] = byte(ngroups<<1) | 1
	for i := 1; i <= 100/8; i++ {
		r.expectedBuf[i] = 0xAA
	}
	r.expectedBuf[100/8+1] = 0x0A

	r.Run("width: 1", func() {
		r.ValidateRle(r.values, 1, r.expectedBuf, int(1+ngroups))
	})
	for width := 2; width < 32; width++ {
		r.Run(fmt.Sprintf("width: %d", width), func() {
			nvalues := bitutil.BytesForBits(100) * 8
			r.ValidateRle(r.values, width, nil, int(1+bitutil.BytesForBits(int64(width)*nvalues)))
		})
	}
}

func (r *RLETestSuite) Test16BitValues() {
	// confirm encoded values are little endian
	r.values = r.values[:28]
	for i := 0; i < 16; i++ {
		r.values[i] = 0x55aa
	}
	for i := 16; i < 28; i++ {
		r.values[i] = 0xaa55
	}

	r.expectedBuf = append(r.expectedBuf, []byte{
		16 << 1, 0xaa, 0x55, 12 << 1, 0x55, 0xaa,
	}...)

	r.ValidateRle(r.values, 16, r.expectedBuf, 6)
}

func (r *RLETestSuite) Test32BitValues() {
	// confirm encoded values are little endian
	r.values = r.values[:28]
	for i := 0; i < 16; i++ {
		r.values[i] = 0x555aaaa5
	}
	for i := 16; i < 28; i++ {
		r.values[i] = 0x5aaaa555
	}

	r.expectedBuf = append(r.expectedBuf, []byte{
		16 << 1, 0xa5, 0xaa, 0x5a, 0x55,
		12 << 1, 0x55, 0xa5, 0xaa, 0x5a,
	}...)

	r.ValidateRle(r.values, 32, r.expectedBuf, 10)
}

func (r *RLETestSuite) TestRleValues() {
	tests := []struct {
		name  string
		nvals int
		val   int
	}{
		{"1", 1, -1},
		{"1024", 1024, -1},
		{"1024 0", 1024, 0},
		{"1024 1", 1024, 1},
	}

	for width := 1; width <= 32; width++ {
		r.Run(fmt.Sprintf("width %d", width), func() {
			for _, tt := range tests {
				r.Run(tt.name, func() {

					var mod uint64 = 1
					if width != 64 {
						mod = uint64(1) << width
					}

					r.values = r.values[:0]

					for v := 0; v < tt.nvals; v++ {
						if tt.val != -1 {
							r.values = append(r.values, uint64(tt.val))
						} else {
							r.values = append(r.values, uint64(v)%mod)
						}
					}
					r.ValidateRle(r.values, width, nil, -1)
				})
			}
		})
	}
}

// Test that writes out a repeated group and then a literal group
// but flush before finishing
func (r *RLETestSuite) TestBitRleFlush() {
	vals := make([]uint64, 0, 16)
	for i := 0; i < 16; i++ {
		vals = append(vals, 1)
	}
	vals = append(vals, 0)
	r.ValidateRle(vals, 1, nil, -1)
	vals = append(vals, 1)
	r.ValidateRle(vals, 1, nil, -1)
	vals = append(vals, 1)
	r.ValidateRle(vals, 1, nil, -1)
	vals = append(vals, 1)
	r.ValidateRle(vals, 1, nil, -1)
}

func (r *RLETestSuite) TestRepeatedPattern() {
	r.values = r.values[:0]
	const minrun = 1
	const maxrun = 32

	for i := minrun; i <= maxrun; i++ {
		v := i % 2
		for j := 0; j < i; j++ {
			r.values = append(r.values, uint64(v))
		}
	}

	// and go back down again
	for i := maxrun; i >= minrun; i-- {
		v := i % 2
		for j := 0; j < i; j++ {
			r.values = append(r.values, uint64(v))
		}
	}

	r.ValidateRle(r.values, 1, nil, -1)
}

func TestBitWidthZeroRepeated(t *testing.T) {
	buf := make([]byte, 1)
	const nvals = 15
	buf[0] = nvals << 1 // repeated indicator byte
	dec := utils.NewRleDecoder(bytes.NewReader(buf), 0)
	for i := 0; i < nvals; i++ {
		val, ok := dec.GetValue()
		assert.True(t, ok)
		assert.Zero(t, val)
	}
	_, ok := dec.GetValue()
	assert.False(t, ok)
}

func TestBitWidthZeroLiteral(t *testing.T) {
	const ngroups = 4
	buf := []byte{4<<1 | 1}
	dec := utils.NewRleDecoder(bytes.NewReader(buf), 0)
	const nvals = ngroups * 8
	for i := 0; i < nvals; i++ {
		val, ok := dec.GetValue()
		assert.True(t, ok)
		assert.Zero(t, val)
	}
	_, ok := dec.GetValue()
	assert.False(t, ok)
}

func (r *RLERandomSuite) checkRoundTrip(vals []uint64, width int) bool {
	const buflen = 64 * 1024
	buf := make([]byte, buflen)
	var encoded int

	res := r.Run("encode values", func() {
		enc := utils.NewRleEncoder(utils.NewWriterAtBuffer(buf), width)
		for idx, val := range vals {
			r.Require().NoErrorf(enc.Put(val), "encoding idx: %d", idx)
		}
		encoded = enc.Flush()
	})

	res = res && r.Run("decode individual", func() {
		dec := utils.NewRleDecoder(bytes.NewReader(buf[:encoded]), width)
		for idx, val := range vals {
			out, ok := dec.GetValue()
			r.True(ok)
			r.Require().Equalf(out, val, "mismatch idx: %d", idx)
		}
	})

	res = res && r.Run("batch decode", func() {
		dec := utils.NewRleDecoder(bytes.NewReader(buf[:encoded]), width)
		read := make([]uint64, len(vals))
		n, err := dec.GetBatch(read)
		r.Require().NoError(err)
		r.Require().Equal(len(vals), n)
		r.Equal(vals, read)
	})

	return res
}

func (r *RLERandomSuite) checkRoundTripSpaced(vals arrow.Array, width int) {
	nvalues := vals.Len()
	bufsize := utils.MaxRLEBufferSize(width, nvalues)

	buffer := make([]byte, bufsize)
	encoder := utils.NewRleEncoder(utils.NewWriterAtBuffer(buffer), width)

	switch v := vals.(type) {
	case *array.Int32:
		for i := 0; i < v.Len(); i++ {
			if v.IsValid(i) {
				r.Require().NoError(encoder.Put(uint64(v.Value(i))))
			}
		}
	}

	encodedSize := encoder.Flush()

	// verify batch read
	decoder := utils.NewRleDecoder(bytes.NewReader(buffer[:encodedSize]), width)
	valuesRead := make([]uint64, nvalues)
	val, err := decoder.GetBatchSpaced(valuesRead, vals.NullN(), vals.NullBitmapBytes(), int64(vals.Data().Offset()))
	r.NoError(err)
	r.EqualValues(nvalues, val)

	switch v := vals.(type) {
	case *array.Int32:
		for i := 0; i < nvalues; i++ {
			if vals.IsValid(i) {
				r.EqualValues(v.Value(i), valuesRead[i])
			}
		}
	}
}

func (r *RLERandomSuite) TestRandomSequences() {
	const niters = 50
	const ngroups = 1000
	const maxgroup = 16

	values := make([]uint64, ngroups+maxgroup)
	seed1, seed2 := rand.Uint64(), rand.Uint64()<<32
	gen := rand.New(rand.NewPCG(seed1, seed2))

	for itr := 0; itr < niters; itr++ {
		parity := false
		values = values[:0]

		for i := 0; i < ngroups; i++ {
			groupsize := gen.IntN(19) + 1
			if groupsize > maxgroup {
				groupsize = 1
			}

			v := uint64(0)
			if parity {
				v = 1
			}
			for j := 0; j < groupsize; j++ {
				values = append(values, v)
			}
			parity = !parity
		}
		r.Require().Truef(r.checkRoundTrip(values, bits.Len(uint(len(values)))), "failing seed: %d,%d", seed1, seed2)
	}
}

type RandomArrayGenerator struct {
	seed     uint64
	extra    uint64
	src      rand.Source
	seedRand *rand.Rand
}

func NewRandomArrayGenerator(seed uint64) RandomArrayGenerator {
	src := rand.NewPCG(seed, 0)
	return RandomArrayGenerator{seed, 0, src, rand.New(src)}
}

func (r *RandomArrayGenerator) generateBitmap(buffer []byte, n int64, prob float64) int64 {
	count := int64(0)
	r.extra++

	dist := distuv.Bernoulli{P: prob, Src: rand.NewPCG(r.seed, r.extra)}
	for i := int(0); int64(i) < n; i++ {
		if dist.Rand() != float64(0.0) {
			bitutil.SetBit(buffer, i)
		} else {
			count++
		}
	}

	return count
}

func (r *RandomArrayGenerator) Int32(size int64, min, max int32, prob float64) arrow.Array {
	buffers := make([]*memory.Buffer, 2)
	nullCount := int64(0)

	buffers[0] = memory.NewResizableBuffer(memory.DefaultAllocator)
	buffers[0].Resize(int(bitutil.BytesForBits(size)))
	nullCount = r.generateBitmap(buffers[0].Bytes(), size, prob)

	buffers[1] = memory.NewResizableBuffer(memory.DefaultAllocator)
	buffers[1].Resize(int(size * int64(arrow.Int32SizeBytes)))

	r.extra++
	dist := rand.New(rand.NewPCG(r.seed, r.extra))
	out := arrow.Int32Traits.CastFromBytes(buffers[1].Bytes())
	for i := int64(0); i < size; i++ {
		out[i] = int32(dist.Int32N(max-min+1)) + min
	}

	return array.NewInt32Data(array.NewData(arrow.PrimitiveTypes.Int32, int(size), buffers, nil, int(nullCount), 0))
}

func (r *RLERandomSuite) TestGetBatchSpaced() {
	seed := uint64(1337)

	rng := NewRandomArrayGenerator(seed)

	tests := []struct {
		name     string
		max      int32
		size     int64
		nullProb float64
		bitWidth int
	}{
		{"all ones 0.01 nullprob width 1", 1, 100000, 0.01, 1},
		{"all ones 0.1 nullprob width 1", 1, 100000, 0.1, 1},
		{"all ones 0.5 nullprob width 1", 1, 100000, 0.5, 1},
		{"max 4 0.05 nullprob width 3", 4, 100000, 0.05, 3},
		{"max 100 0.05 nullprob width 7", 100, 100000, 0.05, 7},
	}

	for _, tt := range tests {
		r.Run(tt.name, func() {
			arr := rng.Int32(tt.size, 0, tt.max, tt.nullProb)
			r.checkRoundTripSpaced(arr, tt.bitWidth)
			r.checkRoundTripSpaced(array.NewSlice(arr, 1, int64(arr.Len())), tt.bitWidth)
		})
	}
}
