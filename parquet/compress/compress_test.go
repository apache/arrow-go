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

package compress_test

import (
	"bytes"
	"errors"
	"io"
	"math/rand"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"
	internalcompress "github.com/apache/arrow-go/v18/parquet/internal/compress"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
)

type panickingCodec struct{ compress.Codec }

func (panickingCodec) Decode([]byte, []byte) []byte { panic(errors.New("invalid block")) }

type closeTrackingBuffer struct {
	bytes.Buffer
	closed bool
}

func (b *closeTrackingBuffer) Close() error {
	b.closed = true
	return nil
}

const (
	RandomDataSize       = 3 * 1024 * 1024
	CompressibleDataSize = 8 * 1024 * 1024
)

func makeRandomData(size int) []byte {
	ret := make([]byte, size)
	r := rand.New(rand.NewSource(1234))
	r.Read(ret)
	return ret
}

func makeCompressibleData(size int) []byte {
	const base = "Apache Arrow is a cross-language development platform for in-memory data"

	data := make([]byte, size)
	n := copy(data, base)
	for i := n; i < len(data); i *= 2 {
		copy(data[i:], data[:i])
	}
	return data
}

func TestErrorForUnimplemented(t *testing.T) {
	_, err := compress.GetCodec(compress.Codecs.Lzo)
	assert.Error(t, err)

	_, err = compress.GetCodec(compress.Codecs.Lz4)
	assert.Error(t, err)
}

func TestDecodeReturnsMalformedInputErrors(t *testing.T) {
	for _, compression := range []compress.Compression{
		compress.Codecs.Snappy,
		compress.Codecs.Gzip,
		compress.Codecs.Brotli,
		compress.Codecs.Zstd,
		compress.Codecs.Lz4Raw,
	} {
		t.Run(compression.String(), func(t *testing.T) {
			codec, err := compress.GetCodec(compression)
			assert.NoError(t, err)

			_, err = compress.Decode(codec, make([]byte, 32), []byte("not compressed data"))
			assert.Error(t, err)
		})
	}
}

func TestDecodeRecoversLegacyCodecPanic(t *testing.T) {
	_, err := compress.Decode(panickingCodec{}, nil, nil)
	assert.EqualError(t, err, "invalid block")
}

func TestInternalCodecHooks(t *testing.T) {
	uncomp, err := compress.GetCodec(compress.Codecs.Uncompressed)
	assert.NoError(t, err)
	assert.True(t, internalcompress.IsNoCodec(uncomp))
	assert.True(t, internalcompress.PreservesDecodeSrc(uncomp))
	assert.False(t, internalcompress.IsNoCodec(nil))
	assert.False(t, internalcompress.PreservesDecodeSrc(nil))
	assert.False(t, internalcompress.IsNoCodec(panickingCodec{Codec: uncomp}))
	assert.False(t, internalcompress.PreservesDecodeSrc(panickingCodec{Codec: uncomp}))

	for _, c := range []compress.Compression{
		compress.Codecs.Snappy,
		compress.Codecs.Gzip,
		compress.Codecs.Brotli,
		compress.Codecs.Zstd,
		compress.Codecs.Lz4Raw,
	} {
		codec, err := compress.GetCodec(c)
		assert.NoError(t, err)
		assert.False(t, internalcompress.IsNoCodec(codec), c.String())
		assert.True(t, internalcompress.PreservesDecodeSrc(codec), c.String())
	}
}

func TestCompressDataOneShot(t *testing.T) {
	tests := []struct {
		c compress.Compression
	}{
		{compress.Codecs.Uncompressed},
		{compress.Codecs.Snappy},
		{compress.Codecs.Gzip},
		{compress.Codecs.Brotli},
		{compress.Codecs.Zstd},
		{compress.Codecs.Lz4Raw},
		// {compress.Codecs.Lzo},
	}

	for _, tt := range tests {
		t.Run(tt.c.String(), func(t *testing.T) {
			codec, err := compress.GetCodec(tt.c)
			assert.NoError(t, err)
			data := makeCompressibleData(CompressibleDataSize)

			buf := make([]byte, codec.CompressBound(int64(len(data))))
			compressed := codec.Encode(buf, data)
			assert.Same(t, &buf[0], &compressed[0])

			out := make([]byte, len(data))
			uncompressed := codec.Decode(out, compressed)
			assert.Same(t, &out[0], &uncompressed[0])

			assert.Exactly(t, data, uncompressed)
		})
	}
}

func TestLZ4RawCodecAllocatesDestination(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Lz4Raw)
	assert.NoError(t, err)
	src := bytes.Repeat([]byte("arrow"), 100)

	for _, dst := range [][]byte{nil, make([]byte, 1)} {
		compressed := codec.Encode(dst, src)
		uncompressed := codec.Decode(make([]byte, len(src)), compressed)
		assert.Equal(t, src, uncompressed)
		if len(dst) > 0 {
			assert.NotSame(t, &dst[0], &compressed[0])
		}
	}
}

func TestUncompressedCodecAllocatesDestination(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Uncompressed)
	assert.NoError(t, err)
	src := []byte("arrow")

	assert.Equal(t, src, codec.Encode(nil, src))
	assert.Equal(t, src, codec.Encode(make([]byte, 1), src))
	assert.Equal(t, src, codec.EncodeLevel(nil, src, 0))
	assert.Equal(t, src, codec.EncodeLevel(make([]byte, 1), src, 0))
	assert.Equal(t, src, codec.Decode(nil, src))
	assert.Equal(t, src, codec.Decode(make([]byte, 1), src))
}

func TestGzipCompressBound(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Gzip)
	assert.NoError(t, err)

	payloads := []struct {
		name string
		data []byte
	}{
		{"empty", nil},
		{"one byte", []byte{0xab}},
		{"small", []byte("gzip")},
		{"incompressible", makeRandomData(128)},
	}

	levels := []struct {
		name  string
		level int
	}{
		{"default", gzip.DefaultCompression},
		{"no compression", gzip.NoCompression},
		{"best speed", gzip.BestSpeed},
		{"best compression", gzip.BestCompression},
		{"huffman only", gzip.HuffmanOnly},
		{"stateless", gzip.StatelessCompression},
	}

	for _, payload := range payloads {
		t.Run(payload.name, func(t *testing.T) {
			bound := codec.CompressBound(int64(len(payload.data)))
			for _, level := range levels {
				t.Run(level.name, func(t *testing.T) {
					compressed := codec.EncodeLevel(make([]byte, 0, bound), payload.data, level.level)
					assert.LessOrEqual(t, int64(len(compressed)), bound)

					uncompressed := codec.Decode(nil, compressed)
					assert.Equal(t, payload.data, append([]byte(nil), uncompressed...))
				})
			}
		})
	}
}

func TestGzipEncodeLevelConcurrent(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Gzip)
	assert.NoError(t, err)

	src := makeCompressibleData(4 * 1024)
	levels := []int{
		gzip.DefaultCompression,
		gzip.NoCompression,
		gzip.BestSpeed,
		gzip.BestCompression,
		gzip.StatelessCompression,
	}

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(i int) {
			defer wg.Done()
			for j := 0; j < len(levels); j++ {
				level := levels[(i+j)%len(levels)]
				compressed := codec.EncodeLevel(nil, src, level)
				decoded, err := compress.Decode(codec, nil, compressed)
				if err != nil {
					t.Errorf("level %d: decode failed: %v", level, err)
					return
				}
				if !bytes.Equal(src, decoded) {
					t.Errorf("level %d: decoded data differs", level)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestBrotliCompressBound(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Brotli)
	assert.NoError(t, err)

	tests := []struct {
		name string
		len  int64
		want int64
	}{
		{"empty", 0, 2},
		{"small", 1, 7},
		{"before 16k boundary", 16*1024 - 1, 16*1024 + 5},
		{"at 16k boundary", 16 * 1024, 16*1024 + 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, codec.CompressBound(tt.len))
		})
	}
}

func TestBrotliDecodeDestinationSize(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Brotli)
	assert.NoError(t, err)
	// This stream is 32769 bytes, so the decoder's second 32 KiB read holds only the final empty metablock.
	data := makeRandomData(32765)
	compressed := codec.Encode(nil, data)

	out, err := compress.Decode(codec, make([]byte, len(data)), compressed)
	assert.NoError(t, err)
	assert.Equal(t, data, out)

	_, err = compress.Decode(codec, make([]byte, len(data)-1), compressed)
	assert.ErrorContains(t, err, "exceeds destination size")
}

func TestBrotliEncodeLevelReuse(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Brotli)
	assert.NoError(t, err)

	tests := []struct {
		name string
		src  []byte
	}{
		{name: "empty", src: nil},
		{name: "one byte", src: []byte{0xab}},
		{name: "compressible", src: makeCompressibleData(4 * 1024)},
		{name: "random", src: makeRandomData(4 * 1024)},
	}
	levels := []int{0, compress.DefaultCompressionLevel, 5, 11, -2, 12}

	for _, tt := range tests {
		dst := make([]byte, 0, int(codec.CompressBound(int64(len(tt.src)))))
		for _, level := range levels {
			compressed := codec.EncodeLevel(dst, tt.src, level)
			decoded, err := compress.Decode(codec, nil, compressed)
			if !assert.NoError(t, err, "%s, level %d", tt.name, level) {
				continue
			}
			assert.True(t, bytes.Equal(tt.src, decoded), "%s, level %d", tt.name, level)
			dst = compressed[:0]
		}
	}
}

func TestBrotliEncodeLevelConcurrent(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Brotli)
	assert.NoError(t, err)

	src := makeCompressibleData(4 * 1024)
	levels := []int{0, compress.DefaultCompressionLevel, 9, 11}

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(i int) {
			defer wg.Done()
			for j := 0; j < len(levels); j++ {
				level := levels[(i+j)%len(levels)]
				compressed := codec.EncodeLevel(nil, src, level)
				decoded, err := compress.Decode(codec, nil, compressed)
				if err != nil {
					t.Errorf("level %d: decode failed: %v", level, err)
					return
				}
				if !bytes.Equal(src, decoded) {
					t.Errorf("level %d: decoded data differs", level)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestCompressReaderWriter(t *testing.T) {
	tests := []struct {
		c compress.Compression
	}{
		{compress.Codecs.Uncompressed},
		{compress.Codecs.Snappy},
		{compress.Codecs.Gzip},
		{compress.Codecs.Brotli},
		{compress.Codecs.Zstd},
		// {compress.Codecs.Lzo},
		// {compress.Codecs.Lz4},
	}

	for _, tt := range tests {
		t.Run(tt.c.String(), func(t *testing.T) {
			var buf bytes.Buffer
			codec, err := compress.GetCodec(tt.c)
			assert.NoError(t, err)
			streamingCodec, ok := codec.(compress.StreamingCodec)
			assert.True(t, ok)
			data := makeRandomData(RandomDataSize)

			wr := streamingCodec.NewWriter(&buf)

			const chunkSize = 1111
			input := data
			for len(input) > 0 {
				var (
					n   int
					err error
				)
				if len(input) > chunkSize {
					n, err = wr.Write(input[:chunkSize])
				} else {
					n, err = wr.Write(input)
				}

				assert.NoError(t, err)
				input = input[n:]
			}
			wr.Close()

			rdr := streamingCodec.NewReader(&buf)
			out, err := io.ReadAll(rdr)
			assert.NoError(t, err)
			assert.Exactly(t, data, out)
		})
	}
}

func TestUncompressedStreamCloseDoesNotCloseUnderlyingStream(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Uncompressed)
	assert.NoError(t, err)
	streamingCodec := codec.(compress.StreamingCodec)

	source := &closeTrackingBuffer{}
	assert.NoError(t, streamingCodec.NewReader(source).Close())
	assert.False(t, source.closed)

	sink := &closeTrackingBuffer{}
	assert.NoError(t, streamingCodec.NewWriter(sink).Close())
	assert.False(t, sink.closed)
}

var marshalTests = []struct {
	text  string
	codec compress.Compression
}{
	{"UNCOMPRESSED", compress.Codecs.Uncompressed},
	{"SNAPPY", compress.Codecs.Snappy},
	{"GZIP", compress.Codecs.Gzip},
	{"LZO", compress.Codecs.Lzo},
	{"BROTLI", compress.Codecs.Brotli},
	{"LZ4", compress.Codecs.Lz4},
	{"ZSTD", compress.Codecs.Zstd},
	{"LZ4_RAW", compress.Codecs.Lz4Raw},
}

func TestMarshalText(t *testing.T) {
	for _, tt := range marshalTests {
		t.Run(tt.text, func(t *testing.T) {
			data, err := tt.codec.MarshalText()
			assert.NoError(t, err)
			assert.Equal(t, tt.text, string(data))
		})
	}
}

func TestUnmarshalText(t *testing.T) {
	for _, tt := range marshalTests {
		t.Run(tt.text, func(t *testing.T) {
			var compression compress.Compression
			err := compression.UnmarshalText([]byte(tt.text))
			assert.NoError(t, err)
			assert.Equal(t, tt.codec, compression)
		})
	}
}

func TestUnmarshalTextError(t *testing.T) {
	var compression compress.Compression
	err := compression.UnmarshalText([]byte("NO SUCH CODEC"))
	assert.EqualError(t, err, "not a valid CompressionCodec string")
}

// BenchmarkZstdPooledEncodeAll compares zstd EncodeAll throughput and allocation
// overhead for pooled encoders created with the default concurrency (GOMAXPROCS
// inner block encoders) vs concurrency=1 (single inner block encoder).
//
// Each inner block encoder carries a ~1 MiB history buffer allocated on first
// use (ensureHist). With the default, a pooled encoder pre-allocates GOMAXPROCS
// of these buffers even though EncodeAll only ever uses one at a time. Setting
// concurrency=1 eliminates the wasted allocations.
//
// The benchmark uses semi-random data (seeded random blocks mixed with repeated
// patterns) to exercise the encoder's history window realistically — matching
// typical parquet page payloads that contain a mix of unique and repeated values.
func BenchmarkZstdPooledEncodeAll(b *testing.B) {
	// 256 KiB of semi-random data — typical parquet page size.
	// Mix random and repeated segments so the encoder exercises its full
	// match-finding and history-window code paths.
	data := make([]byte, 256*1024)
	r := rand.New(rand.NewSource(42))
	r.Read(data)
	// Overwrite ~25% with repeated pattern to give the encoder something to match.
	pattern := []byte("parquet-page-data-pattern-0123456789abcdef")
	for i := 0; i < len(data)/4; i += len(pattern) {
		copy(data[i:], pattern)
	}

	for _, tc := range []struct {
		name        string
		concurrency int
	}{
		{"Default", 0},      // GOMAXPROCS inner encoders
		{"Concurrency1", 1}, // single inner encoder
	} {
		b.Run(tc.name, func(b *testing.B) {
			pool := &sync.Pool{
				New: func() interface{} {
					opts := []zstd.EOption{
						zstd.WithZeroFrames(true),
						zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(3)),
					}
					if tc.concurrency > 0 {
						opts = append(opts, zstd.WithEncoderConcurrency(tc.concurrency))
					}
					enc, _ := zstd.NewWriter(nil, opts...)
					return enc
				},
			}
			codec, err := compress.GetCodec(compress.Codecs.Zstd)
			if err != nil {
				b.Fatal(err)
			}
			dst := make([]byte, codec.CompressBound(int64(len(data))))

			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				enc := pool.Get().(*zstd.Encoder)
				enc.EncodeAll(data, dst[:0])
				enc.Reset(nil)
				pool.Put(enc)
			}
		})
	}
}
