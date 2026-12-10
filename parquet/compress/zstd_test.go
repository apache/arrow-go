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

package compress

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/internal/zstdscope"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func makeZstdPatternData(pattern string, size int) []byte {
	if size == 0 {
		return nil
	}
	data := make([]byte, size)
	switch pattern {
	case "compressible":
		const base = "Apache Arrow is a cross-language development platform for in-memory data"
		n := copy(data, base)
		for i := n; i < len(data); i *= 2 {
			copy(data[i:], data[:i])
		}
	case "mixed":
		r := rand.New(rand.NewSource(42))
		r.Read(data)
		const rep = "parquet-page-data-pattern-0123456789abcdef"
		const stride = 4 << 10
		const repLen = 1 << 10
		for off := 0; off < len(data); off += stride {
			end := min(off+repLen, len(data))
			for i := off; i < end; i += len(rep) {
				copy(data[i:end], rep)
			}
		}
	case "random":
		r := rand.New(rand.NewSource(1234))
		r.Read(data)
	case "long-distance":
		r := rand.New(rand.NewSource(99))
		r.Read(data)
		const markerLen = 4 << 10
		if size >= 2*markerLen {
			marker := make([]byte, markerLen)
			rm := rand.New(rand.NewSource(777))
			rm.Read(marker)
			copy(data[:markerLen], marker)
			copy(data[size-markerLen:], marker)
		}
	default:
		panic("unknown pattern: " + pattern)
	}
	return data
}

func TestZstdWindowLog(t *testing.T) {
	tests := []struct {
		srcLen      int
		wantDefault uint8
		wantFastest uint8
	}{
		{0, 19, 19},
		{1, 19, 19},
		{1 << 19, 19, 19},
		{(1 << 19) + 1, 20, 20},
		{1 << 20, 20, 20},
		{(1 << 20) + 1, 21, 21},
		{1 << 21, 21, 21},
		{(1 << 21) + 1, 22, 22},
		{1 << 22, 22, 22},
		{(1 << 22) + 1, 23, 22},
		{1 << 23, 23, 22},
		{(1 << 23) + 1, 23, 22},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.wantFastest, zstdWindowLog(tt.srcLen, zstd.SpeedFastest), "SpeedFastest len=%d", tt.srcLen)
		assert.Equal(t, tt.wantDefault, zstdWindowLog(tt.srcLen, zstd.SpeedDefault), "SpeedDefault len=%d", tt.srcLen)
		assert.Equal(t, tt.wantDefault, zstdWindowLog(tt.srcLen, zstd.SpeedBetterCompression), "SpeedBetterCompression len=%d", tt.srcLen)
		assert.Equal(t, tt.wantDefault, zstdWindowLog(tt.srcLen, zstd.SpeedBestCompression), "SpeedBestCompression len=%d", tt.srcLen)
	}
}

func TestZstdAdaptiveWindowGolden(t *testing.T) {
	codec, err := GetCodec(Codecs.Zstd)
	require.NoError(t, err)

	fullSizes := []int{
		0,
		1,
		64 << 10,
		200 << 10,
		512 << 10,
		(512 << 10) + 1,
		1 << 20,
		(1 << 20) + 1,
		3 << 20,
		(4 << 20) + 1,
		9 << 20,
	}
	betterSizes := []int{
		0,
		1,
		512 << 10,
		(512 << 10) + 1,
		(1 << 20) + 1,
	}
	bestSizes := []int{
		0,
		1,
		512 << 10,
		(512 << 10) + 1,
	}

	levels := []struct {
		name      string
		intLevel  int
		zstdLevel zstd.EncoderLevel
		sizes     []int
	}{
		{"DefaultCompressionLevel", DefaultCompressionLevel, zstd.SpeedDefault, fullSizes},
		{"SpeedFastest", 1, zstd.SpeedFastest, fullSizes},
		{"SpeedBetterCompression", 7, zstd.SpeedBetterCompression, betterSizes},
		{"SpeedBestCompression", 11, zstd.SpeedBestCompression, bestSizes},
	}

	patterns := []string{"compressible", "mixed", "random", "long-distance"}
	sharedBufs := map[string][]byte{
		"compressible": makeZstdPatternData("compressible", 9<<20),
		"mixed":        makeZstdPatternData("mixed", 9<<20),
		"random":       makeZstdPatternData("random", 9<<20),
	}

	sliceFor := func(pattern string, sz int) []byte {
		if sz == 0 {
			return nil
		}
		if pattern == "long-distance" {
			return makeZstdPatternData("long-distance", sz)
		}
		return sharedBufs[pattern][:sz]
	}

	for _, lvl := range levels {
		refEnc, err := zstd.NewWriter(nil,
			zstd.WithZeroFrames(true),
			zstd.WithEncoderLevel(lvl.zstdLevel),
			zstd.WithEncoderConcurrency(1),
			zstd.WithAllLitEntropyCompression(true),
		)
		require.NoError(t, err)

		for _, pattern := range patterns {
			sizes := lvl.sizes
			if pattern == "long-distance" {
				switch lvl.zstdLevel {
				case zstd.SpeedBetterCompression:
					sizes = append(sizes, (4<<20)+1)
				case zstd.SpeedBestCompression:
					sizes = append(sizes, (1<<20)+1)
				}
			}

			for _, sz := range sizes {
				src := sliceFor(pattern, sz)
				want := refEnc.EncodeAll(src, nil)
				got := codec.EncodeLevel(nil, src, lvl.intLevel)

				decoded, err := Decode(codec, nil, got)
				require.NoError(t, err, "pattern=%s level=%s size=%d", pattern, lvl.name, sz)
				require.True(t, bytes.Equal(src, decoded), "round-trip mismatch pattern=%s level=%s size=%d", pattern, lvl.name, sz)

				assert.Equal(t, want, got, "byte-identity mismatch pattern=%s level=%s size=%d (wantLen=%d gotLen=%d)",
					pattern, lvl.name, sz, len(want), len(got))

				if lvl.intLevel == DefaultCompressionLevel {
					gotDefault := codec.Encode(nil, src)
					assert.Equal(t, want, gotDefault, "Encode byte-identity mismatch pattern=%s size=%d", pattern, sz)
				}
			}
		}
		_ = refEnc.Close()
	}

	// Verify pooled encoder reuse without Reset(nil) leaks no state between distinct inputs.
	var encPool zstdEncoderPool
	srcA := makeZstdPatternData("compressible", 256<<10)
	srcB := makeZstdPatternData("long-distance", 128<<10)

	refEnc, err := zstd.NewWriter(nil,
		zstd.WithZeroFrames(true),
		zstd.WithEncoderLevel(zstd.SpeedDefault),
		zstd.WithEncoderConcurrency(1),
		zstd.WithAllLitEntropyCompression(true),
	)
	require.NoError(t, err)
	defer refEnc.Close()

	wlog := zstdWindowLog(len(srcA), zstd.SpeedDefault)
	p, enc := encPool.get(zstd.SpeedDefault, wlog)
	gotA := enc.EncodeAll(srcA, nil)
	gotB := enc.EncodeAll(srcB, nil)
	p.Put(enc)

	assert.Equal(t, refEnc.EncodeAll(srcA, nil), gotA)
	assert.Equal(t, refEnc.EncodeAll(srcB, nil), gotB)
}

func TestZstdColdPoolMemoryBound(t *testing.T) {
	src := makeZstdPatternData("mixed", 1<<20)
	codec, err := GetCodec(Codecs.Zstd)
	require.NoError(t, err)
	dst := make([]byte, codec.CompressBound(int64(len(src))))

	var encPool zstdEncoderPool
	windowLog := zstdWindowLog(len(src), zstd.SpeedDefault)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	p, enc := encPool.get(zstd.SpeedDefault, windowLog)
	_ = enc.EncodeAll(src, dst[:0])
	p.Put(enc)

	runtime.ReadMemStats(&after)
	allocBytes := after.TotalAlloc - before.TotalAlloc
	t.Logf("1 MiB cold-pool EncodeAll allocated %d bytes (%.2f MiB)", allocBytes, float64(allocBytes)/(1<<20))
	assert.LessOrEqual(t, allocBytes, uint64(6<<20), "cold-pool 1 MiB encode should allocate <= 6 MiB, not 16 MiB+")

	warmAllocs := testing.AllocsPerRun(100, func() {
		_ = enc.EncodeAll(src, dst[:0])
	})
	assert.Zero(t, warmAllocs, "warm EncodeAll should not allocate")
}

func TestZstdEncodeLevelConcurrent(t *testing.T) {
	codec, err := GetCodec(Codecs.Zstd)
	require.NoError(t, err)

	sizes := []int{0, 64 << 10, 512 << 10, (512 << 10) + 1, 1 << 20}
	inputs := make([][]byte, len(sizes))
	for i, sz := range sizes {
		inputs[i] = makeZstdPatternData("mixed", sz)
	}
	levels := []int{DefaultCompressionLevel, 1, 3, 7}

	const (
		workers    = 8
		iterations = 10
	)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(id int) {
			defer wg.Done()
			for j := range iterations {
				src := inputs[(id+j)%len(inputs)]
				lvl := levels[(id+j)%len(levels)]
				compressed := codec.EncodeLevel(nil, src, lvl)
				decoded, err := Decode(codec, nil, compressed)
				if err != nil {
					t.Errorf("worker %d level %d size %d: decode failed: %v", id, lvl, len(src), err)
					return
				}
				if !bytes.Equal(src, decoded) {
					t.Errorf("worker %d level %d size %d: decoded data differs", id, lvl, len(src))
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func BenchmarkZstdEncodeLevel(b *testing.B) {
	codec, err := GetCodec(Codecs.Zstd)
	require.NoError(b, err)

	for _, sz := range []int{256 << 10, 1 << 20, 4 << 20} {
		src := makeZstdPatternData("mixed", sz)
		dst := make([]byte, codec.CompressBound(int64(len(src))))

		b.Run(fmt.Sprintf("Warm/%dKiB", sz>>10), func(b *testing.B) {
			out := codec.EncodeLevel(dst[:0], src, 3)
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			b.ReportMetric(float64(len(out)), "out_bytes")
			b.ResetTimer()
			for b.Loop() {
				_ = codec.EncodeLevel(dst[:0], src, 3)
			}
		})

		b.Run(fmt.Sprintf("Cold/%dKiB", sz>>10), func(b *testing.B) {
			b.SetBytes(int64(len(src)))
			b.ReportAllocs()
			var outLen int
			b.ResetTimer()
			for b.Loop() {
				var encPool zstdEncoderPool
				windowLog := zstdWindowLog(len(src), zstd.SpeedDefault)
				p, enc := encPool.get(zstd.SpeedDefault, windowLog)
				out := enc.EncodeAll(src, dst[:0])
				outLen = len(out)
				p.Put(enc)
			}
			b.ReportMetric(float64(outLen), "out_bytes")
		})
	}
}

func TestZstdScope(t *testing.T) {
	registered, err := GetCodec(Codecs.Zstd)
	require.NoError(t, err)
	scope := zstdscope.New()

	other, err := GetCodec(Codecs.Snappy)
	require.NoError(t, err)
	assert.Equal(t, other, scope.Bind(other), "only the built-in zstd codec is bound")

	codec := scope.Bind(registered).(Codec)
	src := makeZstdPatternData("compressible", 64<<10)
	compressed := codec.Encode(nil, src)
	assert.Equal(t, registered.Encode(nil, src), compressed)
	got, err := Decode(codec, make([]byte, len(src)), compressed)
	require.NoError(t, err)
	assert.Equal(t, src, got)

	open := codec.(StreamingCodec).NewReader(bytes.NewReader(compressed))
	_, err = open.Read(make([]byte, 1))
	require.NoError(t, err)
	scope.Close()
	_, err = open.Read(make([]byte, 1))
	assert.ErrorIs(t, err, zstd.ErrDecoderClosed)
	require.NoError(t, open.Close())

	_, err = Decode(codec, make([]byte, len(src)), compressed)
	assert.ErrorIs(t, err, zstd.ErrDecoderClosed)
	closed := codec.(StreamingCodec).NewReader(bytes.NewReader(compressed))
	_, err = io.ReadAll(closed)
	assert.ErrorIs(t, err, zstd.ErrDecoderClosed)
	require.NoError(t, closed.Close())
	scope.Close()
}

func TestZstdBlockedStreamDoesNotStallOtherColumns(t *testing.T) {
	var scope zstdState
	defer scope.Close()
	codec := zstdCodec{state: &scope}
	compressed := codec.Encode(nil, []byte("parquet column"))
	r, w := io.Pipe()
	defer r.Close()
	slow := scope.newStream(r)
	slowDone := make(chan struct{})
	go func() {
		defer close(slowDone)
		defer slow.Close()
		_, _ = slow.Read(make([]byte, 1))
	}()
	defer func() {
		_ = w.Close()
		<-slowDone
	}()
	// The decoder is reading the frame header and cannot finish it yet.
	_, err := w.Write(compressed[:1])
	require.NoError(t, err)

	otherDone := make(chan error, 1)
	go func() {
		other := scope.newStream(bytes.NewReader(compressed))
		_, err := scope.decodeAll(compressed, nil)
		_ = other.Close()
		otherDone <- err
	}()
	select {
	case err := <-otherDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		_ = w.Close()
		<-otherDone
		t.Fatal("blocked stream stalled another column")
	}
}
