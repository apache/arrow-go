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
	"io"
	"math/bits"
	"sync"

	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/apache/arrow-go/v18/parquet/internal/zstdscope"
	"github.com/klauspost/compress/zstd"
)

// zstdCodec is the built-in zstd codec. state is nil for the registered codec,
// which uses the process-wide encoders and decoders.
type zstdCodec struct{ state *zstdState }

type zstdcloser struct{ *zstd.Decoder }

type scopedZstdCloser struct {
	*zstd.Decoder
	pool *sync.Pool
}

type zstdDecoders struct {
	initDec    sync.Once
	dec        *zstd.Decoder // shared DecodeAll decoder, created on first use
	initCapDec sync.Once
	capDec     *zstd.Decoder // shared capped DecodeAll decoder, created on first use
}

func (d *zstdDecoders) decodeAll(dst, src []byte) ([]byte, error) {
	// A frame may declare any content size, so bound the output by a non-nil
	// dst like the other codecs instead of growing to the declared size.
	if dst != nil {
		d.initCapDec.Do(func() { d.capDec, _ = zstd.NewReader(nil, zstd.WithDecodeAllCapLimit(true)) })
		return d.capDec.DecodeAll(src, dst[:0:len(dst)])
	}
	d.initDec.Do(func() { d.dec, _ = zstd.NewReader(nil) })
	return d.dec.DecodeAll(src, dst)
}

// zstdState holds the encoders and decoders of one file.Reader or file.Writer.
// State is per file so channels created inside a testing/synctest bubble do not
// escape into the process-wide pools (apache/arrow-go#1631).
type zstdState struct {
	zstdDecoders
	streams sync.Pool // streaming decoders, reset and reused
	enc     zstdEncoderPool
}

func newZstdState() *zstdState {
	return &zstdState{streams: sync.Pool{New: func() any { return newZstdStreamDecoder() }}}
}

type lazyZstdScope struct {
	once  sync.Once
	state *zstdState
}

func (s *lazyZstdScope) Bind(codec any) any {
	if _, ok := codec.(zstdCodec); ok {
		s.once.Do(func() { s.state = newZstdState() })
		return zstdCodec{s.state}
	}
	return codec
}

var globalDecoders zstdDecoders

const (
	zstdMinWindowLog        = 19 // 512 KiB window (1 MiB history)
	zstdMaxWindowLog        = 23 // 8 MiB window (16 MiB history), matching klauspost default
	zstdFastestMaxWindowLog = 22 // 4 MiB window, matching klauspost SpeedFastest default
	zstdWindowBuckets       = zstdMaxWindowLog - zstdMinWindowLog + 1
)

func zstdWindowLog(srcLen int, level zstd.EncoderLevel) uint8 {
	maxLog := uint8(zstdMaxWindowLog)
	if level == zstd.SpeedFastest {
		maxLog = zstdFastestMaxWindowLog
	}
	if srcLen <= 1<<zstdMinWindowLog {
		return zstdMinWindowLog
	}
	if srcLen >= 1<<maxLog {
		return maxLog
	}
	return uint8(bits.Len(uint(srcLen - 1)))
}

// zstdEncoderPool manages lock-free pools of zstd encoders keyed by compression level
// and window size to avoid expensive encoder initialization while scaling
// per-encoder history allocation with input size.
type zstdEncoderPool struct {
	pools [4][zstdWindowBuckets]sync.Pool
}

var globalEncoderPool zstdEncoderPool

func (p *zstdEncoderPool) pool(level zstd.EncoderLevel, windowLog uint8) *sync.Pool {
	var lIdx int
	switch level {
	case zstd.SpeedFastest:
		lIdx = 0
	case zstd.SpeedDefault:
		lIdx = 1
	case zstd.SpeedBetterCompression:
		lIdx = 2
	case zstd.SpeedBestCompression:
		lIdx = 3
	default:
		return nil
	}
	wIdx := int(windowLog) - zstdMinWindowLog
	if wIdx < 0 || wIdx >= len(p.pools[0]) {
		return nil
	}
	return &p.pools[lIdx][wIdx]
}

func newZstdEncoder(level zstd.EncoderLevel, windowLog uint8) *zstd.Encoder {
	// WithEncoderLevel must precede WithWindowSize so SpeedFastest
	// retains its default 64 KiB blockSize before customWindow is set.
	enc, _ := zstd.NewWriter(nil,
		zstd.WithZeroFrames(true),
		zstd.WithEncoderLevel(level),
		zstd.WithWindowSize(1<<windowLog),
		zstd.WithEncoderConcurrency(1),
		zstd.WithAllLitEntropyCompression(true),
	)
	return enc
}

func (p *zstdEncoderPool) get(level zstd.EncoderLevel, windowLog uint8) (*sync.Pool, *zstd.Encoder) {
	pool := p.pool(level, windowLog)
	if pool != nil {
		if enc, ok := pool.Get().(*zstd.Encoder); ok {
			return pool, enc
		}
	}
	return pool, newZstdEncoder(level, windowLog)
}

func (z zstdCodec) Decode(dst, src []byte) []byte {
	dst, err := z.DecodeWithError(dst, src)
	if err != nil {
		panic(err)
	}
	return dst
}

func (z zstdCodec) DecodeWithError(dst, src []byte) ([]byte, error) {
	decoders := &globalDecoders
	if z.state != nil {
		decoders = &z.state.zstdDecoders
	}
	return decoders.decodeAll(dst, src)
}

func newZstdStreamDecoder() *zstd.Decoder {
	dec, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	return dec
}

var globalDecoderPool = sync.Pool{
	New: func() interface{} { return newZstdStreamDecoder() },
}

func (z *zstdcloser) Close() error {
	if z.Decoder != nil {
		_ = z.Reset(nil)
		globalDecoderPool.Put(z.Decoder)
		z.Decoder = nil
	}
	return nil
}

func (z *scopedZstdCloser) Close() error {
	if z.Decoder == nil {
		return nil
	}
	// Reset releases the source reader before the decoder is pooled again.
	_ = z.Reset(nil)
	z.pool.Put(z.Decoder)
	z.Decoder = nil
	return nil
}

func (z zstdCodec) NewReader(r io.Reader) io.ReadCloser {
	pool := &globalDecoderPool
	if z.state != nil {
		pool = &z.state.streams
	}
	dec := pool.Get().(*zstd.Decoder)
	_ = dec.Reset(r)
	if z.state == nil {
		return &zstdcloser{dec}
	}
	return &scopedZstdCloser{dec, pool}
}

func (zstdCodec) NewWriter(w io.Writer) io.WriteCloser {
	ret, _ := zstd.NewWriter(w)
	return ret
}

func (zstdCodec) NewWriterLevel(w io.Writer, level int) (io.WriteCloser, error) {
	var compressLevel zstd.EncoderLevel
	if level == DefaultCompressionLevel {
		compressLevel = zstd.SpeedDefault
	} else {
		compressLevel = zstd.EncoderLevelFromZstd(level)
	}
	return zstd.NewWriter(w, zstd.WithEncoderLevel(compressLevel))
}

func (z zstdCodec) Encode(dst, src []byte) []byte {
	return z.EncodeLevel(dst, src, DefaultCompressionLevel)
}

func (z zstdCodec) EncodeLevel(dst, src []byte, level int) []byte {
	compressLevel := zstd.EncoderLevelFromZstd(level)
	if level == DefaultCompressionLevel {
		compressLevel = zstd.SpeedDefault
	}

	windowLog := zstdWindowLog(len(src), compressLevel)
	encoderPool := &globalEncoderPool
	if z.state != nil {
		encoderPool = &z.state.enc
	}
	bucket, enc := encoderPool.get(compressLevel, windowLog)
	if bucket != nil {
		defer bucket.Put(enc)
	} else {
		defer enc.Close()
	}

	return enc.EncodeAll(src, dst[:0])
}

// from zstd.h, ZSTD_COMPRESSBOUND
func (zstdCodec) CompressBound(len int64) int64 {
	debug.Assert(len > 0, "len for zstd CompressBound should be > 0")
	extra := ((128 << 10) - len) >> 11
	if len >= (128 << 10) {
		extra = 0
	}
	return len + (len >> 8) + extra
}

func init() {
	RegisterCodec(Codecs.Zstd, zstdCodec{})
	zstdscope.New = func() *zstdscope.Scope { return &zstdscope.Scope{Binder: &lazyZstdScope{}} }
}
