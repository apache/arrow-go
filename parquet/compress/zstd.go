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
	"sync/atomic"

	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/apache/arrow-go/v18/parquet/internal/zstdscope"
	"github.com/klauspost/compress/zstd"
)

// zstdCodec is the built-in zstd codec. state is nil for the registered codec,
// which uses the process-wide encoders and decoders.
type zstdCodec struct{ state *zstdState }

type zstdcloser struct {
	*zstd.Decoder
}

type zstdStream struct {
	state *zstdState
	dec   *zstd.Decoder
}

type zstdEncoderKey struct {
	level     zstd.EncoderLevel
	windowLog uint8
}

// zstdState holds the encoders and decoders of one file.Reader or file.Writer.
type zstdState struct {
	closed atomic.Bool

	// DecodeAll can run concurrently, but Close must wait for it to return.
	decMu   sync.RWMutex
	initDec sync.Once
	dec     *zstd.Decoder

	poolMu   sync.Mutex
	idle     []*zstd.Decoder
	encoders map[zstdEncoderKey][]*zstd.Encoder
}

func (s *zstdState) Bind(codec any) any {
	if _, ok := codec.(zstdCodec); ok {
		return zstdCodec{s}
	}
	return codec
}

func (s *zstdState) decodeAll(src, dst []byte) ([]byte, error) {
	s.decMu.RLock()
	defer s.decMu.RUnlock()
	if s.closed.Load() {
		return nil, zstd.ErrDecoderClosed
	}
	s.initDec.Do(func() { s.dec, _ = zstd.NewReader(nil) })
	return s.dec.DecodeAll(src, dst)
}

func (s *zstdState) newStream(r io.Reader) *zstdStream {
	stream := &zstdStream{state: s}
	s.poolMu.Lock()
	if s.closed.Load() {
		s.poolMu.Unlock()
		return stream
	}
	if n := len(s.idle); n > 0 {
		stream.dec = s.idle[n-1]
		s.idle[n-1] = nil
		s.idle = s.idle[:n-1]
	}
	s.poolMu.Unlock()
	if stream.dec == nil {
		stream.dec = newZstdStreamDecoder()
	}
	_ = stream.dec.Reset(r)
	return stream
}

func (z *zstdStream) Read(p []byte) (int, error) {
	if z.state.closed.Load() || z.dec == nil {
		return 0, zstd.ErrDecoderClosed
	}
	return z.dec.Read(p)
}

func (z *zstdStream) Close() error {
	dec := z.dec
	if dec == nil {
		return nil
	}
	z.dec = nil
	_ = dec.Reset(nil)
	s := z.state
	s.poolMu.Lock()
	defer s.poolMu.Unlock()
	if s.closed.Load() {
		dec.Close()
	} else {
		s.idle = append(s.idle, dec)
	}
	return nil
}

func (s *zstdState) getEncoder(key zstdEncoderKey) *zstd.Encoder {
	s.poolMu.Lock()
	if idle := s.encoders[key]; len(idle) > 0 {
		last := len(idle) - 1
		enc := idle[last]
		idle[last] = nil
		s.encoders[key] = idle[:last]
		s.poolMu.Unlock()
		return enc
	}
	s.poolMu.Unlock()
	return newZstdEncoder(key.level, key.windowLog)
}

func (s *zstdState) putEncoder(key zstdEncoderKey, enc *zstd.Encoder) {
	s.poolMu.Lock()
	defer s.poolMu.Unlock()
	if s.closed.Load() {
		_ = enc.Close()
		return
	}
	if s.encoders == nil {
		s.encoders = make(map[zstdEncoderKey][]*zstd.Encoder)
	}
	s.encoders[key] = append(s.encoders[key], enc)
}

func (s *zstdState) Close() {
	s.closed.Store(true)
	s.decMu.Lock()
	if s.dec != nil {
		s.dec.Close()
		s.dec = nil
	}
	s.decMu.Unlock()

	s.poolMu.Lock()
	defer s.poolMu.Unlock()
	for _, dec := range s.idle {
		dec.Close()
	}
	for _, idle := range s.encoders {
		for _, enc := range idle {
			_ = enc.Close()
		}
	}
	s.idle = nil
	s.encoders = nil
}

var (
	dec         *zstd.Decoder
	initDecoder sync.Once
)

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

func getdecoder() *zstd.Decoder {
	initDecoder.Do(func() {
		dec, _ = zstd.NewReader(nil)
	})
	return dec
}

func (z zstdCodec) Decode(dst, src []byte) []byte {
	dst, err := z.DecodeWithError(dst, src)
	if err != nil {
		panic(err)
	}
	return dst
}

func (z zstdCodec) DecodeWithError(dst, src []byte) ([]byte, error) {
	if z.state != nil {
		return z.state.decodeAll(src, dst[:0])
	}
	dst, err := getdecoder().DecodeAll(src, dst[:0])
	return dst, err
}

func newZstdStreamDecoder() *zstd.Decoder {
	dec, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1))
	return dec
}

var globalDecoderPool = sync.Pool{
	New: func() interface{} { return newZstdStreamDecoder() },
}

func (z *zstdcloser) Close() error {
	if z.Decoder == nil {
		return nil
	}
	_ = z.Reset(nil)
	globalDecoderPool.Put(z.Decoder)
	z.Decoder = nil
	return nil
}

func (z zstdCodec) NewReader(r io.Reader) io.ReadCloser {
	if z.state != nil {
		return z.state.newStream(r)
	}
	dec := globalDecoderPool.Get().(*zstd.Decoder)
	_ = dec.Reset(r)
	return &zstdcloser{dec}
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
	if z.state != nil {
		key := zstdEncoderKey{level: compressLevel, windowLog: windowLog}
		enc := z.state.getEncoder(key)
		defer z.state.putEncoder(key, enc)
		return enc.EncodeAll(src, dst[:0])
	}
	pool, enc := globalEncoderPool.get(compressLevel, windowLog)
	if pool != nil {
		defer pool.Put(enc)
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
	zstdscope.New = func() zstdscope.Scope { return &zstdState{} }
}
