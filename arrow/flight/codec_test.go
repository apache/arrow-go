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

package flight

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func splitToBufferSlice(b []byte, chunkSize int) mem.BufferSlice {
	if len(b) == 0 {
		return nil
	}
	var out mem.BufferSlice
	for i := 0; i < len(b); i += chunkSize {
		end := min(i+chunkSize, len(b))
		out = append(out, mem.SliceBuffer(b[i:end]))
		if i == 0 && end < len(b) {
			out = append(out, mem.SliceBuffer(nil))
		}
	}
	return out
}

func assertFlightDataEqual(t *testing.T, want, got *FlightData) {
	t.Helper()
	assert.True(t, proto.Equal(want, got), "proto mismatch")
	assert.Equal(t, want.DataHeader == nil, got.DataHeader == nil)
	assert.Equal(t, want.AppMetadata == nil, got.AppMetadata == nil)
	assert.Equal(t, want.DataBody == nil, got.DataBody == nil)
	assert.Equal(t, want.ProtoReflect().GetUnknown(), got.ProtoReflect().GetUnknown())
}

// findBufferPoolingThreshold locates the exact boundary where
// mem.IsBelowBufferPoolingThreshold flips from true to false.
func findBufferPoolingThreshold() int {
	lo, hi := 0, 1
	for mem.IsBelowBufferPoolingThreshold(hi) {
		lo = hi
		hi *= 2
	}
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if mem.IsBelowBufferPoolingThreshold(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo
}

func TestFlightCodecV2WireParity(t *testing.T) {
	codec := NewCodecV2()
	require.Equal(t, "proto", codec.Name())

	t.Run("roundtrip_standard_messages", func(t *testing.T) {
		largeBody := bytes.Repeat([]byte{0xab, 0xcd, 0xef, 0x01}, 32*1024)
		cases := []struct {
			name      string
			msg       *FlightData
			chunkSize int
		}{
			{name: "empty", msg: &FlightData{}, chunkSize: 16},
			{
				name: "small_all_fields",
				msg: &FlightData{
					FlightDescriptor: &FlightDescriptor{Type: DescriptorPATH, Path: []string{"a", "b"}},
					DataHeader:       []byte("header"),
					AppMetadata:      []byte("meta"),
					DataBody:         []byte("body"),
				},
				chunkSize: 3,
			},
			{
				name: "large_multi_buffer",
				msg: &FlightData{
					FlightDescriptor: &FlightDescriptor{Type: DescriptorCMD, Cmd: []byte("select 1")},
					DataHeader:       bytes.Repeat([]byte("h"), 512),
					AppMetadata:      []byte("app"),
					DataBody:         largeBody,
				},
				chunkSize: 16 * 1024,
			},
			{
				name:      "single_buffer_fast_path",
				msg:       &FlightData{DataHeader: []byte("h"), DataBody: []byte("single-buf")},
				chunkSize: 1024,
			},
			{
				name:      "empty_descriptor_present",
				msg:       &FlightData{FlightDescriptor: &FlightDescriptor{}},
				chunkSize: 1,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				wire, err := proto.Marshal(tc.msg)
				require.NoError(t, err)

				marshaled, err := codec.Marshal(tc.msg)
				require.NoError(t, err)
				gotWire := marshaled.Materialize()
				marshaled.Free()
				require.True(t, bytes.Equal(wire, gotWire), "wire mismatch")

				var want, got FlightData
				require.NoError(t, proto.Unmarshal(wire, &want))
				in := splitToBufferSlice(wire, tc.chunkSize)
				if tc.name == "single_buffer_fast_path" {
					require.Len(t, in, 1)
				}
				require.NoError(t, codec.Unmarshal(in, &got))
				assertFlightDataEqual(t, &want, &got)
			})
		}
	})

	t.Run("plain_flightdata_no_aliasing", func(t *testing.T) {
		body := bytes.Repeat([]byte{0x11}, 64*1024)
		fd := &FlightData{DataHeader: []byte("hdr"), DataBody: body}
		out, err := codec.Marshal(fd)
		require.NoError(t, err)
		defer out.Free()

		for i := range body {
			body[i] = 0x22
		}
		var got FlightData
		require.NoError(t, codec.Unmarshal(out, &got))
		require.Equal(t, bytes.Repeat([]byte{0x11}, 64*1024), got.DataBody)
	})

	t.Run("raw_wire_edge_cases", func(t *testing.T) {
		var zeroLenWire []byte
		zeroLenWire = protowire.AppendTag(zeroLenWire, flightDataFieldDataHeader, protowire.BytesType)
		zeroLenWire = protowire.AppendBytes(zeroLenWire, nil)
		zeroLenWire = protowire.AppendTag(zeroLenWire, flightDataFieldAppMetadata, protowire.BytesType)
		zeroLenWire = protowire.AppendBytes(zeroLenWire, nil)
		zeroLenWire = protowire.AppendTag(zeroLenWire, flightDataFieldDataBody, protowire.BytesType)
		zeroLenWire = protowire.AppendBytes(zeroLenWire, nil)

		var zeroOverwritesNonEmpty []byte
		zeroOverwritesNonEmpty = protowire.AppendTag(zeroOverwritesNonEmpty, flightDataFieldDataBody, protowire.BytesType)
		zeroOverwritesNonEmpty = protowire.AppendBytes(zeroOverwritesNonEmpty, []byte("non-empty"))
		zeroOverwritesNonEmpty = protowire.AppendTag(zeroOverwritesNonEmpty, flightDataFieldDataBody, protowire.BytesType)
		zeroOverwritesNonEmpty = protowire.AppendBytes(zeroOverwritesNonEmpty, nil)

		desc1, err := proto.Marshal(&FlightDescriptor{Type: DescriptorPATH, Path: []string{"p1"}})
		require.NoError(t, err)
		desc2, err := proto.Marshal(&FlightDescriptor{Path: []string{"p2"}, Cmd: []byte("c")})
		require.NoError(t, err)

		var repeatedWire []byte
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldDescriptor, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, desc1)
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldDataHeader, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, []byte("first-hdr"))
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldAppMetadata, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, []byte("first-meta"))
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldDataBody, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, []byte("first-body"))
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldDescriptor, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, desc2)
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldDataHeader, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, []byte("second-hdr"))
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldAppMetadata, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, []byte("second-meta"))
		repeatedWire = protowire.AppendTag(repeatedWire, flightDataFieldDataBody, protowire.BytesType)
		repeatedWire = protowire.AppendBytes(repeatedWire, []byte("second-body"))

		var unknownWire []byte
		unknownWire = protowire.AppendTag(unknownWire, flightDataFieldDataBody, protowire.BytesType)
		unknownWire = protowire.AppendBytes(unknownWire, []byte("body-before-unknown"))
		unknownWire = protowire.AppendTag(unknownWire, 99, protowire.VarintType)
		unknownWire = protowire.AppendVarint(unknownWire, 42)
		unknownWire = protowire.AppendTag(unknownWire, 100, protowire.BytesType)
		unknownWire = protowire.AppendBytes(unknownWire, []byte("unknown-bytes"))

		var mismatchedWireType []byte
		mismatchedWireType = protowire.AppendTag(mismatchedWireType, flightDataFieldDataHeader, protowire.BytesType)
		mismatchedWireType = protowire.AppendBytes(mismatchedWireType, []byte("hdr"))
		mismatchedWireType = protowire.AppendTag(mismatchedWireType, flightDataFieldDataBody, protowire.VarintType)
		mismatchedWireType = protowire.AppendVarint(mismatchedWireType, 12345)

		for _, tc := range []struct {
			name string
			wire []byte
		}{
			{"zero_length_bytes", zeroLenWire},
			{"zero_length_overwrites_non_empty", zeroOverwritesNonEmpty},
			{"repeated_fields_and_merged_descriptor", repeatedWire},
			{"unknown_fields", unknownWire},
			{"mismatched_wire_type_on_known_field", mismatchedWireType},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var want, got FlightData
				got.DataHeader = []byte("stale")
				got.DataBody = []byte("stale")
				require.NoError(t, proto.Unmarshal(tc.wire, &want))
				require.NoError(t, codec.Unmarshal(splitToBufferSlice(tc.wire, 5), &got))
				assertFlightDataEqual(t, &want, &got)
			})
		}
	})

	t.Run("corrupt_wire_errors", func(t *testing.T) {
		corruptCases := []struct {
			name string
			wire []byte
		}{
			{"truncated_tag_varint", []byte{0x80}},
			{"overflow_varint", []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01}},
			{"field_number_zero", []byte{0x02, 0x00}},
			{"truncated_length_varint", []byte{0x12, 0x80}},
			{"truncated_bytes_payload", []byte{0x12, 0x05, 0x01, 0x02}},
			{"invalid_wire_type", []byte{0x0f}},
		}
		for _, tc := range corruptCases {
			t.Run(tc.name, func(t *testing.T) {
				var want, got FlightData
				require.Error(t, proto.Unmarshal(tc.wire, &want))
				require.Error(t, codec.Unmarshal(splitToBufferSlice(tc.wire, 2), &got))
			})
		}
	})

	t.Run("nil_proto_codec_fallback", func(t *testing.T) {
		fallbackCodec := newFlightCodecV2(nil)
		require.Equal(t, "proto", fallbackCodec.Name())

		tkt := &Ticket{Ticket: []byte("abc")}
		out, err := fallbackCodec.Marshal(tkt)
		require.NoError(t, err)
		var gotTkt Ticket
		require.NoError(t, fallbackCodec.Unmarshal(out, &gotTkt))
		out.Free()
		require.True(t, proto.Equal(tkt, &gotTkt))

		fd := &FlightData{DataHeader: []byte("hdr"), DataBody: bytes.Repeat([]byte{0x5a}, 64*1024)}
		out, err = fallbackCodec.Marshal(fd)
		require.NoError(t, err)
		var gotFD FlightData
		require.NoError(t, fallbackCodec.Unmarshal(splitToBufferSlice(out.Materialize(), 8*1024), &gotFD))
		out.Free()
		assertFlightDataEqual(t, fd, &gotFD)
	})

	t.Run("payload_marshal_threshold_boundary_and_errors", func(t *testing.T) {
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer alloc.AssertSize(t, 0)

		threshold := findBufferPoolingThreshold()
		makeBuf := func(n int, fill byte) *memory.Buffer {
			b := memory.NewResizableBuffer(alloc)
			b.Resize(n)
			for i := range b.Bytes() {
				b.Bytes()[i] = fill
			}
			return b
		}

		// Invalid UTF-8 in proto3 string field must fail before retaining any buffer.
		badBuf := makeBuf(threshold+16, 0x77)
		_, err := codec.Marshal(&flightDataPayload{
			descriptor: &FlightDescriptor{Type: DescriptorPATH, Path: []string{"\xff\xfe"}},
			body:       []*memory.Buffer{badBuf},
		})
		require.Error(t, err)
		badBuf.Release()
		alloc.AssertSize(t, 0)

		atThreshold := makeBuf(threshold, 0x11)
		aboveThreshold := makeBuf(threshold+1, 0x22)
		smallAfter := makeBuf(7, 0x33)
		emptyBuf := makeBuf(0, 0x00)

		payload := &flightDataPayload{
			descriptor:  &FlightDescriptor{Type: DescriptorPATH, Path: []string{"tbl"}},
			dataHeader:  []byte("ipc-header"),
			appMetadata: []byte("app-meta"),
			body:        []*memory.Buffer{nil, emptyBuf, atThreshold, aboveThreshold, smallAfter},
		}

		out, err := codec.Marshal(payload)
		require.NoError(t, err)

		// Release caller references before freeing BufferSlice: atThreshold must
		// have been copied (freed now) and aboveThreshold retained until out.Free().
		atThreshold.Release()
		aboveThreshold.Release()
		smallAfter.Release()
		emptyBuf.Release()
		require.Greater(t, alloc.CurrentAlloc(), 0, "above-threshold buffer should stay retained until out.Free()")

		var expectedBody bytes.Buffer
		for _, part := range []struct {
			n    int
			fill byte
		}{
			{threshold, 0x11},
			{threshold + 1, 0x22},
			{7, 0x33},
		} {
			expectedBody.Write(bytes.Repeat([]byte{part.fill}, part.n))
			if rem := part.n % 8; rem != 0 {
				expectedBody.Write(make([]byte, 8-rem))
			}
		}

		wantWire, err := proto.Marshal(&FlightData{
			FlightDescriptor: payload.descriptor,
			DataHeader:       payload.dataHeader,
			AppMetadata:      payload.appMetadata,
			DataBody:         expectedBody.Bytes(),
		})
		require.NoError(t, err)
		require.Equal(t, wantWire, out.Materialize())

		out.Free()
		alloc.AssertSize(t, 0)
	})

	t.Run("unmarshal_owns_bytes_after_pooled_input_freed_and_poisoned", func(t *testing.T) {
		threshold := findBufferPoolingThreshold()
		want := &FlightData{
			FlightDescriptor: &FlightDescriptor{Type: DescriptorPATH, Path: []string{"db", "tbl"}},
			DataHeader:       bytes.Repeat([]byte("h"), 512),
			AppMetadata:      []byte("app-meta-payload"),
			DataBody:         bytes.Repeat([]byte{0x12, 0x34, 0x56, 0x78}, (threshold+1024)/2),
		}
		wire, err := proto.Marshal(want)
		require.NoError(t, err)

		for _, tc := range []struct {
			name      string
			chunkSize int
			wantLen   int
		}{
			{"single_pooled_buffer", len(wire), 1},
			{"multi_pooled_buffers", threshold + 64, 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pool := &poisonBufferPool{}
				var rawSlices [][]byte
				var in mem.BufferSlice
				for i := 0; i < len(wire); i += tc.chunkSize {
					end := min(i+tc.chunkSize, len(wire))
					chunk := wire[i:end]
					backing := pool.Get(max(len(chunk), threshold+1))
					*backing = append((*backing)[:0], chunk...)
					rawSlices = append(rawSlices, *backing)
					in = append(in, mem.NewBuffer(backing, pool))
				}
				if tc.wantLen > 0 {
					require.Len(t, in, tc.wantLen)
				} else {
					require.Greater(t, len(in), 1)
				}

				var got FlightData
				require.NoError(t, codec.Unmarshal(in, &got))
				in.Free()
				require.Equal(t, int64(len(in)), pool.puts.Load())
				for _, s := range rawSlices {
					for i := range s {
						s[i] = 0xDE
					}
				}
				assertFlightDataEqual(t, want, &got)
			})
		}
	})

	t.Run("buffer_slice_ref_and_staggered_free", func(t *testing.T) {
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer alloc.AssertSize(t, 0)

		threshold := findBufferPoolingThreshold()
		buf := memory.NewResizableBuffer(alloc)
		buf.Resize(threshold + 64)
		for i := range buf.Bytes() {
			buf.Bytes()[i] = 0x5A
		}
		wantBody := append([]byte(nil), buf.Bytes()...)
		if rem := len(wantBody) % 8; rem != 0 {
			wantBody = append(wantBody, make([]byte, 8-rem)...)
		}

		out, err := codec.Marshal(&flightDataPayload{
			dataHeader: []byte("hdr"),
			body:       []*memory.Buffer{buf},
		})
		require.NoError(t, err)
		buf.Release()

		out.Ref()
		out.Free()
		require.Greater(t, alloc.CurrentAlloc(), 0, "buffer must stay alive until final Free()")

		var got FlightData
		require.NoError(t, codec.Unmarshal(out, &got))
		require.Equal(t, []byte("hdr"), got.DataHeader)
		require.Equal(t, wantBody, got.DataBody)

		out.Free()
		alloc.AssertSize(t, 0)
	})

	t.Run("dropped_buffer_slice_released_by_gc_cleanup", func(t *testing.T) {
		var freed atomic.Bool
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer alloc.AssertSize(t, 0)
		tracked := &trackingFreeAllocator{Allocator: alloc, onFree: func() { freed.Store(true) }}

		threshold := findBufferPoolingThreshold()
		func() {
			buf := memory.NewResizableBuffer(tracked)
			buf.Resize(threshold + 64)
			out, err := codec.Marshal(&flightDataPayload{
				dataHeader: []byte("hdr"),
				body:       []*memory.Buffer{buf},
			})
			require.NoError(t, err)
			buf.Release()
			// Intentionally drop out without calling out.Free() to exercise runtime.Cleanup.
			_ = out.Len()
		}()

		require.Eventually(t, func() bool {
			runtime.GC()
			return freed.Load()
		}, 2*time.Second, 10*time.Millisecond)
		alloc.AssertSize(t, 0)
	})

	t.Run("arrow_release_pool_put_checks_pointer", func(t *testing.T) {
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer alloc.AssertSize(t, 0)

		buf := memory.NewResizableBuffer(alloc)
		buf.Resize(64)
		slice := buf.Bytes()
		pool := newArrowReleasePool(buf, &slice)
		buf.Release()
		require.Equal(t, 64, alloc.CurrentAlloc())

		// Returning an unrelated buffer from Get must forward to DefaultBufferPool
		// without releasing the wrapped Arrow buffer.
		other := pool.Get(32)
		pool.Put(other)
		assert.Equal(t, 64, alloc.CurrentAlloc())

		// Returning the wrapped slice releases the Arrow buffer.
		pool.Put(&slice)
		assert.Equal(t, 0, alloc.CurrentAlloc())
	})
}

type poisonBufferPool struct {
	puts atomic.Int64
}

func (*poisonBufferPool) Get(length int) *[]byte {
	b := make([]byte, length)
	return &b
}

func (p *poisonBufferPool) Put(buf *[]byte) {
	p.puts.Add(1)
	b := *buf
	for i := range b {
		b[i] = 0xDE
	}
}

type trackingFreeAllocator struct {
	memory.Allocator
	active atomic.Int64
	onFree func()
}

func (a *trackingFreeAllocator) Allocate(size int) []byte {
	a.active.Add(1)
	return a.Allocator.Allocate(size)
}

func (a *trackingFreeAllocator) Reallocate(size int, b []byte) []byte {
	return a.Allocator.Reallocate(size, b)
}

func (a *trackingFreeAllocator) Free(b []byte) {
	a.Allocator.Free(b)
	a.active.Add(-1)
	if a.onFree != nil {
		a.onFree()
	}
}

type poisonAllocator struct {
	memory.Allocator
}

func (a *poisonAllocator) Free(b []byte) {
	for i := range b {
		b[i] = 0xDE
	}
	a.Allocator.Free(b)
}

type countingCodecV2 struct {
	encoding.CodecV2
	zeroCopyMarshals atomic.Int64
	multiBufUnmarsh  atomic.Int64
}

func (c *countingCodecV2) Marshal(v any) (mem.BufferSlice, error) {
	if _, ok := v.(*flightDataPayload); ok {
		c.zeroCopyMarshals.Add(1)
	}
	return c.CodecV2.Marshal(v)
}

func (c *countingCodecV2) Unmarshal(data mem.BufferSlice, v any) error {
	if _, ok := v.(*FlightData); ok && len(data) > 1 {
		c.multiBufUnmarsh.Add(1)
	}
	return c.CodecV2.Unmarshal(data, v)
}

func makeTestBatch(alloc memory.Allocator, numRows int) arrow.RecordBatch {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "val", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(alloc, schema)
	defer b.Release()

	idB := b.Field(0).(*array.Int64Builder)
	valB := b.Field(1).(*array.Float64Builder)
	for i := range numRows {
		idB.Append(int64(i))
		if i%7 == 0 {
			valB.AppendNull()
		} else {
			valB.Append(float64(i) * 1.5)
		}
	}
	return b.NewRecordBatch()
}

type codecTestFlightServer struct {
	BaseFlightServer
	alloc      memory.Allocator
	numRows    int
	numBatches int
	zeroCopy   bool
	sliced     bool
}

func (s *codecTestFlightServer) DoGet(_ *Ticket, fs FlightService_DoGetServer) error {
	var rec arrow.RecordBatch
	if s.sliced {
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "id", Type: arrow.PrimitiveTypes.Int64},
			{Name: "s", Type: arrow.BinaryTypes.String},
		}, nil)
		b := array.NewRecordBuilder(s.alloc, schema)
		idB := b.Field(0).(*array.Int64Builder)
		strB := b.Field(1).(*array.StringBuilder)
		for i := range s.numRows + 10 {
			idB.Append(int64(i))
			strB.Append(fmt.Sprintf("row-%06d-payload", i))
		}
		full := b.NewRecordBatch()
		b.Release()
		rec = full.NewSlice(5, int64(5+s.numRows))
		full.Release()
	} else {
		rec = makeTestBatch(s.alloc, s.numRows)
	}

	var w *Writer
	if s.zeroCopy {
		w = NewZeroCopyRecordWriter(fs, ipc.WithSchema(rec.Schema()), ipc.WithAllocator(s.alloc))
	} else {
		w = NewRecordWriter(fs, ipc.WithSchema(rec.Schema()), ipc.WithAllocator(s.alloc))
	}
	defer w.Close()

	for i := range s.numBatches {
		err := w.WriteWithAppMetadata(rec, []byte("batch-meta"))
		if i == s.numBatches-1 {
			// Release immediately after final write to catch UAF with poisonAllocator.
			rec.Release()
			rec = nil
		}
		if err != nil {
			if rec != nil {
				rec.Release()
			}
			return err
		}
	}
	if rec != nil {
		rec.Release()
	}
	return nil
}

func (s *codecTestFlightServer) DoPut(stream FlightService_DoPutServer) error {
	rdr, err := NewRecordReader(stream, ipc.WithAllocator(s.alloc))
	if err != nil {
		return err
	}
	defer rdr.Release()

	count := 0
	for rdr.Next() {
		if rdr.RecordBatch().NumRows() != int64(s.numRows) {
			return errors.New("unexpected row count")
		}
		count++
	}
	if err := rdr.Err(); err != nil {
		return err
	}
	if count != s.numBatches {
		return errors.New("unexpected batch count")
	}
	return stream.Send(&PutResult{AppMetadata: []byte("ok")})
}

func startCodecTestServer(t *testing.T, svc FlightServer, opts ...grpc.ServerOption) (string, func()) {
	t.Helper()
	srv := NewServerWithMiddleware(nil, opts...)
	require.NoError(t, srv.Init("127.0.0.1:0"))
	srv.RegisterFlightService(svc)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve()
	}()
	return srv.Addr().String(), func() {
		srv.Shutdown()
		<-done
	}
}

func verifyDoGet(t *testing.T, client FlightServiceClient, alloc memory.Allocator, wantRows, wantBatches int) {
	t.Helper()
	stream, err := client.DoGet(context.Background(), &Ticket{Ticket: []byte("test")})
	require.NoError(t, err)

	rdr, err := NewRecordReader(stream, ipc.WithAllocator(alloc))
	require.NoError(t, err)
	defer rdr.Release()

	want := makeTestBatch(alloc, wantRows)
	defer want.Release()

	gotBatches := 0
	for rdr.Next() {
		require.True(t, array.RecordEqual(want, rdr.RecordBatch()))
		require.Equal(t, []byte("batch-meta"), rdr.LatestAppMetadata())
		gotBatches++
	}
	require.NoError(t, rdr.Err())
	require.Equal(t, wantBatches, gotBatches)
}

func verifyDoPut(t *testing.T, client FlightServiceClient, alloc memory.Allocator, numRows, numBatches int, zeroCopy bool) {
	t.Helper()
	stream, err := client.DoPut(context.Background())
	require.NoError(t, err)

	rec := makeTestBatch(alloc, numRows)
	defer rec.Release()

	var w *Writer
	if zeroCopy {
		w = NewZeroCopyRecordWriter(stream, ipc.WithSchema(rec.Schema()), ipc.WithAllocator(alloc))
	} else {
		w = NewRecordWriter(stream, ipc.WithSchema(rec.Schema()), ipc.WithAllocator(alloc))
	}
	w.SetFlightDescriptor(&FlightDescriptor{Type: DescriptorPATH, Path: []string{"put"}})
	for range numBatches {
		require.NoError(t, w.Write(rec))
	}
	require.NoError(t, w.Close())
	require.NoError(t, stream.CloseSend())

	res, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, []byte("ok"), res.AppMetadata)
	_, err = stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestFlightCodecV2EndToEnd(t *testing.T) {
	t.Run("zero_copy_codec_to_codec", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			numRows int
		}{
			{"small_below_threshold", 100},
			{"large_above_threshold", 16 * 1024},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srvAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
				cliAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer srvAlloc.AssertSize(t, 0)
				defer cliAlloc.AssertSize(t, 0)

				srvCodec := &countingCodecV2{CodecV2: NewCodecV2()}
				cliCodec := &countingCodecV2{CodecV2: NewCodecV2()}

				addr, shutdown := startCodecTestServer(t, &codecTestFlightServer{
					alloc:      srvAlloc,
					numRows:    tc.numRows,
					numBatches: 3,
					zeroCopy:   true,
				}, grpc.ForceServerCodecV2(srvCodec))
				defer shutdown()

				client, err := NewClientWithMiddleware(addr, nil, nil,
					grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithDefaultCallOptions(grpc.ForceCodecV2(cliCodec)))
				require.NoError(t, err)
				defer client.Close()

				verifyDoGet(t, client, cliAlloc, tc.numRows, 3)
				verifyDoPut(t, client, cliAlloc, tc.numRows, 3, true)

				assert.GreaterOrEqual(t, srvCodec.zeroCopyMarshals.Load(), int64(3))
				assert.GreaterOrEqual(t, cliCodec.zeroCopyMarshals.Load(), int64(3))
				if tc.numRows >= 16*1024 {
					assert.Greater(t, cliCodec.multiBufUnmarsh.Load(), int64(0))
					assert.Greater(t, srvCodec.multiBufUnmarsh.Load(), int64(0))
				}
			})
		}
	})

	t.Run("interop_codec_server_vanilla_client_and_reverse", func(t *testing.T) {
		srvAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		cliAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer srvAlloc.AssertSize(t, 0)
		defer cliAlloc.AssertSize(t, 0)

		// CodecV2 server <-> vanilla proto client.
		addr1, shutdown1 := startCodecTestServer(t, &codecTestFlightServer{
			alloc:      srvAlloc,
			numRows:    16 * 1024,
			numBatches: 2,
			zeroCopy:   true,
		}, grpc.ForceServerCodecV2(NewCodecV2()))
		defer shutdown1()

		conn1, err := grpc.NewClient(addr1, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer conn1.Close()
		verifyDoGet(t, NewFlightServiceClient(conn1), cliAlloc, 16*1024, 2)
		verifyDoPut(t, NewFlightServiceClient(conn1), cliAlloc, 16*1024, 2, false)

		// Raw grpc.NewServer() with NewRecordWriter <-> CodecV2 client.
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		rawSrv := grpc.NewServer()
		RegisterFlightServiceServer(rawSrv, &codecTestFlightServer{
			alloc:      srvAlloc,
			numRows:    16 * 1024,
			numBatches: 2,
			zeroCopy:   false,
		})
		go func() { _ = rawSrv.Serve(lis) }()
		defer rawSrv.GracefulStop()

		cli2, err := NewClientWithMiddleware(lis.Addr().String(), nil, nil,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.ForceCodecV2(NewCodecV2())))
		require.NoError(t, err)
		defer cli2.Close()
		verifyDoGet(t, cli2, cliAlloc, 16*1024, 2)
		verifyDoPut(t, cli2, cliAlloc, 16*1024, 2, true)
	})

	t.Run("zero_copy_writer_without_codec_v2_returns_actionable_error", func(t *testing.T) {
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer alloc.AssertSize(t, 0)

		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		rawSrv := grpc.NewServer()
		RegisterFlightServiceServer(rawSrv, &codecTestFlightServer{
			alloc:      alloc,
			numRows:    16,
			numBatches: 1,
			zeroCopy:   false,
		})
		go func() { _ = rawSrv.Serve(lis) }()
		defer rawSrv.GracefulStop()

		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer conn.Close()

		stream, err := NewFlightServiceClient(conn).DoPut(context.Background())
		require.NoError(t, err)
		rec := makeTestBatch(alloc, 16)
		defer rec.Release()

		w := NewZeroCopyRecordWriter(stream, ipc.WithSchema(rec.Schema()), ipc.WithAllocator(alloc))
		err = w.Write(rec)
		require.Error(t, err)
		assert.ErrorContains(t, err, "NewCodecV2")
		assert.ErrorContains(t, err, "flightDataPayload")
		assert.Equal(t, codes.Internal, status.Code(err))
		_ = w.Close()
		_ = stream.CloseSend()
	})

	t.Run("sliced_batches_poison_allocator_no_uaf", func(t *testing.T) {
		checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
		cliAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer checked.AssertSize(t, 0)
		defer cliAlloc.AssertSize(t, 0)

		const rows = 16 * 1024
		addr, shutdown := startCodecTestServer(t, &codecTestFlightServer{
			alloc:      &poisonAllocator{Allocator: checked},
			numRows:    rows,
			numBatches: 2,
			zeroCopy:   true,
			sliced:     true,
		}, grpc.ForceServerCodecV2(NewCodecV2()))
		defer shutdown()

		client, err := NewClientWithMiddleware(addr, nil, nil,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.ForceCodecV2(NewCodecV2())))
		require.NoError(t, err)
		defer client.Close()

		stream, err := client.DoGet(context.Background(), &Ticket{Ticket: []byte("sliced")})
		require.NoError(t, err)
		rdr, err := NewRecordReader(stream, ipc.WithAllocator(cliAlloc))
		require.NoError(t, err)
		defer rdr.Release()

		batches := 0
		for rdr.Next() {
			rec := rdr.RecordBatch()
			require.EqualValues(t, rows, rec.NumRows())
			ids := rec.Column(0).(*array.Int64)
			strs := rec.Column(1).(*array.String)
			assert.Equal(t, int64(5), ids.Value(0))
			assert.Equal(t, int64(5+rows-1), ids.Value(rows-1))
			assert.Equal(t, "row-000005-payload", strs.Value(0))
			assert.Equal(t, fmt.Sprintf("row-%06d-payload", 5+rows-1), strs.Value(rows-1))
			batches++
		}
		require.NoError(t, rdr.Err())
		require.Equal(t, 2, batches)
	})

	t.Run("max_send_message_size_exceeded_releases_buffers", func(t *testing.T) {
		srvAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		cliAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer srvAlloc.AssertSize(t, 0)
		defer cliAlloc.AssertSize(t, 0)

		addr, shutdown := startCodecTestServer(t, &codecTestFlightServer{
			alloc:      srvAlloc,
			numRows:    16 * 1024, // ~256 KiB payload
			numBatches: 1,
			zeroCopy:   true,
		}, grpc.ForceServerCodecV2(NewCodecV2()), grpc.MaxSendMsgSize(64*1024))
		defer shutdown()

		client, err := NewClientWithMiddleware(addr, nil, nil,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.ForceCodecV2(NewCodecV2())))
		require.NoError(t, err)
		defer client.Close()

		stream, err := client.DoGet(context.Background(), &Ticket{Ticket: []byte("oversize")})
		require.NoError(t, err)
		rdr, err := NewRecordReader(stream, ipc.WithAllocator(cliAlloc))
		if err == nil {
			defer rdr.Release()
			for rdr.Next() {
			}
			err = rdr.Err()
		}
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
	})

	t.Run("canceled_stream_releases_buffers", func(t *testing.T) {
		srvChecked := memory.NewCheckedAllocator(memory.DefaultAllocator)
		srvTracked := &trackingFreeAllocator{Allocator: srvChecked}
		cliAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)

		addr, shutdown := startCodecTestServer(t, &codecTestFlightServer{
			alloc:      srvTracked,
			numRows:    32 * 1024,
			numBatches: 100,
			zeroCopy:   true,
		}, grpc.ForceServerCodecV2(NewCodecV2()))

		client, err := NewClientWithMiddleware(addr, nil, nil,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.ForceCodecV2(NewCodecV2())))
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		stream, err := client.DoGet(ctx, &Ticket{Ticket: []byte("cancel")})
		require.NoError(t, err)

		rdr, err := NewRecordReader(stream, ipc.WithAllocator(cliAlloc))
		require.NoError(t, err)
		require.True(t, rdr.Next())
		cancel()
		for rdr.Next() {
		}
		rdr.Release()

		require.NoError(t, client.Close())
		shutdown()
		require.Eventually(t, func() bool {
			runtime.GC()
			return srvTracked.active.Load() == 0
		}, 2*time.Second, 10*time.Millisecond)
		srvChecked.AssertSize(t, 0)
		cliAlloc.AssertSize(t, 0)
	})
}

type benchFlightServer struct {
	BaseFlightServer
	rec      arrow.RecordBatch
	zeroCopy bool
}

func (s *benchFlightServer) DoGet(_ *Ticket, fs FlightService_DoGetServer) error {
	var w *Writer
	if s.zeroCopy {
		w = NewZeroCopyRecordWriter(fs, ipc.WithSchema(s.rec.Schema()))
	} else {
		w = NewRecordWriter(fs, ipc.WithSchema(s.rec.Schema()))
	}
	defer w.Close()
	return w.Write(s.rec)
}

func BenchmarkFlightDoGetLargeBatch(b *testing.B) {
	const bufSize = 8 * 1024 * 1024
	modes := []struct {
		name         string
		useCodecV2   bool
		zeroCopySend bool
	}{
		{"StockProto", false, false},
		{"FlightCodecV2_ReceiveOnly", true, false},
		{"FlightCodecV2_ZeroCopySendAndRecv", true, true},
	}
	sizes := []struct {
		name    string
		numRows int
	}{
		{"1MiB", 64 * 1024},
		{"4MiB", 256 * 1024},
	}

	for _, sz := range sizes {
		alloc := memory.DefaultAllocator
		rec := makeTestBatch(alloc, sz.numRows)
		var batchBytes int64
		for i := range int(rec.NumCols()) {
			for _, buf := range rec.Column(i).Data().Buffers() {
				if buf != nil {
					batchBytes += int64(buf.Len())
				}
			}
		}

		b.Run(sz.name, func(b *testing.B) {
			for _, mode := range modes {
				b.Run(mode.name, func(b *testing.B) {
					lis := bufconn.Listen(bufSize)
					srvOpts := []grpc.ServerOption{grpc.MaxSendMsgSize(16 * 1024 * 1024)}
					if mode.useCodecV2 {
						srvOpts = append(srvOpts, grpc.ForceServerCodecV2(NewCodecV2()))
					}
					srv := NewServerWithMiddleware(nil, srvOpts...)
					srv.InitListener(lis)
					srv.RegisterFlightService(&benchFlightServer{rec: rec, zeroCopy: mode.zeroCopySend})
					go func() { _ = srv.Serve() }()
					defer func() {
						b.StopTimer()
						srv.Shutdown()
					}()

					callOpts := []grpc.CallOption{grpc.MaxCallRecvMsgSize(16 * 1024 * 1024)}
					if mode.useCodecV2 {
						callOpts = append(callOpts, grpc.ForceCodecV2(NewCodecV2()))
					}
					client, err := NewClientWithMiddleware(
						"passthrough:///bufnet",
						nil,
						nil,
						grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
							return lis.DialContext(ctx)
						}),
						grpc.WithTransportCredentials(insecure.NewCredentials()),
						grpc.WithDefaultCallOptions(callOpts...),
					)
					require.NoError(b, err)
					defer func() {
						b.StopTimer()
						_ = client.Close()
					}()

					doOne := func() {
						stream, err := client.DoGet(context.Background(), &Ticket{Ticket: []byte("bench")})
						if err != nil {
							b.Fatal(err)
						}
						rdr, err := NewRecordReader(stream, ipc.WithAllocator(alloc))
						if err != nil {
							b.Fatal(err)
						}
						for rdr.Next() {
							_ = rdr.RecordBatch()
						}
						if err := rdr.Err(); err != nil {
							b.Fatal(err)
						}
						rdr.Release()
					}

					// Warm connection and HTTP/2 flow control before timing.
					doOne()

					b.SetBytes(batchBytes)
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						doOne()
					}
					b.StopTimer()
				})
			}
		})
		rec.Release()
	}
}
