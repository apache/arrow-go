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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

const (
	flightDataFieldDescriptor  protowire.Number = 1
	flightDataFieldDataHeader  protowire.Number = 2
	flightDataFieldAppMetadata protowire.Number = 3
	flightDataFieldDataBody    protowire.Number = 1000
)

var zeroPadding [8]byte

// flightDataPayload is an internal message sent through flightCodecV2 so
// Arrow body buffers from ipc.Payload can be marshaled directly into a
// mem.BufferSlice without an intermediate contiguous copy.
type flightDataPayload struct {
	descriptor  *FlightDescriptor
	dataHeader  []byte
	appMetadata []byte
	body        []*memory.Buffer
}

func (*flightDataPayload) String() string { return "flightDataPayload" }

type arrowBufferReleaser struct {
	buf      *memory.Buffer
	released atomic.Bool
}

func (r *arrowBufferReleaser) release() {
	if r.released.CompareAndSwap(false, true) {
		r.buf.Release()
	}
}

// arrowReleasePool adapts a retained *memory.Buffer to mem.BufferPool so gRPC
// releases the Arrow buffer when all references to the mem.Buffer are freed.
// A runtime.Cleanup fallback ensures release if grpc-go's loopyWriter drops
// in-flight stream buffers on a transport I/O error without calling Free.
type arrowReleasePool struct {
	releaser *arrowBufferReleaser
	cleanup  runtime.Cleanup
	data     *[]byte
}

func newArrowReleasePool(buf *memory.Buffer, data *[]byte) *arrowReleasePool {
	buf.Retain()
	releaser := &arrowBufferReleaser{buf: buf}
	p := &arrowReleasePool{releaser: releaser, data: data}
	p.cleanup = runtime.AddCleanup(p, (*arrowBufferReleaser).release, releaser)
	return p
}

func (*arrowReleasePool) Get(length int) *[]byte {
	return mem.DefaultBufferPool().Get(length)
}

func (p *arrowReleasePool) Put(b *[]byte) {
	if b != p.data {
		mem.DefaultBufferPool().Put(b)
		return
	}
	p.cleanup.Stop()
	p.releaser.release()
}

type fallbackProtoCodecV2 struct{}

func (fallbackProtoCodecV2) Name() string { return "proto" }

func (fallbackProtoCodecV2) Marshal(v any) (mem.BufferSlice, error) {
	vv := messageV2Of(v)
	if vv == nil {
		return nil, fmt.Errorf("proto: failed to marshal, message is %T, want proto.Message", v)
	}
	buf, err := proto.Marshal(vv)
	if err != nil {
		return nil, err
	}
	return mem.BufferSlice{mem.SliceBuffer(buf)}, nil
}

func (fallbackProtoCodecV2) Unmarshal(data mem.BufferSlice, v any) error {
	vv := messageV2Of(v)
	if vv == nil {
		return fmt.Errorf("proto: failed to unmarshal, message is %T, want proto.Message", v)
	}
	buf := data.MaterializeToBuffer(mem.DefaultBufferPool())
	defer buf.Free()
	return proto.Unmarshal(buf.ReadOnlyData(), vv)
}

func messageV2Of(v any) proto.Message {
	switch v := v.(type) {
	case proto.Message:
		return v
	case protoadapt.MessageV1:
		return protoadapt.MessageV2Of(v)
	default:
		return nil
	}
}

// NewCodecV2 returns a wire-compatible "proto" gRPC encoding.CodecV2 that
// avoids intermediate contiguous copies for FlightData DataBody payloads.
//
// Pass it via grpc.ForceServerCodecV2 on servers and
// grpc.WithDefaultCallOptions(grpc.ForceCodecV2(...)) or per-call
// grpc.ForceCodecV2 on clients. Pair with NewZeroCopyRecordWriter to also
// eliminate the send-side body copy.
//
// On receive, decoded FlightData fields own their bytes: the codec reads
// directly from multi-buffer gRPC frames to avoid an intermediate contiguous
// materialization rather than aliasing pooled gRPC buffers. On send via
// NewZeroCopyRecordWriter, small body buffers are copied and large buffers are
// retained through transport queuing and retries, which can pin entire parent
// allocations for sliced buffers. Buffers dropped on stream cancellation or
// transport error are released only after a GC runs. On this zero-copy path,
// gRPC interceptors receive an internal message type rather than *FlightData.
func NewCodecV2() encoding.CodecV2 {
	return newFlightCodecV2(encoding.GetCodecV2("proto"))
}

func newFlightCodecV2(fallback encoding.CodecV2) flightCodecV2 {
	if fallback == nil {
		fallback = fallbackProtoCodecV2{}
	}
	return flightCodecV2{fallback: fallback}
}

type flightCodecV2 struct {
	fallback encoding.CodecV2
}

func (flightCodecV2) Name() string { return "proto" }

func (c flightCodecV2) Marshal(v any) (mem.BufferSlice, error) {
	if m, ok := v.(*flightDataPayload); ok {
		return marshalFlightDataPayload(m)
	}
	return c.fallback.Marshal(v)
}

func (c flightCodecV2) Unmarshal(data mem.BufferSlice, v any) error {
	fd, ok := v.(*FlightData)
	if !ok || fd == nil {
		return c.fallback.Unmarshal(data, v)
	}
	return c.unmarshalFlightData(data, fd)
}

func marshalFlightDataPayload(p *flightDataPayload) (mem.BufferSlice, error) {
	var descBytes []byte
	if p.descriptor != nil {
		var err error
		descBytes, err = proto.Marshal(p.descriptor)
		if err != nil {
			return nil, err
		}
	}

	var bodySize int64
	var leadingSmallSize int
	seenLarge := false
	for _, buf := range p.body {
		if buf == nil || buf.Len() == 0 {
			continue
		}
		padded := bitutil.CeilByte64(int64(buf.Len()))
		bodySize += padded
		if !seenLarge {
			if mem.IsBelowBufferPoolingThreshold(buf.Len()) {
				leadingSmallSize += int(padded)
			} else {
				seenLarge = true
			}
		}
	}

	headerSize := leadingSmallSize
	if p.descriptor != nil {
		headerSize += protowire.SizeTag(flightDataFieldDescriptor) + protowire.SizeBytes(len(descBytes))
	}
	if len(p.dataHeader) > 0 {
		headerSize += protowire.SizeTag(flightDataFieldDataHeader) + protowire.SizeBytes(len(p.dataHeader))
	}
	if len(p.appMetadata) > 0 {
		headerSize += protowire.SizeTag(flightDataFieldAppMetadata) + protowire.SizeBytes(len(p.appMetadata))
	}
	if bodySize > 0 {
		headerSize += protowire.SizeTag(flightDataFieldDataBody) + protowire.SizeVarint(uint64(bodySize))
	}

	var staging []byte
	if headerSize > 0 {
		staging = make([]byte, 0, headerSize)
	}

	if p.descriptor != nil {
		staging = protowire.AppendTag(staging, flightDataFieldDescriptor, protowire.BytesType)
		staging = protowire.AppendBytes(staging, descBytes)
	}
	if len(p.dataHeader) > 0 {
		staging = protowire.AppendTag(staging, flightDataFieldDataHeader, protowire.BytesType)
		staging = protowire.AppendBytes(staging, p.dataHeader)
	}
	if len(p.appMetadata) > 0 {
		staging = protowire.AppendTag(staging, flightDataFieldAppMetadata, protowire.BytesType)
		staging = protowire.AppendBytes(staging, p.appMetadata)
	}

	var out mem.BufferSlice
	if bodySize > 0 {
		staging = protowire.AppendTag(staging, flightDataFieldDataBody, protowire.BytesType)
		staging = protowire.AppendVarint(staging, uint64(bodySize))

		for _, buf := range p.body {
			if buf == nil || buf.Len() == 0 {
				continue
			}
			data := buf.Bytes()
			padding := int(bitutil.CeilByte64(int64(len(data)))) - len(data)

			// mem.NewBuffer ignores the pool and returns a no-op SliceBuffer when
			// cap(slice) is at or below mem.BufferPoolingThreshold. Only retain and
			// wrap buffers strictly above the threshold so mem.NewBuffer returns a
			// reference-counted buffer backed by the release pool.
			if !mem.IsBelowBufferPoolingThreshold(len(data)) {
				if len(staging) > 0 {
					out = append(out, mem.SliceBuffer(staging))
					staging = nil
				}
				slice := data
				out = append(out, mem.NewBuffer(&slice, newArrowReleasePool(buf, &slice)))
				if padding > 0 {
					staging = append(staging, zeroPadding[:padding]...)
				}
			} else {
				staging = append(staging, data...)
				if padding > 0 {
					staging = append(staging, zeroPadding[:padding]...)
				}
			}
		}
	}

	if len(staging) > 0 {
		out = append(out, mem.SliceBuffer(staging))
	}

	return out, nil
}

func (c flightCodecV2) unmarshalFlightData(data mem.BufferSlice, fd *FlightData) error {
	if len(data) <= 1 {
		return c.fallback.Unmarshal(data, fd)
	}

	fd.Reset()
	var r mem.Reader
	r.Reset(data)
	defer r.Close()

	for r.Remaining() > 0 {
		tag, err := binary.ReadUvarint(&r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		num, typ := protowire.DecodeTag(tag)
		if num <= 0 {
			return fmt.Errorf("arrow/flight: invalid protobuf field number %d", num)
		}

		switch num {
		case flightDataFieldDescriptor, flightDataFieldDataHeader, flightDataFieldAppMetadata, flightDataFieldDataBody:
			if typ != protowire.BytesType {
				return c.fallbackUnmarshalFlightData(data, fd)
			}
			rawLen, err := binary.ReadUvarint(&r)
			if err != nil {
				if errors.Is(err, io.EOF) {
					return io.ErrUnexpectedEOF
				}
				return err
			}
			if rawLen > uint64(r.Remaining()) {
				return io.ErrUnexpectedEOF
			}
			var b []byte
			if rawLen > 0 {
				b = make([]byte, int(rawLen))
				if _, err := io.ReadFull(&r, b); err != nil {
					return err
				}
			}
			switch num {
			case flightDataFieldDescriptor:
				if fd.FlightDescriptor == nil {
					fd.FlightDescriptor = new(FlightDescriptor)
				}
				if err := (proto.UnmarshalOptions{Merge: true}).Unmarshal(b, fd.FlightDescriptor); err != nil {
					return err
				}
			case flightDataFieldDataHeader:
				fd.DataHeader = b
			case flightDataFieldAppMetadata:
				fd.AppMetadata = b
			case flightDataFieldDataBody:
				fd.DataBody = b
			}
		default:
			return c.fallbackUnmarshalFlightData(data, fd)
		}
	}

	return nil
}

func (c flightCodecV2) fallbackUnmarshalFlightData(data mem.BufferSlice, fd *FlightData) error {
	fd.Reset()
	return c.fallback.Unmarshal(data, fd)
}
