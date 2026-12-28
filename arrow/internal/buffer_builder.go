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

package internal

import (
	"math"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// BufferBuilder accumulates fixed-width values directly in allocator-owned memory.
// Length, capacity, and reservation counts are in elements rather than bytes.
type BufferBuilder[T arrow.FixedWidthType] struct {
	mem  memory.Allocator
	buf  *memory.Buffer
	data []T
}

func NewBufferBuilder[T arrow.FixedWidthType](mem memory.Allocator) *BufferBuilder[T] {
	return &BufferBuilder[T]{mem: mem}
}

func (b *BufferBuilder[T]) Len() int { return len(b.data) }
func (b *BufferBuilder[T]) Cap() int { return cap(b.data) }

// Values aliases the buffer and is valid until the next modification.
func (b *BufferBuilder[T]) Values() []T { return b.data }

// Reserve makes room for additional values without shrinking the buffer.
func (b *BufferBuilder[T]) Reserve(additional int) {
	if additional <= b.Cap()-b.Len() {
		return
	}
	if additional > math.MaxInt-b.Len() {
		panic("arrow: buffer capacity overflow")
	}
	b.Resize(b.Len() + additional)
}

// ReserveGeometric makes room for additional values, growing the reservation
// geometrically when more storage is needed. Reserve remains the exact-request
// alternative. The first allocation and requests near the capacity limit use
// only the required capacity (subject to allocator rounding).
func (b *BufferBuilder[T]) ReserveGeometric(additional int) {
	if additional <= b.Cap()-b.Len() {
		return
	}
	var zero T
	width := int(unsafe.Sizeof(zero))
	b.Resize(geometricBufferCapacity(b.Len(), b.Cap(), additional, width, math.MaxInt))
}

// bufferCapacityLimit includes the allocator's 64-byte rounding.
func bufferCapacityLimit(width, maxInt int) int {
	return (maxInt - 63) / width
}

// geometricBufferCapacity is independent of allocation, including when tested
// against different integer and element-width limits.
func geometricBufferCapacity(length, capacity, additional, width, maxInt int) int {
	if additional <= capacity-length {
		return capacity
	}
	limit := bufferCapacityLimit(width, maxInt)
	if additional > limit-length {
		panic("arrow: buffer capacity overflow")
	}
	required := length + additional
	if capacity == 0 || capacity > limit/2 {
		return required
	}
	return max(required, capacity*2)
}

// Resize adjusts the reserved capacity without discarding existing values.
func (b *BufferBuilder[T]) Resize(capacity int) {
	length := b.Len()
	capacity = max(capacity, length)
	var zero T
	width := int(unsafe.Sizeof(zero))
	// memory.Buffer rounds its allocations up to a multiple of 64 bytes.
	if capacity > bufferCapacityLimit(width, math.MaxInt) {
		panic("arrow: buffer capacity overflow")
	}
	if b.buf == nil {
		if capacity == 0 {
			return
		}
		b.buf = memory.NewResizableBuffer(b.mem)
	}
	b.buf.Resize(capacity * width)
	raw := b.buf.Buf()
	// The allocator can return a slice of a larger block. The buffer
	// accounts for and preserves only len(raw) bytes across reallocations.
	b.data = arrow.GetData[T](raw[:len(raw):len(raw)])[:length]
}

func (b *BufferBuilder[T]) UnsafeAppend(value T) {
	i := len(b.data)
	b.data = b.data[:i+1]
	b.data[i] = value
}

func (b *BufferBuilder[T]) AppendSlice(values []T) {
	b.Reserve(len(values))
	b.UnsafeAppendSlice(values)
}

func (b *BufferBuilder[T]) UnsafeAppendSlice(values []T) {
	i := len(b.data)
	b.data = b.data[:i+len(values)]
	copy(b.data[i:], values)
}

func (b *BufferBuilder[T]) UnsafeAppendRepeated(value T, count int) {
	i := len(b.data)
	b.data = b.data[:i+count]
	if unsafe.Sizeof(value) == 1 {
		memory.Set(arrow.GetBytes(b.data[i:]), *(*byte)(unsafe.Pointer(&value)))
		return
	}
	for j := i; j < len(b.data); j++ {
		b.data[j] = value
	}
}

// Truncate discards values without releasing the reserved storage.
func (b *BufferBuilder[T]) Truncate(n int) {
	if n > len(b.data) {
		panic("arrow: cannot extend buffer by truncating")
	}
	b.data = b.data[:n]
}

// Finish transfers ownership of the buffer to the caller and resets the builder.
func (b *BufferBuilder[T]) Finish() *memory.Buffer {
	if b.Len() == 0 {
		b.Release()
		return memory.NewBufferBytes([]byte{})
	}
	var zero T
	b.buf.Resize(len(b.data) * int(unsafe.Sizeof(zero)))
	buf := b.buf
	b.buf, b.data = nil, nil
	return buf
}

// Release discards the current values and releases their backing memory.
func (b *BufferBuilder[T]) Release() {
	if b.buf != nil {
		b.buf.Release()
	}
	b.buf, b.data = nil, nil
}
