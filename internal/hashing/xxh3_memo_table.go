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

// Package hashing provides utilities for and an implementation of a hash
// table which is more performant than the default go map implementation
// by leveraging xxh3 and some custom hash functions.
package hashing

import (
	"bytes"
	"encoding/binary"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

//go:generate go run ../../arrow/_tools/tmpl/main.go -i -data=types.tmpldata xxh3_memo_table.gen.go.tmpl

type TypeTraits interface {
	BytesRequired(n int) int
}

type ByteSlice interface {
	Bytes() []byte
}

// MemoTable interface for hash tables and dictionary encoding.
//
// Values will remember the order they are inserted to generate a valid
// dictionary.
type MemoTable interface {
	TypeTraits() TypeTraits
	// Reset drops everything in the table allowing it to be reused
	Reset()
	// Truncate removes values with an index greater than or equal to size.
	Truncate(size int)
	// Size returns the current number of unique values stored in
	// the table, including whether or not a null value has been
	// inserted via GetOrInsertNull.
	Size() int
	// CopyValues populates out with the values currently in the table, out must
	// be a slice of the appropriate type for the table type.
	CopyValues(out any)
	// CopyValuesSubset is like CopyValues but only copies a subset of values starting
	// at the indicated index.
	CopyValuesSubset(start int, out any)
	// Get returns the index of the table the specified value is, and a boolean indicating
	// whether or not the value was found in the table. Will panic if val is not the appropriate
	// type for the underlying table.
	Get(val interface{}) (int, bool)
	// GetOrInsert returns the index of the table the specified value is,
	// and a boolean indicating whether or not the value was found in
	// the table (if false, the value was inserted). An error is returned
	// if val is not the appropriate type for the table.
	GetOrInsert(val interface{}) (idx int, existed bool, err error)
	// GetOrInsertBytes returns the index of the table the specified value is,
	// and a boolean indicating whether or not the value was found in
	// the table (if false, the value was inserted). An error is returned
	// if val is not the appropriate type for the table. This function is intended to be used by
	// the BinaryMemoTable to prevent unnecessary allocations of the data when converting from a []byte to interface{}.
	GetOrInsertBytes(val []byte) (idx int, existed bool, err error)
	// GetOrInsertNull returns the index of the null value in the table,
	// inserting one if it hasn't already been inserted. It returns a boolean
	// indicating if the null value already existed or not in the table.
	GetOrInsertNull() (idx int, existed bool)
	// GetNull returns the index of the null value in the table, but does not
	// insert one if it doesn't already exist. Will return -1 if it doesn't exist
	// indicated by a false value for the boolean.
	GetNull() (idx int, exists bool)
	// WriteOut copies the unique values of the memotable out to the byte slice
	// provided. Must have allocated enough bytes for all the values.
	WriteOut(out []byte)
	// WriteOutSubset is like WriteOut, but only writes a subset of values
	// starting with the index offset.
	WriteOutSubset(offset int, out []byte)
}

type MemoTypes interface {
	int8 | int16 | int32 | int64 |
		uint8 | uint16 | uint32 | uint64 |
		float32 | float64 | []byte
}

type TypedMemoTable[T MemoTypes] interface {
	MemoTable
	Exists(T) bool
	InsertOrGet(val T) (idx int, found bool, err error)
}

type NumericMemoTable interface {
	MemoTable
	WriteOutLE(out []byte)
	WriteOutSubsetLE(offset int, out []byte)
}

const (
	sentinel   uint64 = 0
	loadFactor int64  = 2
)

// KeyNotFound is the constant returned by memo table functions when a key isn't found in the table
const KeyNotFound = -1

// BinaryMemoTable is a hashtable for binary data storing dictionary payloads
// directly in an allocator-backed buffer while tracking unique offsets and
// insertion-order dictionary indexes.
type BinaryMemoTable struct {
	refCount atomic.Int64
	tbl      *HashTable[int32]
	dataBuf  *memory.Buffer
	data     []byte
	offsets  []int
	nullIdx  int
}

// NewBinaryMemoTable returns a hash table for Binary data using mem for its
// payload buffer (or memory.DefaultAllocator if mem is nil).
// initial and valuesize can be used to pre-allocate the table and data buffer
// to reduce allocations.
func NewBinaryMemoTable(mem memory.Allocator, initial, valuesize int) *BinaryMemoTable {
	if mem == nil {
		mem = memory.DefaultAllocator
	}
	dataBuf := memory.NewResizableBuffer(mem)
	datasize := valuesize
	if datasize <= 0 {
		datasize = initial * 4
	}
	if datasize > 0 {
		dataBuf.Reserve(datasize)
	}
	buf := dataBuf.Buf()
	b := &BinaryMemoTable{
		tbl:     NewHashTable[int32](uint64(initial)),
		dataBuf: dataBuf,
		data:    buf[:0:len(buf)],
		offsets: make([]int, 1, max(initial, 32)+1),
		nullIdx: KeyNotFound,
	}
	b.refCount.Add(1)
	return b
}

type unimplementedtraits struct{}

func (unimplementedtraits) BytesRequired(int) int { panic("unimplemented") }

func (*BinaryMemoTable) TypeTraits() TypeTraits {
	return unimplementedtraits{}
}

// Reset dumps all of the data in the table allowing it to be reutilized.
func (s *BinaryMemoTable) Reset() {
	s.tbl.Reset(32)
	s.data = s.data[:0]
	s.offsets = s.offsets[:1]
	s.offsets[0] = 0
	s.nullIdx = KeyNotFound
}

func (s *BinaryMemoTable) Truncate(size int) {
	if size < 0 {
		panic("cannot truncate a memo table to a negative size")
	}
	if size >= s.Size() {
		return
	}

	dataLen := s.offsets[size]
	s.data = s.data[:dataLen]
	s.offsets = s.offsets[:size+1]

	truncated := NewHashTable[int32](uint64(size)*uint64(loadFactor) + 1)
	s.tbl.VisitEntries(func(e *entry[int32]) {
		if e.payload.val < 0 || uint64(e.payload.val) >= uint64(size) {
			return
		}
		idx := truncated.lookupEmpty(e.h, truncated.capMask)
		truncated.Insert(&truncated.entries[idx], e.h, e.payload.val, -1)
	})
	s.tbl = truncated
	if s.nullIdx >= size {
		s.nullIdx = KeyNotFound
	}
}

// GetNull returns the index of a null that has been inserted into the table or
// KeyNotFound. The bool returned will be true if there was a null inserted into
// the table, and false otherwise.
func (s *BinaryMemoTable) GetNull() (int, bool) {
	return int(s.nullIdx), s.nullIdx != KeyNotFound
}

// Size returns the current size of the memo table including the null value
// if one has been inserted.
func (s *BinaryMemoTable) Size() int {
	sz := int(s.tbl.size)
	if _, ok := s.GetNull(); ok {
		sz++
	}
	return sz
}

// helper function to easily return a byte slice for any given value
// regardless of the type if it's a []byte, string, or fulfills the
// ByteSlice interface.
func (*BinaryMemoTable) valAsByteSlice(val interface{}) []byte {
	switch v := val.(type) {
	case []byte:
		return v
	case ByteSlice:
		return v.Bytes()
	case string:
		return strToBytes(v)
	default:
		panic("invalid type for binarymemotable")
	}
}

const packedBinaryKey = uint64(1) << 63

func binaryMemoHash(value []byte) uint64 {
	if len(value) > 7 {
		return Hash(value, 0) &^ packedBinaryKey
	}
	// Up to seven bytes and their length fit in 63 bits. The odd
	// multiplication and xorshift are bijective in that space.
	var key uint64
	if len(value) == 4 {
		key = uint64(binary.LittleEndian.Uint32(value)) | (4 << 56)
	} else {
		var packed [8]byte
		copy(packed[:], value)
		packed[7] = byte(len(value))
		key = binary.LittleEndian.Uint64(packed[:])
	}
	key = (key * 0x9e3779b97f4a7c15) &^ packedBinaryKey
	return (key ^ (key >> 31)) | packedBinaryKey
}

func (b *BinaryMemoTable) lookup(h uint64, val []byte) (*entry[int32], bool) {
	v := fixHash(h)
	entries := b.tbl.entries
	capMask := b.tbl.capMask
	idx := v & capMask
	perturb := (v >> perturbShift) + 1

	for {
		e := &entries[idx]
		if e.h == v {
			if v&packedBinaryKey != 0 {
				return e, true
			}
			pos := int(e.payload.val)
			if bytes.Equal(val, b.data[b.offsets[pos]:b.offsets[pos+1]]) {
				return e, true
			}
		}
		if e.h == sentinel {
			return e, false
		}
		idx = (idx + perturb) & capMask
		perturb = (perturb >> perturbShift) + 1
	}
}

func (b *BinaryMemoTable) appendData(val []byte) {
	newLen := len(b.data) + len(val)
	if newLen > cap(b.data) {
		b.growData(newLen)
	}
	b.data = append(b.data, val...)
	b.offsets = append(b.offsets, newLen)
}

func (b *BinaryMemoTable) growData(minCap int) {
	b.dataBuf.Reserve(bitutil.NextPowerOf2(minCap))
	buf := b.dataBuf.Buf()
	b.data = buf[:len(b.data):len(buf)]
}

func (b *BinaryMemoTable) Exists(val []byte) bool {
	_, ok := b.lookup(binaryMemoHash(val), val)
	return ok
}

// ExistsDirect checks whether val is present without inserting it.
func (b *BinaryMemoTable) ExistsDirect(val []byte) bool {
	return b.Exists(val)
}

// Get returns the index of the specified value in the table or KeyNotFound,
// and a boolean indicating whether it was found in the table.
func (b *BinaryMemoTable) Get(val interface{}) (int, bool) {
	value := b.valAsByteSlice(val)
	if p, ok := b.lookup(binaryMemoHash(value), value); ok {
		return int(p.payload.val), ok
	}
	return KeyNotFound, false
}

// GetOrInsertBytes returns the index of the given value in the table, if not found
// it is inserted into the table. The return value 'found' indicates whether the value
// was found in the table (true) or inserted (false) along with any possible error.
func (b *BinaryMemoTable) GetOrInsertBytes(val []byte) (idx int, found bool, err error) {
	return b.InsertOrGet(val)
}

func (b *BinaryMemoTable) GetOrInsert(val interface{}) (idx int, found bool, err error) {
	return b.InsertOrGet(b.valAsByteSlice(val))
}

// GetOrInsert returns the index of the given value in the table, if not found
// it is inserted into the table. The return value 'found' indicates whether the value
// was found in the table (true) or inserted (false) along with any possible error.
func (b *BinaryMemoTable) InsertOrGet(val []byte) (idx int, found bool, err error) {
	h := binaryMemoHash(val)
	p, found := b.lookup(h, val)
	if found {
		idx = int(p.payload.val)
	} else {
		idx = b.Size()
		b.appendData(val)
		b.tbl.Insert(p, h, int32(idx), -1)
	}
	return
}

// GetOrInsertNull retrieves the index of a null in the table or inserts
// null into the table, returning the index and a boolean indicating if it was
// found in the table (true) or was inserted (false).
func (b *BinaryMemoTable) GetOrInsertNull() (idx int, found bool) {
	idx, found = b.GetNull()
	if !found {
		idx = b.Size()
		b.nullIdx = idx
		b.offsets = append(b.offsets, len(b.data))
	}
	return
}

func (b *BinaryMemoTable) Value(i int) []byte {
	return b.data[b.offsets[i]:b.offsets[i+1]]
}

// CopyOffsets copies the list of offsets into the passed in slice, the offsets
// being the start and end values of the underlying allocated bytes in the builder
// for the individual values of the table. out should be at least sized to Size()+1
func (b *BinaryMemoTable) CopyOffsets(out []int32) {
	b.CopyOffsetsSubset(0, out)
}

// CopyOffsetsSubset is like CopyOffsets but instead of copying all of the offsets,
// it gets a subset of the offsets in the table starting at the index provided by "start".
func (b *BinaryMemoTable) CopyOffsetsSubset(start int, out []int32) {
	sz := b.Size()
	if sz <= start {
		return
	}

	base := b.offsets[start]
	src := b.offsets[start : sz+1]
	for i, off := range src {
		out[i] = int32(off - base)
	}
}

// CopyLargeOffsets copies the list of offsets into the passed in slice, the offsets
// being the start and end values of the underlying allocated bytes in the builder
// for the individual values of the table. out should be at least sized to Size()+1
func (b *BinaryMemoTable) CopyLargeOffsets(out []int64) {
	b.CopyLargeOffsetsSubset(0, out)
}

// CopyLargeOffsetsSubset is like CopyOffsets but instead of copying all of the offsets,
// it gets a subset of the offsets in the table starting at the index provided by "start".
func (b *BinaryMemoTable) CopyLargeOffsetsSubset(start int, out []int64) {
	sz := b.Size()
	if sz <= start {
		return
	}

	base := b.offsets[start]
	src := b.offsets[start : sz+1]
	for i, off := range src {
		out[i] = int64(off - base)
	}
}

// CopyValues copies the raw binary data bytes out, out should be a []byte
// with at least ValuesSize bytes allocated to copy into.
func (b *BinaryMemoTable) CopyValues(out interface{}) {
	b.CopyValuesSubset(0, out)
}

// CopyValuesSubset copies the raw binary data bytes out starting with the value
// at the index start, out should be a []byte with at least ValuesSize bytes allocated
func (b *BinaryMemoTable) CopyValuesSubset(start int, out interface{}) {
	if b.Size() <= start {
		return
	}
	copy(out.([]byte), b.data[b.offsets[start]:])
}

func (b *BinaryMemoTable) WriteOut(out []byte) {
	b.CopyValues(out)
}

func (b *BinaryMemoTable) WriteOutSubset(start int, out []byte) {
	b.CopyValuesSubset(start, out)
}

// CopyFixedWidthValues exists to cope with the fact that the table doesn't keep
// track of the fixed width when inserting the null value the databuffer holds a
// zero length byte slice for the null value (if found)
func (b *BinaryMemoTable) CopyFixedWidthValues(start, width int, out []byte) {
	if start >= b.Size() {
		return
	}

	null, exists := b.GetNull()
	if !exists || null < start {
		b.CopyValuesSubset(start, out)
		return
	}

	leftOffset := b.offsets[start]
	nullOffset := b.offsets[null]
	leftSize := nullOffset - leftOffset
	if leftSize > 0 {
		copy(out, b.data[leftOffset:nullOffset])
	}

	rightSize := len(b.data) - nullOffset
	if rightSize > 0 {
		// skip the null fixed size value
		copy(out[leftSize+width:], b.data[nullOffset:])
	}
}

// VisitValues exists to run the visitFn on each value currently in the hash table.
func (b *BinaryMemoTable) VisitValues(start int, visitFn func([]byte)) {
	for i := int(start); i < b.Size(); i++ {
		visitFn(b.Value(i))
	}
}

// Release decreases the reference count and frees owned buffers when it
// reaches 0. Safe to call from multiple goroutines simultaneously.
func (b *BinaryMemoTable) Release() {
	if b.refCount.Add(-1) == 0 {
		if b.dataBuf != nil {
			b.dataBuf.Release()
			b.dataBuf = nil
		}
		b.data = nil
		b.offsets = nil
		b.tbl = nil
	}
}

// Retain increases the ref count, it is safe to call it from multiple goroutines
// simultaneously.
func (b *BinaryMemoTable) Retain() { b.refCount.Add(1) }

// ValuesSize returns the current total size of all the raw bytes that have been inserted
// into the memotable so far.
func (b *BinaryMemoTable) ValuesSize() int { return len(b.data) }
