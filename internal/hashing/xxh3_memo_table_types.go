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

package hashing

import (
	"math"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/internal/utils"
)

type fixedLenMemoTypes interface {
	int8 | uint8 | int16 | uint16 | int32 |
		uint32 | int64 | uint64 | float32 | float64
}

type payload[T fixedLenMemoTypes] struct {
	val     T
	memoIdx int32
}

type entry[T fixedLenMemoTypes] struct {
	h       uint64
	payload payload[T]
}

func (e entry[T]) Valid() bool { return e.h != sentinel }

type HashTable[T fixedLenMemoTypes] struct {
	cap     uint64
	capMask uint64
	size    uint64

	entries []entry[T]
}

func nextHashTableCap(cap uint64) uint64 {
	if cap <= 32 {
		return 32
	}
	return uint64(bitutil.NextPowerOf2(int(cap - 1)))
}

func NewHashTable[T fixedLenMemoTypes](cap uint64) *HashTable[T] {
	initCap := nextHashTableCap(cap)
	return &HashTable[T]{
		cap:     initCap,
		capMask: initCap - 1,
		size:    0,
		entries: make([]entry[T], initCap),
	}
}

func (h *HashTable[T]) Reset(cap uint64) {
	h.cap = nextHashTableCap(cap)
	h.capMask = h.cap - 1
	h.size = 0
	h.entries = make([]entry[T], h.cap)
}

func (h *HashTable[T]) Truncate(size uint64) {
	truncated := NewHashTable[T](size*uint64(loadFactor) + 1)
	h.VisitEntries(func(e *entry[T]) {
		if uint64(e.payload.memoIdx) >= size {
			return
		}
		idx := truncated.lookupEmpty(e.h, truncated.capMask)
		truncated.Insert(&truncated.entries[idx], e.h, e.payload.val, e.payload.memoIdx)
	})
	*h = *truncated
}

func (h *HashTable[T]) CopyValues(out []T) {
	h.CopyValuesSubset(0, out)
}

func (h *HashTable[T]) CopyValuesSubset(start int, out []T) {
	h.VisitEntries(func(e *entry[T]) {
		idx := e.payload.memoIdx - int32(start)
		if idx >= 0 {
			out[idx] = e.payload.val
		}
	})
}

func (h *HashTable[T]) WriteOut(out []byte) {
	h.WriteOutSubset(0, out)
}

func (h *HashTable[T]) WriteOutSubset(start int, out []byte) {
	data := arrow.GetData[T](out)
	h.VisitEntries(func(e *entry[T]) {
		idx := e.payload.memoIdx - int32(start)
		if idx >= 0 {
			data[idx] = utils.ToLE(e.payload.val)
		}
	})
}

const perturbShift uint64 = 5

func fixHash(v uint64) uint64 {
	if v == sentinel {
		return 42
	}
	return v
}

func valuesEqual[T fixedLenMemoTypes](a, b T) bool {
	// Compile-time integer vs. float check, constant-folded per type (integer 1/2 == 0, float 1/2 == 0.5).
	if T(1)/T(2) == 0 {
		return a == b
	}
	return math.Float64bits(float64(a)) == math.Float64bits(float64(b)) || (a != a && b != b)
}

func (h *HashTable[T]) needUpsize() bool { return h.size*uint64(loadFactor) >= h.cap }

func (h *HashTable[T]) lookupEmpty(v uint64, szMask uint64) uint64 {
	v = fixHash(v)
	entries := h.entries
	idx := v & szMask
	perturb := (v >> perturbShift) + 1

	for entries[idx].h != sentinel {
		idx = (idx + perturb) & szMask
		perturb = (perturb >> perturbShift) + 1
	}
	return idx
}

func (h *HashTable[T]) lookupValue(v uint64, val T) (*entry[T], bool) {
	v = fixHash(v)
	entries := h.entries
	capMask := h.capMask
	idx := v & capMask
	perturb := (v >> perturbShift) + 1

	for {
		e := &entries[idx]
		if e.h == v && valuesEqual(e.payload.val, val) {
			return e, true
		}

		if e.h == sentinel {
			return e, false
		}

		// perturbation logic inspired from CPython's set/dict object
		// the goal is that all 64 bits of unmasked hash value eventually
		// participate in the probing sequence, to minimize clustering
		idx = (idx + perturb) & capMask
		perturb = (perturb >> perturbShift) + 1
	}
}

func (h *HashTable[T]) upsize(newcap uint64) error {
	newMask := newcap - 1

	oldEntries := h.entries
	h.entries = make([]entry[T], newcap)
	for _, e := range oldEntries {
		if e.Valid() {
			idx := h.lookupEmpty(e.h, newMask)
			h.entries[idx] = e
		}
	}
	h.cap, h.capMask = newcap, newMask
	return nil
}

func (h *HashTable[T]) Insert(e *entry[T], v uint64, val T, memoIdx int32) error {
	e.h = fixHash(v)
	e.payload.val = val
	e.payload.memoIdx = memoIdx
	h.size++

	if h.needUpsize() {
		h.upsize(h.cap * uint64(loadFactor) * 2)
	}
	return nil
}

func (h *HashTable[T]) VisitEntries(visit func(*entry[T])) {
	for _, e := range h.entries {
		if e.Valid() {
			visit(&e)
		}
	}
}

type Table[T fixedLenMemoTypes] struct {
	tbl     *HashTable[T]
	nullIdx int32
}

func NewMemoTable[T fixedLenMemoTypes](num int64) *Table[T] {
	return &Table[T]{tbl: NewHashTable[T](uint64(num)), nullIdx: KeyNotFound}
}

func (t *Table[T]) TypeTraits() TypeTraits { return typeTraits[T]{} }

func (t *Table[T]) Reset() {
	t.tbl.Reset(32)
	t.nullIdx = KeyNotFound
}

func (t *Table[T]) Truncate(size int) {
	if size < 0 {
		panic("cannot truncate a memo table to a negative size")
	}
	if size >= t.Size() {
		return
	}
	t.tbl.Truncate(uint64(size))
	if t.nullIdx >= int32(size) {
		t.nullIdx = KeyNotFound
	}
}

func (t *Table[T]) Size() int {
	sz := int(t.tbl.size)
	if _, ok := t.GetNull(); ok {
		sz++
	}

	return sz
}

func (t *Table[T]) GetNull() (int, bool) {
	return int(t.nullIdx), t.nullIdx != KeyNotFound
}

func (t *Table[T]) GetOrInsertNull() (idx int, found bool) {
	idx, found = t.GetNull()
	if !found {
		idx = t.Size()
		t.nullIdx = int32(idx)
	}
	return
}

func (t *Table[T]) CopyValues(out any) {
	t.CopyValuesSubset(0, out)
}

func (t *Table[T]) CopyValuesSubset(start int, out any) {
	t.tbl.CopyValuesSubset(start, out.([]T))
}

func (t *Table[T]) WriteOut(out []byte) {
	t.tbl.CopyValues(arrow.GetData[T](out))
}

func (t *Table[T]) WriteOutSubset(start int, out []byte) {
	t.tbl.CopyValuesSubset(start, arrow.GetData[T](out))
}

func (t *Table[T]) WriteOutLE(out []byte) {
	t.tbl.WriteOut(out)
}

func (t *Table[T]) WriteOutSubsetLE(start int, out []byte) {
	t.tbl.WriteOutSubset(start, out)
}

func (t *Table[T]) Exists(val T) bool {
	h := hash(val)
	_, ok := t.tbl.lookupValue(h, val)
	return ok
}

func (t *Table[T]) Get(val any) (int, bool) {
	z := val.(T)

	h := hash(z)
	if e, ok := t.tbl.lookupValue(h, z); ok {
		return int(e.payload.memoIdx), true
	}
	return KeyNotFound, false
}

func (t *Table[T]) GetOrInsert(val any) (idx int, found bool, err error) {
	return t.InsertOrGet(val.(T))
}

func (t *Table[T]) InsertOrGet(val T) (idx int, found bool, err error) {
	h := hash(val)
	tbl := t.tbl
	v := fixHash(h)
	entries := tbl.entries
	capMask := tbl.capMask
	slot := v & capMask
	perturb := (v >> perturbShift) + 1

	for {
		e := &entries[slot]
		if e.h == v && valuesEqual(e.payload.val, val) {
			return int(e.payload.memoIdx), true, nil
		}
		if e.h == sentinel {
			idx = t.Size()
			tbl.Insert(e, h, val, int32(idx))
			return idx, false, nil
		}
		slot = (slot + perturb) & capMask
		perturb = (perturb >> perturbShift) + 1
	}
}

func (t *Table[T]) GetOrInsertBytes(val []byte) (idx int, found bool, err error) {
	panic("unimplemented")
}

type Int8MemoTable = Table[int8]
type Uint8MemoTable = Table[uint8]
type Int16MemoTable = Table[int16]
type Uint16MemoTable = Table[uint16]
type Int32MemoTable = Table[int32]
type Uint32MemoTable = Table[uint32]
type Int64MemoTable = Table[int64]
type Uint64MemoTable = Table[uint64]
type Float32MemoTable = Table[float32]
type Float64MemoTable = Table[float64]

type typeTraits[T fixedLenMemoTypes] struct{}

func (typeTraits[T]) BytesRequired(n int) int {
	return n * int(unsafe.Sizeof(T(0)))
}
