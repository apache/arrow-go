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

package dictutils

import (
	"errors"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/internal/utils/maphash"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

type Kind int8

const (
	KindNew Kind = iota
	KindDelta
	KindReplacement
)

type FieldPos struct {
	parent       *FieldPos
	index, depth int32
}

func NewFieldPos() FieldPos { return FieldPos{index: -1} }

func (f *FieldPos) Child(index int32) FieldPos {
	return FieldPos{parent: f, index: index, depth: f.depth + 1}
}

func (f *FieldPos) Path() []int32 {
	path := make([]int32, f.depth)
	cur := f
	for i := f.depth - 1; i >= 0; i-- {
		path[i] = int32(cur.index)
		cur = cur.parent
	}
	return path
}

type Mapper struct {
	pathToID map[uint64]int64
	hasher   maphash.MapHash
}

func (d *Mapper) NumDicts() int {
	unique := make(map[int64]bool)
	for _, id := range d.pathToID {
		unique[id] = true
	}
	return len(unique)
}

func (d *Mapper) AddField(id int64, fieldPath []int32) error {
	d.hasher.Write(arrow.Int32Traits.CastToBytes(fieldPath))
	defer d.hasher.Reset()

	sum := d.hasher.Sum64()
	if _, ok := d.pathToID[sum]; ok {
		return errors.New("field already mapped to id")
	}

	d.pathToID[sum] = id
	return nil
}

func (d *Mapper) GetFieldID(fieldPath []int32) (int64, error) {
	d.hasher.Write(arrow.Int32Traits.CastToBytes(fieldPath))
	defer d.hasher.Reset()

	id, ok := d.pathToID[d.hasher.Sum64()]
	if !ok {
		return -1, errors.New("arrow/ipc: dictionary field not found")
	}
	return id, nil
}

func (d *Mapper) NumFields() int {
	return len(d.pathToID)
}

func (d *Mapper) InsertPath(pos FieldPos) {
	id := len(d.pathToID)
	d.hasher.Write(arrow.Int32Traits.CastToBytes(pos.Path()))

	d.pathToID[d.hasher.Sum64()] = int64(id)
	d.hasher.Reset()
}

func (d *Mapper) ImportField(pos FieldPos, field arrow.Field) {
	dt := field.Type
	if dt.ID() == arrow.EXTENSION {
		dt = dt.(arrow.ExtensionType).StorageType()
	}

	if dt.ID() == arrow.DICTIONARY {
		d.InsertPath(pos)
		// import nested dicts
		if nested, ok := dt.(*arrow.DictionaryType).ValueType.(arrow.NestedType); ok {
			d.ImportFields(pos, nested.Fields())
		}
		return
	}

	if nested, ok := dt.(arrow.NestedType); ok {
		d.ImportFields(pos, nested.Fields())
	}
}

func (d *Mapper) ImportFields(pos FieldPos, fields []arrow.Field) {
	for i := range fields {
		d.ImportField(pos.Child(int32(i)), fields[i])
	}
}

func (d *Mapper) ImportSchema(schema *arrow.Schema) {
	d.pathToID = make(map[uint64]int64)
	// This code path intentionally avoids calling ImportFields with
	// schema.Fields to avoid allocations.
	pos := NewFieldPos()
	for i := 0; i < schema.NumFields(); i++ {
		d.ImportField(pos.Child(int32(i)), schema.Field(i))
	}
}

func hasUnresolvedNestedDict(data arrow.ArrayData) bool {
	d := data.(*array.Data)
	if d.DataType().ID() == arrow.DICTIONARY {
		if d.Dictionary().(*array.Data) == nil {
			return true
		}
		if hasUnresolvedNestedDict(d.Dictionary()) {
			return true
		}
	}
	for _, c := range d.Children() {
		if hasUnresolvedNestedDict(c) {
			return true
		}
	}
	return false
}

type dictpair struct {
	ID   int64
	Dict arrow.Array
}

type dictCollector struct {
	dictionaries []dictpair
	mapper       *Mapper
}

func (d *dictCollector) visitChildren(pos FieldPos, typ arrow.DataType, arr arrow.Array) error {
	for i, c := range arr.Data().Children() {
		child := array.MakeFromData(c)
		defer child.Release()
		if err := d.visit(pos.Child(int32(i)), child); err != nil {
			return err
		}
	}
	return nil
}

func (d *dictCollector) visit(pos FieldPos, arr arrow.Array) error {
	dt := arr.DataType()
	if dt.ID() == arrow.EXTENSION {
		dt = dt.(arrow.ExtensionType).StorageType()
		arr = arr.(array.ExtensionArray).Storage()
	}

	if dt.ID() == arrow.DICTIONARY {
		dictarr := arr.(*array.Dictionary)
		dict := dictarr.Dictionary()

		// traverse the dictionary to first gather any nested dictionaries
		// so they appear in the output before their respective parents
		dictType := dt.(*arrow.DictionaryType)
		d.visitChildren(pos, dictType.ValueType, dict)

		id, err := d.mapper.GetFieldID(pos.Path())
		if err != nil {
			return err
		}
		dict.Retain()
		d.dictionaries = append(d.dictionaries, dictpair{ID: id, Dict: dict})
		return nil
	}
	return d.visitChildren(pos, dt, arr)
}

func (d *dictCollector) collect(batch arrow.RecordBatch) error {
	var (
		pos    = NewFieldPos()
		schema = batch.Schema()
	)
	d.dictionaries = make([]dictpair, 0, d.mapper.NumFields())
	for i := range schema.Fields() {
		if err := d.visit(pos.Child(int32(i)), batch.Column(i)); err != nil {
			return err
		}
	}
	return nil
}

type dictMap map[int64][]arrow.ArrayData
type dictTypeMap map[int64]arrow.DataType

type Memo struct {
	Mapper  Mapper
	dict2id map[arrow.ArrayData]int64

	id2type dictTypeMap
	id2dict dictMap // map of dictionary ID to dictionary array
	// dictionaries built by appendDeltas, whose buffers it may grow in place
	grown map[int64]arrow.ArrayData
}

func NewMemo() Memo {
	return Memo{
		dict2id: make(map[arrow.ArrayData]int64),
		id2dict: make(dictMap),
		id2type: make(dictTypeMap),
		grown:   make(map[int64]arrow.ArrayData),
		Mapper: Mapper{
			pathToID: make(map[uint64]int64),
		},
	}
}

func (memo *Memo) Len() int { return len(memo.id2dict) }

func (memo *Memo) Clear() {
	for id, v := range memo.id2dict {
		delete(memo.id2dict, id)
		delete(memo.grown, id)
		for _, d := range v {
			delete(memo.dict2id, d)
			d.Release()
		}
	}
}

func (memo *Memo) reify(id int64, mem memory.Allocator) (arrow.ArrayData, error) {
	v, ok := memo.id2dict[id]
	if !ok {
		return nil, fmt.Errorf("arrow/ipc: no dictionaries found for id=%d", id)
	}

	if len(v) == 1 {
		return v[0], nil
	}

	// there are deltas we need to concatenate them with the first dictionary
	toCombine := make([]arrow.Array, 0, len(v))
	// NOTE: at this point the dictionary data may not be trusted. it needs to
	// be validated as concatenation can crash on invalid or corrupted data.
	for _, data := range v {
		if hasUnresolvedNestedDict(data) {
			return nil, fmt.Errorf("arrow/ipc: delta dict with unresolved nested dictionary not implemented")
		}
		arr := array.MakeFromData(data)
		defer arr.Release()

		toCombine = append(toCombine, arr)
	}

	merged := appendDeltas(toCombine, v[0] == memo.grown[id], mem)
	if merged != nil {
		memo.grown[id] = merged
	} else {
		delete(memo.grown, id)
		combined, err := array.Concatenate(toCombine, mem)
		if err != nil {
			return nil, err
		}
		defer combined.Release()
		merged = combined.Data()
		merged.Retain()
	}

	memo.id2dict[id] = []arrow.ArrayData{merged}
	for _, data := range v {
		data.Release()
	}
	return merged, nil
}

// appendDeltas is array.Concatenate for dictionaries that keep receiving
// deltas. When arrs[0] is an earlier result (grown), it writes the deltas in the
// spare room after it instead of copying the whole dictionary again, and makes
// new room when there is not enough. Bytes that an earlier result refers to are never
// written, so batches that still use it are not affected.
//
// It returns nil for anything but fixed-width and binary values without a
// validity bitmap, and for malformed data, which is left to Concatenate.
func appendDeltas(arrs []arrow.Array, grown bool, mem memory.Allocator) arrow.ArrayData {
	dt := arrs[0].DataType()
	offsetWidth, valueWidth, numBuffers := 0, 0, 3
	switch dt.ID() {
	case arrow.STRING, arrow.BINARY:
		offsetWidth = arrow.Int32SizeBytes
	case arrow.LARGE_STRING, arrow.LARGE_BINARY:
		offsetWidth = arrow.Int64SizeBytes
	case arrow.DICTIONARY, arrow.EXTENSION:
		return nil
	default:
		fw, ok := dt.(arrow.FixedWidthDataType)
		if !ok || fw.BitWidth() <= 0 || fw.BitWidth()%8 != 0 {
			return nil
		}
		valueWidth, numBuffers = fw.BitWidth()/8, 2
	}

	length := 0
	for _, arr := range arrs {
		data := arr.Data()
		if bufs := data.Buffers(); len(bufs) != numBuffers || bufs[0] != nil || data.NullN() != 0 ||
			data.Offset() < 0 || data.Len() < 0 || !arrow.TypeEqual(dt, arr.DataType()) {
			return nil
		}
		length += arr.Len()
	}

	var offsets, values *memory.Buffer
	deltas := arrs
	if grown {
		bufs := arrs[0].Data().Buffers()
		offsets, values = bufs[1], bufs[numBuffers-1]
		deltas = arrs[1:]
	}

	// Collect the referenced bytes first, so that nothing is written if one of
	// the deltas turns out to be malformed.
	chunks := make([][]byte, len(deltas))
	size := 0
	for i, arr := range deltas {
		if arr.Len() == 0 {
			continue
		}
		data := arr.Data()
		bufs, start, end := data.Buffers(), int64(data.Offset()), int64(data.Offset()+data.Len())
		if offsetWidth != 0 {
			start, end = binaryOffset(bufs[1], offsetWidth, start), binaryOffset(bufs[1], offsetWidth, end)
		} else {
			start, end = start*int64(valueWidth), end*int64(valueWidth)
		}
		if start == end {
			continue // only empty strings, which need no value buffer
		}
		buf := bufs[numBuffers-1]
		if buf == nil || start < 0 || start > end || end > int64(buf.Len()) {
			return nil
		}
		chunks[i] = buf.Bytes()[start:end]
		size += len(chunks[i])
	}
	base := 0
	if values != nil {
		base = values.Len()
	}
	if offsetWidth == arrow.Int32SizeBytes && int64(base)+int64(size) > math.MaxInt32 {
		return nil
	}

	newValues, dst := growBuffer(values, size, mem)
	defer newValues.Release()
	for _, chunk := range chunks {
		dst = dst[copy(dst, chunk):]
	}
	if offsetWidth == 0 {
		return array.NewData(dt, length, []*memory.Buffer{nil, newValues}, nil, 0, 0)
	}

	newLength := length
	if grown {
		newLength -= arrs[0].Len()
	} else {
		newLength++ // the first offset
	}
	newOffsets, dst := growBuffer(offsets, newLength*offsetWidth, mem)
	defer newOffsets.Release()
	if !grown {
		clear(dst[:offsetWidth])
		dst = dst[offsetWidth:]
	}
	for i, arr := range deltas {
		if arr.Len() == 0 {
			continue
		}
		data := arr.Data()
		src := data.Buffers()[1].Bytes()[data.Offset()*offsetWidth:][:(data.Len()+1)*offsetWidth]
		if offsetWidth == arrow.Int32SizeBytes {
			appendOffsets(arrow.Int32Traits.CastFromBytes(dst), arrow.Int32Traits.CastFromBytes(src), int32(base))
		} else {
			appendOffsets(arrow.Int64Traits.CastFromBytes(dst), arrow.Int64Traits.CastFromBytes(src), int64(base))
		}
		dst = dst[data.Len()*offsetWidth:]
		base += len(chunks[i])
	}
	return array.NewData(dt, length, []*memory.Buffer{nil, newOffsets, newValues}, nil, 0, 0)
}

func binaryOffset(buf *memory.Buffer, width int, i int64) int64 {
	if width == arrow.Int32SizeBytes {
		return int64(arrow.Int32Traits.CastFromBytes(buf.Bytes())[i])
	}
	return arrow.Int64Traits.CastFromBytes(buf.Bytes())[i]
}

// appendOffsets writes the end offsets of src, moved to start at base.
func appendOffsets[T int32 | int64](dst, src []T, base T) {
	base -= src[0]
	for i, offset := range src[1:] {
		dst[i] = offset + base
	}
}

// growBuffer returns a buffer that has n more bytes than buf, and those bytes.
// buf is nil or an earlier result, which is a slice of a larger buffer. That
// one is shared when it has enough room and copied to one of at least twice
// the size otherwise.
func growBuffer(buf *memory.Buffer, n int, mem memory.Allocator) (*memory.Buffer, []byte) {
	used := 0
	var room *memory.Buffer
	if buf != nil {
		used, room = buf.Len(), buf.Parent()
	}
	if room == nil || room.Len()-used < n {
		size := used + n
		if room != nil {
			size = max(size, 2*room.Len())
		}
		room = memory.NewResizableBuffer(mem)
		defer room.Release()
		room.Resize(size)
		if buf != nil {
			copy(room.Bytes(), buf.Bytes())
		}
	}
	out := memory.SliceBuffer(room, 0, used+n)
	return out, out.Bytes()[used:]
}

func (memo *Memo) Dict(id int64, mem memory.Allocator) (arrow.ArrayData, error) {
	return memo.reify(id, mem)
}

func (memo *Memo) AddType(id int64, typ arrow.DataType) error {
	if existing, dup := memo.id2type[id]; dup && !arrow.TypeEqual(existing, typ) {
		return fmt.Errorf("arrow/ipc: conflicting dictionary types for id %d", id)
	}

	memo.id2type[id] = typ
	return nil
}

func (memo *Memo) Type(id int64) (arrow.DataType, bool) {
	t, ok := memo.id2type[id]
	return t, ok
}

// func (memo *dictMemo) ID(v arrow.Array) int64 {
// 	id, ok := memo.dict2id[v]
// 	if ok {
// 		return id
// 	}

// 	v.Retain()
// 	id = int64(len(memo.dict2id))
// 	memo.dict2id[v] = id
// 	memo.id2dict[id] = v
// 	return id
// }

func (memo Memo) HasDict(v arrow.ArrayData) bool {
	_, ok := memo.dict2id[v]
	return ok
}

func (memo Memo) HasID(id int64) bool {
	_, ok := memo.id2dict[id]
	return ok
}

func (memo *Memo) Add(id int64, v arrow.ArrayData) {
	if _, dup := memo.id2dict[id]; dup {
		panic(fmt.Errorf("arrow/ipc: duplicate id=%d", id))
	}
	v.Retain()
	memo.id2dict[id] = []arrow.ArrayData{v}
	memo.dict2id[v] = id
}

func (memo *Memo) AddDelta(id int64, v arrow.ArrayData) {
	d, ok := memo.id2dict[id]
	if !ok {
		panic(fmt.Errorf("arrow/ipc: adding delta to non-existing id=%d", id))
	}
	v.Retain()
	memo.id2dict[id] = append(d, v)
}

// AddOrReplace puts the provided dictionary into the memo table. If it
// already exists, then the new data will replace it. Otherwise it is added
// to the memo table.
func (memo *Memo) AddOrReplace(id int64, v arrow.ArrayData) bool {
	d, ok := memo.id2dict[id]
	if ok {
		// replace the dictionary and release any existing ones
		for _, dict := range d {
			dict.Release()
		}
		d[0] = v
		d = d[:1]
		delete(memo.grown, id)
	} else {
		d = []arrow.ArrayData{v}
	}
	v.Retain()
	memo.id2dict[id] = d
	return !ok
}

func CollectDictionaries(batch arrow.RecordBatch, mapper *Mapper) (out []dictpair, err error) {
	collector := dictCollector{mapper: mapper}
	err = collector.collect(batch)
	out = collector.dictionaries
	return
}

func ResolveFieldDict(memo *Memo, data arrow.ArrayData, pos FieldPos, mem memory.Allocator) error {
	typ := data.DataType()
	if typ.ID() == arrow.EXTENSION {
		typ = typ.(arrow.ExtensionType).StorageType()
	}
	if typ.ID() == arrow.DICTIONARY {
		id, err := memo.Mapper.GetFieldID(pos.Path())
		if err != nil {
			return err
		}
		dictData, err := memo.Dict(id, mem)
		if err != nil {
			return err
		}
		// dictData may already be in use by another record batch. Don't write to
		// it again when its nested dictionaries are already set.
		if d := data.(*array.Data); d.Dictionary() != dictData {
			d.SetDictionary(dictData)
		}
		if err := ResolveFieldDict(memo, dictData, pos, mem); err != nil {
			return err
		}
	}
	return ResolveDictionaries(memo, data.Children(), pos, mem)
}

func ResolveDictionaries(memo *Memo, cols []arrow.ArrayData, parentPos FieldPos, mem memory.Allocator) error {
	for i, c := range cols {
		if c == nil {
			continue
		}
		if err := ResolveFieldDict(memo, c, parentPos.Child(int32(i)), mem); err != nil {
			return err
		}
	}
	return nil
}
