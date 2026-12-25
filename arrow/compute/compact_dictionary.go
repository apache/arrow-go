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

//go:build go1.23

package compute

import (
	"bytes"
	"context"
	"fmt"
	"hash/maphash"
	"math"
	"math/bits"
	"reflect"
	"slices"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

var (
	compactDictionaryDoc = FunctionDoc{
		Summary: "Remove unreferenced dictionary values and remap indices",
		Description: `Drop entries from a dictionary-encoded array's dictionary that are not
referenced by any non-null index, remapping indices in ascending dictionary
order to preserve dictionary ordering. When entries are dropped, dictionary
values are compacted via array_take, so value types without a take kernel
(such as string/binary view, list view, sparse union, or run-end encoded)
return ErrNotImplemented.`,
		ArgNames: []string{"input"},
	}

	compactDictionaryMetaFunc = NewMetaFunction("compact_dictionary", Unary(), compactDictionaryDoc,
		func(ctx context.Context, _ FunctionOptions, args ...Datum) (Datum, error) {
			return CompactDictionary(ctx, args[0])
		})
)

// RegisterVectorDictionary registers dictionary vector functions such as
// compact_dictionary.
func RegisterVectorDictionary(reg FunctionRegistry) {
	reg.AddFunction(compactDictionaryMetaFunc, false)
}

// CompactDictionary removes unreferenced entries from a dictionary-encoded
// ArrayDatum or ChunkedDatum and remaps its indices in ascending order.
// If every dictionary entry is already referenced, the input is returned
// unchanged without copying buffers. When entries are dropped, dictionary
// values are compacted via array_take, so value types without a take kernel
// return arrow.ErrNotImplemented.
func CompactDictionary(ctx context.Context, input Datum) (Datum, error) {
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	if input == nil {
		return nil, fmt.Errorf("%w: compact_dictionary input datum is nil", arrow.ErrInvalid)
	}
	switch d := input.(type) {
	case *ArrayDatum:
		if d == nil || isNilArrayData(d.Value) {
			return nil, fmt.Errorf("%w: compact_dictionary array datum is nil", arrow.ErrInvalid)
		}
		outData, changed, err := compactDictionaryData(ctx, d.Value, nil)
		if err != nil {
			return nil, err
		}
		if !changed {
			d.Value.Retain()
			return &ArrayDatum{Value: d.Value}, nil
		}
		return &ArrayDatum{Value: outData}, nil
	case *ChunkedDatum:
		if d == nil || d.Value == nil {
			return nil, fmt.Errorf("%w: compact_dictionary chunked datum is nil", arrow.ErrInvalid)
		}
		return compactChunkedDictionary(ctx, d.Value)
	default:
		return nil, fmt.Errorf("%w: compact_dictionary does not support datum type %T", arrow.ErrNotImplemented, input)
	}
}

func compactChunkedDictionary(ctx context.Context, chunked *arrow.Chunked) (Datum, error) {
	if _, err := validateDictionaryType(chunked.DataType()); err != nil {
		return nil, err
	}
	chunks := chunked.Chunks()
	var cache *chunkDictCache
	if len(chunks) > 1 {
		cache = newChunkDictCache()
		defer cache.release()
	}

	var outChunks []arrow.Array
	defer func() {
		for _, c := range outChunks {
			if c != nil {
				c.Release()
			}
		}
	}()

	for i, chunk := range chunks {
		if err := checkContext(ctx); err != nil {
			return nil, err
		}
		dictChunk, ok := chunk.(*array.Dictionary)
		if !ok || dictChunk == nil || isNilArrayData(dictChunk.Data()) {
			return nil, fmt.Errorf("%w: chunk %d is not a dictionary array", arrow.ErrInvalid, i)
		}
		outData, changed, err := compactDictionaryData(ctx, dictChunk.Data(), cache)
		if err != nil {
			return nil, err
		}
		if !changed {
			if outChunks != nil {
				chunk.Retain()
				outChunks[i] = chunk
			}
			continue
		}
		if outChunks == nil {
			outChunks = make([]arrow.Array, len(chunks))
			for j := range i {
				chunks[j].Retain()
				outChunks[j] = chunks[j]
			}
		}
		outChunks[i] = array.NewDictionaryData(outData)
		outData.Release()
	}

	if outChunks == nil {
		chunked.Retain()
		return &ChunkedDatum{Value: chunked}, nil
	}
	return &ChunkedDatum{Value: arrow.NewChunked(chunked.DataType(), outChunks)}, nil
}

// CompactDictionaryArray removes unreferenced entries from a dictionary array
// and remaps its indices in ascending order. If unchanged, input is retained
// and returned directly without copying. When entries are dropped, dictionary
// values are compacted via array_take, so value types without a take kernel
// return arrow.ErrNotImplemented.
func CompactDictionaryArray(ctx context.Context, input *array.Dictionary) (*array.Dictionary, error) {
	if err := checkContext(ctx); err != nil {
		return nil, err
	}
	if input == nil || isNilArrayData(input.Data()) {
		return nil, fmt.Errorf("%w: compact_dictionary input array is nil", arrow.ErrInvalid)
	}
	outData, changed, err := compactDictionaryData(ctx, input.Data(), nil)
	if err != nil {
		return nil, err
	}
	if !changed {
		input.Retain()
		return input, nil
	}
	defer outData.Release()
	return array.NewDictionaryData(outData), nil
}

func validateDictionaryDataLayout(data arrow.ArrayData) (*arrow.DictionaryType, *array.Data, error) {
	if isNilArrayData(data) {
		return nil, nil, fmt.Errorf("%w: dictionary array data is nil", arrow.ErrInvalid)
	}
	dt, err := validateDictionaryType(data.DataType())
	if err != nil {
		return nil, nil, err
	}
	length, offset := data.Len(), data.Offset()
	if length < 0 || offset < 0 || uint64(offset)+uint64(length) > uint64(math.MaxInt) {
		return nil, nil, fmt.Errorf("%w: invalid dictionary offset %d or length %d", arrow.ErrInvalid, offset, length)
	}
	bufs := data.Buffers()
	if len(bufs) != 2 || len(data.Children()) != 0 {
		return nil, nil, fmt.Errorf("%w: invalid dictionary layout (buffers=%d, children=%d)", arrow.ErrInvalid, len(bufs), len(data.Children()))
	}
	nulls := data.NullN()
	if nulls != array.UnknownNullCount && (nulls < 0 || nulls > length) {
		return nil, nil, fmt.Errorf("%w: invalid null count %d for length %d", arrow.ErrInvalid, nulls, length)
	}
	if bufs[0] == nil && nulls > 0 {
		return nil, nil, fmt.Errorf("%w: non-zero null count %d with nil validity bitmap", arrow.ErrInvalid, nulls)
	}
	if bufs[0] != nil && bufs[0].Len() < bytesForBits(offset+length) {
		return nil, nil, fmt.Errorf("%w: validity bitmap buffer too small", arrow.ErrInvalid)
	}
	elemSize := uint64(dt.IndexType.(arrow.FixedWidthDataType).Bytes())
	end := uint64(offset) + uint64(length)
	if (length > 0 && bufs[1] == nil) ||
		(bufs[1] != nil && (end > uint64(math.MaxInt)/elemSize || uint64(bufs[1].Len()) < end*elemSize)) {
		return nil, nil, fmt.Errorf("%w: dictionary index buffer too small", arrow.ErrInvalid)
	}

	rawDict := data.Dictionary()
	if isNilArrayData(rawDict) {
		if length == 0 {
			return dt, nil, nil
		}
		return nil, nil, fmt.Errorf("%w: missing dictionary values", arrow.ErrInvalid)
	}
	dictData, ok := rawDict.(*array.Data)
	if !ok || isNilDataType(dictData.DataType()) || !arrow.TypeEqual(dictData.DataType(), dt.ValueType) {
		return nil, nil, fmt.Errorf("%w: missing or mismatched dictionary values", arrow.ErrInvalid)
	}
	if dictData.Len() < 0 || dictData.Offset() < 0 {
		return nil, nil, fmt.Errorf("%w: invalid dictionary values length or offset", arrow.ErrInvalid)
	}
	if dt.ValueType.ID() == arrow.DICTIONARY {
		if _, _, err := validateDictionaryDataLayout(dictData); err != nil {
			return nil, nil, err
		}
	}
	return dt, dictData, nil
}

func compactDictionaryData(ctx context.Context, data arrow.ArrayData, cache *chunkDictCache) (*array.Data, bool, error) {
	if err := checkContext(ctx); err != nil {
		return nil, false, err
	}
	dt, dictData, err := validateDictionaryDataLayout(data)
	if err != nil {
		return nil, false, err
	}
	if dictData == nil {
		return compactNestedIfUnchanged(ctx, data, dt, nil, cache)
	}

	mem := GetAllocator(ctx)
	switch dt.IndexType.ID() {
	case arrow.INT8:
		return compactDictionaryTyped[int8](ctx, mem, data, dt, dictData, cache)
	case arrow.INT16:
		return compactDictionaryTyped[int16](ctx, mem, data, dt, dictData, cache)
	case arrow.INT32:
		return compactDictionaryTyped[int32](ctx, mem, data, dt, dictData, cache)
	case arrow.INT64:
		return compactDictionaryTyped[int64](ctx, mem, data, dt, dictData, cache)
	case arrow.UINT8:
		return compactDictionaryTyped[uint8](ctx, mem, data, dt, dictData, cache)
	case arrow.UINT16:
		return compactDictionaryTyped[uint16](ctx, mem, data, dt, dictData, cache)
	case arrow.UINT32:
		return compactDictionaryTyped[uint32](ctx, mem, data, dt, dictData, cache)
	case arrow.UINT64:
		return compactDictionaryTyped[uint64](ctx, mem, data, dt, dictData, cache)
	default:
		return nil, false, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, dt.IndexType)
	}
}

func compactDictionaryTyped[T arrow.IntType | arrow.UintType](
	ctx context.Context, mem memory.Allocator, data arrow.ArrayData, dt *arrow.DictionaryType, dictData *array.Data, cache *chunkDictCache,
) (*array.Data, bool, error) {
	length, offset, dictLen := data.Len(), data.Offset(), dictData.Len()
	nullBuf, idxBuf := data.Buffers()[0], data.Buffers()[1]
	elemSize := uint64(unsafe.Sizeof(T(0)))

	var indices []T
	if length > 0 {
		indices = arrow.GetData[T](idxBuf.Bytes())[offset : offset+length]
	}

	hasNulls := nullBuf != nil && data.NullN() != 0
	var nullBytes []byte
	if hasNulls {
		nullBytes = nullBuf.Bytes()
	}

	var validCount int
	minKey, maxKey := uint64(dictLen), uint64(0)
	for i, v := range indices {
		if i&4095 == 4095 {
			if err := checkContext(ctx); err != nil {
				return nil, false, err
			}
		}
		if hasNulls && bitutil.BitIsNotSet(nullBytes, offset+i) {
			continue
		}
		k := uint64(v)
		if k >= uint64(dictLen) {
			return nil, false, fmt.Errorf("%w: dictionary index %v out of bounds [0, %d)", arrow.ErrInvalid, v, dictLen)
		}
		if k < minKey {
			minKey = k
		}
		if k > maxKey {
			maxKey = k
		}
		validCount++
	}

	if validCount == 0 {
		if dictLen == 0 {
			return compactNestedIfUnchanged(ctx, data, dt, dictData, cache)
		}
		if err := checkContext(ctx); err != nil {
			return nil, false, err
		}
		var outDict *array.Data
		if cache != nil {
			var cacheKey dictCacheKey
			outDict, cacheKey = cache.lookup(dictData, 0, 0, 0, nil)
			if outDict == nil {
				emptyDict := array.MakeArrayOfNull(zeroingAllocator{mem}, dt.ValueType, 0)
				defer emptyDict.Release()
				outDict = emptyDict.Data().(*array.Data)
				cache.store(cacheKey, nil, outDict)
			}
		} else {
			emptyDict := array.MakeArrayOfNull(zeroingAllocator{mem}, dt.ValueType, 0)
			defer emptyDict.Release()
			outDict = emptyDict.Data().(*array.Data)
		}
		if length == 0 {
			return array.NewDataWithDictionary(dt, 0, []*memory.Buffer{nil, nil}, 0, 0, outDict), true, nil
		}
		outNullBuf := nullBuf
		if offset != 0 {
			bm := allocZeroed(mem, bytesForBits(length))
			defer bm.Release()
			outNullBuf = bm
		}
		outIdxBuf := allocZeroed(mem, length*int(elemSize))
		defer outIdxBuf.Release()
		return array.NewDataWithDictionary(dt, length, []*memory.Buffer{outNullBuf, outIdxBuf}, length, 0, outDict), true, nil
	}

	span := maxKey - minKey + 1
	useDense := span <= 4096 || (span <= uint64(validCount)*8 && span <= uint64(math.MaxInt)/elemSize)

	var (
		stackUsed [64]uint64
		used      []uint64
		remapMap  map[uint64]T
		usedCount int
	)
	if useDense {
		nWords := int((span-1)/64 + 1)
		if nWords <= len(stackUsed) {
			used = stackUsed[:nWords]
		} else {
			used = make([]uint64, nWords)
		}
		for i, v := range indices {
			if i&4095 == 4095 {
				if err := checkContext(ctx); err != nil {
					return nil, false, err
				}
			}
			if !hasNulls || bitutil.BitIsSet(nullBytes, offset+i) {
				rel := uint64(v) - minKey
				used[rel>>6] |= 1 << (rel & 63)
			}
		}
		for _, w := range used {
			usedCount += bits.OnesCount64(w)
		}
	} else {
		remapMap = make(map[uint64]T, min(validCount, 64))
		for i, v := range indices {
			if i&4095 == 4095 {
				if err := checkContext(ctx); err != nil {
					return nil, false, err
				}
			}
			if !hasNulls || bitutil.BitIsSet(nullBytes, offset+i) {
				remapMap[uint64(v)] = 0
			}
		}
		usedCount = len(remapMap)
	}

	if usedCount == dictLen {
		return compactNestedIfUnchanged(ctx, data, dt, dictData, cache)
	}

	if err := checkContext(ctx); err != nil {
		return nil, false, err
	}

	var (
		takeIdx arrow.Array
		remap   []T
	)
	if useDense {
		takeIdx, remap = buildDenseTakeIndices[T](mem, used, minKey, maxKey, usedCount)
	} else {
		takeIdx = buildSparseTakeIndices[T](mem, remapMap, maxKey)
	}
	defer takeIdx.Release()

	var (
		outDictData *array.Data
		cacheKey    dictCacheKey
		keptBytes   []byte
	)
	if cache != nil {
		keptBytes = takeIdx.Data().Buffers()[1].Bytes()
		outDictData, cacheKey = cache.lookup(dictData, minKey, maxKey, usedCount, keptBytes)
	}
	if outDictData == nil {
		dictArr := array.MakeFromData(dictData)
		defer dictArr.Release()

		takenDict, err := TakeArrayOpts(WithAllocator(ctx, zeroingAllocator{mem}), dictArr, takeIdx, TakeOptions{BoundsCheck: false})
		if err != nil {
			return nil, false, err
		}
		defer takenDict.Release()

		outDictData = takenDict.Data().(*array.Data)
		if dt.ValueType.ID() == arrow.DICTIONARY {
			compactedInner, innerChanged, err := compactDictionaryData(ctx, outDictData, cache)
			if err != nil {
				return nil, false, err
			}
			if innerChanged {
				defer compactedInner.Release()
				outDictData = compactedInner
			}
		}
		if cache != nil {
			cache.store(cacheKey, keptBytes, outDictData)
		}
	}

	outIdxBuf := memory.NewResizableBuffer(mem)
	defer outIdxBuf.Release()
	outIdxBuf.Resize(length * int(elemSize))
	outIndices := arrow.GetData[T](outIdxBuf.Bytes())
	if useDense {
		for i, v := range indices {
			if i&4095 == 4095 {
				if err := checkContext(ctx); err != nil {
					return nil, false, err
				}
			}
			if !hasNulls || bitutil.BitIsSet(nullBytes, offset+i) {
				outIndices[i] = remap[uint64(v)-minKey]
			} else {
				outIndices[i] = 0
			}
		}
	} else {
		for i, v := range indices {
			if i&4095 == 4095 {
				if err := checkContext(ctx); err != nil {
					return nil, false, err
				}
			}
			if !hasNulls || bitutil.BitIsSet(nullBytes, offset+i) {
				outIndices[i] = remapMap[uint64(v)]
			} else {
				outIndices[i] = 0
			}
		}
	}

	if err := checkContext(ctx); err != nil {
		return nil, false, err
	}

	nullCount := length - validCount
	var outNullBuf *memory.Buffer
	if nullCount > 0 {
		if offset == 0 {
			outNullBuf = nullBuf
		} else {
			bm := allocZeroed(mem, bytesForBits(length))
			defer bm.Release()
			bitutil.CopyBitmap(nullBytes, offset, length, bm.Bytes(), 0)
			outNullBuf = bm
		}
	}

	return array.NewDataWithDictionary(dt, length, []*memory.Buffer{outNullBuf, outIdxBuf}, nullCount, 0, outDictData), true, nil
}

func compactNestedIfUnchanged(ctx context.Context, data arrow.ArrayData, dt *arrow.DictionaryType, dictData *array.Data, cache *chunkDictCache) (*array.Data, bool, error) {
	outDict := dictData
	innerChanged := false
	if dt.ValueType.ID() == arrow.DICTIONARY && dictData != nil {
		var err error
		outDict, innerChanged, err = compactDictionaryData(ctx, dictData, cache)
		if err != nil {
			return nil, false, err
		}
		if innerChanged {
			defer outDict.Release()
		} else {
			outDict = dictData
		}
	}
	bufs := data.Buffers()
	nulls := data.NullN()
	// Calling NullN() on an array with UnknownNullCount and a nil bitmap panics.
	fixNulls := nulls == array.UnknownNullCount && bufs[0] == nil
	if !innerChanged && !fixNulls {
		return nil, false, nil
	}
	if fixNulls {
		nulls = 0
	}
	return array.NewDataWithDictionary(dt, data.Len(), []*memory.Buffer{bufs[0], bufs[1]}, nulls, data.Offset(), outDict), true, nil
}

func makeTakeIndexArray[K int32 | int64](mem memory.Allocator, dt arrow.DataType, n int, fill func([]K)) arrow.Array {
	buf := memory.NewResizableBuffer(mem)
	buf.Resize(n * int(unsafe.Sizeof(K(0))))
	fill(arrow.GetData[K](buf.Bytes()))
	td := array.NewData(dt, n, []*memory.Buffer{nil, buf}, nil, 0, 0)
	buf.Release()
	defer td.Release()
	return array.MakeFromData(td)
}

func buildDenseTakeIndices[T arrow.IntType | arrow.UintType](mem memory.Allocator, used []uint64, minKey, maxKey uint64, usedCount int) (arrow.Array, []T) {
	remap := make([]T, int(maxKey-minKey+1))
	fill := func(emit func(pos int, key uint64)) {
		var pos int
		for w, word := range used {
			base := minKey + uint64(w)<<6
			for word != 0 {
				key := base + uint64(bits.TrailingZeros64(word))
				remap[key-minKey] = T(pos)
				emit(pos, key)
				pos++
				word &= word - 1
			}
		}
	}
	if maxKey <= math.MaxInt32 {
		return makeTakeIndexArray[int32](mem, arrow.PrimitiveTypes.Int32, usedCount, func(kept []int32) {
			fill(func(pos int, key uint64) { kept[pos] = int32(key) })
		}), remap
	}
	return makeTakeIndexArray[int64](mem, arrow.PrimitiveTypes.Int64, usedCount, func(kept []int64) {
		fill(func(pos int, key uint64) { kept[pos] = int64(key) })
	}), remap
}

func buildSparseTakeIndices[T arrow.IntType | arrow.UintType](mem memory.Allocator, remapMap map[uint64]T, maxKey uint64) arrow.Array {
	keys := make([]uint64, 0, len(remapMap))
	for k := range remapMap {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for pos, k := range keys {
		remapMap[k] = T(pos)
	}
	if maxKey <= math.MaxInt32 {
		return makeTakeIndexArray[int32](mem, arrow.PrimitiveTypes.Int32, len(keys), func(kept []int32) {
			for i, k := range keys {
				kept[i] = int32(k)
			}
		})
	}
	return makeTakeIndexArray[int64](mem, arrow.PrimitiveTypes.Int64, len(keys), func(kept []int64) {
		for i, k := range keys {
			kept[i] = int64(k)
		}
	})
}

func validateDictionaryType(dtype arrow.DataType) (*arrow.DictionaryType, error) {
	if isNilDataType(dtype) {
		return nil, fmt.Errorf("%w: compact_dictionary requires a valid dictionary type, got %v", arrow.ErrInvalid, dtype)
	}
	dt, ok := dtype.(*arrow.DictionaryType)
	if !ok || isNilDataType(dt.IndexType) || isNilDataType(dt.ValueType) {
		return nil, fmt.Errorf("%w: compact_dictionary requires a valid dictionary type, got %v", arrow.ErrInvalid, dtype)
	}
	switch dt.IndexType.ID() {
	case arrow.INT8, arrow.INT16, arrow.INT32, arrow.INT64,
		arrow.UINT8, arrow.UINT16, arrow.UINT32, arrow.UINT64:
	default:
		return nil, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, dt.IndexType)
	}
	if dt.ValueType.ID() == arrow.DICTIONARY {
		if _, err := validateDictionaryType(dt.ValueType); err != nil {
			return nil, err
		}
	}
	return dt, nil
}

func checkContext(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return nil
}

type dictCacheKey struct {
	src       *array.Data
	minKey    uint64
	maxKey    uint64
	usedCount int
	hash      uint64
}

type dictCacheEntry struct {
	keptBytes []byte
	out       *array.Data
}

type chunkDictCache struct {
	seed    maphash.Seed
	entries map[dictCacheKey][]dictCacheEntry
}

func newChunkDictCache() *chunkDictCache {
	return &chunkDictCache{
		seed:    maphash.MakeSeed(),
		entries: make(map[dictCacheKey][]dictCacheEntry),
	}
}

func (c *chunkDictCache) lookup(src *array.Data, minKey, maxKey uint64, usedCount int, keptBytes []byte) (*array.Data, dictCacheKey) {
	key := dictCacheKey{
		src:       src,
		minKey:    minKey,
		maxKey:    maxKey,
		usedCount: usedCount,
		hash:      maphash.Bytes(c.seed, keptBytes),
	}
	for _, e := range c.entries[key] {
		if bytes.Equal(e.keptBytes, keptBytes) {
			return e.out, key
		}
	}
	return nil, key
}

func (c *chunkDictCache) store(key dictCacheKey, keptBytes []byte, out *array.Data) {
	out.Retain()
	c.entries[key] = append(c.entries[key], dictCacheEntry{
		keptBytes: bytes.Clone(keptBytes),
		out:       out,
	})
}

func (c *chunkDictCache) release() {
	for _, bucket := range c.entries {
		for _, e := range bucket {
			e.out.Release()
		}
	}
	clear(c.entries)
}

func isNilArrayData(d arrow.ArrayData) bool {
	if d == nil {
		return true
	}
	ad, ok := d.(*array.Data)
	return ok && ad == nil
}

func isNilDataType(dt arrow.DataType) bool {
	if dt == nil {
		return true
	}
	v := reflect.ValueOf(dt)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

func allocZeroed(mem memory.Allocator, size int) *memory.Buffer {
	buf := memory.NewResizableBuffer(mem)
	buf.Resize(size)
	clear(buf.Bytes())
	return buf
}

func bytesForBits(n int) int {
	return int((uint64(n) + 7) >> 3)
}

// zeroingAllocator ensures MakeArrayOfNull and TakeArrayOpts initialize
// buffers deterministically even with a non-zeroing caller allocator.
type zeroingAllocator struct{ memory.Allocator }

func (z zeroingAllocator) Allocate(size int) []byte {
	b := z.Allocator.Allocate(size)
	clear(b)
	return b
}

func (z zeroingAllocator) Reallocate(size int, b []byte) []byte {
	oldLen := len(b)
	out := z.Allocator.Reallocate(size, b)
	if len(out) > oldLen {
		clear(out[oldLen:])
	}
	return out
}
