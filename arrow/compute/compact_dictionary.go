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
	"context"
	"fmt"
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
order to preserve dictionary ordering.`,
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
// unchanged without copying buffers. When entries are dropped, the dictionary
// values array is validated via array.ValidateFull (including UTF-8 checks for
// String dictionaries).
func CompactDictionary(ctx context.Context, input Datum) (Datum, error) {
	if input == nil {
		return nil, fmt.Errorf("%w: compact_dictionary input datum is nil", arrow.ErrInvalid)
	}
	switch d := input.(type) {
	case *ArrayDatum:
		if d == nil || isNilArrayData(d.Value) {
			return nil, fmt.Errorf("%w: compact_dictionary array datum is nil", arrow.ErrInvalid)
		}
		outData, changed, err := compactDictionaryData(ctx, d.Value)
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
	var outChunks []arrow.Array
	defer func() {
		for _, c := range outChunks {
			if c != nil {
				c.Release()
			}
		}
	}()

	for i, chunk := range chunks {
		dictChunk, ok := chunk.(*array.Dictionary)
		if !ok || dictChunk == nil || isNilArrayData(dictChunk.Data()) {
			return nil, fmt.Errorf("%w: chunk %d is not a dictionary array", arrow.ErrInvalid, i)
		}
		outData, changed, err := compactDictionaryData(ctx, dictChunk.Data())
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
// and returned directly without copying. When entries are dropped, the
// dictionary values array is validated via array.ValidateFull (including UTF-8
// checks for String dictionaries).
func CompactDictionaryArray(ctx context.Context, input *array.Dictionary) (*array.Dictionary, error) {
	if input == nil || isNilArrayData(input.Data()) {
		return nil, fmt.Errorf("%w: compact_dictionary input array is nil", arrow.ErrInvalid)
	}
	outData, changed, err := compactDictionaryData(ctx, input.Data())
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

func compactDictionaryData(ctx context.Context, data arrow.ArrayData) (*array.Data, bool, error) {
	if isNilArrayData(data) {
		return nil, false, fmt.Errorf("%w: dictionary array data is nil", arrow.ErrInvalid)
	}
	dt, err := validateDictionaryType(data.DataType())
	if err != nil {
		return nil, false, err
	}
	length, offset := data.Len(), data.Offset()
	if length < 0 || offset < 0 || uint64(offset)+uint64(length) > uint64(math.MaxInt) {
		return nil, false, fmt.Errorf("%w: invalid dictionary offset %d or length %d", arrow.ErrInvalid, offset, length)
	}
	bufs := data.Buffers()
	if len(bufs) != 2 || len(data.Children()) != 0 {
		return nil, false, fmt.Errorf("%w: invalid dictionary layout (buffers=%d, children=%d)", arrow.ErrInvalid, len(bufs), len(data.Children()))
	}
	nulls := data.NullN()
	if nulls != array.UnknownNullCount && (nulls < 0 || nulls > length) {
		return nil, false, fmt.Errorf("%w: invalid null count %d for length %d", arrow.ErrInvalid, nulls, length)
	}
	if bufs[0] == nil && nulls > 0 {
		return nil, false, fmt.Errorf("%w: non-zero null count %d with nil validity bitmap", arrow.ErrInvalid, nulls)
	}
	if bufs[0] != nil && bufs[0].Len() < bytesForBits(offset+length) {
		return nil, false, fmt.Errorf("%w: validity bitmap buffer too small", arrow.ErrInvalid)
	}
	rawDict := data.Dictionary()
	if isNilArrayData(rawDict) {
		if length == 0 {
			return compactNestedIfUnchanged(ctx, data, dt, nil)
		}
		return nil, false, fmt.Errorf("%w: missing dictionary values", arrow.ErrInvalid)
	}
	dictData, ok := rawDict.(*array.Data)
	if !ok || isNilDataType(dictData.DataType()) || !arrow.TypeEqual(dictData.DataType(), dt.ValueType) {
		return nil, false, fmt.Errorf("%w: missing or mismatched dictionary values", arrow.ErrInvalid)
	}
	if dictData.Len() < 0 || dictData.Offset() < 0 {
		return nil, false, fmt.Errorf("%w: invalid dictionary values length or offset", arrow.ErrInvalid)
	}

	mem := GetAllocator(ctx)
	switch dt.IndexType.ID() {
	case arrow.INT8:
		return compactDictionaryTyped[int8](ctx, mem, data, dt, dictData)
	case arrow.INT16:
		return compactDictionaryTyped[int16](ctx, mem, data, dt, dictData)
	case arrow.INT32:
		return compactDictionaryTyped[int32](ctx, mem, data, dt, dictData)
	case arrow.INT64:
		return compactDictionaryTyped[int64](ctx, mem, data, dt, dictData)
	case arrow.UINT8:
		return compactDictionaryTyped[uint8](ctx, mem, data, dt, dictData)
	case arrow.UINT16:
		return compactDictionaryTyped[uint16](ctx, mem, data, dt, dictData)
	case arrow.UINT32:
		return compactDictionaryTyped[uint32](ctx, mem, data, dt, dictData)
	case arrow.UINT64:
		return compactDictionaryTyped[uint64](ctx, mem, data, dt, dictData)
	default:
		return nil, false, fmt.Errorf("%w: unsupported dictionary index type %s", arrow.ErrInvalid, dt.IndexType)
	}
}

func compactDictionaryTyped[T arrow.IntType | arrow.UintType](
	ctx context.Context, mem memory.Allocator, data arrow.ArrayData, dt *arrow.DictionaryType, dictData *array.Data,
) (*array.Data, bool, error) {
	length, offset, dictLen := data.Len(), data.Offset(), dictData.Len()
	nullBuf, idxBuf := data.Buffers()[0], data.Buffers()[1]
	elemSize := uint64(unsafe.Sizeof(T(0)))

	var indices []T
	if length > 0 {
		end := uint64(offset) + uint64(length)
		if idxBuf == nil || end > uint64(math.MaxInt)/elemSize || uint64(idxBuf.Len()) < end*elemSize {
			return nil, false, fmt.Errorf("%w: dictionary index buffer too small", arrow.ErrInvalid)
		}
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
			return compactNestedIfUnchanged(ctx, data, dt, dictData)
		}
		emptyDict := array.MakeArrayOfNull(zeroingAllocator{mem}, dt.ValueType, 0)
		defer emptyDict.Release()
		if length == 0 {
			return array.NewDataWithDictionary(dt, 0, []*memory.Buffer{nil, nil}, 0, 0, emptyDict.Data().(*array.Data)), true, nil
		}
		outNullBuf := nullBuf
		if offset != 0 {
			bm := allocZeroed(mem, bytesForBits(length))
			defer bm.Release()
			outNullBuf = bm
		}
		outIdxBuf := allocZeroed(mem, length*int(elemSize))
		defer outIdxBuf.Release()
		return array.NewDataWithDictionary(dt, length, []*memory.Buffer{outNullBuf, outIdxBuf}, length, 0, emptyDict.Data().(*array.Data)), true, nil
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
			if !hasNulls || bitutil.BitIsSet(nullBytes, offset+i) {
				remapMap[uint64(v)] = 0
			}
		}
		usedCount = len(remapMap)
	}

	if usedCount == dictLen {
		return compactNestedIfUnchanged(ctx, data, dt, dictData)
	}

	dictArr, err := makeValidatedDictArray(dictData)
	if err != nil {
		return nil, false, err
	}
	defer dictArr.Release()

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

	takenDict, err := TakeArrayOpts(WithAllocator(ctx, zeroingAllocator{mem}), dictArr, takeIdx, TakeOptions{BoundsCheck: false})
	if err != nil {
		return nil, false, err
	}
	defer takenDict.Release()

	outDictData := takenDict.Data().(*array.Data)
	if dt.ValueType.ID() == arrow.DICTIONARY {
		compactedInner, innerChanged, err := compactDictionaryData(ctx, outDictData)
		if err != nil {
			return nil, false, err
		}
		if innerChanged {
			defer compactedInner.Release()
			outDictData = compactedInner
		}
	}

	outIdxBuf := memory.NewResizableBuffer(mem)
	defer outIdxBuf.Release()
	outIdxBuf.Resize(length * int(elemSize))
	outIndices := arrow.GetData[T](outIdxBuf.Bytes())
	if useDense {
		for i, v := range indices {
			if !hasNulls || bitutil.BitIsSet(nullBytes, offset+i) {
				outIndices[i] = remap[uint64(v)-minKey]
			} else {
				outIndices[i] = 0
			}
		}
	} else {
		for i, v := range indices {
			if !hasNulls || bitutil.BitIsSet(nullBytes, offset+i) {
				outIndices[i] = remapMap[uint64(v)]
			} else {
				outIndices[i] = 0
			}
		}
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

func compactNestedIfUnchanged(ctx context.Context, data arrow.ArrayData, dt *arrow.DictionaryType, dictData *array.Data) (*array.Data, bool, error) {
	outDict := dictData
	innerChanged := false
	if dt.ValueType.ID() == arrow.DICTIONARY && dictData != nil {
		var err error
		outDict, innerChanged, err = compactDictionaryData(ctx, dictData)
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

func makeValidatedDictArray(data arrow.ArrayData) (arrow.Array, error) {
	if err := validateArrayDataPreCheck(data); err != nil {
		return nil, fmt.Errorf("%w: invalid dictionary values: %w", arrow.ErrInvalid, err)
	}
	arr := array.MakeFromData(data)
	if err := array.ValidateFull(arr); err != nil {
		arr.Release()
		return nil, fmt.Errorf("%w: invalid dictionary values: %w", arrow.ErrInvalid, err)
	}
	return arr, nil
}

func validateArrayDataPreCheck(d arrow.ArrayData) error {
	if isNilArrayData(d) {
		return fmt.Errorf("array data is nil")
	}
	dt := d.DataType()
	if isNilDataType(dt) {
		return fmt.Errorf("array data type is nil")
	}
	st := dt
	if ext, ok := dt.(arrow.ExtensionType); ok {
		st = ext.StorageType()
		if isNilDataType(st) {
			return fmt.Errorf("extension type %s has nil storage type", dt)
		}
	}
	length, offset := d.Len(), d.Offset()
	if offset < 0 || length < 0 || uint64(offset)+uint64(length) > uint64(math.MaxInt) {
		return fmt.Errorf("invalid offset %d or length %d", offset, length)
	}
	end := offset + length
	nulls := d.NullN()
	if nulls < array.UnknownNullCount || nulls > length {
		return fmt.Errorf("invalid null count %d for length %d", nulls, length)
	}

	bufs := d.Buffers()
	id := st.ID()
	var validatedDictType *arrow.DictionaryType
	if id == arrow.DICTIONARY {
		var err error
		validatedDictType, err = validateDictionaryType(st)
		if err != nil {
			return err
		}
	}
	if id != arrow.NULL && nulls > 0 && (len(bufs) == 0 || bufs[0] == nil) {
		return fmt.Errorf("non-zero null count %d with nil validity bitmap", nulls)
	}
	if !(id == arrow.RUN_END_ENCODED && len(bufs) == 0) {
		layout := st.Layout()
		bufOff := 0
		if id == arrow.SPARSE_UNION || id == arrow.DENSE_UNION {
			if len(bufs) == 0 || bufs[0] != nil {
				return fmt.Errorf("union array must have nil validity buffer slot")
			}
			bufOff = 1
		}
		bufCount := len(bufs) - bufOff
		if bufCount < len(layout.Buffers) || (layout.VariadicSpec == nil && bufCount > len(layout.Buffers)) {
			return fmt.Errorf("invalid buffer count %d for %s", len(bufs), dt)
		}
		for i, spec := range layout.Buffers {
			if err := validateBufferPreCheck(bufs[i+bufOff], spec, i+bufOff, length, end); err != nil {
				return err
			}
		}
		if layout.VariadicSpec != nil {
			for i := len(layout.Buffers); i < bufCount; i++ {
				if err := validateBufferPreCheck(bufs[i+bufOff], *layout.VariadicSpec, i+bufOff, length, end); err != nil {
					return err
				}
			}
		}
	}

	children := d.Children()
	if nested, ok := st.(arrow.NestedType); ok {
		fields := nested.Fields()
		if len(children) != len(fields) {
			return fmt.Errorf("%s expects %d children, got %d", dt, len(fields), len(children))
		}
		for i, child := range children {
			if err := validateArrayDataPreCheck(child); err != nil {
				return err
			}
			if !arrow.TypeEqual(fields[i].Type, child.DataType()) {
				return fmt.Errorf("child %d of %s has type %s, want %s", i, dt, child.DataType(), fields[i].Type)
			}
		}
	} else if len(children) != 0 {
		return fmt.Errorf("%s must not have children", dt)
	}

	switch id {
	case arrow.STRING, arrow.BINARY:
		valLen := 0
		if bufs[2] != nil {
			valLen = bufs[2].Len()
		}
		return validateMonotonicOffsets[int32](bufs[1], offset, length, valLen)
	case arrow.LARGE_STRING, arrow.LARGE_BINARY:
		valLen := 0
		if bufs[2] != nil {
			valLen = bufs[2].Len()
		}
		return validateMonotonicOffsets[int64](bufs[1], offset, length, valLen)
	case arrow.LIST:
		return validateMonotonicOffsets[int32](bufs[1], offset, length, children[0].Len())
	case arrow.LARGE_LIST:
		return validateMonotonicOffsets[int64](bufs[1], offset, length, children[0].Len())
	case arrow.MAP:
		if err := validateMonotonicOffsets[int32](bufs[1], offset, length, children[0].Len()); err != nil {
			return err
		}
		entries := children[0]
		if entries.NullN() != 0 || len(entries.Children()) != 2 || entries.Children()[0].NullN() != 0 {
			return fmt.Errorf("map entries and keys must have zero nulls")
		}
	case arrow.STRUCT, arrow.SPARSE_UNION:
		for i, child := range children {
			if child.Len() < end {
				return fmt.Errorf("child %d of %s has length %d < %d", i, dt, child.Len(), end)
			}
		}
	case arrow.RUN_END_ENCODED:
		reeType, ok := st.(*arrow.RunEndEncodedType)
		if !ok || !reeType.ValidRunEndsType(children[0].DataType()) || children[0].NullN() != 0 {
			return fmt.Errorf("invalid run-end encoded child array")
		}
	case arrow.DICTIONARY:
		innerDict := d.Dictionary()
		// Reject nil inner dictionary before TakeArrayOpts so dictionaryTake never panics.
		if isNilArrayData(innerDict) {
			return fmt.Errorf("dictionary array has nil dictionary values")
		}
		if err := validateArrayDataPreCheck(innerDict); err != nil {
			return err
		}
		if !arrow.TypeEqual(validatedDictType.ValueType, innerDict.DataType()) {
			return fmt.Errorf("dictionary has type %s, want %s", innerDict.DataType(), validatedDictType.ValueType)
		}
	}
	return nil
}

func validateBufferPreCheck(buf *memory.Buffer, spec arrow.BufferSpec, idx, length, end int) error {
	if buf == nil {
		if (spec.Kind == arrow.KindFixedWidth || (spec.Kind == arrow.KindBitmap && idx > 0)) && length > 0 {
			return fmt.Errorf("buffer %d is nil for non-empty array", idx)
		}
		return nil
	}
	switch spec.Kind {
	case arrow.KindFixedWidth:
		if spec.ByteWidth <= 0 || end > buf.Len()/spec.ByteWidth {
			return fmt.Errorf("fixed-width buffer %d too small", idx)
		}
	case arrow.KindBitmap:
		if bytesForBits(end) > buf.Len() {
			return fmt.Errorf("bitmap buffer %d too small", idx)
		}
	case arrow.KindAlwaysNull:
		return fmt.Errorf("buffer %d must be nil for always-null layout", idx)
	}
	return nil
}

func validateMonotonicOffsets[O int32 | int64](buf *memory.Buffer, offset, length, limit int) error {
	if length == 0 {
		return nil
	}
	elemSize := uint64(unsafe.Sizeof(O(0)))
	if buf == nil || uint64(offset)+uint64(length)+1 > uint64(buf.Len())/elemSize {
		return fmt.Errorf("offset buffer too small")
	}
	offsets := arrow.GetData[O](buf.Bytes())[offset : offset+length+1]
	prev := O(0)
	for _, off := range offsets {
		if off < prev || int64(off) > int64(limit) {
			return fmt.Errorf("invalid offset %d", off)
		}
		prev = off
	}
	return nil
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
