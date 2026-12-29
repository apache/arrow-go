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

package pqarrow

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"golang.org/x/sync/errgroup"
)

// column reader for leaf columns (non-nested)
type leafReader struct {
	out       *arrow.Chunked
	rctx      *readerCtx
	field     *arrow.Field
	input     *columnIterator
	descr     *schema.Column
	recordRdr file.RecordReader
	props     ArrowReadProperties

	// current row group size metadata, used to proportion binary data pre-allocation
	curRGUncompressedBytes int64
	curRGNumRows           int64

	refCount atomic.Int64
}

func newLeafReader(rctx *readerCtx, field *arrow.Field, input *columnIterator, leafInfo file.LevelInfo, props ArrowReadProperties, bufferPool *sync.Pool) (*ColumnReader, error) {
	ret := &leafReader{
		rctx:      rctx,
		field:     field,
		input:     input,
		descr:     input.Descr(),
		recordRdr: file.NewRecordReader(input.Descr(), leafInfo, field.Type, rctx.mem, bufferPool),
		props:     props,
	}
	ret.refCount.Add(1)

	if err := ret.nextRowGroup(0); err != nil {
		ret.Release()
		return nil, err
	}
	return &ColumnReader{ret}, nil
}

func (lr *leafReader) Retain() {
	lr.refCount.Add(1)
}

func (lr *leafReader) Release() {
	if lr.refCount.Add(-1) == 0 {
		lr.releaseOut()
		if lr.recordRdr != nil {
			lr.recordRdr.Release()
			lr.recordRdr = nil
		}
	}
}

func (lr *leafReader) GetDefLevels() ([]int16, error) {
	return lr.recordRdr.DefLevels()[:int(lr.recordRdr.LevelsPos())], nil
}

func (lr *leafReader) GetRepLevels() ([]int16, error) {
	return lr.recordRdr.RepLevels()[:int(lr.recordRdr.LevelsPos())], nil
}

func (lr *leafReader) IsOrHasRepeatedChild() bool { return false }

func (lr *leafReader) LoadBatch(nrecords int64) (err error) {
	lr.releaseOut()
	lr.recordRdr.Reset()
	if nrecords < 0 {
		return lr.recordRdr.Reserve(nrecords)
	}
	if nrecords > 0 {
		if rdr, ok := lr.recordRdr.(interface {
			HasNext() bool
			Err() error
		}); ok {
			for lr.recordRdr.HasMore() && !rdr.HasNext() {
				if err := rdr.Err(); err != nil {
					return err
				}
				if err = lr.nextRowGroup(0); err != nil {
					return err
				}
			}
		}
		if lr.recordRdr.HasMore() {
			// The binary builder was reset by GetBuilderChunks() at the end of the
			// previous LoadBatch. Pre-allocate its data buffer now, while it's fresh.
			lr.reserveBinaryData(nrecords)

			if err := lr.recordRdr.Reserve(nrecords); err != nil {
				return err
			}
		}
	}
	for nrecords > 0 {
		if !lr.recordRdr.HasMore() {
			break
		}
		numRead, err := lr.recordRdr.ReadRecords(nrecords)
		if err != nil {
			return err
		}
		nrecords -= numRead
		if numRead == 0 {
			if err = lr.nextRowGroup(nrecords); err != nil {
				return err
			}
		}
	}
	lr.out, err = transferColumnData(lr.recordRdr, lr.field.Type, lr.descr, lr.rctx.mem)
	return
}

func (lr *leafReader) BuildArray(int64) (*arrow.Chunked, error) {
	return lr.clearOut(), nil
}

// reserveBinaryData pre-allocates the underlying BinaryBuilder's data buffer
// proportionally: (rowsToRead / curRGNumRows) * curRGUncompressedBytes.
// It is a no-op for non-binary columns, when size metadata is unavailable,
// or when PreAllocBinaryData is not enabled in the read properties.
func (lr *leafReader) reserveBinaryData(rowsToRead int64) {
	if !lr.props.PreAllocBinaryData {
		return
	}
	brdr, ok := lr.recordRdr.(file.BinaryRecordReader)
	if !ok || lr.curRGNumRows <= 0 || lr.curRGUncompressedBytes <= 0 {
		return
	}
	effective := rowsToRead
	if effective <= 0 || effective > lr.curRGNumRows {
		effective = lr.curRGNumRows
	}
	brdr.ReserveData(lr.curRGUncompressedBytes * effective / lr.curRGNumRows)
}

// releaseOut will clear lr.out as well as release it if it wasn't nil
func (lr *leafReader) releaseOut() {
	if out := lr.clearOut(); out != nil {
		out.Release()
	}
}

// clearOut will clear lt.out and return the old value
func (lr *leafReader) clearOut() (out *arrow.Chunked) {
	out, lr.out = lr.out, nil
	return out
}

func (lr *leafReader) Field() *arrow.Field { return lr.field }

func (lr *leafReader) setPageReader(pr file.PageReader) error {
	rr, ok := lr.recordRdr.(file.RecordReaderWithError)
	if !ok {
		if pr != nil {
			_ = pr.Close()
		}
		return errors.New("record reader does not support error-returning page reader replacement")
	}
	if err := rr.SetPageReaderWithError(pr); err != nil {
		if pr != nil {
			_ = pr.Close()
		}
		return err
	}
	return nil
}

func (lr *leafReader) SeekToRow(rowIdx int64) error {
	pr, offset, err := lr.input.FindChunkForRow(rowIdx)
	if err != nil {
		return err
	}

	if err := lr.setPageReader(pr); err != nil {
		return err
	}
	return lr.recordRdr.SeekToRow(offset)
}

// nextRowGroup advances to the next row group. remainingRows is the number of
// records still to be read in the current batch; pass 0 during initialization
// (no batch is in progress yet, so no pre-allocation is needed).
func (lr *leafReader) nextRowGroup(remainingRows int64) error {
	pr, uncompressedBytes, numRows, err := lr.input.NextChunk()
	if err != nil {
		return err
	}
	if err := lr.setPageReader(pr); err != nil {
		return err
	}
	lr.curRGUncompressedBytes = uncompressedBytes
	lr.curRGNumRows = numRows
	// When called mid-batch, extend the builder's data buffer for the new row group.
	if remainingRows > 0 {
		lr.reserveBinaryData(remainingRows)
	}
	return nil
}

// column reader for struct arrays, has readers for each child which could
// themselves be nested or leaf columns.
type structReader struct {
	rctx             *readerCtx
	filtered         *arrow.Field
	levelInfo        file.LevelInfo
	children         []*ColumnReader
	defRepLevelChild *ColumnReader
	hasRepeatedChild bool
	props            ArrowReadProperties

	refCount atomic.Int64
}

func (sr *structReader) Retain() {
	sr.refCount.Add(1)
}

func (sr *structReader) Release() {
	if sr.refCount.Add(-1) == 0 {
		if sr.defRepLevelChild != nil {
			sr.defRepLevelChild.Release()
			sr.defRepLevelChild = nil
		}
		for _, c := range sr.children {
			c.Release()
		}
		sr.children = nil
	}
}

func newStructReader(rctx *readerCtx, filtered *arrow.Field, levelInfo file.LevelInfo, children []*ColumnReader, props ArrowReadProperties) *ColumnReader {
	ret := &structReader{
		rctx:      rctx,
		filtered:  filtered,
		levelInfo: levelInfo,
		children:  children,
		props:     props,
	}
	ret.refCount.Add(1)

	// there could be a mix of children some might be repeated and some might not be
	// if possible use one that isn't since that will be guaranteed to have the least
	// number of levels to reconstruct a nullable bitmap
	for _, child := range children {
		if !child.IsOrHasRepeatedChild() {
			ret.defRepLevelChild = child
			break
		}
	}

	if ret.defRepLevelChild == nil {
		ret.defRepLevelChild = children[0]
		ret.hasRepeatedChild = true
	}
	ret.defRepLevelChild.Retain()
	return &ColumnReader{ret}
}

func (sr *structReader) IsOrHasRepeatedChild() bool { return sr.hasRepeatedChild }

func (sr *structReader) GetDefLevels() ([]int16, error) {
	if len(sr.children) == 0 {
		return nil, errors.New("struct reader has no children")
	}

	// this method should only be called when this struct or one of its parents
	// are optional/repeated or has a repeated child
	// meaning all children must have rep/def levels associated with them
	return sr.defRepLevelChild.GetDefLevels()
}

func (sr *structReader) GetRepLevels() ([]int16, error) {
	if len(sr.children) == 0 {
		return nil, errors.New("struct reader has no children")
	}

	// this method should only be called when this struct or one of its parents
	// are optional/repeated or has a repeated child
	// meaning all children must have rep/def levels associated with them
	return sr.defRepLevelChild.GetRepLevels()
}

func (sr *structReader) SeekToRow(rowIdx int64) error {
	conc := sr.props.columnConcurrency(len(sr.children))
	if conc <= 1 {
		var firstErr error
		for _, rdr := range sr.children {
			if err := rdr.SeekToRow(rowIdx); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	}

	var g errgroup.Group
	g.SetLimit(conc)
	for _, rdr := range sr.children {
		g.Go(func() error {
			return rdr.SeekToRow(rowIdx)
		})
	}

	return g.Wait()
}

func (sr *structReader) LoadBatch(nrecords int64) error {
	conc := sr.props.columnConcurrency(len(sr.children))
	if conc <= 1 {
		var firstErr error
		for _, rdr := range sr.children {
			if err := rdr.LoadBatch(nrecords); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	}

	var g errgroup.Group
	g.SetLimit(conc)
	for _, rdr := range sr.children {
		g.Go(func() error {
			return rdr.LoadBatch(nrecords)
		})
	}

	return g.Wait()
}

func (sr *structReader) Field() *arrow.Field { return sr.filtered }

func (sr *structReader) BuildArray(lenBound int64) (*arrow.Chunked, error) {
	validityIO := file.ValidityBitmapInputOutput{
		ReadUpperBound: lenBound,
		Read:           lenBound,
	}

	var nullBitmap *memory.Buffer

	if lenBound > 0 && (sr.hasRepeatedChild || sr.filtered.Nullable) {
		nullBitmap = memory.NewResizableBuffer(sr.rctx.mem)
		nullBitmap.Resize(int(bitutil.BytesForBits(lenBound)))
		defer nullBitmap.Release()
		validityIO.ValidBits = nullBitmap.Bytes()
		defLevels, err := sr.GetDefLevels()
		if err != nil {
			return nil, err
		}

		if sr.hasRepeatedChild {
			repLevels, err := sr.GetRepLevels()
			if err != nil {
				return nil, err
			}

			if err := file.DefRepLevelsToBitmap(defLevels, repLevels, sr.levelInfo, &validityIO); err != nil {
				return nil, err
			}
		} else {
			file.DefLevelsToBitmap(defLevels, sr.levelInfo, &validityIO)
		}
	}

	if nullBitmap != nil {
		nullBitmap.Resize(int(bitutil.BytesForBits(validityIO.Read)))
	}

	childArrData := make([]arrow.ArrayData, len(sr.children))
	defer releaseArrayData(childArrData)
	// gather children arrays and def levels
	for i, child := range sr.children {
		field, err := child.BuildArray(lenBound)
		if err != nil {
			return nil, err
		}

		childArrData[i], err = chunksToSingle(field, sr.rctx.mem)
		field.Release() // release field before checking
		if err != nil {
			return nil, err
		}
	}

	if !sr.filtered.Nullable && !sr.hasRepeatedChild {
		validityIO.Read = int64(childArrData[0].Len())
	}

	buffers := make([]*memory.Buffer, 1)
	if validityIO.NullCount > 0 {
		buffers[0] = nullBitmap
	}

	data := array.NewData(sr.filtered.Type, int(validityIO.Read), buffers, childArrData, int(validityIO.NullCount), 0)
	defer data.Release()
	arr := array.NewStructData(data)
	defer arr.Release()
	return arrow.NewChunked(sr.filtered.Type, []arrow.Array{arr}), nil
}

// column reader for repeated columns specifically for list arrays
type listReader struct {
	rctx     *readerCtx
	field    *arrow.Field
	info     file.LevelInfo
	itemRdr  *ColumnReader
	props    ArrowReadProperties
	refCount atomic.Int64
}

func newListReader(rctx *readerCtx, field *arrow.Field, info file.LevelInfo, childRdr *ColumnReader, props ArrowReadProperties) *ColumnReader {
	childRdr.Retain()
	lr := &listReader{rctx: rctx, field: field, info: info, itemRdr: childRdr, props: props}
	lr.refCount.Add(1)
	return &ColumnReader{
		lr,
	}
}

func (lr *listReader) Retain() {
	lr.refCount.Add(1)
}

func (lr *listReader) Release() {
	if lr.refCount.Add(-1) == 0 {
		if lr.itemRdr != nil {
			lr.itemRdr.Release()
			lr.itemRdr = nil
		}
	}
}

func (lr *listReader) GetDefLevels() ([]int16, error) {
	return lr.itemRdr.GetDefLevels()
}

func (lr *listReader) GetRepLevels() ([]int16, error) {
	return lr.itemRdr.GetRepLevels()
}

func (lr *listReader) Field() *arrow.Field { return lr.field }

func (lr *listReader) IsOrHasRepeatedChild() bool { return true }

func (lr *listReader) SeekToRow(rowIdx int64) error {
	return lr.itemRdr.SeekToRow(rowIdx)
}

func (lr *listReader) LoadBatch(nrecords int64) error {
	return lr.itemRdr.LoadBatch(nrecords)
}

func (lr *listReader) BuildArray(lenBound int64) (*arrow.Chunked, error) {
	return lr.buildArray(lenBound)
}

func (lr *listReader) buildArray(lenBound int64) (*arrow.Chunked, error) {
	var (
		defLevels      []int16
		repLevels      []int16
		err            error
		validityBuffer *memory.Buffer
	)

	if defLevels, err = lr.itemRdr.GetDefLevels(); err != nil {
		return nil, err
	}
	if repLevels, err = lr.itemRdr.GetRepLevels(); err != nil {
		return nil, err
	}

	validityIO := file.ValidityBitmapInputOutput{ReadUpperBound: lenBound}
	// The list's repeated group contributes one definition level. Any
	// additional levels since the repeated ancestor can make a fixed-size
	// list slot absent, even when the list is required.
	if lr.field.Nullable || (lr.field.Type.ID() == arrow.FIXED_SIZE_LIST &&
		lr.info.DefLevel > lr.info.RepeatedAncestorDefLevel+1) {
		validityBuffer = memory.NewResizableBuffer(lr.rctx.mem)
		validityBuffer.Resize(int(bitutil.BytesForBits(lenBound)))
		defer validityBuffer.Release()
		validityIO.ValidBits = validityBuffer.Bytes()
	}
	offsetsBuffer := memory.NewResizableBuffer(lr.rctx.mem)
	if lr.field.Type.ID() == arrow.LARGE_LIST {
		offsetsBuffer.Resize(arrow.Int64Traits.BytesRequired(int(lenBound) + 1))
	} else {
		offsetsBuffer.Resize(arrow.Int32Traits.BytesRequired(int(lenBound) + 1))
	}
	defer offsetsBuffer.Release()

	var boundedLen int64
	if lr.field.Type.ID() == arrow.LARGE_LIST {
		offsetData := arrow.Int64Traits.CastFromBytes(offsetsBuffer.Bytes())
		if err = file.DefRepLevelsToListInfo(defLevels, repLevels, lr.info, &validityIO, offsetData); err != nil {
			return nil, err
		}
		boundedLen = offsetData[int(validityIO.Read)]
	} else {
		offsetData := arrow.Int32Traits.CastFromBytes(offsetsBuffer.Bytes())
		if err = file.DefRepLevelsToListInfo(defLevels, repLevels, lr.info, &validityIO, offsetData); err != nil {
			return nil, err
		}
		boundedLen = int64(offsetData[int(validityIO.Read)])
	}

	// if the parent (itemRdr) has nulls and is a nested type like list
	// then we need BuildArray to account for that with the number of
	// definition levels when building out the bitmap. So the upper bound
	// to make sure we have the space for is the worst case scenario,
	// the upper bound is the value of the last offset + the nullcount
	arr, err := lr.itemRdr.BuildArray(boundedLen)
	if err != nil {
		return nil, err
	}
	defer arr.Release()

	// resize to actual number of elems returned
	if lr.field.Type.ID() == arrow.LARGE_LIST {
		offsetsBuffer.Resize(arrow.Int64Traits.BytesRequired(int(validityIO.Read) + 1))
	} else {
		offsetsBuffer.Resize(arrow.Int32Traits.BytesRequired(int(validityIO.Read) + 1))
	}
	if validityBuffer != nil {
		validityBuffer.Resize(int(bitutil.BytesForBits(validityIO.Read)))
	}

	item, err := chunksToSingle(arr, lr.rctx.mem)
	if err != nil {
		return nil, err
	}
	defer item.Release()
	itemArr := array.MakeFromData(item)
	defer itemArr.Release()

	if lr.field.Type.ID() == arrow.FIXED_SIZE_LIST {
		offsetData := arrow.Int32Traits.CastFromBytes(offsetsBuffer.Bytes())
		return lr.buildFixedSizeListArray(int(validityIO.Read), offsetData, validityBuffer,
			validityIO.NullCount, itemArr)
	}

	buffers := []*memory.Buffer{nil, offsetsBuffer}
	if validityIO.NullCount > 0 {
		buffers[0] = validityBuffer
	}

	data := array.NewData(lr.field.Type, int(validityIO.Read), buffers, []arrow.ArrayData{item}, int(validityIO.NullCount), 0)
	defer data.Release()
	out := array.MakeFromData(data)
	defer out.Release()
	return arrow.NewChunked(lr.field.Type, []arrow.Array{out}), nil
}

func (lr *listReader) buildFixedSizeListArray(length int, offsets []int32, validityBuffer *memory.Buffer,
	nullCount int64, item arrow.Array) (*arrow.Chunked, error) {
	listType := lr.field.Type.(*arrow.FixedSizeListType)
	listSize := int(listType.Len())

	if offsets[0] != 0 {
		return nil, fmt.Errorf("fixed-size list first offset must be zero, got %d", offsets[0])
	}
	if int64(offsets[length]) != int64(item.Len()) {
		return nil, fmt.Errorf("fixed-size list final offset %d does not match decoded child length %d",
			offsets[length], item.Len())
	}

	if nullCount == 0 {
		for idx := 0; idx < length; idx++ {
			if size := offsets[idx+1] - offsets[idx]; size != int32(listSize) {
				return nil, fmt.Errorf("expected all lists to be of size=%d, but index %d had size=%d", listSize, idx, size)
			}
		}
		data := array.NewData(lr.field.Type, length, []*memory.Buffer{nil},
			[]arrow.ArrayData{item.Data()}, 0, 0)
		defer data.Release()
		out := array.MakeFromData(data)
		defer out.Release()
		return arrow.NewChunked(lr.field.Type, []arrow.Array{out}), nil
	}

	validity := validityBuffer.Bytes()
	runCount := 0
	previousValid := false
	for idx := 0; idx < length; idx++ {
		valid := bitutil.BitIsSet(validity, idx)
		if valid {
			if size := offsets[idx+1] - offsets[idx]; size != int32(listSize) {
				return nil, fmt.Errorf("expected all lists to be of size=%d, but index %d had size=%d", listSize, idx, size)
			}
		} else {
			if size := offsets[idx+1] - offsets[idx]; size != 0 {
				return nil, fmt.Errorf("null fixed-size list at index %d consumed %d child values", idx, size)
			}
		}
		if idx == 0 || valid != previousValid {
			runCount++
		}
		previousValid = valid
	}

	elemField := listType.ElemField()
	var child arrow.Array
	var err error
	// For a small number of runs, concatenating slices avoids materializing
	// indices. Once the run count is high, the temporary arrays dominate.
	const minRunsForTake = 1024
	if runCount < minRunsForTake {
		pieces := make([]arrow.Array, 0, runCount)
		defer func() { releaseArrays(pieces) }()
		for i := 0; i < length; {
			valid := bitutil.BitIsSet(validity, i)
			end := i + 1
			for end < length {
				nextValid := bitutil.BitIsSet(validity, end)
				if nextValid != valid {
					break
				}
				end++
			}
			if valid {
				pieces = append(pieces, array.NewSlice(item, int64(offsets[i]), int64(offsets[end])))
			} else if elemField.Nullable {
				pieces = append(pieces, array.MakeArrayOfNull(lr.rctx.mem, elemField.Type, (end-i)*listSize))
			} else {
				pieces = append(pieces, makeValidListPadding(lr.rctx.mem, item, (end-i)*listSize))
			}
			i = end
		}
		if len(pieces) == 0 {
			pieces = append(pieces, array.MakeArrayOfNull(lr.rctx.mem, listType.Elem(), 0))
		}
		child, err = array.Concatenate(pieces, lr.rctx.mem)
	} else {
		childLength := length * listSize
		indicesBuffer := memory.NewResizableBuffer(lr.rctx.mem)
		defer indicesBuffer.Release()
		indicesBuffer.Resize(arrow.Int32Traits.BytesRequired(childLength))
		indices := arrow.Int32Traits.CastFromBytes(indicesBuffer.Bytes())

		var indicesValidity *memory.Buffer
		indexNullCount := 0
		if elemField.Nullable {
			indicesValidity = memory.NewResizableBuffer(lr.rctx.mem)
			defer indicesValidity.Release()
			indicesValidity.Resize(int(bitutil.BytesForBits(int64(childLength))))
			clear(indicesValidity.Bytes())
			indexNullCount = int(nullCount) * listSize
		}

		for i := 0; i < length; {
			valid := bitutil.BitIsSet(validity, i)
			end := i + 1
			for end < length {
				nextValid := bitutil.BitIsSet(validity, end)
				if nextValid != valid {
					break
				}
				end++
			}
			childStart := i * listSize
			runChildLength := (end - i) * listSize
			if valid {
				if indicesValidity != nil {
					bitutil.SetBitsTo(indicesValidity.Bytes(), int64(childStart), int64(runChildLength), true)
				}
				for idx := range runChildLength {
					indices[childStart+idx] = offsets[i] + int32(idx)
				}
			} else if !elemField.Nullable {
				// Each missing element selects the single padding value after item.
				for idx := range runChildLength {
					indices[childStart+idx] = int32(item.Len())
				}
			}
			i = end
		}

		indicesData := array.NewData(arrow.PrimitiveTypes.Int32, childLength,
			[]*memory.Buffer{indicesValidity, indicesBuffer}, nil, indexNullCount, 0)
		defer indicesData.Release()
		indicesArr := array.NewInt32Data(indicesData)
		defer indicesArr.Release()

		ctx := compute.WithAllocator(context.Background(), lr.rctx.mem)
		if elemField.Nullable {
			child, err = compute.TakeArrayOpts(ctx, item, indicesArr, compute.TakeOptions{BoundsCheck: false})
		} else {
			child, err = takeWithListPadding(ctx, lr.rctx.mem, item, indicesArr)
		}
	}
	if err != nil {
		return nil, err
	}
	defer child.Release()

	buffers := []*memory.Buffer{nil}
	// The temporary bitmap guides padding, but a null ancestor owns the
	// null marker for a required list.
	listNullCount := 0
	if lr.field.Nullable {
		buffers[0] = validityBuffer
		listNullCount = int(nullCount)
	}
	data := array.NewData(lr.field.Type, length, buffers, []arrow.ArrayData{child.Data()}, listNullCount, 0)
	defer data.Release()
	out := array.MakeFromData(data)
	defer out.Release()
	return arrow.NewChunked(lr.field.Type, []arrow.Array{out}), nil
}

func makeValidListPadding(mem memory.Allocator, item arrow.Array, length int) arrow.Array {
	// Reuse dictionary entry zero when available. Adding an entry can
	// exceed the capacity of the existing dictionary index type.
	if dict, ok := item.Data().Dictionary().(*array.Data); ok && dict != nil && dict.Len() > 0 {
		indices := memory.NewResizableBuffer(mem)
		defer indices.Release()
		indices.Resize(length * item.DataType().Layout().Buffers[1].ByteWidth)
		clear(indices.Bytes())
		data := array.NewDataWithDictionary(item.DataType(), length, []*memory.Buffer{nil, indices}, 0, 0, dict)
		defer data.Release()
		return array.MakeFromData(data)
	}

	builder := array.NewBuilder(mem, item.DataType())
	defer builder.Release()
	builder.AppendEmptyValues(length)
	return builder.NewArray()
}

// Take selects padding from a separate chunk, so types with chunked Take
// support can reuse the original child buffers.
func takeWithListPadding(ctx context.Context, mem memory.Allocator, item, indices arrow.Array) (arrow.Array, error) {
	padding := makeValidListPadding(mem, item, 1)
	defer padding.Release()
	values := arrow.NewChunked(item.DataType(), []arrow.Array{item, padding})
	defer values.Release()

	result, err := compute.Take(ctx, compute.TakeOptions{BoundsCheck: false},
		&compute.ChunkedDatum{Value: values}, &compute.ArrayDatum{Value: indices.Data()})
	if err != nil {
		return nil, err
	}
	defer result.Release()
	if result, ok := result.(*compute.ArrayDatum); ok {
		return result.MakeArray(), nil
	}

	data, err := chunksToSingle(result.(*compute.ChunkedDatum).Value, mem)
	if err != nil {
		return nil, err
	}
	defer data.Release()
	return array.MakeFromData(data), nil
}

func newFixedSizeListReader(rctx *readerCtx, field *arrow.Field, info file.LevelInfo, childRdr *ColumnReader, props ArrowReadProperties) *ColumnReader {
	return newListReader(rctx, field, info, childRdr, props)
}

// helper function to combine chunks into a single array.
func chunksToSingle(chunked *arrow.Chunked, mem memory.Allocator) (arrow.ArrayData, error) {
	switch len(chunked.Chunks()) {
	case 0:
		// not just empty buffers: a dictionary array also needs a dictionary
		empty := array.MakeArrayOfNull(mem, chunked.DataType(), 0)
		defer empty.Release()

		data := empty.Data()
		data.Retain()
		return data, nil
	case 1:
		data := chunked.Chunk(0).Data()
		data.Retain() // we pass control to the caller
		return data, nil
	default:
		// concatenate multiple chunks into a single array
		concatenated, err := array.Concatenate(chunked.Chunks(), mem)
		if err != nil {
			return nil, err
		}
		defer concatenated.Release()

		data := concatenated.Data()
		data.Retain()
		return data, nil
	}
}

// create a chunked arrow array from the raw record data
func transferColumnData(rdr file.RecordReader, valueType arrow.DataType, descr *schema.Column, mem memory.Allocator) (*arrow.Chunked, error) {
	dt := valueType
	if valueType.ID() == arrow.EXTENSION {
		dt = valueType.(arrow.ExtensionType).StorageType()
	}

	var (
		data arrow.ArrayData
		err  error
	)
	switch dt.ID() {
	case arrow.DICTIONARY:
		return transferDictionary(rdr, valueType, mem)
	case arrow.NULL:
		return arrow.NewChunked(arrow.Null, []arrow.Array{array.NewNull(rdr.ValuesWritten())}), nil
	case arrow.INT32, arrow.INT64, arrow.FLOAT32, arrow.FLOAT64, arrow.DURATION:
		data = transferZeroCopy(rdr, valueType) // can just reference the raw data without copying
	case arrow.BOOL:
		data = transferBool(rdr)
	case arrow.UINT32, arrow.DATE32, arrow.TIME32:
		if rdr.Type() == parquet.Types.Int32 {
			data = transferZeroCopy(rdr, valueType)
		} else {
			data = transferInt(rdr, valueType)
		}
	case arrow.UINT64, arrow.TIME64:
		if rdr.Type() == parquet.Types.Int64 {
			data = transferZeroCopy(rdr, valueType)
		} else {
			data = transferInt(rdr, valueType)
		}
	case arrow.UINT8,
		arrow.UINT16,
		arrow.INT8,
		arrow.INT16:
		data = transferInt(rdr, valueType)
	case arrow.DATE64:
		data = transferDate64(rdr, valueType)
	case arrow.FIXED_SIZE_BINARY, arrow.BINARY, arrow.STRING, arrow.LARGE_BINARY, arrow.LARGE_STRING:
		return transferBinary(rdr, valueType, mem)
	case arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL, arrow.DECIMAL256:
		switch descr.PhysicalType() {
		case parquet.Types.Int32, parquet.Types.Int64:
			if (dt.ID() == arrow.DECIMAL32 && rdr.Type() == parquet.Types.Int32) ||
				(dt.ID() == arrow.DECIMAL64 && rdr.Type() == parquet.Types.Int64) {
				data = transferZeroCopy(rdr, valueType)
			} else {
				data, err = transferDecimalInteger(rdr, valueType)
				if err != nil {
					return nil, err
				}
			}
		case parquet.Types.ByteArray, parquet.Types.FixedLenByteArray:
			return transferDecimalBytes(rdr.(file.BinaryRecordReader), valueType)
		default:
			return nil, errors.New("physical type for decimal must be int32, int64, bytearray or fixed len byte array")
		}
	case arrow.TIMESTAMP:
		tstype := valueType.(*arrow.TimestampType)
		switch tstype.Unit {
		case arrow.Millisecond, arrow.Microsecond:
			data = transferZeroCopy(rdr, valueType)
		case arrow.Nanosecond:
			if descr.PhysicalType() == parquet.Types.Int96 {
				data, err = transferInt96(rdr, valueType)
				if err != nil {
					return nil, err
				}
			} else {
				data = transferZeroCopy(rdr, valueType)
			}
		default:
			return nil, errors.New("time unit not supported")
		}
	case arrow.FLOAT16:
		if descr.PhysicalType() != parquet.Types.FixedLenByteArray {
			return nil, errors.New("physical type for float16 must be fixed len byte array")
		}
		if len := arrow.Float16SizeBytes; descr.TypeLength() != len {
			return nil, fmt.Errorf("fixed len byte array length for float16 must be %d", len)
		}
		return transferBinary(rdr, valueType, mem)
	default:
		return nil, fmt.Errorf("no support for reading columns of type: %s", valueType.Name())
	}

	defer data.Release()
	arr := array.MakeFromData(data)
	defer arr.Release()
	return arrow.NewChunked(valueType, []arrow.Array{arr}), nil
}

func transferZeroCopy(rdr file.RecordReader, dt arrow.DataType) arrow.ArrayData {
	bitmap := rdr.ReleaseValidBits()
	values := rdr.ReleaseValues()
	defer func() {
		if bitmap != nil {
			bitmap.Release()
		}
		if values != nil {
			values.Release()
		}
	}()

	return array.NewData(dt, rdr.ValuesWritten(),
		[]*memory.Buffer{bitmap, values},
		nil, int(rdr.NullCount()), 0)
}

func transferBinary(rdr file.RecordReader, dt arrow.DataType, mem memory.Allocator) (*arrow.Chunked, error) {
	brdr := rdr.(file.BinaryRecordReader)
	if brdr.ReadDictionary() {
		return transferDictionary(brdr, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: dt}, mem)
	}
	chunks := brdr.GetBuilderChunks()
	defer releaseArrays(chunks)

	switch dt := dt.(type) {
	case arrow.ExtensionType:
		for idx, chunk := range chunks {
			chunks[idx] = array.NewExtensionArrayWithStorage(dt, chunk)
			chunk.Release()
		}
	case *arrow.StringType, *arrow.LargeStringType:
		for idx, chunk := range chunks {
			chunks[idx] = array.MakeFromData(chunk.Data())
			chunk.Release()
		}
	case *arrow.Float16Type:
		for idx, chunk := range chunks {
			data := chunk.Data()
			bufs := data.Buffers()
			var swappedBuf *memory.Buffer
			if endian.IsBigEndian && len(bufs) >= 2 && bufs[1] != nil && data.Len() > 0 {
				src := bufs[1].Bytes()
				swappedBuf = memory.NewResizableBuffer(mem)
				swappedBuf.Resize(len(src))
				dst := arrow.Float16Traits.CastFromBytes(swappedBuf.Bytes())
				for i := data.Offset(); i < data.Offset()+data.Len(); i++ {
					off := i * arrow.Float16SizeBytes
					dst[i] = float16.FromLEBytes(src[off : off+arrow.Float16SizeBytes])
				}
				bufs = []*memory.Buffer{bufs[0], swappedBuf}
			}
			f16Data := array.NewData(dt, data.Len(), bufs, nil, data.NullN(), data.Offset())
			if swappedBuf != nil {
				swappedBuf.Release()
			}
			chunks[idx] = array.NewFloat16Data(f16Data)
			f16Data.Release()
			chunk.Release()
		}
	}
	return arrow.NewChunked(dt, chunks), nil
}

type parquetInteger interface {
	~int32 | ~int64
}

type arrowInteger interface {
	~int8 | ~uint8 | ~int16 | ~uint16 | ~int32 | ~uint32 | ~int64 | ~uint64
}

func convertIntegerValues[Out arrowInteger, In parquetInteger](out []Out, values []In) {
	for i, value := range values {
		out[i] = Out(value)
	}
}

func transferIntegerValues[In parquetInteger](values []In, data []byte, dt arrow.Type) {
	switch dt {
	case arrow.INT8:
		convertIntegerValues(arrow.Int8Traits.CastFromBytes(data), values)
	case arrow.UINT8:
		convertIntegerValues(arrow.Uint8Traits.CastFromBytes(data), values)
	case arrow.INT16:
		convertIntegerValues(arrow.Int16Traits.CastFromBytes(data), values)
	case arrow.UINT16:
		convertIntegerValues(arrow.Uint16Traits.CastFromBytes(data), values)
	case arrow.UINT32:
		convertIntegerValues(arrow.Uint32Traits.CastFromBytes(data), values)
	case arrow.UINT64:
		convertIntegerValues(arrow.Uint64Traits.CastFromBytes(data), values)
	case arrow.DATE32:
		convertIntegerValues(arrow.Date32Traits.CastFromBytes(data), values)
	case arrow.TIME32:
		convertIntegerValues(arrow.Time32Traits.CastFromBytes(data), values)
	case arrow.TIME64:
		convertIntegerValues(arrow.Time64Traits.CastFromBytes(data), values)
	}
}

func transferInt(rdr file.RecordReader, dt arrow.DataType) arrow.ArrayData {
	// create buffer for proper type since parquet only has int32 and int64
	// physical representations, but we want the correct type representation
	// for Arrow's in memory buffer.
	data := make([]byte, rdr.ValuesWritten()*int(bitutil.BytesForBits(int64(dt.(arrow.FixedWidthDataType).BitWidth()))))

	length := rdr.ValuesWritten()
	// copy the values semantically with the correct types
	switch rdr.Type() {
	case parquet.Types.Int32:
		values := arrow.Int32Traits.CastFromBytes(rdr.Values())[:length]
		transferIntegerValues(values, data, dt.ID())
	case parquet.Types.Int64:
		values := arrow.Int64Traits.CastFromBytes(rdr.Values())[:length]
		transferIntegerValues(values, data, dt.ID())
	}

	bitmap := rdr.ReleaseValidBits()
	if bitmap != nil {
		defer bitmap.Release()
	}

	return array.NewData(dt, rdr.ValuesWritten(), []*memory.Buffer{
		bitmap, memory.NewBufferBytes(data),
	}, nil, int(rdr.NullCount()), 0)
}

func transferBool(rdr file.RecordReader) arrow.ArrayData {
	length := rdr.ValuesWritten()
	bitmap := rdr.ReleaseValidBits()
	if bitmap != nil {
		defer bitmap.Release()
	}
	var values *memory.Buffer
	if boolReader, ok := rdr.(file.BooleanRecordReader); ok {
		values = boolReader.ReleaseValueBitmap()
	} else {
		// Keep the bridge compatible with RecordReader implementations that do
		// not expose the packed Boolean fast path.
		data := make([]byte, int(bitutil.BytesForBits(int64(length))))
		for idx, value := range rdr.Values()[:length] {
			if value != 0 {
				bitutil.SetBit(data, idx)
			}
		}
		values = memory.NewBufferBytes(data)
	}
	defer values.Release()
	return array.NewData(&arrow.BooleanType{}, length, []*memory.Buffer{
		bitmap, values,
	}, nil, int(rdr.NullCount()), 0)
}

var milliPerDay = time.Duration(24 * time.Hour).Milliseconds()

// parquet equivalent for date64 is a 32-bit integer of the number of days
// since the epoch. Convert each value to milliseconds for date64
func transferDate64(rdr file.RecordReader, dt arrow.DataType) arrow.ArrayData {
	length := rdr.ValuesWritten()
	values := arrow.Int32Traits.CastFromBytes(rdr.Values())

	data := make([]byte, arrow.Int64Traits.BytesRequired(length))
	out := arrow.Int64Traits.CastFromBytes(data)
	for idx, val := range values[:length] {
		out[idx] = int64(val) * milliPerDay
	}

	bitmap := rdr.ReleaseValidBits()
	if bitmap != nil {
		defer bitmap.Release()
	}
	return array.NewData(dt, length, []*memory.Buffer{
		bitmap, memory.NewBufferBytes(data),
	}, nil, int(rdr.NullCount()), 0)
}

// coerce int96 to nanosecond timestamp
func transferInt96(rdr file.RecordReader, dt arrow.DataType) (arrow.ArrayData, error) {
	length := rdr.ValuesWritten()
	values := parquet.Int96Traits.CastFromBytes(rdr.Values())

	bitmap := rdr.ReleaseValidBits()
	if bitmap != nil {
		defer bitmap.Release()
	}

	data := make([]byte, arrow.Int64SizeBytes*length)
	out := arrow.Int64Traits.CastFromBytes(data)

	for idx, val := range values[:length] {
		if bitmap == nil || bitutil.BitIsSet(bitmap.Bytes(), idx) {
			timestamp, err := val.ToTimestamp()
			if err != nil {
				return nil, fmt.Errorf("parquet INT96 timestamp at index %d: %w", idx, err)
			}
			out[idx] = int64(timestamp)
		}
	}

	return array.NewData(dt, length, []*memory.Buffer{
		bitmap, memory.NewBufferBytes(data),
	}, nil, int(rdr.NullCount()), 0), nil
}

// convert physical integer storage of a decimal logical type to a decimal typed array
func transferDecimalIntegerValues[In parquetInteger](values []In, dt arrow.Type, nullmap []byte) ([]byte, error) {
	switch dt {
	case arrow.DECIMAL32:
		data := make([]byte, arrow.Decimal32Traits.BytesRequired(len(values)))
		out := arrow.Decimal32Traits.CastFromBytes(data)
		for i, value := range values {
			v := int64(value)
			if (nullmap == nil || bitutil.BitIsSet(nullmap, i)) && (v < math.MinInt32 || v > math.MaxInt32) {
				return nil, fmt.Errorf("%w: parquet decimal INT64 value %d overflows Decimal32", arrow.ErrInvalid, v)
			}
			out[i] = decimal.Decimal32(v)
		}
		return data, nil
	case arrow.DECIMAL64:
		data := make([]byte, arrow.Decimal64Traits.BytesRequired(len(values)))
		out := arrow.Decimal64Traits.CastFromBytes(data)
		for i, value := range values {
			out[i] = decimal.Decimal64(value)
		}
		return data, nil
	case arrow.DECIMAL128:
		data := make([]byte, arrow.Decimal128Traits.BytesRequired(len(values)))
		out := arrow.Decimal128Traits.CastFromBytes(data)
		for i, value := range values {
			out[i] = decimal.Decimal128FromI64(int64(value))
		}
		return data, nil
	case arrow.DECIMAL256:
		data := make([]byte, arrow.Decimal256Traits.BytesRequired(len(values)))
		out := arrow.Decimal256Traits.CastFromBytes(data)
		for i, value := range values {
			out[i] = decimal.Decimal256FromI64(int64(value))
		}
		return data, nil
	}
	return nil, nil
}

func transferDecimalInteger(rdr file.RecordReader, dt arrow.DataType) (arrow.ArrayData, error) {
	length := rdr.ValuesWritten()

	var (
		nullmap   *memory.Buffer
		nullBytes []byte
	)
	if rdr.NullCount() > 0 {
		nullmap = rdr.ReleaseValidBits()
		if nullmap != nil {
			defer nullmap.Release()
			nullBytes = nullmap.Bytes()
		}
	}

	var (
		data []byte
		err  error
	)
	switch rdr.Type() {
	case parquet.Types.Int32:
		values := arrow.Int32Traits.CastFromBytes(rdr.Values())[:length]
		data, err = transferDecimalIntegerValues(values, dt.ID(), nullBytes)
	case parquet.Types.Int64:
		values := arrow.Int64Traits.CastFromBytes(rdr.Values())[:length]
		data, err = transferDecimalIntegerValues(values, dt.ID(), nullBytes)
	}
	if err != nil {
		return nil, err
	}

	return array.NewData(dt, length, []*memory.Buffer{
		nullmap, memory.NewBufferBytes(data),
	}, nil, int(rdr.NullCount()), 0), nil
}

// signExtendBigEndian decodes 1..8 big-endian two's-complement bytes into a sign-extended int64.
func signExtendBigEndian(b []byte) int64 {
	switch len(b) {
	case 1:
		return int64(int8(b[0]))
	case 2:
		return int64(int16(binary.BigEndian.Uint16(b)))
	case 3:
		return int64(int8(b[0]))<<16 | int64(binary.BigEndian.Uint16(b[1:]))
	case 4:
		return int64(int32(binary.BigEndian.Uint32(b)))
	case 5:
		return int64(int8(b[0]))<<32 | int64(binary.BigEndian.Uint32(b[1:]))
	case 6:
		return int64(int16(binary.BigEndian.Uint16(b)))<<32 | int64(binary.BigEndian.Uint32(b[2:]))
	case 7:
		return int64(int8(b[0]))<<48 | int64(binary.BigEndian.Uint16(b[1:]))<<32 | int64(binary.BigEndian.Uint32(b[3:]))
	default:
		return int64(binary.BigEndian.Uint64(b))
	}
}

func decodeBigEndianDecimal128(buf []byte) decimal.Decimal128 {
	switch n := len(buf); {
	case n == 16:
		return decimal.NewDecimal128(
			int64(binary.BigEndian.Uint64(buf[:8])),
			binary.BigEndian.Uint64(buf[8:16]),
		)
	case n <= 8:
		return decimal.Decimal128FromI64(signExtendBigEndian(buf))
	default:
		split := n - 8
		return decimal.NewDecimal128(
			signExtendBigEndian(buf[:split]),
			binary.BigEndian.Uint64(buf[split:]),
		)
	}
}

func decodeBigEndianDecimal256(buf []byte) decimal.Decimal256 {
	switch n := len(buf); {
	case n == 32:
		return decimal.NewDecimal256(
			binary.BigEndian.Uint64(buf[0:8]),
			binary.BigEndian.Uint64(buf[8:16]),
			binary.BigEndian.Uint64(buf[16:24]),
			binary.BigEndian.Uint64(buf[24:32]),
		)
	case n <= 8:
		return decimal.Decimal256FromI64(signExtendBigEndian(buf))
	case n <= 16:
		hi := signExtendBigEndian(buf[:n-8])
		s := uint64(hi >> 63)
		return decimal.NewDecimal256(s, s, uint64(hi), binary.BigEndian.Uint64(buf[n-8:]))
	case n <= 24:
		w2 := signExtendBigEndian(buf[:n-16])
		s := uint64(w2 >> 63)
		return decimal.NewDecimal256(s, uint64(w2), binary.BigEndian.Uint64(buf[n-16:n-8]), binary.BigEndian.Uint64(buf[n-8:]))
	default:
		w3 := signExtendBigEndian(buf[:n-24])
		return decimal.NewDecimal256(uint64(w3), binary.BigEndian.Uint64(buf[n-24:n-16]), binary.BigEndian.Uint64(buf[n-16:n-8]), binary.BigEndian.Uint64(buf[n-8:]))
	}
}

func decimalByteLenErr(dt arrow.DataType, n int) error {
	if n <= 0 {
		return fmt.Errorf("invalid BYTEARRAY length for type: %s", dt)
	}
	switch dt.ID() {
	case arrow.DECIMAL32:
		return fmt.Errorf("%w: length of byte array for bigEndianToDecimal32 was %d but must be between 1 and 4",
			arrow.ErrInvalid, n)
	case arrow.DECIMAL64:
		return fmt.Errorf("%w: length of byte array for bigEndianToDecimal64 was %d but must be between 1 and 8",
			arrow.ErrInvalid, n)
	case arrow.DECIMAL256:
		return fmt.Errorf("%w: length of byte array for bigEndianToDecimal256 was %d but must be between 1 and 32",
			arrow.ErrInvalid, n)
	default:
		return fmt.Errorf("length of byte array passed to bigEndianToDecimal128 was %d but must be between 1 and 16", n)
	}
}

func transferDecimalNullBitmap(in arrow.Array, length, nullCount int) *memory.Buffer {
	if nullCount == 0 {
		return nil
	}
	nullBuf := in.Data().Buffers()[0]
	if nullBuf == nil || in.Data().Offset() == 0 {
		return nullBuf
	}
	shifted := make([]byte, bitutil.BytesForBits(int64(length)))
	bitutil.CopyBitmap(nullBuf.Bytes(), in.Data().Offset(), length, shifted, 0)
	return memory.NewBufferBytes(shifted)
}

func decodeFixedSizeBinaryDecimal32(in *array.FixedSizeBinary, dt arrow.DataType, out []decimal.Decimal32) error {
	byteWidth := in.DataType().(*arrow.FixedSizeBinaryType).ByteWidth
	if byteWidth <= 0 || byteWidth > arrow.Decimal32SizeBytes {
		return decimalByteLenErr(dt, byteWidth)
	}

	start := in.Data().Offset() * byteWidth
	raw := in.Data().Buffers()[1].Bytes()[start : start+len(out)*byteWidth]
	if byteWidth == arrow.Decimal32SizeBytes {
		for i := range out {
			off := i * arrow.Decimal32SizeBytes
			out[i] = decimal.Decimal32(int32(binary.BigEndian.Uint32(raw[off : off+arrow.Decimal32SizeBytes])))
		}
		return nil
	}
	for i, off := 0, 0; i < len(out); i, off = i+1, off+byteWidth {
		out[i] = decimal.Decimal32(signExtendBigEndian(raw[off : off+byteWidth]))
	}
	return nil
}

func decodeFixedSizeBinaryDecimal64(in *array.FixedSizeBinary, dt arrow.DataType, out []decimal.Decimal64) error {
	byteWidth := in.DataType().(*arrow.FixedSizeBinaryType).ByteWidth
	if byteWidth <= 0 || byteWidth > arrow.Decimal64SizeBytes {
		return decimalByteLenErr(dt, byteWidth)
	}

	start := in.Data().Offset() * byteWidth
	raw := in.Data().Buffers()[1].Bytes()[start : start+len(out)*byteWidth]
	if byteWidth == arrow.Decimal64SizeBytes {
		for i := range out {
			off := i * arrow.Decimal64SizeBytes
			out[i] = decimal.Decimal64(int64(binary.BigEndian.Uint64(raw[off : off+arrow.Decimal64SizeBytes])))
		}
		return nil
	}
	for i, off := 0, 0; i < len(out); i, off = i+1, off+byteWidth {
		out[i] = decimal.Decimal64(signExtendBigEndian(raw[off : off+byteWidth]))
	}
	return nil
}

func decodeFixedSizeBinaryDecimal128(in *array.FixedSizeBinary, dt arrow.DataType, out []decimal.Decimal128) error {
	byteWidth := in.DataType().(*arrow.FixedSizeBinaryType).ByteWidth
	if byteWidth <= 0 || byteWidth > 16 {
		return decimalByteLenErr(dt, byteWidth)
	}

	start := in.Data().Offset() * byteWidth
	raw := in.Data().Buffers()[1].Bytes()[start : start+len(out)*byteWidth]
	switch byteWidth {
	case 16:
		for i := range out {
			b := raw[i*16 : i*16+16]
			out[i] = decimal.NewDecimal128(
				int64(binary.BigEndian.Uint64(b[:8])),
				binary.BigEndian.Uint64(b[8:16]),
			)
		}
	case 8:
		for i := range out {
			off := i * 8
			out[i] = decimal.Decimal128FromI64(int64(binary.BigEndian.Uint64(raw[off : off+8])))
		}
	default:
		for i, off := 0, 0; i < len(out); i, off = i+1, off+byteWidth {
			out[i] = decodeBigEndianDecimal128(raw[off : off+byteWidth])
		}
	}
	return nil
}

func decodeFixedSizeBinaryDecimal256(in *array.FixedSizeBinary, dt arrow.DataType, out []decimal.Decimal256) error {
	byteWidth := in.DataType().(*arrow.FixedSizeBinaryType).ByteWidth
	if byteWidth <= 0 || byteWidth > 32 {
		return decimalByteLenErr(dt, byteWidth)
	}

	start := in.Data().Offset() * byteWidth
	raw := in.Data().Buffers()[1].Bytes()[start : start+len(out)*byteWidth]
	if byteWidth == 32 {
		for i := range out {
			b := raw[i*32 : i*32+32]
			out[i] = decimal.NewDecimal256(
				binary.BigEndian.Uint64(b[0:8]),
				binary.BigEndian.Uint64(b[8:16]),
				binary.BigEndian.Uint64(b[16:24]),
				binary.BigEndian.Uint64(b[24:32]),
			)
		}
		return nil
	}
	for i, off := 0, 0; i < len(out); i, off = i+1, off+byteWidth {
		out[i] = decodeBigEndianDecimal256(raw[off : off+byteWidth])
	}
	return nil
}

func decodeBinaryDecimal32[O ~int32 | ~int64](offsets []O, raw, validBits []byte, bitOffset, nullCount int, dt arrow.DataType, out []decimal.Decimal32) error {
	base := offsets[0]
	hasNulls := nullCount > 0 && len(validBits) > 0
	for i := range out {
		if hasNulls && !bitutil.BitIsSet(validBits, bitOffset+i) {
			continue
		}
		rec := raw[offsets[i]-base : offsets[i+1]-base]
		if len(rec) <= 0 || len(rec) > arrow.Decimal32SizeBytes {
			return decimalByteLenErr(dt, len(rec))
		}
		out[i] = decimal.Decimal32(signExtendBigEndian(rec))
	}
	return nil
}

func decodeBinaryDecimal64[O ~int32 | ~int64](offsets []O, raw, validBits []byte, bitOffset, nullCount int, dt arrow.DataType, out []decimal.Decimal64) error {
	base := offsets[0]
	hasNulls := nullCount > 0 && len(validBits) > 0
	for i := range out {
		if hasNulls && !bitutil.BitIsSet(validBits, bitOffset+i) {
			continue
		}
		rec := raw[offsets[i]-base : offsets[i+1]-base]
		if len(rec) <= 0 || len(rec) > arrow.Decimal64SizeBytes {
			return decimalByteLenErr(dt, len(rec))
		}
		out[i] = decimal.Decimal64(signExtendBigEndian(rec))
	}
	return nil
}

func decodeBinaryDecimal128[O ~int32 | ~int64](offsets []O, raw, validBits []byte, bitOffset, nullCount int, dt arrow.DataType, out []decimal.Decimal128) error {
	base := offsets[0]
	hasNulls := nullCount > 0 && len(validBits) > 0
	for i := range out {
		if hasNulls && !bitutil.BitIsSet(validBits, bitOffset+i) {
			continue
		}
		rec := raw[offsets[i]-base : offsets[i+1]-base]
		if len(rec) <= 0 || len(rec) > 16 {
			return decimalByteLenErr(dt, len(rec))
		}
		out[i] = decodeBigEndianDecimal128(rec)
	}
	return nil
}

func decodeBinaryDecimal256[O ~int32 | ~int64](offsets []O, raw, validBits []byte, bitOffset, nullCount int, dt arrow.DataType, out []decimal.Decimal256) error {
	base := offsets[0]
	hasNulls := nullCount > 0 && len(validBits) > 0
	for i := range out {
		if hasNulls && !bitutil.BitIsSet(validBits, bitOffset+i) {
			continue
		}
		rec := raw[offsets[i]-base : offsets[i+1]-base]
		if len(rec) <= 0 || len(rec) > 32 {
			return decimalByteLenErr(dt, len(rec))
		}
		out[i] = decodeBigEndianDecimal256(rec)
	}
	return nil
}

func convertDecimalBytesChunk(chunk arrow.Array, dt arrow.DataType) (arrow.Array, error) {
	switch chunk.(type) {
	case *array.FixedSizeBinary, *array.Binary, *array.LargeBinary:
	default:
		return nil, fmt.Errorf("%w: unsupported array type %T for %s", arrow.ErrInvalid, chunk, dt)
	}

	length := chunk.Len()
	nullCount := chunk.NullN()
	var data []byte
	switch dt.ID() {
	case arrow.DECIMAL32:
		data = make([]byte, arrow.Decimal32Traits.BytesRequired(length))
		if length > 0 && nullCount < length {
			out := arrow.Decimal32Traits.CastFromBytes(data)
			var err error
			switch in := chunk.(type) {
			case *array.FixedSizeBinary:
				err = decodeFixedSizeBinaryDecimal32(in, dt, out)
			case *array.Binary:
				err = decodeBinaryDecimal32(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			case *array.LargeBinary:
				err = decodeBinaryDecimal32(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			}
			if err != nil {
				return nil, err
			}
		}
	case arrow.DECIMAL64:
		data = make([]byte, arrow.Decimal64Traits.BytesRequired(length))
		if length > 0 && nullCount < length {
			out := arrow.Decimal64Traits.CastFromBytes(data)
			var err error
			switch in := chunk.(type) {
			case *array.FixedSizeBinary:
				err = decodeFixedSizeBinaryDecimal64(in, dt, out)
			case *array.Binary:
				err = decodeBinaryDecimal64(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			case *array.LargeBinary:
				err = decodeBinaryDecimal64(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			}
			if err != nil {
				return nil, err
			}
		}
	case arrow.DECIMAL128:
		data = make([]byte, arrow.Decimal128Traits.BytesRequired(length))
		if length > 0 && nullCount < length {
			out := arrow.Decimal128Traits.CastFromBytes(data)
			var err error
			switch in := chunk.(type) {
			case *array.FixedSizeBinary:
				err = decodeFixedSizeBinaryDecimal128(in, dt, out)
			case *array.Binary:
				err = decodeBinaryDecimal128(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			case *array.LargeBinary:
				err = decodeBinaryDecimal128(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			}
			if err != nil {
				return nil, err
			}
		}
	case arrow.DECIMAL256:
		data = make([]byte, arrow.Decimal256Traits.BytesRequired(length))
		if length > 0 && nullCount < length {
			out := arrow.Decimal256Traits.CastFromBytes(data)
			var err error
			switch in := chunk.(type) {
			case *array.FixedSizeBinary:
				err = decodeFixedSizeBinaryDecimal256(in, dt, out)
			case *array.Binary:
				err = decodeBinaryDecimal256(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			case *array.LargeBinary:
				err = decodeBinaryDecimal256(in.ValueOffsets(), in.ValueBytes(), in.NullBitmapBytes(), in.Data().Offset(), nullCount, dt, out)
			}
			if err != nil {
				return nil, err
			}
		}
	default:
		return nil, arrow.ErrNotImplemented
	}

	ret := array.NewData(dt, length, []*memory.Buffer{
		transferDecimalNullBitmap(chunk, length, nullCount),
		memory.NewBufferBytes(data),
	}, nil, nullCount, 0)
	defer ret.Release()
	return array.MakeFromData(ret), nil
}

// convert physical byte storage, instead of integers, to decimal32, decimal64, decimal128 or decimal256
func transferDecimalBytes(rdr file.BinaryRecordReader, dt arrow.DataType) (*arrow.Chunked, error) {
	chunks := rdr.GetBuilderChunks()
	defer releaseArrays(chunks)

	switch dt.ID() {
	case arrow.DECIMAL32, arrow.DECIMAL64, arrow.DECIMAL128, arrow.DECIMAL256:
	default:
		return nil, arrow.ErrNotImplemented
	}
	for idx, chunk := range chunks {
		converted, err := convertDecimalBytesChunk(chunk, dt)
		if err != nil {
			return nil, err
		}
		chunk.Release()
		chunks[idx] = converted
	}
	return arrow.NewChunked(dt, chunks), nil
}

func transferDictionary(rdr file.RecordReader, logicalValueType arrow.DataType, mem memory.Allocator) (*arrow.Chunked, error) {
	brdr := rdr.(file.BinaryRecordReader)
	chunks := brdr.GetBuilderChunks()
	defer releaseArrays(chunks)

	dictType, ok := logicalValueType.(*arrow.DictionaryType)
	if !ok || dictType.IndexType.ID() == arrow.INT32 {
		return arrow.NewChunked(logicalValueType, chunks), nil
	}

	ctx := compute.WithAllocator(context.Background(), mem)
	for idx, chunk := range chunks {
		dictArr, ok := chunk.(*array.Dictionary)
		if !ok {
			return nil, fmt.Errorf("expected dictionary array, got %T", chunk)
		}

		indices, err := compute.CastArray(ctx, dictArr.Indices(), compute.SafeCastOptions(dictType.IndexType))
		if err != nil {
			return nil, err
		}
		converted, err := array.NewValidatedDictionaryArray(dictType, indices, dictArr.Dictionary())
		indices.Release()
		if err != nil {
			return nil, err
		}
		chunk.Release()
		chunks[idx] = converted
	}
	return arrow.NewChunked(logicalValueType, chunks), nil
}
