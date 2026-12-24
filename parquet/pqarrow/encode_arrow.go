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

//go:build !pqarrow_read_only

package pqarrow

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/float16"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/cdc"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

// get the count of the number of leaf arrays for the type
func calcLeafCount(dt arrow.DataType) int {
	switch dt := dt.(type) {
	case arrow.ExtensionType:
		return calcLeafCount(dt.StorageType())
	case arrow.NestedType:
		nleaves := 0
		for _, f := range dt.Fields() {
			nleaves += calcLeafCount(f.Type)
		}
		return nleaves
	case *arrow.DictionaryType:
		return calcLeafCount(dt.ValueType)
	default:
		return 1
	}
}

func nullableRoot(manifest *SchemaManifest, field *SchemaField) bool {
	curField := field
	nullable := field.Field.Nullable
	for curField != nil {
		nullable = curField.Field.Nullable
		curField = manifest.GetParent(curField)
	}
	return nullable
}

func decimal128FitsInt32(val decimal.Decimal128) bool {
	switch val.HighBits() {
	case 0:
		return val.LowBits() <= math.MaxInt32
	case -1:
		return val.LowBits() >= uint64(0xffffffff80000000)
	default:
		return false
	}
}

func decimal128FitsInt64(val decimal.Decimal128) bool {
	switch val.HighBits() {
	case 0:
		return val.LowBits() <= math.MaxInt64
	case -1:
		return val.LowBits() >= uint64(0x8000000000000000)
	default:
		return false
	}
}

func decimal256FitsInt32(val decimal.Decimal256) bool {
	words := val.Array()
	switch {
	case words[1] == 0 && words[2] == 0 && words[3] == 0:
		return words[0] <= math.MaxInt32
	case words[1] == math.MaxUint64 && words[2] == math.MaxUint64 && words[3] == math.MaxUint64:
		return words[0] >= uint64(0xffffffff80000000)
	default:
		return false
	}
}

func decimal256FitsInt64(val decimal.Decimal256) bool {
	words := val.Array()
	switch {
	case words[1] == 0 && words[2] == 0 && words[3] == 0:
		return words[0] <= math.MaxInt64
	case words[1] == math.MaxUint64 && words[2] == math.MaxUint64 && words[3] == math.MaxUint64:
		return words[0] >= uint64(0x8000000000000000)
	default:
		return false
	}
}

func targetDecimalPrecision(cw file.ColumnChunkWriter) (int32, bool) {
	logical, ok := cw.Descr().LogicalType().(schema.DecimalLogicalType)
	if !ok {
		return 0, false
	}
	return logical.Precision(), true
}

func decimal64FitsInt32(val decimal.Decimal64) bool {
	return val >= math.MinInt32 && val <= math.MaxInt32
}

func decimal32FitsTargetPrecision(val decimal.Decimal32, precision int32) bool {
	if precision <= 0 || precision > int32(decimal.MaxPrecision[decimal.Decimal32]()) {
		return false
	}
	return val.FitsInPrecision(precision)
}

func decimal64FitsTargetPrecision(val decimal.Decimal64, precision int32) bool {
	if precision <= 0 || precision > int32(decimal.MaxPrecision[decimal.Decimal64]()) {
		return false
	}
	return val.FitsInPrecision(precision)
}

func decimal128FitsTargetPrecision(val decimal.Decimal128, precision int32) bool {
	if precision <= 0 || precision > int32(decimal.MaxPrecision[decimal.Decimal128]()) {
		return false
	}
	return val.FitsInPrecision(precision)
}

func decimal256FitsTargetPrecision(val decimal.Decimal256, precision int32) bool {
	if precision <= 0 || precision > int32(decimal.MaxPrecision[decimal.Decimal256]()) {
		return false
	}
	return val.FitsInPrecision(precision)
}

// validatePresentDecimalValues visits only values represented by a definition
// level. Values below the repeated ancestor definition level are list
// placeholders and do not have a corresponding entry in arr.
func validatePresentDecimalValues(arr arrow.Array, defLevels []int16, levelInfo file.LevelInfo, validate func(int) error) error {
	if len(defLevels) == 0 {
		for idx := 0; idx < arr.Len(); idx++ {
			if arr.IsValid(idx) {
				if err := validate(idx); err != nil {
					return err
				}
			}
		}
		return nil
	}

	valueIdx := 0
	for _, defLevel := range defLevels {
		if defLevel < levelInfo.RepeatedAncestorDefLevel {
			continue
		}
		if valueIdx >= arr.Len() {
			break
		}
		if defLevel == levelInfo.DefLevel && arr.IsValid(valueIdx) {
			if err := validate(valueIdx); err != nil {
				return err
			}
		}
		valueIdx++
	}
	return nil
}

// arrowColumnWriter is a convenience object for easily writing arrow data to a specific
// set of columns in a parquet file. Since a single arrow array can itself be a nested type
// consisting of multiple columns of data, this will write to all of the appropriate leaves in
// the parquet file, allowing easy writing of nested columns.
type arrowColumnWriter struct {
	builders  []*multipathLevelBuilder
	leafCount int
	colIdx    int
	rgw       file.RowGroupWriter
	chunkers  []*cdc.Chunker
}

// newArrowColumnWriter returns a new writer using the chunked array to determine the number of leaf columns,
// and the provided schema manifest to determine the paths for writing the columns.
//
// Using an arrow column writer is a convenience to avoid having to process the arrow array yourself
// and determine the correct definition and repetition levels manually.
func newArrowColumnWriter(data *arrow.Chunked, offset, size int64, manifest *SchemaManifest, rgw file.RowGroupWriter, leafColIdx int, chunkers []*cdc.Chunker) (arrowColumnWriter, error) {
	if data.Len() == 0 {
		return arrowColumnWriter{leafCount: calcLeafCount(data.DataType()), rgw: rgw}, nil
	}

	var (
		absPos      int64
		chunkOffset int64
		chunkIdx    int
		values      int64
	)

	for idx, chnk := range data.Chunks() {
		chunkIdx = idx
		if absPos >= offset {
			break
		}

		chunkLen := int64(chnk.Len())
		if absPos+chunkLen > offset {
			chunkOffset = offset - absPos
			break
		}

		absPos += chunkLen
	}

	if absPos >= int64(data.Len()) {
		return arrowColumnWriter{}, errors.New("cannot write data at offset past end of chunked array")
	}

	leafCount := calcLeafCount(data.DataType())
	isNullable := false
	// row group writer hasn't been advanced yet so add 1 to the current
	// which is the one this instance will start writing for
	// colIdx := rgw.CurrentColumn() + 1

	schemaField, err := manifest.GetColumnField(leafColIdx)
	if err != nil {
		return arrowColumnWriter{}, err
	}
	remaining := manifest.descr.NumColumns() - leafColIdx
	if leafCount > remaining {
		return arrowColumnWriter{}, fmt.Errorf("%w: array needs %d Parquet columns starting at index %d, with %d remaining",
			arrow.ErrInvalid, leafCount, leafColIdx, remaining)
	}
	isNullable = nullableRoot(manifest, schemaField)

	vectorLeaves := finiteVectorLeaves(manifest.descr, leafColIdx, leafCount)

	builders := make([]*multipathLevelBuilder, 0)
	releaseBuilders := func() {
		for _, bldr := range builders {
			bldr.Release()
		}
	}
	for values < size {
		chunk := data.Chunk(chunkIdx)
		available := int64(chunk.Len() - int(chunkOffset))
		chunkWriteSize := utils.Min(size-values, available)

		// the chunk offset will be 0 here except for possibly the first chunk
		// because of the above advancing logic
		arrToWrite := array.NewSlice(chunk, chunkOffset, chunkOffset+chunkWriteSize)

		if arrToWrite.Len() > 0 {
			bldr, err := newMultipathLevelBuilder(arrToWrite, isNullable, vectorLeaves)
			arrToWrite.Release()
			if err != nil {
				releaseBuilders()
				return arrowColumnWriter{}, err
			}
			if leafCount != bldr.leafCount() {
				bldr.Release()
				releaseBuilders()
				return arrowColumnWriter{}, fmt.Errorf("data type leaf_count != builder leaf_count: %d - %d", leafCount, bldr.leafCount())
			}
			builders = append(builders, bldr)
		} else {
			arrToWrite.Release()
		}

		if chunkWriteSize == available {
			chunkOffset = 0
			chunkIdx++
		}
		values += chunkWriteSize
	}

	return arrowColumnWriter{builders: builders, leafCount: leafCount, rgw: rgw, colIdx: leafColIdx, chunkers: chunkers}, nil
}

type leafWriteJob struct {
	builders []*multipathLevelBuilder
	leafIdx  int
	cw       file.ColumnChunkWriter
	chunker  *cdc.Chunker
}

func (job leafWriteJob) execute(props *ArrowWriterProperties) error {
	arrCtx := arrowWriteContext{props: *props}
	for _, bldr := range job.builders {
		if err := job.writeChunk(&arrCtx, bldr); err != nil {
			return err
		}
	}
	return nil
}

// writeChunk writes one multipathLevelBuilder chunk to job.cw. Its deferred
// Releases free a concatenated copy and the level result as soon as this chunk
// finishes, including when the write panics.
func (job leafWriteJob) writeChunk(arrCtx *arrowWriteContext, bldr *multipathLevelBuilder) error {
	res, err := bldr.write(job.leafIdx, arrCtx)
	if err != nil {
		return err
	}
	defer res.Release()

	values, err := visitedLeafValues(&res, arrCtx.props.mem)
	if err != nil {
		return err
	}
	defer values.Release()

	return writeArrowToColumn(arrCtx, job.cw, job.chunker, values, res.defLevels, res.repLevels, res.leafIsNullable, true)
}

func (acw *arrowColumnWriter) Release() {
	for _, bldr := range acw.builders {
		bldr.Release()
	}
	acw.builders = nil
}

func (acw *arrowColumnWriter) leafJob(leafIdx int) (leafWriteJob, error) {
	var (
		cw  file.ColumnChunkWriter
		err error
	)

	if acw.rgw.Buffered() {
		cw, err = acw.rgw.(file.BufferedRowGroupWriter).Column(acw.colIdx + leafIdx)
	} else {
		cw, err = acw.rgw.(file.SerialRowGroupWriter).NextColumn()
	}
	if err != nil {
		return leafWriteJob{}, err
	}

	var chunker *cdc.Chunker
	if acw.chunkers != nil {
		chunker = acw.chunkers[acw.colIdx+leafIdx]
	}

	return leafWriteJob{
		builders: acw.builders,
		leafIdx:  leafIdx,
		cw:       cw,
		chunker:  chunker,
	}, nil
}

func (acw *arrowColumnWriter) Write(props *ArrowWriterProperties) error {
	defer acw.Release()
	for leafIdx := 0; leafIdx < acw.leafCount; leafIdx++ {
		job, err := acw.leafJob(leafIdx)
		if err != nil {
			return err
		}
		if err := job.execute(props); err != nil {
			return err
		}
	}
	return nil
}

// visitedLeafValues returns the leaf values covered by the visited element
// ranges. Null fixed-size-list slots still occupy child storage, so a column
// can produce several disjoint ranges; their values are concatenated in order.
func visitedLeafValues(res *multipathLevelResult, mem memory.Allocator) (arrow.Array, error) {
	if len(res.postListVisitedElems) == 1 {
		rng := res.postListVisitedElems[0]
		return array.NewSlice(res.leafArr, rng.start, rng.end), nil
	}

	slices := make([]arrow.Array, len(res.postListVisitedElems))
	for i, rng := range res.postListVisitedElems {
		slices[i] = array.NewSlice(res.leafArr, rng.start, rng.end)
		defer slices[i].Release()
	}
	return array.Concatenate(slices, mem)
}

// WriteArrowToColumn writes apache arrow columnar data directly to a ColumnWriter.
// Returns non-nil error if the array data type is not compatible with the concrete
// writer type.
//
// leafArr is always a primitive (possibly dictionary encoded type).
// Leaf_field_nullable indicates whether the leaf array is considered nullable
// according to its schema in a Table or its parent array.
//
// Content-defined chunking is only supported by FileWriter, so an error is
// returned when the column writer's properties enable it.
func WriteArrowToColumn(ctx context.Context, cw file.ColumnChunkWriter, leafArr arrow.Array, defLevels, repLevels []int16, leafFieldNullable bool) error {
	if _, ok := cw.Properties().ContentDefinedChunking(); ok {
		return fmt.Errorf("%w: pqarrow: content-defined chunking is only supported by FileWriter", arrow.ErrNotImplemented)
	}
	return writeArrowToColumn(arrowCtxFromContext(ctx), cw, nil, leafArr, defLevels, repLevels, leafFieldNullable, false)
}

// writeArrowToColumn is WriteArrowToColumn with optional content-defined
// chunking: when chunker is non-nil the data is split at chunk boundaries and a
// data page is closed between consecutive chunks.
func writeArrowToColumn(arrCtx *arrowWriteContext, cw file.ColumnChunkWriter, chunker *cdc.Chunker, leafArr arrow.Array, defLevels, repLevels []int16, leafFieldNullable, vectorsValidated bool) error {
	if !vectorsValidated && isFiniteVectorLeaf(cw.Descr().SchemaNode()) {
		if err := checkFiniteVectorValues(leafArr, cw.Descr().LogicalType(), 0, leafArr.Len()); err != nil {
			return &finiteVectorError{column: cw.Descr().Path(), row: -1, err: err}
		}
	}
	// Leaf nulls are canonical when there is only a single null element after a list
	// and it is at the leaf.
	colLevelInfo := cw.LevelInfo()
	singleNullable := (colLevelInfo.DefLevel == colLevelInfo.RepeatedAncestorDefLevel+1) && leafFieldNullable
	maybeParentNulls := colLevelInfo.HasNullableValues() && !singleNullable

	if maybeParentNulls && !cw.HasBitsBuffer() {
		buf := memory.NewResizableBuffer(cw.Properties().Allocator())
		buf.Resize(int(bitutil.BytesForBits(cw.Properties().WriteBatchSize())))
		cw.SetBitsBuffer(buf)
	}

	defer arrCtx.release()

	write := func(values arrow.Array, defLevels, repLevels []int16) error {
		if values.DataType().ID() == arrow.DICTIONARY {
			return writeDictionaryArrow(arrCtx, cw, values, defLevels, repLevels, maybeParentNulls)
		}
		return writeDenseArrow(arrCtx, cw, values, defLevels, repLevels, maybeParentNulls)
	}

	if chunker == nil {
		return write(leafArr, defLevels, repLevels)
	}

	// Every column writer of the file package ends pages this way; it isn't part
	// of the ColumnChunkWriter interface so that other implementations still fit.
	pager, ok := cw.(interface{ FlushCurrentPage() error })
	if !ok {
		return fmt.Errorf("%w: pqarrow: content-defined chunking needs a column writer that can end pages, got %T", arrow.ErrNotImplemented, cw)
	}
	chunks, err := chunker.GetChunks(colLevelInfo, defLevels, repLevels, leafArr)
	if err != nil {
		return err
	}

	// writeChunk writes the levels and values of one chunk. Its deferred
	// Release frees the value slice even when the write panics.
	writeChunk := func(chunk cdc.Chunk) error {
		var chunkDef, chunkRep []int16
		if defLevels != nil {
			chunkDef = defLevels[chunk.LevelOffset : chunk.LevelOffset+chunk.NumLevels]
		}
		if repLevels != nil {
			chunkRep = repLevels[chunk.LevelOffset : chunk.LevelOffset+chunk.NumLevels]
		}
		values := array.NewSlice(leafArr, chunk.ValueOffset, chunk.ValueOffset+chunk.NumValues)
		defer values.Release()
		return write(values, chunkDef, chunkRep)
	}

	// A page ends between consecutive chunks; an empty first chunk only ends the
	// page left open by the previous write.
	for i, chunk := range chunks {
		if i > 0 {
			if err := pager.FlushCurrentPage(); err != nil {
				return err
			}
		}
		if chunk.NumLevels == 0 {
			continue
		}
		if err := writeChunk(chunk); err != nil {
			return err
		}
	}
	return nil
}

func finiteVectorLeaves(descr *schema.Schema, firstLeaf, leafCount int) []bool {
	var leaves []bool
	for leaf := range leafCount {
		if isFiniteVectorLeaf(descr.Column(firstLeaf + leaf).SchemaNode()) {
			if leaves == nil {
				leaves = make([]bool, leafCount)
			}
			leaves[leaf] = true
		}
	}
	return leaves
}

func isFiniteVectorLeaf(node schema.Node) bool {
	list := node.Parent()
	if list == nil || list.Parent() == nil {
		return false
	}
	_, ok := list.Parent().LogicalType().(schema.FiniteVectorLogicalType)
	return ok
}

// finiteVectorChecker checks the vector elements that will be written, without
// building definition and repetition levels.
type finiteVectorChecker struct {
	descr        *schema.Schema
	firstLeaf    int
	vectorLeaves []bool
}

// check rejects the first row in [start, end) of arr holding a null or
// non-finite element. rowBase is the input row number of arr's first row.
func (c *finiteVectorChecker) check(arr arrow.Array, nullable bool, start, end, rowBase int64) error {
	failed := c.checkRange(arr, nullable, 0, start, end)
	if failed == nil {
		return nil
	}
	// Only a failed write pays for locating the row.
	for row := start; row < end; row++ {
		if err := c.checkRange(arr, nullable, 0, row, row+1); err != nil {
			err.row = rowBase + row
			return err
		}
	}
	return failed
}

// checkRange visits slots [start, end) of arr, whose first leaf is leaf. It
// skips null slots of nullable fields, as the level builder does.
func (c *finiteVectorChecker) checkRange(arr arrow.Array, nullable bool, leaf int, start, end int64) *finiteVectorError {
	for arr.DataType().ID() == arrow.EXTENSION {
		arr = arr.(array.ExtensionArray).Storage()
	}

	var visit func(start, end int64) *finiteVectorError
	switch arr := arr.(type) {
	case *array.Struct:
		visit = func(start, end int64) *finiteVectorError {
			childLeaf := leaf
			for i, f := range arr.DataType().(*arrow.StructType).Fields() {
				n := calcLeafCount(f.Type)
				if slices.Contains(c.vectorLeaves[childLeaf:childLeaf+n], true) {
					if err := c.checkRange(arr.Field(i), f.Nullable, childLeaf, start, end); err != nil {
						return err
					}
				}
				childLeaf += n
			}
			return nil
		}
	case array.ListLike:
		elemNullable := arr.DataType().(arrow.ListLikeType).ElemField().Nullable
		visit = func(start, end int64) *finiteVectorError {
			first, _ := arr.ValueOffsets(int(start))
			_, last := arr.ValueOffsets(int(end - 1))
			return c.checkRange(arr.ListValues(), elemNullable, leaf, first, last)
		}
	default:
		if !c.vectorLeaves[leaf] {
			return nil
		}
		col := c.descr.Column(c.firstLeaf + leaf)
		if err := checkFiniteVectorValues(arr, col.LogicalType(), int(start), int(end)); err != nil {
			return &finiteVectorError{column: col.Path(), row: -1, err: err}
		}
		return nil
	}

	if start == end {
		return nil
	}
	if !nullable || arr.NullN() == 0 {
		return visit(start, end)
	}
	runs := bitutils.NewSetBitRunReader(arr.NullBitmapBytes(), int64(arr.Data().Offset())+start, end-start)
	for {
		run := runs.NextRun()
		if run.Length == 0 {
			return nil
		}
		if err := visit(start+run.Pos, start+run.Pos+run.Length); err != nil {
			return err
		}
	}
}

// finiteVectorError names the column and, when known, the input row.
type finiteVectorError struct {
	column string
	row    int64
	err    error
}

func (e *finiteVectorError) Error() string {
	if e.row < 0 {
		return fmt.Sprintf("FINITE_VECTOR column %q: %s", e.column, e.err)
	}
	return fmt.Sprintf("FINITE_VECTOR column %q, row %d: %s", e.column, e.row, e.err)
}

func (e *finiteVectorError) Unwrap() error { return e.err }

func checkFiniteVectorValues(values arrow.Array, logical schema.LogicalType, start, end int) error {
	for values.DataType().ID() == arrow.EXTENSION {
		values = values.(array.ExtensionArray).Storage()
	}
	if values.DataType().ID() == arrow.DICTIONARY {
		return fmt.Errorf("%w: dictionary arrays are not supported for FINITE_VECTOR elements", arrow.ErrInvalid)
	}
	if values.NullN() > 0 && (values.NullBitmapBytes() == nil ||
		bitutil.CountSetBits(values.NullBitmapBytes(), values.Data().Offset()+start, end-start) != end-start) {
		return fmt.Errorf("%w: contains a null element", arrow.ErrInvalid)
	}
	finite := true
	switch typed := values.(type) {
	case *array.FixedSizeBinary:
		// A custom extension can use binary storage with a FLOAT16 annotation.
		if _, ok := logical.(schema.Float16LogicalType); !ok {
			break
		}
		if typed.DataType().(*arrow.FixedSizeBinaryType).ByteWidth != arrow.Float16SizeBytes {
			return fmt.Errorf("%w: FLOAT16 elements must be two bytes wide", arrow.ErrInvalid)
		}
		for i := start; i < end; i++ {
			value := float16.FromBits(binary.LittleEndian.Uint16(typed.Value(i)))
			if value.IsNaN() || value.IsInf() {
				finite = false
				break
			}
		}
	case *array.Float16:
		for _, value := range typed.Values()[start:end] {
			if value.IsNaN() || value.IsInf() {
				finite = false
				break
			}
		}
	case *array.Float32:
		finite = allFinite(typed.Values()[start:end])
	case *array.Float64:
		finite = allFinite(typed.Values()[start:end])
	}
	if !finite {
		return fmt.Errorf("%w: contains a non-finite element", arrow.ErrInvalid)
	}
	return nil
}

func allFinite[T float32 | float64](values []T) bool {
	for _, value := range values {
		f := float64(value)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return false
		}
	}
	return true
}

type binaryarr interface {
	ValueOffsets() []int32
}

type binary64arr interface {
	ValueOffsets() []int64
}

func writeDenseArrow(ctx *arrowWriteContext, cw file.ColumnChunkWriter, leafArr arrow.Array, defLevels, repLevels []int16, maybeParentNulls bool) (err error) {
	if leafArr.DataType().ID() == arrow.EXTENSION {
		extensionArray := leafArr.(array.ExtensionArray)
		// Replace leafArr with its underlying storage array
		leafArr = extensionArray.Storage()
	}

	noNulls := cw.Descr().SchemaNode().RepetitionType() == parquet.Repetitions.Required || leafArr.NullN() == 0

	if ctx.dataBuffer == nil {
		ctx.dataBuffer = memory.NewResizableBuffer(cw.Properties().Allocator())
	}

	switch wr := cw.(type) {
	case *file.BooleanColumnChunkWriter:
		if leafArr.DataType().ID() != arrow.BOOL {
			return fmt.Errorf("type mismatch, column is %s, array is %s", cw.Type(), leafArr.DataType().ID())
		}
		if leafArr.Len() == 0 {
			_, err = wr.WriteBatch(nil, defLevels, repLevels)
			break
		}

		boolArr := leafArr.(*array.Boolean)
		var bitmapBytes []byte
		if buf := boolArr.Data().Buffers()[1]; buf != nil {
			bitmapBytes = buf.Bytes()
		}
		bitmapOffset := int64(boolArr.Data().Offset())
		if !maybeParentNulls && noNulls {
			_, err = wr.WriteBitmapBatch(bitmapBytes, bitmapOffset, leafArr.Len(), defLevels, repLevels)
		} else {
			_, err = wr.WriteBitmapBatchSpacedWithError(bitmapBytes, bitmapOffset, leafArr.Len(), defLevels, repLevels, leafArr.NullBitmapBytes(), bitmapOffset)
		}
	case *file.Int32ColumnChunkWriter:
		var data []int32
		switch leafArr.DataType().ID() {
		case arrow.INT32:
			data = leafArr.(*array.Int32).Int32Values()
		case arrow.DATE32, arrow.UINT32:
			if leafArr.Data().Buffers()[1] != nil {
				data = arrow.Int32Traits.CastFromBytes(leafArr.Data().Buffers()[1].Bytes())
				data = data[leafArr.Data().Offset() : leafArr.Data().Offset()+leafArr.Len()]
			}
		case arrow.DECIMAL32:
			arr := leafArr.(*array.Decimal32)
			precision, hasPrecision := targetDecimalPrecision(cw)
			if hasPrecision {
				if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
					val := arr.Value(idx)
					if !decimal32FitsTargetPrecision(val, precision) {
						return fmt.Errorf("%w: Decimal32 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
					}
					return nil
				}); err != nil {
					return err
				}
			}
			if leafArr.Data().Buffers()[1] != nil {
				data = arrow.Int32Traits.CastFromBytes(leafArr.Data().Buffers()[1].Bytes())
				data = data[leafArr.Data().Offset() : leafArr.Data().Offset()+leafArr.Len()]
			}
		case arrow.TIME32:
			if leafArr.DataType().(*arrow.Time32Type).Unit != arrow.Second {
				if leafArr.Data().Buffers()[1] != nil {
					data = arrow.Int32Traits.CastFromBytes(leafArr.Data().Buffers()[1].Bytes())
					data = data[leafArr.Data().Offset() : leafArr.Data().Offset()+leafArr.Len()]
				}
			} else { // coerce time32 if necessary by multiplying by 1000
				ctx.dataBuffer.ResizeNoShrink(arrow.Int32Traits.BytesRequired(leafArr.Len()))
				data = arrow.Int32Traits.CastFromBytes(ctx.dataBuffer.Bytes())
				for idx, val := range leafArr.(*array.Time32).Time32Values() {
					data[idx] = int32(val) * 1000
				}
			}
		case arrow.NULL:
			_, err = wr.WriteBatchSpacedWithError(nil, defLevels, repLevels, leafArr.NullBitmapBytes(), 0)
			return

		default:
			// simple integral cases, parquet physical storage is int32 or int64
			// so we have to create a new array of int32's for anything smaller than
			// 32-bits
			ctx.dataBuffer.ResizeNoShrink(arrow.Int32Traits.BytesRequired(leafArr.Len()))
			data = arrow.Int32Traits.CastFromBytes(ctx.dataBuffer.Bytes())
			switch leafArr.DataType().ID() {
			case arrow.UINT8:
				for idx, val := range leafArr.(*array.Uint8).Uint8Values() {
					data[idx] = int32(val)
				}
			case arrow.INT8:
				for idx, val := range leafArr.(*array.Int8).Int8Values() {
					data[idx] = int32(val)
				}
			case arrow.UINT16:
				for idx, val := range leafArr.(*array.Uint16).Uint16Values() {
					data[idx] = int32(val)
				}
			case arrow.INT16:
				for idx, val := range leafArr.(*array.Int16).Int16Values() {
					data[idx] = int32(val)
				}
			case arrow.DATE64:
				for idx, val := range leafArr.(*array.Date64).Date64Values() {
					data[idx] = int32(val / 86400000) // coerce date64 values
				}
			case arrow.DECIMAL64:
				arr := leafArr.(*array.Decimal64)
				precision, hasPrecision := targetDecimalPrecision(cw)
				if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
					val := arr.Value(idx)
					if !decimal64FitsInt32(val) {
						return fmt.Errorf("%w: Decimal64 value at index %d does not fit in Parquet INT32", arrow.ErrInvalid, idx)
					}
					if hasPrecision && !decimal64FitsTargetPrecision(val, precision) {
						return fmt.Errorf("%w: Decimal64 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
					}
					return nil
				}); err != nil {
					return err
				}
				for idx, val := range arr.Values() {
					data[idx] = int32(val)
				}
			case arrow.DECIMAL128:
				arr := leafArr.(*array.Decimal128)
				precision, hasPrecision := targetDecimalPrecision(cw)
				if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
					val := arr.Value(idx)
					if !decimal128FitsInt32(val) {
						return fmt.Errorf("%w: Decimal128 value at index %d does not fit in Parquet INT32", arrow.ErrInvalid, idx)
					}
					if hasPrecision && !decimal128FitsTargetPrecision(val, precision) {
						return fmt.Errorf("%w: Decimal128 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
					}
					return nil
				}); err != nil {
					return err
				}
				for idx, val := range arr.Values() {
					data[idx] = int32(val.LowBits())
				}
			case arrow.DECIMAL256:
				arr := leafArr.(*array.Decimal256)
				precision, hasPrecision := targetDecimalPrecision(cw)
				if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
					val := arr.Value(idx)
					if !decimal256FitsInt32(val) {
						return fmt.Errorf("%w: Decimal256 value at index %d does not fit in Parquet INT32", arrow.ErrInvalid, idx)
					}
					if hasPrecision && !decimal256FitsTargetPrecision(val, precision) {
						return fmt.Errorf("%w: Decimal256 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
					}
					return nil
				}); err != nil {
					return err
				}
				for idx, val := range arr.Values() {
					data[idx] = int32(val.LowBits())
				}
			default:
				return fmt.Errorf("type mismatch, column is int32 writer, arrow array is %s, and not a compatible type", leafArr.DataType().Name())
			}
		}

		if !maybeParentNulls && noNulls {
			_, err = wr.WriteBatch(data, defLevels, repLevels)
		} else {
			nulls := leafArr.NullBitmapBytes()
			_, err = wr.WriteBatchSpacedWithError(data, defLevels, repLevels, nulls, int64(leafArr.Data().Offset()))
		}
	case *file.Int64ColumnChunkWriter:
		var data []int64
		switch leafArr.DataType().ID() {
		case arrow.TIMESTAMP:
			tstype := leafArr.DataType().(*arrow.TimestampType)
			if ctx.props.coerceTimestamps {
				// user explicitly requested coercion to specific unit
				if tstype.Unit == ctx.props.coerceTimestampUnit {
					// no conversion necessary
					if leafArr.Data().Buffers()[1] != nil {
						data = arrow.Int64Traits.CastFromBytes(leafArr.Data().Buffers()[1].Bytes())
						data = data[leafArr.Data().Offset() : leafArr.Data().Offset()+leafArr.Len()]
					}
				} else {
					ctx.dataBuffer.ResizeNoShrink(arrow.Int64Traits.BytesRequired(leafArr.Len()))
					data = arrow.Int64Traits.CastFromBytes(ctx.dataBuffer.Bytes())
					if err := writeCoerceTimestamps(leafArr.(*array.Timestamp), &ctx.props, data); err != nil {
						return err
					}
				}
			} else if (cw.Properties().Version() == parquet.V1_0 || cw.Properties().Version() == parquet.V2_4) && tstype.Unit == arrow.Nanosecond {
				// absent superceding user instructions, when writing a Parquet Version <=2.4 File,
				// timestamps in nanoseconds are coerced to microseconds
				ctx.dataBuffer.ResizeNoShrink(arrow.Int64Traits.BytesRequired(leafArr.Len()))
				data = arrow.Int64Traits.CastFromBytes(ctx.dataBuffer.Bytes())
				p := NewArrowWriterProperties(WithCoerceTimestamps(arrow.Microsecond), WithTruncatedTimestamps(true))
				if err := writeCoerceTimestamps(leafArr.(*array.Timestamp), &p, data); err != nil {
					return err
				}
			} else if tstype.Unit == arrow.Second {
				// absent superceding user instructions, timestamps in seconds are coerced
				// to milliseconds
				p := NewArrowWriterProperties(WithCoerceTimestamps(arrow.Millisecond))
				ctx.dataBuffer.ResizeNoShrink(arrow.Int64Traits.BytesRequired(leafArr.Len()))
				data = arrow.Int64Traits.CastFromBytes(ctx.dataBuffer.Bytes())
				if err := writeCoerceTimestamps(leafArr.(*array.Timestamp), &p, data); err != nil {
					return err
				}
			} else {
				// no data conversion necessary
				if leafArr.Data().Buffers()[1] != nil {
					data = arrow.Int64Traits.CastFromBytes(leafArr.Data().Buffers()[1].Bytes())
					data = data[leafArr.Data().Offset() : leafArr.Data().Offset()+leafArr.Len()]
				}
			}
		case arrow.UINT32:
			ctx.dataBuffer.ResizeNoShrink(arrow.Int64Traits.BytesRequired(leafArr.Len()))
			data = arrow.Int64Traits.CastFromBytes(ctx.dataBuffer.Bytes())
			for idx, val := range leafArr.(*array.Uint32).Uint32Values() {
				data[idx] = int64(val)
			}
		case arrow.INT64:
			data = leafArr.(*array.Int64).Int64Values()
		case arrow.UINT64, arrow.TIME64, arrow.DATE64:
			if leafArr.Data().Buffers()[1] != nil {
				data = arrow.Int64Traits.CastFromBytes(leafArr.Data().Buffers()[1].Bytes())
				data = data[leafArr.Data().Offset() : leafArr.Data().Offset()+leafArr.Len()]
			}
		case arrow.DECIMAL32:
			ctx.dataBuffer.ResizeNoShrink(arrow.Int64Traits.BytesRequired(leafArr.Len()))
			data = arrow.Int64Traits.CastFromBytes(ctx.dataBuffer.Bytes())
			arr := leafArr.(*array.Decimal32)
			precision, hasPrecision := targetDecimalPrecision(cw)
			if hasPrecision {
				if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
					val := arr.Value(idx)
					if !decimal32FitsTargetPrecision(val, precision) {
						return fmt.Errorf("%w: Decimal32 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
					}
					return nil
				}); err != nil {
					return err
				}
			}
			for idx, val := range arr.Values() {
				data[idx] = int64(val)
			}
		case arrow.DECIMAL64:
			arr := leafArr.(*array.Decimal64)
			precision, hasPrecision := targetDecimalPrecision(cw)
			if hasPrecision {
				if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
					val := arr.Value(idx)
					if !decimal64FitsTargetPrecision(val, precision) {
						return fmt.Errorf("%w: Decimal64 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
					}
					return nil
				}); err != nil {
					return err
				}
			}
			if leafArr.Data().Buffers()[1] != nil {
				data = arrow.Int64Traits.CastFromBytes(leafArr.Data().Buffers()[1].Bytes())
				data = data[leafArr.Data().Offset() : leafArr.Data().Offset()+leafArr.Len()]
			}
		case arrow.DECIMAL128:
			ctx.dataBuffer.ResizeNoShrink(arrow.Int64Traits.BytesRequired(leafArr.Len()))
			data = arrow.Int64Traits.CastFromBytes(ctx.dataBuffer.Bytes())
			arr := leafArr.(*array.Decimal128)
			precision, hasPrecision := targetDecimalPrecision(cw)
			if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
				val := arr.Value(idx)
				if !decimal128FitsInt64(val) {
					return fmt.Errorf("%w: Decimal128 value at index %d does not fit in Parquet INT64", arrow.ErrInvalid, idx)
				}
				if hasPrecision && !decimal128FitsTargetPrecision(val, precision) {
					return fmt.Errorf("%w: Decimal128 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
				}
				return nil
			}); err != nil {
				return err
			}
			for idx, val := range arr.Values() {
				data[idx] = int64(val.LowBits())
			}
		case arrow.DECIMAL256:
			ctx.dataBuffer.ResizeNoShrink(arrow.Int64Traits.BytesRequired(leafArr.Len()))
			data = arrow.Int64Traits.CastFromBytes(ctx.dataBuffer.Bytes())
			arr := leafArr.(*array.Decimal256)
			precision, hasPrecision := targetDecimalPrecision(cw)
			if err := validatePresentDecimalValues(arr, defLevels, cw.LevelInfo(), func(idx int) error {
				val := arr.Value(idx)
				if !decimal256FitsInt64(val) {
					return fmt.Errorf("%w: Decimal256 value at index %d does not fit in Parquet INT64", arrow.ErrInvalid, idx)
				}
				if hasPrecision && !decimal256FitsTargetPrecision(val, precision) {
					return fmt.Errorf("%w: Decimal256 value at index %d does not fit Parquet DECIMAL precision %d", arrow.ErrInvalid, idx, precision)
				}
				return nil
			}); err != nil {
				return err
			}
			for idx, val := range arr.Values() {
				data[idx] = int64(val.LowBits())
			}
		default:
			return fmt.Errorf("unimplemented arrow type to write to int64 column: %s", leafArr.DataType().Name())
		}

		if !maybeParentNulls && noNulls {
			_, err = wr.WriteBatch(data, defLevels, repLevels)
		} else {
			nulls := leafArr.NullBitmapBytes()
			_, err = wr.WriteBatchSpacedWithError(data, defLevels, repLevels, nulls, int64(leafArr.Data().Offset()))
		}
	case *file.Int96ColumnChunkWriter:
		if leafArr.DataType().ID() != arrow.TIMESTAMP {
			return errors.New("unsupported arrow type to write to Int96 column")
		}
		ctx.dataBuffer.ResizeNoShrink(parquet.Int96Traits.BytesRequired(leafArr.Len()))
		data := parquet.Int96Traits.CastFromBytes(ctx.dataBuffer.Bytes())
		input := leafArr.(*array.Timestamp).TimestampValues()
		unit := leafArr.DataType().(*arrow.TimestampType).Unit
		for idx, val := range input {
			arrowTimestampToImpalaTimestamp(unit, int64(val), &data[idx])
		}

		if !maybeParentNulls && noNulls {
			_, err = wr.WriteBatch(data, defLevels, repLevels)
		} else {
			nulls := leafArr.NullBitmapBytes()
			_, err = wr.WriteBatchSpacedWithError(data, defLevels, repLevels, nulls, int64(leafArr.Data().Offset()))
		}
	case *file.Float32ColumnChunkWriter:
		if leafArr.DataType().ID() != arrow.FLOAT32 {
			return errors.New("invalid column type to write to Float")
		}
		if !maybeParentNulls && noNulls {
			_, err = wr.WriteBatch(leafArr.(*array.Float32).Float32Values(), defLevels, repLevels)
		} else {
			_, err = wr.WriteBatchSpacedWithError(leafArr.(*array.Float32).Float32Values(), defLevels, repLevels, leafArr.NullBitmapBytes(), int64(leafArr.Data().Offset()))
		}
	case *file.Float64ColumnChunkWriter:
		if leafArr.DataType().ID() != arrow.FLOAT64 {
			return errors.New("invalid column type to write to Float")
		}
		if !maybeParentNulls && noNulls {
			_, err = wr.WriteBatch(leafArr.(*array.Float64).Float64Values(), defLevels, repLevels)
		} else {
			_, err = wr.WriteBatchSpacedWithError(leafArr.(*array.Float64).Float64Values(), defLevels, repLevels, leafArr.NullBitmapBytes(), int64(leafArr.Data().Offset()))
		}
	case *file.ByteArrayColumnChunkWriter:
		var (
			buffer   = leafArr.Data().Buffers()[2]
			valueBuf []byte
		)

		if buffer == nil {
			valueBuf = []byte{}
		} else {
			valueBuf = buffer.Bytes()
		}

		if wr.SupportsArrowOffsets() {
			switch leafArr.DataType().ID() {
			case arrow.BINARY, arrow.STRING:
				offsets := leafArr.(binaryarr).ValueOffsets()
				if !maybeParentNulls && noNulls {
					_, err = wr.WriteBatchArrow(valueBuf, offsets, defLevels, repLevels)
				} else {
					_, err = wr.WriteBatchSpacedArrow(valueBuf, offsets, defLevels, repLevels,
						leafArr.NullBitmapBytes(), int64(leafArr.Data().Offset()))
				}
			case arrow.LARGE_BINARY, arrow.LARGE_STRING:
				offsets := leafArr.(binary64arr).ValueOffsets()
				if !maybeParentNulls && noNulls {
					_, err = wr.WriteBatchArrow64(valueBuf, offsets, defLevels, repLevels)
				} else {
					_, err = wr.WriteBatchSpacedArrow64(valueBuf, offsets, defLevels, repLevels,
						leafArr.NullBitmapBytes(), int64(leafArr.Data().Offset()))
				}
			default:
				return fmt.Errorf("%w: invalid column type to write to ByteArray: %s", arrow.ErrInvalid, leafArr.DataType().Name())
			}
			return err
		}

		data := make([]parquet.ByteArray, leafArr.Len())
		switch leafArr.DataType().ID() {
		case arrow.BINARY, arrow.STRING:
			offsets := leafArr.(binaryarr).ValueOffsets()
			for i := range data {
				data[i] = parquet.ByteArray(valueBuf[offsets[i]:offsets[i+1]])
			}
		case arrow.LARGE_BINARY, arrow.LARGE_STRING:
			offsets := leafArr.(binary64arr).ValueOffsets()
			for i := range data {
				data[i] = parquet.ByteArray(valueBuf[offsets[i]:offsets[i+1]])
			}
		default:
			return fmt.Errorf("%w: invalid column type to write to ByteArray: %s", arrow.ErrInvalid, leafArr.DataType().Name())
		}

		if !maybeParentNulls && noNulls {
			_, err = wr.WriteBatch(data, defLevels, repLevels)
		} else {
			_, err = wr.WriteBatchSpacedWithError(data, defLevels, repLevels, leafArr.NullBitmapBytes(), int64(leafArr.Data().Offset()))
		}

	case *file.FixedLenByteArrayColumnChunkWriter:
		typeLen := wr.Descr().TypeLength()
		// lazyNoNulls reads the stored null count, so a required array with
		// UnknownNullCount and no validity bitmap is never counted from nil bits.
		hasValues := leafArr.Len() > 0 && (lazyNoNulls(leafArr) || leafArr.NullN() < leafArr.Len())
		if hasValues && (len(leafArr.Data().Buffers()) < 2 || leafArr.Data().Buffers()[1] == nil) {
			return fmt.Errorf("%w: missing value buffer for %s", arrow.ErrInvalid, leafArr.DataType())
		}

		var valueBuf []byte
		switch dt := leafArr.DataType().(type) {
		case *arrow.FixedSizeBinaryType:
			if dt.ByteWidth != typeLen {
				return fmt.Errorf("%w: invalid FixedLenByteArray length %d for %s", arrow.ErrInvalid, typeLen, dt)
			}
			if hasValues {
				bufBytes := leafArr.Data().Buffers()[1].Bytes()
				start := leafArr.Data().Offset() * dt.ByteWidth
				end := start + leafArr.Len()*dt.ByteWidth
				if end > len(bufBytes) {
					return fmt.Errorf("%w: value buffer too short for %s", arrow.ErrInvalid, dt)
				}
				valueBuf = bufBytes[start:end]
			}
		case *arrow.Decimal32Type:
			if typeLen < int(DecimalSize(dt.Precision)) || typeLen > arrow.Decimal32SizeBytes {
				return fmt.Errorf("%w: invalid FixedLenByteArray length %d for %s", arrow.ErrInvalid, typeLen, dt)
			}
			if hasValues {
				arr := leafArr.(*array.Decimal32)
				valueBuf = encodeDecimalToBuffer(ctx.dataBuffer, arr, arr.Values(), typeLen, encodeDecimal32Run)
			}
		case *arrow.Decimal64Type:
			if typeLen < int(DecimalSize(dt.Precision)) || typeLen > arrow.Decimal64SizeBytes {
				return fmt.Errorf("%w: invalid FixedLenByteArray length %d for %s", arrow.ErrInvalid, typeLen, dt)
			}
			if hasValues {
				arr := leafArr.(*array.Decimal64)
				valueBuf = encodeDecimalToBuffer(ctx.dataBuffer, arr, arr.Values(), typeLen, encodeDecimal64Run)
			}
		case *arrow.Decimal128Type:
			if typeLen < int(DecimalSize(dt.Precision)) || typeLen > arrow.Decimal128SizeBytes {
				return fmt.Errorf("%w: invalid FixedLenByteArray length %d for %s", arrow.ErrInvalid, typeLen, dt)
			}
			if hasValues {
				arr := leafArr.(*array.Decimal128)
				valueBuf = encodeDecimalToBuffer(ctx.dataBuffer, arr, arr.Values(), typeLen, encodeDecimal128Run)
			}
		case *arrow.Decimal256Type:
			if typeLen < int(DecimalSize(dt.Precision)) || typeLen > arrow.Decimal256SizeBytes {
				return fmt.Errorf("%w: invalid FixedLenByteArray length %d for %s", arrow.ErrInvalid, typeLen, dt)
			}
			if hasValues {
				arr := leafArr.(*array.Decimal256)
				valueBuf = encodeDecimalToBuffer(ctx.dataBuffer, arr, arr.Values(), typeLen, encodeDecimal256Run)
			}
		case *arrow.Float16Type:
			if typeLen != arrow.Float16SizeBytes {
				return fmt.Errorf("%w: invalid FixedLenByteArray length to write from float16 column: %d", arrow.ErrInvalid, typeLen)
			}
			if hasValues {
				vals := leafArr.(*array.Float16).Values()
				if !endian.IsBigEndian {
					valueBuf = arrow.Float16Traits.CastToBytes(vals)
				} else {
					ctx.dataBuffer.ResizeNoShrink(len(vals) * arrow.Float16SizeBytes)
					valueBuf = ctx.dataBuffer.Bytes()
					for i, v := range vals {
						binary.LittleEndian.PutUint16(valueBuf[i*arrow.Float16SizeBytes:], v.Uint16())
					}
				}
			}
		default:
			return fmt.Errorf("%w: invalid column type to write to FixedLenByteArray: %s", arrow.ErrInvalid, leafArr.DataType().Name())
		}
		return writeFixedLenArrowBytes(wr, valueBuf, typeLen, leafArr, defLevels, repLevels, maybeParentNulls, noNulls)
	default:
		return errors.New("unknown column writer physical type")
	}
	return
}

func writeFixedLenArrowBytes(wr *file.FixedLenByteArrayColumnChunkWriter, valueBuf []byte, typeLen int, arr arrow.Array, defLevels, repLevels []int16, maybeParentNulls, noNulls bool) error {
	dense := !maybeParentNulls && noNulls
	if wr.SupportsArrowValues() {
		if dense {
			_, err := wr.WriteBatchArrow(valueBuf, defLevels, repLevels)
			return err
		}
		_, err := wr.WriteBatchSpacedArrow(valueBuf, defLevels, repLevels, arr.NullBitmapBytes(), int64(arr.Data().Offset()))
		return err
	}

	var data []parquet.FixedLenByteArray
	if len(valueBuf) > 0 {
		data = make([]parquet.FixedLenByteArray, arr.Len())
		for idx := range data {
			data[idx] = valueBuf[idx*typeLen : (idx+1)*typeLen]
		}
	}
	if dense {
		_, err := wr.WriteBatch(data, defLevels, repLevels)
		return err
	}
	_, err := wr.WriteBatchSpacedWithError(data, defLevels, repLevels, arr.NullBitmapBytes(), int64(arr.Data().Offset()))
	return err
}

func encodeDecimalToBuffer[T any](buf *memory.Buffer, arr arrow.Array, vals []T, typeLen int, encodeRun func([]byte, []T, int, int, int)) []byte {
	buf.ResizeNoShrink(arr.Len() * typeLen)
	dst := buf.Bytes()
	// Arrays with nulls always carry a validity bitmap here: lazyNoNulls keeps
	// NullN off a nil bitmap, and the writer skips all-null arrays.
	if lazyNoNulls(arr) || arr.NullN() == 0 {
		encodeRun(dst, vals, 0, arr.Len(), typeLen)
	} else {
		bitutils.VisitSetBitRunsNoErr(arr.NullBitmapBytes(), int64(arr.Data().Offset()), int64(arr.Len()), func(pos, length int64) {
			encodeRun(dst, vals, int(pos), int(pos+length), typeLen)
		})
	}
	return dst
}

func encodeDecimal32Run(dst []byte, vals []decimal.Decimal32, start, end, typeLen int) {
	switch typeLen {
	case arrow.Decimal32SizeBytes:
		for i := start; i < end; i++ {
			off := i * arrow.Decimal32SizeBytes
			binary.BigEndian.PutUint32(dst[off:off+arrow.Decimal32SizeBytes], uint32(vals[i]))
		}
	default:
		offset := arrow.Decimal32SizeBytes - typeLen
		var tmp [arrow.Decimal32SizeBytes]byte
		for i := start; i < end; i++ {
			binary.BigEndian.PutUint32(tmp[:], uint32(vals[i]))
			off := i * typeLen
			copy(dst[off:off+typeLen], tmp[offset:])
		}
	}
}

func encodeDecimal64Run(dst []byte, vals []decimal.Decimal64, start, end, typeLen int) {
	switch typeLen {
	case arrow.Decimal64SizeBytes:
		for i := start; i < end; i++ {
			off := i * arrow.Decimal64SizeBytes
			binary.BigEndian.PutUint64(dst[off:off+arrow.Decimal64SizeBytes], uint64(vals[i]))
		}
	default:
		offset := arrow.Decimal64SizeBytes - typeLen
		var tmp [arrow.Decimal64SizeBytes]byte
		for i := start; i < end; i++ {
			binary.BigEndian.PutUint64(tmp[:], uint64(vals[i]))
			off := i * typeLen
			copy(dst[off:off+typeLen], tmp[offset:])
		}
	}
}

func encodeDecimal128Run(dst []byte, vals []decimal.Decimal128, start, end, typeLen int) {
	switch typeLen {
	case arrow.Decimal128SizeBytes:
		for i := start; i < end; i++ {
			v := vals[i]
			off := i * arrow.Decimal128SizeBytes
			binary.BigEndian.PutUint64(dst[off:off+arrow.Uint64SizeBytes], uint64(v.HighBits()))
			binary.BigEndian.PutUint64(dst[off+arrow.Uint64SizeBytes:off+arrow.Decimal128SizeBytes], v.LowBits())
		}
	case arrow.Uint64SizeBytes:
		for i := start; i < end; i++ {
			off := i * arrow.Uint64SizeBytes
			binary.BigEndian.PutUint64(dst[off:off+arrow.Uint64SizeBytes], vals[i].LowBits())
		}
	default:
		offset := arrow.Decimal128SizeBytes - typeLen
		var tmp [arrow.Decimal128SizeBytes]byte
		for i := start; i < end; i++ {
			v := vals[i]
			binary.BigEndian.PutUint64(tmp[:arrow.Uint64SizeBytes], uint64(v.HighBits()))
			binary.BigEndian.PutUint64(tmp[arrow.Uint64SizeBytes:], v.LowBits())
			off := i * typeLen
			copy(dst[off:off+typeLen], tmp[offset:])
		}
	}
}

func encodeDecimal256Run(dst []byte, vals []decimal.Decimal256, start, end, typeLen int) {
	switch typeLen {
	case arrow.Decimal256SizeBytes:
		for i := start; i < end; i++ {
			v := vals[i].Array()
			off := i * arrow.Decimal256SizeBytes
			binary.BigEndian.PutUint64(dst[off:off+arrow.Uint64SizeBytes], v[3])
			binary.BigEndian.PutUint64(dst[off+arrow.Uint64SizeBytes:off+2*arrow.Uint64SizeBytes], v[2])
			binary.BigEndian.PutUint64(dst[off+2*arrow.Uint64SizeBytes:off+3*arrow.Uint64SizeBytes], v[1])
			binary.BigEndian.PutUint64(dst[off+3*arrow.Uint64SizeBytes:off+arrow.Decimal256SizeBytes], v[0])
		}
	default:
		offset := arrow.Decimal256SizeBytes - typeLen
		var tmp [arrow.Decimal256SizeBytes]byte
		for i := start; i < end; i++ {
			v := vals[i].Array()
			binary.BigEndian.PutUint64(tmp[:arrow.Uint64SizeBytes], v[3])
			binary.BigEndian.PutUint64(tmp[arrow.Uint64SizeBytes:2*arrow.Uint64SizeBytes], v[2])
			binary.BigEndian.PutUint64(tmp[2*arrow.Uint64SizeBytes:3*arrow.Uint64SizeBytes], v[1])
			binary.BigEndian.PutUint64(tmp[3*arrow.Uint64SizeBytes:], v[0])
			off := i * typeLen
			copy(dst[off:off+typeLen], tmp[offset:])
		}
	}
}

type coerceType int8

const (
	coerceInvalid coerceType = iota
	coerceDivide
	coerceMultiply
)

type coercePair struct {
	typ    coerceType
	factor int64
}

var factors = map[arrow.TimeUnit]map[arrow.TimeUnit]coercePair{
	arrow.Second: {
		arrow.Second:      {coerceInvalid, 0},
		arrow.Millisecond: {coerceMultiply, 1000},
		arrow.Microsecond: {coerceMultiply, 1000000},
		arrow.Nanosecond:  {coerceMultiply, 1000000000},
	},
	arrow.Millisecond: {
		arrow.Second:      {coerceInvalid, 0},
		arrow.Millisecond: {coerceMultiply, 1},
		arrow.Microsecond: {coerceMultiply, 1000},
		arrow.Nanosecond:  {coerceMultiply, 1000000},
	},
	arrow.Microsecond: {
		arrow.Second:      {coerceInvalid, 0},
		arrow.Millisecond: {coerceDivide, 1000},
		arrow.Microsecond: {coerceMultiply, 1},
		arrow.Nanosecond:  {coerceMultiply, 1000},
	},
	arrow.Nanosecond: {
		arrow.Second:      {coerceInvalid, 0},
		arrow.Millisecond: {coerceDivide, 1000000},
		arrow.Microsecond: {coerceDivide, 1000},
		arrow.Nanosecond:  {coerceMultiply, 1},
	},
}

func writeCoerceTimestamps(arr *array.Timestamp, props *ArrowWriterProperties, out []int64) error {
	source := arr.DataType().(*arrow.TimestampType).Unit
	target := props.coerceTimestampUnit
	truncation := props.allowTruncatedTimestamps

	vals := arr.TimestampValues()
	multiply := func(factor int64) error {
		for idx, val := range vals {
			if !arr.IsValid(idx) {
				continue
			}
			if int64(val) > math.MaxInt64/factor || int64(val) < math.MinInt64/factor {
				return fmt.Errorf("%w: casting timestamp from %s to %s would overflow", arrow.ErrInvalid, source, target)
			}
			out[idx] = int64(val) * factor
		}
		return nil
	}

	divide := func(factor int64) error {
		for idx, val := range vals {
			if !truncation && arr.IsValid(idx) && (int64(val)%factor != 0) {
				return fmt.Errorf("casting from %s to %s would lose data", source, target)
			}
			out[idx] = int64(val) / factor
		}
		return nil
	}

	coerce := factors[source][target]
	switch coerce.typ {
	case coerceMultiply:
		return multiply(coerce.factor)
	case coerceDivide:
		return divide(coerce.factor)
	default:
		panic("invalid coercion")
	}
}

const (
	julianEpochOffsetDays int64 = 2440588
	nanoSecondsPerDay           = 24 * 60 * 60 * 1000 * 1000 * 1000
)

func arrowTimestampToImpalaTimestamp(unit arrow.TimeUnit, t int64, out *parquet.Int96) {
	var unitsPerDay, nanosPerUnit int64
	switch unit {
	case arrow.Second:
		unitsPerDay, nanosPerUnit = 24*60*60, 1000*1000*1000
	case arrow.Millisecond:
		unitsPerDay, nanosPerUnit = 24*60*60*1000, 1000*1000
	case arrow.Microsecond:
		unitsPerDay, nanosPerUnit = 24*60*60*1000*1000, 1000
	case arrow.Nanosecond:
		unitsPerDay, nanosPerUnit = nanoSecondsPerDay, 1
	}

	days := t / unitsPerDay
	remainder := t % unitsPerDay
	if remainder < 0 {
		days--
		remainder += unitsPerDay
	}

	julianDays := days + julianEpochOffsetDays
	lastDayNanos := remainder * nanosPerUnit
	binary.LittleEndian.PutUint64((*out)[:8], uint64(lastDayNanos))
	binary.LittleEndian.PutUint32((*out)[8:], uint32(julianDays))
}
