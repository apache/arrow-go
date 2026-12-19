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

package file

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/metadata"
)

// Int32ColumnChunkWriter writes Int32 columns.
type Int32ColumnChunkWriter struct{ columnWriter }

// NewInt32ColumnChunkWriter constructs a writer for a single Int32 column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewInt32ColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *Int32ColumnChunkWriter {
	return &Int32ColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.Int32EncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// Definition and repetition levels can be nil when the corresponding maximum
// level is zero. Otherwise supply one level per logical value, including nulls.
// For repeated columns with V2 pages or page indexes, start at a row boundary.
func (w *Int32ColumnChunkWriter) WriteBatch(values []int32, defLevels, repLevels []int16) (valueOffset int64, err error) {
	return writeBatch[*metadata.Int32Statistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [Int32ColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *Int32ColumnChunkWriter) WriteBatchSpaced(values []int32, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// Unlike WriteBatch, a null takes a slot in values too, whether the column
// itself or an optional group around it is null. Inside a repeated field, an
// empty or null list has no slot. Without one, values needs a slot for every
// definition level.
// The returned count includes the null slots.
func (w *Int32ColumnChunkWriter) WriteBatchSpacedWithError(values []int32, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	return writeBatchSpaced[*metadata.Int32Statistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *Int32ColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// Int64ColumnChunkWriter writes Int64 columns.
type Int64ColumnChunkWriter struct{ columnWriter }

// NewInt64ColumnChunkWriter constructs a writer for a single Int64 column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewInt64ColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *Int64ColumnChunkWriter {
	return &Int64ColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.Int64EncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// See [Int32ColumnChunkWriter.WriteBatch] for level requirements.
func (w *Int64ColumnChunkWriter) WriteBatch(values []int64, defLevels, repLevels []int16) (valueOffset int64, err error) {
	return writeBatch[*metadata.Int64Statistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [Int64ColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *Int64ColumnChunkWriter) WriteBatchSpaced(values []int64, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// See [Int32ColumnChunkWriter.WriteBatchSpacedWithError] for level requirements.
func (w *Int64ColumnChunkWriter) WriteBatchSpacedWithError(values []int64, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	return writeBatchSpaced[*metadata.Int64Statistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *Int64ColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// Int96ColumnChunkWriter writes Int96 columns.
type Int96ColumnChunkWriter struct{ columnWriter }

// NewInt96ColumnChunkWriter constructs a writer for a single Int96 column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewInt96ColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *Int96ColumnChunkWriter {
	return &Int96ColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.Int96EncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// See [Int32ColumnChunkWriter.WriteBatch] for level requirements.
func (w *Int96ColumnChunkWriter) WriteBatch(values []parquet.Int96, defLevels, repLevels []int16) (valueOffset int64, err error) {
	return writeBatch[*metadata.Int96Statistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [Int96ColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *Int96ColumnChunkWriter) WriteBatchSpaced(values []parquet.Int96, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// See [Int32ColumnChunkWriter.WriteBatchSpacedWithError] for level requirements.
func (w *Int96ColumnChunkWriter) WriteBatchSpacedWithError(values []parquet.Int96, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	return writeBatchSpaced[*metadata.Int96Statistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *Int96ColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// Float32ColumnChunkWriter writes Float32 columns.
type Float32ColumnChunkWriter struct{ columnWriter }

// NewFloat32ColumnChunkWriter constructs a writer for a single Float32 column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewFloat32ColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *Float32ColumnChunkWriter {
	return &Float32ColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.Float32EncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// See [Int32ColumnChunkWriter.WriteBatch] for level requirements.
func (w *Float32ColumnChunkWriter) WriteBatch(values []float32, defLevels, repLevels []int16) (valueOffset int64, err error) {
	return writeBatch[*metadata.Float32Statistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [Float32ColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *Float32ColumnChunkWriter) WriteBatchSpaced(values []float32, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// See [Int32ColumnChunkWriter.WriteBatchSpacedWithError] for level requirements.
func (w *Float32ColumnChunkWriter) WriteBatchSpacedWithError(values []float32, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	return writeBatchSpaced[*metadata.Float32Statistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *Float32ColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// Float64ColumnChunkWriter writes Float64 columns.
type Float64ColumnChunkWriter struct{ columnWriter }

// NewFloat64ColumnChunkWriter constructs a writer for a single Float64 column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewFloat64ColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *Float64ColumnChunkWriter {
	return &Float64ColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.Float64EncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// See [Int32ColumnChunkWriter.WriteBatch] for level requirements.
func (w *Float64ColumnChunkWriter) WriteBatch(values []float64, defLevels, repLevels []int16) (valueOffset int64, err error) {
	return writeBatch[*metadata.Float64Statistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [Float64ColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *Float64ColumnChunkWriter) WriteBatchSpaced(values []float64, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// See [Int32ColumnChunkWriter.WriteBatchSpacedWithError] for level requirements.
func (w *Float64ColumnChunkWriter) WriteBatchSpacedWithError(values []float64, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	return writeBatchSpaced[*metadata.Float64Statistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *Float64ColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// BooleanColumnChunkWriter writes Boolean columns.
type BooleanColumnChunkWriter struct{ columnWriter }

// NewBooleanColumnChunkWriter constructs a writer for a single Boolean column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewBooleanColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *BooleanColumnChunkWriter {
	if useDict {
		panic("cannot use dictionary for boolean writer")
	}
	return &BooleanColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.BooleanEncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// See [Int32ColumnChunkWriter.WriteBatch] for level requirements.
func (w *BooleanColumnChunkWriter) WriteBatch(values []bool, defLevels, repLevels []int16) (valueOffset int64, err error) {
	return writeBatch[*metadata.BooleanStatistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [BooleanColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *BooleanColumnChunkWriter) WriteBatchSpaced(values []bool, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// See [Int32ColumnChunkWriter.WriteBatchSpacedWithError] for level requirements.
func (w *BooleanColumnChunkWriter) WriteBatchSpacedWithError(values []bool, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	return writeBatchSpaced[*metadata.BooleanStatistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *BooleanColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// ByteArrayColumnChunkWriter writes ByteArray columns.
type ByteArrayColumnChunkWriter struct{ columnWriter }

// NewByteArrayColumnChunkWriter constructs a writer for a single ByteArray column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewByteArrayColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *ByteArrayColumnChunkWriter {
	return &ByteArrayColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.ByteArrayEncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// See [Int32ColumnChunkWriter.WriteBatch] for level requirements.
func (w *ByteArrayColumnChunkWriter) WriteBatch(values []parquet.ByteArray, defLevels, repLevels []int16) (valueOffset int64, err error) {
	return writeBatch[*metadata.ByteArrayStatistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [ByteArrayColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *ByteArrayColumnChunkWriter) WriteBatchSpaced(values []parquet.ByteArray, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// See [Int32ColumnChunkWriter.WriteBatchSpacedWithError] for level requirements.
func (w *ByteArrayColumnChunkWriter) WriteBatchSpacedWithError(values []parquet.ByteArray, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	return writeBatchSpaced[*metadata.ByteArrayStatistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *ByteArrayColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// FixedLenByteArrayColumnChunkWriter writes FixedLenByteArray columns.
type FixedLenByteArrayColumnChunkWriter struct{ columnWriter }

// NewFixedLenByteArrayColumnChunkWriter constructs a writer for a single FixedLenByteArray column.
// Most callers should obtain a column writer from a RowGroupWriter.
func NewFixedLenByteArrayColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, useDict bool, enc parquet.Encoding, props *parquet.WriterProperties) *FixedLenByteArrayColumnChunkWriter {
	return &FixedLenByteArrayColumnChunkWriter{columnWriter: newColumnWriterBase(meta, pager, useDict, enc, props, encoding.FixedLenByteArrayEncoderTraits)}
}

// WriteBatch writes packed, non-null values and returns the number consumed.
// See [Int32ColumnChunkWriter.WriteBatch] for level requirements.
func (w *FixedLenByteArrayColumnChunkWriter) WriteBatch(values []parquet.FixedLenByteArray, defLevels, repLevels []int16) (valueOffset int64, err error) {
	if _, ok := w.pageStatistics.(*metadata.Float16Statistics); ok {
		return writeBatch[*metadata.Float16Statistics](&w.columnWriter, values, defLevels, repLevels)
	}
	return writeBatch[*metadata.FixedLenByteArrayStatistics](&w.columnWriter, values, defLevels, repLevels)
}

// Deprecated: Use [FixedLenByteArrayColumnChunkWriter.WriteBatchSpacedWithError] to receive write errors instead of panicking.
func (w *FixedLenByteArrayColumnChunkWriter) WriteBatchSpaced(values []parquet.FixedLenByteArray, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBatchSpacedWithError(values, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBatchSpacedWithError writes values including slots for nulls.
// See [Int32ColumnChunkWriter.WriteBatchSpacedWithError] for level requirements.
func (w *FixedLenByteArrayColumnChunkWriter) WriteBatchSpacedWithError(values []parquet.FixedLenByteArray, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	if _, ok := w.pageStatistics.(*metadata.Float16Statistics); ok {
		return writeBatchSpaced[*metadata.Float16Statistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
	}
	return writeBatchSpaced[*metadata.FixedLenByteArrayStatistics](&w.columnWriter, values, defLevels, repLevels, validBits, validBitsOffset)
}

// WriteDictIndices writes indices into the dictionary already supplied to the encoder.
func (w *FixedLenByteArrayColumnChunkWriter) WriteDictIndices(indices arrow.Array, defLevels, repLevels []int16) (err error) {
	defer recoverDictIndexError(&err)
	w.writeDictIndices(indices, defLevels, repLevels)
	return nil
}

// WriteBitmapBatch writes boolean values directly from a bitmap without converting to []bool.
// This avoids the 8x memory overhead and provides significant performance improvements.
// numValues specifies the number of boolean values to write from the bitmap.
func (w *BooleanColumnChunkWriter) WriteBitmapBatch(bitmap []byte, bitmapOffset int64, numValues int, defLevels, repLevels []int16) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()

	var n int64
	switch {
	case defLevels != nil:
		n = int64(len(defLevels))
	default:
		n = int64(numValues)
	}

	w.doBatches(n, repLevels, func(offset, batch int64) {
		toWrite := w.writeLevels(batch, levelSliceOrNil(defLevels, offset, batch), levelSliceOrNil(repLevels, offset, batch))

		w.writeBitmapValues(bitmap, bitmapOffset+valueOffset, toWrite, batch-toWrite)
		if err := w.commitWriteAndCheckLimits(batch, toWrite); err != nil {
			panic(err)
		}

		valueOffset += toWrite
	})
	return
}

// WriteBitmapBatchSpaced writes boolean values from a bitmap with validity information.
// numValues specifies the total number of values (including nulls) to process.
//
// Deprecated: WriteBitmapBatchSpaced reports a write failure by panicking. Use
// [BooleanColumnChunkWriter.WriteBitmapBatchSpacedWithError] instead, which
// returns the failure as an error.
func (w *BooleanColumnChunkWriter) WriteBitmapBatchSpaced(bitmap []byte, bitmapOffset int64, numValues int, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) {
	if _, err := w.WriteBitmapBatchSpacedWithError(bitmap, bitmapOffset, numValues, defLevels, repLevels, validBits, validBitsOffset); err != nil {
		panicCause(err)
	}
}

// WriteBitmapBatchSpacedWithError behaves like WriteBitmapBatchSpaced but
// reports a write failure as an error instead of panicking or silently
// discarding it, mirroring the error handling of WriteBatch. Prefer this
// method on write paths whose sink may fail.
func (w *BooleanColumnChunkWriter) WriteBitmapBatchSpacedWithError(bitmap []byte, bitmapOffset int64, numValues int, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()
	length := len(defLevels)
	if defLevels == nil {
		length = numValues
	}

	w.doBatches(int64(length), repLevels, func(offset, batch int64) {
		info := w.maybeCalculateValidityBits(levelSliceOrNil(defLevels, offset, batch), batch)

		w.writeLevelsSpaced(batch, info, levelSliceOrNil(defLevels, offset, batch), levelSliceOrNil(repLevels, offset, batch))

		writeBits := validBits
		writeBitsOffset := validBitsOffset + valueOffset
		if w.bitsBuffer != nil {
			writeBits = w.bitsBuffer.Bytes()
			writeBitsOffset = 0
		}
		w.writeBitmapValuesSpaced(bitmap, bitmapOffset+valueOffset, info.batchNum, info.numSpaced(), batch, writeBits, writeBitsOffset)

		if err := w.commitWriteAndCheckLimits(batch, info.numSpaced()); err != nil {
			panic(err)
		}
		valueOffset += info.numSpaced()
	})
	return
}

func (w *BooleanColumnChunkWriter) writeBitmapValues(bitmap []byte, bitmapOffset int64, numValues, numNulls int64) {
	// Check if encoder supports bitmap interface
	type bitmapEncoder interface {
		PutBitmap(bitmap []byte, offset int64, length int64)
	}

	if enc, ok := w.currentEncoder.(bitmapEncoder); ok {
		enc.PutBitmap(bitmap, bitmapOffset, numValues)
	} else {
		// Fallback: convert to []bool (slower but compatible)
		values := make([]bool, numValues)
		for i := int64(0); i < numValues; i++ {
			values[i] = bitutil.BitIsSet(bitmap, int(bitmapOffset+i))
		}
		w.currentEncoder.(encoding.BooleanEncoder).Put(values)
	}

	// Update statistics and bloom filter using bitmap-aware methods
	if w.pageStatistics != nil {
		w.pageStatistics.(*metadata.BooleanStatistics).UpdateFromBitmap(bitmap, bitmapOffset, numValues, numNulls)
	}
	if w.bloomFilter != nil {
		metadata.InsertHashesFromBitmap(w.bloomFilter, bitmap, bitmapOffset, numValues)
	}
}

func (w *BooleanColumnChunkWriter) writeBitmapValuesSpaced(bitmap []byte, bitmapOffset int64, numRead, numSpaced, numValues int64, validBits []byte, validBitsOffset int64) {
	if numRead == 0 {
		if w.pageStatistics != nil {
			w.pageStatistics.(*metadata.BooleanStatistics).IncNulls(numValues)
		}
		return
	}
	if numSpaced == numRead {
		w.writeBitmapValues(bitmap, bitmapOffset, numSpaced, numValues-numRead)
		return
	}

	type bitmapSpacedEncoder interface {
		PutSpacedBitmap(bitmap []byte, bitmapOffset int64, numValues int64, validBits []byte, validBitsOffset int64) int64
	}
	w.currentEncoder.(bitmapSpacedEncoder).PutSpacedBitmap(bitmap, bitmapOffset, numSpaced, validBits, validBitsOffset)

	if w.pageStatistics != nil {
		stats := w.pageStatistics.(*metadata.BooleanStatistics)
		stats.UpdateFromBitmapSpaced(bitmap, bitmapOffset, numSpaced, validBits, validBitsOffset, numSpaced-numRead)
		if extraNulls := numValues - numSpaced; extraNulls > 0 {
			stats.IncNulls(extraNulls)
		}
	}

	if w.bloomFilter != nil {
		metadata.InsertSpacedHashesFromBitmap(w.bloomFilter, numRead, bitmap, bitmapOffset, numSpaced, validBits, validBitsOffset)
	}
}

func writeBatch[S valueStatistics[T], T parquet.ColumnTypes](w *columnWriter, values []T, defLevels, repLevels []int16) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()
	doValueBatches(w, values, defLevels, repLevels, false, &valueOffset, func(offset, batch int64) {
		var vals []T

		toWrite := w.writeLevels(batch, levelSliceOrNil(defLevels, offset, batch), levelSliceOrNil(repLevels, offset, batch))
		if values != nil {
			vals = values[valueOffset : valueOffset+toWrite]
		}

		writeValues[S](w, vals, batch-toWrite)
		if err := w.commitWriteAndCheckLimits(batch, toWrite); err != nil {
			panic(err)
		}

		valueOffset += toWrite
	})
	return
}

func writeBatchSpaced[S valueStatistics[T], T parquet.ColumnTypes](w *columnWriter, values []T, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()
	doValueBatches(w, values, defLevels, repLevels, true, &valueOffset, func(offset, batch int64) {
		var vals []T
		info := w.maybeCalculateValidityBits(levelSliceOrNil(defLevels, offset, batch), batch)

		w.writeLevelsSpaced(batch, info, levelSliceOrNil(defLevels, offset, batch), levelSliceOrNil(repLevels, offset, batch))
		if values != nil {
			vals = values[valueOffset : valueOffset+info.numSpaced()]
		}

		if w.bitsBuffer != nil {
			writeValuesSpaced[S](w, vals, info.batchNum, batch, w.bitsBuffer.Bytes(), 0)
		} else {
			writeValuesSpaced[S](w, vals, info.batchNum, batch, validBits, validBitsOffset+valueOffset)
		}
		if err := w.commitWriteAndCheckLimits(batch, info.numSpaced()); err != nil {
			panic(err)
		}
		valueOffset += info.numSpaced()
	})
	return
}

// Byte arrays need a second batch limit to keep encoded page sizes within
// int32 range. For packed values only non-null levels advance the scan.
// The action advances valueOffset by the number of slots actually consumed.
func doValueBatches[T parquet.ColumnTypes](w *columnWriter, values []T, defLevels, repLevels []int16, spaced bool, valueOffset *int64, action func(offset, batch int64)) {
	switch v := any(values).(type) {
	case []parquet.ByteArray:
		doByteArrayBatches(w, v, int64(len(v)), defLevels, repLevels, spaced, valueOffset, action)
	case []parquet.FixedLenByteArray:
		doByteArrayBatches(w, v, int64(len(v)), defLevels, repLevels, spaced, valueOffset, action)
	default:
		n := len(values)
		if defLevels != nil {
			n = len(defLevels)
		}
		w.doBatches(int64(n), repLevels, action)
	}
}

type binaryBatchInput interface {
	parquet.ByteArray | parquet.FixedLenByteArray | byte | byteArrayArrowOffset
}

// At most count slots can be consumed. Arrow offsets and fixed widths give an
// upper bound in constant time, even when some levels have no value.
func binaryBatchFits[T binaryBatchInput](values []T, first, count, width, limit int64) bool {
	switch v := any(values).(type) {
	case []int32:
		return arrowBatchFits(v, first, count, limit)
	case []int64:
		return arrowBatchFits(v, first, count, limit)
	case []parquet.FixedLenByteArray, []byte:
		return count*width <= limit
	default:
		return false
	}
}

func doByteArrayBatches[T binaryBatchInput](w *columnWriter, values []T, numValues int64, defLevels, repLevels []int16, spaced bool, valueOffset *int64, action func(offset, batch int64)) {
	n := numValues
	if defLevels != nil {
		n = int64(len(defLevels))
	}
	if n == 0 {
		return
	}

	width := int64(w.descr.TypeLength())
	byteLimit := w.binaryBatchByteLimit()

	batchSize := w.props.WriteBatchSize()
	maxDefLevel := w.descr.MaxDefinitionLevel()
	requiresRowAlignment := (w.props.DataPageVersion() != parquet.DataPageV1 ||
		w.props.PageIndexEnabledFor(w.descr.Path())) &&
		repLevels != nil && w.descr.MaxRepetitionLevel() > 0
	levelOffset := int64(0)

	// Repeated writes that produce an offset index align batches on row boundaries
	// below. n comes from defLevels/values, not repLevels, so clamp repLevels to n
	// to stop an oversized slice from growing a batch past n (spilling extra levels
	// or reading out of range). Mirrors columnWriter.doBatches.
	if requiresRowAlignment {
		if int64(len(repLevels)) < n {
			panic("columnwriter: not enough repetition levels for batch to write")
		}
		repLevels = repLevels[:n]
		if repLevels[0] != 0 {
			panic("columnwriter: row-aligned batch writing must start at a row boundary")
		}
	}

	for levelOffset < n {
		remaining := n - levelOffset
		batch := min(remaining, batchSize)

		count := min(batch, numValues-*valueOffset)
		if !binaryBatchFits(values, *valueOffset, count, width, byteLimit) {
			valScan := *valueOffset
			var dataSize int64
			for i := int64(0); i < batch && valScan < numValues; i++ {
				if defLevels != nil && maxDefLevel != 0 && defLevels[levelOffset+i] != maxDefLevel {
					// A null leaf occupies a spaced slot, but a missing repeated ancestor does not.
					if spaced && defLevels[levelOffset+i] >= w.levelInfo.RepeatedAncestorDefLevel {
						valScan++
					}
					continue
				}
				switch v := any(values).(type) {
				case []parquet.ByteArray:
					dataSize += int64(len(v[valScan])) + 4
				case []parquet.FixedLenByteArray, []byte:
					dataSize += width
				case []int32:
					dataSize += int64(v[valScan+1]) - int64(v[valScan]) + 4
				case []int64:
					dataSize += v[valScan+1] - v[valScan] + 4
				}
				if dataSize > byteLimit && i > 0 {
					batch = i
					break
				}
				valScan++
			}
		}

		// Row-boundary alignment: a repeated row must not span an indexed page boundary,
		// so snap the batch onto the nearest row boundary (or keep a single wide row
		// whole). See alignBatchToRowBoundary in column_writer.go.
		if requiresRowAlignment {
			batch = alignBatchToRowBoundary(repLevels, levelOffset, batch)
		}
		if batch < 1 {
			batch = 1
		}

		action(levelOffset, batch)
		levelOffset += batch
	}
}

// Recover in the public methods, before dereferencing the embedded writer.
// Dictionary index errors, unlike value writes, are not recorded for Close.
func recoverDictIndexError(err *error) {
	if r := recover(); r != nil {
		*err = utils.FormatRecoveredError("unknown error type", r)
	}
}

// writeDictIndices panics on failure. WriteDictIndices turns that into an error.
func (w *columnWriter) writeDictIndices(indices arrow.Array, defLevels, repLevels []int16) {
	valueOffset := int64(0)
	length := len(defLevels)
	if defLevels == nil {
		length = indices.Len()
	}

	dictEncoder := w.currentEncoder.(encoding.DictEncoder)

	// Geospatial statistics (bounding box + geometry types) are built by parsing
	// each WKB value as it is written.
	// However, this path is different: the caller (pqarrow's writeDictionaryArrow) has
	// already handed the dictionary to the encoder via PutDictionary, and we
	// only receive integer indices into it. We never see the actual geometries
	// for these rows, so we cannot fold them into the bounding box.
	//
	// Rather than decode the dictionary here we mark the
	// statistics invalid. Invalidation is sticky for the rest of this column
	// chunk: later dense writes do not restore it, and no geospatial statistics
	// are written to the column chunk metadata on Close.
	if w.geoStatistics != nil {
		w.geoStatistics.Invalidate()
	}

	w.doBatches(int64(length), repLevels, func(offset, batch int64) {
		info := w.maybeCalculateValidityBits(levelSliceOrNil(defLevels, offset, batch), batch)

		writeableIndices := array.NewSlice(indices, valueOffset, valueOffset+info.numSpaced())
		defer writeableIndices.Release()
		writeableIndices = w.maybeReplaceValidity(writeableIndices, info.nullCount)
		defer writeableIndices.Release()

		if err := dictEncoder.PutIndices(writeableIndices); err != nil {
			panic(err) // caught above
		}

		w.writeLevelsSpaced(batch, info, levelSliceOrNil(defLevels, offset, batch), levelSliceOrNil(repLevels, offset, batch))

		if err := w.commitWriteAndCheckPageLimit(batch, info.batchNum); err != nil {
			panic(err)
		}

		valueOffset += info.numSpaced()
	})
}

// Keep the concrete statistics type in the assertion so a mismatched
// column descriptor produces the same error as the typed writer.
type valueStatistics[T parquet.ColumnTypes] interface {
	Update([]T, int64)
	UpdateSpaced([]T, []byte, int64, int64)
}

func writeValues[S valueStatistics[T], T parquet.ColumnTypes](w *columnWriter, values []T, numNulls int64) {
	w.currentEncoder.(encoding.Encoder[T]).Put(values)
	if w.geoStatistics != nil {
		// Only BYTE_ARRAY columns have geospatial statistics.
		w.geoStatistics.Update(any(values).([]parquet.ByteArray))
	}
	if w.pageStatistics != nil {
		w.pageStatistics.(S).Update(values, numNulls)
	}
	if w.bloomFilter != nil && w.currentEncoder.Encoding() != parquet.Encodings.PlainDict {
		metadata.InsertHashes(w.bloomFilter, values)
	}
}

func writeValuesSpaced[S valueStatistics[T], T parquet.ColumnTypes](w *columnWriter, spacedValues []T, numRead, numValues int64, validBits []byte, validBitsOffset int64) {
	if len(spacedValues) != int(numRead) {
		w.currentEncoder.(encoding.Encoder[T]).PutSpaced(spacedValues, validBits, validBitsOffset)
	} else {
		w.currentEncoder.(encoding.Encoder[T]).Put(spacedValues)
	}
	if w.geoStatistics != nil {
		// Only BYTE_ARRAY columns have geospatial statistics.
		values := any(spacedValues).([]parquet.ByteArray)
		if len(spacedValues) != int(numRead) {
			w.geoStatistics.UpdateSpaced(values, validBits, validBitsOffset)
		} else {
			w.geoStatistics.Update(values)
		}
	}
	if w.pageStatistics != nil {
		nulls := numValues - numRead
		w.pageStatistics.(S).UpdateSpaced(spacedValues, validBits, validBitsOffset, nulls)
	}
	if w.bloomFilter != nil && w.currentEncoder.Encoding() != parquet.Encodings.PlainDict {
		metadata.InsertSpacedHashes(w.bloomFilter, numRead, spacedValues, validBits, validBitsOffset)
	}
}

func (w *columnWriter) commitWriteAndCheckLimits(numLevels, numValues int64) error {
	w.commitWrite(numLevels, numValues)
	w.checkDictionarySizeLimit()
	return w.checkPageSizeLimit()
}

func (w *columnWriter) checkDictionarySizeLimit() {
	if !w.hasDict || w.fallbackToNonDict {
		return
	}

	dictEnc := w.currentEncoder.(encoding.DictEncoder)
	if dictEnc.DictEncodedSize() >= int(w.props.DictionaryPageSizeLimit()) {
		w.fallbackToEncoding(w.props.DictionarySizeFallbackFor(w.descr.Path()))
		return
	}

	// Before any dict-encoded data page has been cut, check whether the
	// dictionary is actually saving space against a PLAIN baseline. Mirrors
	// parquet-mr's FallbackValuesWriter.shouldFallBack: if the dictionary
	// plus the encoded indices meet or exceed the raw input bytes, fall back
	// to PLAIN now and discard the dictionary — avoiding the mid-cardinality
	// case where a dict page stays in the file alongside PLAIN pages without
	// any net compression win. The comparison uses uncompressed sizes, which
	// is only meaningful when pages are stored uncompressed: with a codec
	// configured, the near-incompressible dict indices routinely beat PLAIN
	// pages that compress well. The check therefore runs only for columns
	// written without page compression, unless overridden per column with
	// WithDictionaryCostFallbackFor.
	if !w.dictPageWritten && len(w.pages) == 0 && w.props.DictionaryCostFallbackEnabledFor(w.descr.Path()) {
		rawSize := dictEnc.ObservedRawSize()
		encodedSize := dictEnc.EstimatedDataEncodedSize()
		dictSize := int64(dictEnc.DictEncodedSize())
		// For an all-nulls batch rawSize, dictSize, and encodedSize are all 0,
		// so this 0 >= 0 path triggers. Harmless: nothing is encoded yet, so
		// PLAIN vs dict doesn't matter and we avoid an empty dictionary.
		if dictSize+encodedSize >= rawSize {
			w.FallbackToPlain()
		}
	}
}

// FallbackToPlain switches this column from dictionary to PLAIN encoding when
// the dictionary outgrows the configured page size limit. It mirrors
// parquet-mr's FallbackValuesWriter: unflushed buffered values are re-encoded
// as PLAIN (so the next data page is PLAIN, not dict-indexed), and the
// dictionary page is emitted only if a dict-encoded data page had already
// been cut before the overflow — otherwise the dictionary is discarded.
func (w *columnWriter) FallbackToPlain() {
	w.fallbackToEncoding(parquet.Encodings.Plain)
}

func (w *columnWriter) fallbackToEncoding(enc parquet.Encoding) {
	if w.currentEncoder.Encoding() != parquet.Encodings.PlainDict {
		return
	}

	dictEnc := w.currentEncoder.(encoding.DictEncoder)
	nextEnc := encoding.NewEncoder(dictEnc.Type(), enc, false, w.descr, w.mem)

	if len(w.pages) > 0 {
		if err := w.WriteDictionaryPage(); err != nil {
			panic(err)
		}
		if err := w.drainBufferedDataPages(); err != nil {
			panic(err)
		}
	} else if err := w.populateBloomFilterFromEncoder(dictEnc); err != nil {
		panic(err)
	}

	if err := dictEnc.FallBackTo(nextEnc); err != nil {
		panic(err)
	}

	dictEnc.Release()
	w.currentEncoder = nextEnc
	w.encoding = enc
	w.fallbackToNonDict = true
}

// NewColumnChunkWriter constructs a column writer of the appropriate type by using the metadata builder
// and writer properties to determine the correct type of column writer to construct and whether
// or not to use dictionary encoding.
func NewColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, props *parquet.WriterProperties) ColumnChunkWriter {
	if err := validateDictionarySizeFallback(meta.Descr(), props); err != nil {
		panic(err)
	}
	return newColumnChunkWriter(meta, pager, props, -1, -1)
}

func newColumnChunkWriter(meta *metadata.ColumnChunkMetaDataBuilder, pager PageWriter, props *parquet.WriterProperties, rowGroup, column int) ColumnChunkWriter {
	descr := meta.Descr()
	useDict := props.DictionaryEnabledFor(descr.Path()) && descr.PhysicalType() != parquet.Types.Boolean && descr.PhysicalType() != parquet.Types.Int96
	enc := props.EncodingFor(descr.Path())
	if useDict {
		enc = props.DictionaryIndexEncoding()
	}

	switch descr.PhysicalType() {
	case parquet.Types.Int32:
		w := NewInt32ColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	case parquet.Types.Int64:
		w := NewInt64ColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	case parquet.Types.Int96:
		w := NewInt96ColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	case parquet.Types.Float:
		w := NewFloat32ColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	case parquet.Types.Double:
		w := NewFloat64ColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	case parquet.Types.Boolean:
		w := NewBooleanColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	case parquet.Types.ByteArray:
		w := NewByteArrayColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	case parquet.Types.FixedLenByteArray:
		w := NewFixedLenByteArrayColumnChunkWriter(meta, pager, useDict, enc, props)
		w.rowGroupOrdinal, w.columnOrdinal = rowGroup, column
		return w
	default:
		panic("unimplemented")
	}
}
