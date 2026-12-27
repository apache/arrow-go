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
	"bytes"
	"fmt"
	"slices"

	"github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

type byteArrayArrowOffset interface {
	int32 | int64
}

type byteArrayArrowEncoder32 interface {
	PutArrow([]byte, []int32)
	PutArrowSpaced([]byte, []int32, []byte, int64)
}

type byteArrayArrowEncoder64 interface {
	PutArrow64([]byte, []int64)
	PutArrowSpaced64([]byte, []int64, []byte, int64)
}

func arrowOffsetsForBatch[T byteArrayArrowOffset](offsets []T, offset, count int64) []T {
	if offset < 0 || offset > int64(len(offsets)) {
		panic("parquet: Arrow offset index is out of bounds")
	}
	if count == 0 {
		if offset == int64(len(offsets)) {
			return nil
		}
		return offsets[offset : offset+1]
	}

	end := offset + count + 1
	if end > int64(len(offsets)) {
		panic("parquet: Arrow offset range is out of bounds")
	}
	return offsets[offset:end]
}

// SupportsArrowOffsets reports whether the active byte-array encoder can consume
// Arrow's value buffer and offsets without materializing parquet.ByteArray values.
func (w *ByteArrayColumnChunkWriter) SupportsArrowOffsets() bool {
	_, supports32 := w.currentEncoder.(byteArrayArrowEncoder32)
	_, supports64 := w.currentEncoder.(byteArrayArrowEncoder64)
	return supports32 || supports64
}

func (w *ByteArrayColumnChunkWriter) updateDictPageStats(dictEnc *encoding.DictByteArrayEncoder, prevIdxLen int, numNull int64) {
	stats := w.pageStatistics.(*metadata.ByteArrayStatistics)
	indices := dictEnc.BufferedIndices()[prevIdxLen:]
	stats.IncNulls(numNull)
	stats.IncNumValues(int64(len(indices)))
	dictSize := dictEnc.NumEntries()
	if len(indices) == 0 || dictSize <= 0 {
		return
	}

	if words := (dictSize + 63) >> 6; len(w.dictStatsSeen) < words {
		w.dictStatsSeen = slices.Grow(w.dictStatsSeen, words-len(w.dictStatsSeen))[:words]
	}
	seen := w.dictStatsSeen
	unsigned := w.descr.SortOrder() == schema.SortUNSIGNED

	var minVal, maxVal []byte
	for _, idx := range indices {
		u := uint(idx)
		wordIdx := u >> 6
		bit := uint64(1) << (u & 63)
		if seen[wordIdx]&bit != 0 {
			continue
		}
		seen[wordIdx] |= bit
		value := dictEnc.DictValue(int(idx))
		if unsigned {
			if minVal == nil {
				minVal = value
				maxVal = value
			} else if bytes.Compare(value, minVal) < 0 {
				minVal = value
			} else if bytes.Compare(value, maxVal) > 0 {
				maxVal = value
			}
		} else {
			stats.SetMinMax(value, value)
		}
	}
	if minVal != nil {
		stats.SetMinMax(minVal, maxVal)
	}
}

func writeArrowValues[T byteArrayArrowOffset](w *ByteArrayColumnChunkWriter, values []byte, offsets []T, numNulls int64) {
	dictEnc, isDict := w.currentEncoder.(*encoding.DictByteArrayEncoder)
	var prevIdxLen int
	if isDict && w.pageStatistics != nil {
		prevIdxLen = len(dictEnc.BufferedIndices())
	}

	switch offsets := any(offsets).(type) {
	case []int32:
		enc, ok := w.currentEncoder.(byteArrayArrowEncoder32)
		if !ok {
			panic("parquet: current byte-array encoder does not support Arrow offsets")
		}
		enc.PutArrow(values, offsets)
		if w.geoStatistics != nil {
			metadata.UpdateGeoStatisticsFromArrowOffsets(w.geoStatistics, values, offsets, nil, 0)
		}
		if w.pageStatistics != nil && !isDict {
			w.pageStatistics.(*metadata.ByteArrayStatistics).UpdateFromArrowOffsets(values, offsets, numNulls)
		}
		if w.bloomFilter != nil && w.currentEncoder.Encoding() != parquet.Encodings.PlainDict {
			metadata.InsertArrowOffsetHashes(w.bloomFilter, values, offsets)
		}
	case []int64:
		enc, ok := w.currentEncoder.(byteArrayArrowEncoder64)
		if !ok {
			panic("parquet: current byte-array encoder does not support Arrow offsets")
		}
		enc.PutArrow64(values, offsets)
		if w.geoStatistics != nil {
			metadata.UpdateGeoStatisticsFromArrowOffsets(w.geoStatistics, values, offsets, nil, 0)
		}
		if w.pageStatistics != nil && !isDict {
			w.pageStatistics.(*metadata.ByteArrayStatistics).UpdateFromArrowOffsets64(values, offsets, numNulls)
		}
		if w.bloomFilter != nil && w.currentEncoder.Encoding() != parquet.Encodings.PlainDict {
			metadata.InsertArrowOffsetHashes64(w.bloomFilter, values, offsets)
		}
	}

	if isDict && w.pageStatistics != nil {
		w.updateDictPageStats(dictEnc, prevIdxLen, numNulls)
	}
}

func writeArrowValuesSpaced[T byteArrayArrowOffset](w *ByteArrayColumnChunkWriter, values []byte, offsets []T, numRead, numValues int64, validBits []byte, validBitsOffset int64) {
	numSpaced := int64(0)
	if len(offsets) > 0 {
		numSpaced = int64(len(offsets) - 1)
	}
	dictEnc, isDict := w.currentEncoder.(*encoding.DictByteArrayEncoder)
	var prevIdxLen int
	if isDict && w.pageStatistics != nil {
		prevIdxLen = len(dictEnc.BufferedIndices())
	}

	switch offsets := any(offsets).(type) {
	case []int32:
		enc, ok := w.currentEncoder.(byteArrayArrowEncoder32)
		if !ok {
			panic("parquet: current byte-array encoder does not support Arrow offsets")
		}
		if numSpaced != numRead {
			enc.PutArrowSpaced(values, offsets, validBits, validBitsOffset)
		} else {
			enc.PutArrow(values, offsets)
		}
		if w.geoStatistics != nil {
			metadata.UpdateGeoStatisticsFromArrowOffsets(w.geoStatistics, values, offsets, validBits, validBitsOffset)
		}
		if w.pageStatistics != nil && !isDict {
			stats := w.pageStatistics.(*metadata.ByteArrayStatistics)
			stats.UpdateFromArrowOffsetsSpaced(values, offsets, validBits, validBitsOffset, numSpaced-numRead)
			stats.IncNulls(numValues - numSpaced)
		}
		if w.bloomFilter != nil && w.currentEncoder.Encoding() != parquet.Encodings.PlainDict {
			metadata.InsertSpacedArrowOffsetHashes(w.bloomFilter, numRead, values, offsets, validBits, validBitsOffset)
		}
	case []int64:
		enc, ok := w.currentEncoder.(byteArrayArrowEncoder64)
		if !ok {
			panic("parquet: current byte-array encoder does not support Arrow offsets")
		}
		if numSpaced != numRead {
			enc.PutArrowSpaced64(values, offsets, validBits, validBitsOffset)
		} else {
			enc.PutArrow64(values, offsets)
		}
		if w.geoStatistics != nil {
			metadata.UpdateGeoStatisticsFromArrowOffsets(w.geoStatistics, values, offsets, validBits, validBitsOffset)
		}
		if w.pageStatistics != nil && !isDict {
			stats := w.pageStatistics.(*metadata.ByteArrayStatistics)
			stats.UpdateFromArrowOffsetsSpaced64(values, offsets, validBits, validBitsOffset, numSpaced-numRead)
			stats.IncNulls(numValues - numSpaced)
		}
		if w.bloomFilter != nil && w.currentEncoder.Encoding() != parquet.Encodings.PlainDict {
			metadata.InsertSpacedArrowOffsetHashes64(w.bloomFilter, numRead, values, offsets, validBits, validBitsOffset)
		}
	}

	if isDict && w.pageStatistics != nil {
		w.updateDictPageStats(dictEnc, prevIdxLen, numValues-numRead)
	}
}

type arrowOffsets[T byteArrayArrowOffset] []T

func (offsets arrowOffsets[T]) numValues() int64 { return int64(max(0, len(offsets)-1)) }
func (offsets arrowOffsets[T]) valueSize(i int64) int64 {
	return int64(offsets[i+1]) - int64(offsets[i]) + 4
}

func (offsets arrowOffsets[T]) fits(first, count, limit int64) bool {
	if count <= 0 {
		return true
	}
	start, end := int64(offsets[first]), int64(offsets[first+count])
	return start >= 0 && end >= start && count <= limit/4 &&
		end-start <= limit-4*count
}

func writeBatchArrow[T byteArrayArrowOffset](w *ByteArrayColumnChunkWriter, values []byte, offsets []T, defLevels, repLevels []int16) (valueOffset int64) {
	doByteArrayBatches(&w.columnWriter, arrowOffsets[T](offsets), defLevels, repLevels, false, &valueOffset, func(levelOffset, batch, valueOffset int64) int64 {
		toWrite := w.writeLevels(batch, levelSliceOrNil(defLevels, levelOffset, batch),
			levelSliceOrNil(repLevels, levelOffset, batch))
		batchOffsets := arrowOffsetsForBatch(offsets, valueOffset, toWrite)
		writeArrowValues(w, values, batchOffsets, batch-toWrite)
		if err := w.commitWriteAndCheckLimits(batch, toWrite); err != nil {
			panic(err)
		}
		return toWrite
	})
	return valueOffset
}

func writeBatchSpacedArrow[T byteArrayArrowOffset](w *ByteArrayColumnChunkWriter, values []byte, offsets []T, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64) {
	doByteArrayBatches(&w.columnWriter, arrowOffsets[T](offsets), defLevels, repLevels, true, &valueOffset, func(levelOffset, batch, valueOffset int64) int64 {
		info := w.maybeCalculateValidityBits(levelSliceOrNil(defLevels, levelOffset, batch), batch)
		w.writeLevelsSpaced(batch, info, levelSliceOrNil(defLevels, levelOffset, batch),
			levelSliceOrNil(repLevels, levelOffset, batch))
		batchOffsets := arrowOffsetsForBatch(offsets, valueOffset, info.numSpaced())

		writeBits := validBits
		writeBitsOffset := validBitsOffset + valueOffset
		if w.bitsBuffer != nil {
			writeBits = w.bitsBuffer.Bytes()
			writeBitsOffset = 0
		}
		writeArrowValuesSpaced(w, values, batchOffsets, info.batchNum, batch, writeBits, writeBitsOffset)
		if err := w.commitWriteAndCheckLimits(batch, info.numSpaced()); err != nil {
			panic(err)
		}
		return info.numSpaced()
	})
	return valueOffset
}

// WriteBatchArrow writes Arrow binary data using its value buffer and 32-bit offsets.
// The active encoder must support Arrow offsets.
func (w *ByteArrayColumnChunkWriter) WriteBatchArrow(values []byte, offsets []int32, defLevels, repLevels []int16) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()
	if _, ok := w.currentEncoder.(byteArrayArrowEncoder32); !ok {
		return 0, fmt.Errorf("parquet: current byte-array encoder does not support 32-bit Arrow offsets")
	}
	return writeBatchArrow(w, values, offsets, defLevels, repLevels), nil
}

// WriteBatchArrow64 writes Arrow binary data using its value buffer and 64-bit offsets.
func (w *ByteArrayColumnChunkWriter) WriteBatchArrow64(values []byte, offsets []int64, defLevels, repLevels []int16) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()
	if _, ok := w.currentEncoder.(byteArrayArrowEncoder64); !ok {
		return 0, fmt.Errorf("parquet: current byte-array encoder does not support 64-bit Arrow offsets")
	}
	return writeBatchArrow(w, values, offsets, defLevels, repLevels), nil
}

// WriteBatchSpacedArrow writes spaced Arrow binary data using 32-bit offsets.
func (w *ByteArrayColumnChunkWriter) WriteBatchSpacedArrow(values []byte, offsets []int32, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()
	if _, ok := w.currentEncoder.(byteArrayArrowEncoder32); !ok {
		return 0, fmt.Errorf("parquet: current byte-array encoder does not support 32-bit Arrow offsets")
	}
	return writeBatchSpacedArrow(w, values, offsets, defLevels, repLevels, validBits, validBitsOffset), nil
}

// WriteBatchSpacedArrow64 writes spaced Arrow binary data using 64-bit offsets.
func (w *ByteArrayColumnChunkWriter) WriteBatchSpacedArrow64(values []byte, offsets []int64, defLevels, repLevels []int16, validBits []byte, validBitsOffset int64) (valueOffset int64, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = w.recordError(utils.FormatRecoveredError("unknown error type", r))
		}
	}()
	if _, ok := w.currentEncoder.(byteArrayArrowEncoder64); !ok {
		return 0, fmt.Errorf("parquet: current byte-array encoder does not support 64-bit Arrow offsets")
	}
	return writeBatchSpacedArrow(w, values, offsets, defLevels, repLevels, validBits, validBitsOffset), nil
}
