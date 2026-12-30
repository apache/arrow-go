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

//go:build go1.18 && !pqarrow_read_only

package pqarrow

import (
	"bytes"
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/debug"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

func isDictEncoding(enc parquet.Encoding) bool {
	return enc == parquet.Encodings.PlainDict
}

// dictionaryDirectWriteSupported returns true if the values of arr's dictionary can be
// passed to the encoder of cw as they are. Values which Parquet stores in a different
// representation have to be decoded and written with writeDenseArrow, which converts them.
func dictionaryDirectWriteSupported(cw file.ColumnChunkWriter, arr arrow.Array) bool {
	debug.Assert(arr.DataType().ID() == arrow.DICTIONARY, "should only be called with dictionary type")
	switch dt := arr.DataType().(*arrow.DictionaryType).ValueType.(type) {
	case *arrow.TimestampType:
		// the column may use a different unit because Parquet has no seconds, because
		// of the Parquet version, or because the user asked for coercion
		stored, ok := cw.Descr().LogicalType().(schema.TimestampLogicalType)
		if !ok {
			return false
		}
		values, ok := arrowTimestampToLogical(dt, dt.Unit).(schema.TimestampLogicalType)
		return ok && values.TimeUnit() == stored.TimeUnit()
	case *arrow.Time32Type:
		// Parquet has no seconds, they are stored as milliseconds
		return dt.Unit != arrow.Second
	case *arrow.Date64Type, *arrow.Float16Type:
		// stored as int32 days and as a 2 byte fixed len byte array
		return false
	case *arrow.Uint32Type, *arrow.Uint64Type:
		// stored by reinterpreting the bits as int32 and int64, while the direct path
		// casts them and rejects values above the signed maximum
		return false
	default:
		return arrow.IsPrimitive(dt.ID()) || arrow.IsBaseBinary(dt.ID())
	}
}

func convertDictionaryToDense(mem memory.Allocator, arr arrow.Array) (arrow.Array, error) {
	dt := arr.DataType().(*arrow.DictionaryType).ValueType
	ctx := compute.WithAllocator(context.Background(), mem)
	return compute.CastArray(ctx, arr, compute.SafeCastOptions(dt))
}

// For non-null signed indices up to 32 bits, compare each referenced value once without
// materializing a second dictionary. UniqueArray handles nullable indices.
func updateByteArrayDictStats(stats *metadata.ByteArrayStatistics, indices, dict arrow.Array) bool {
	if stats.Descr().SortOrder() != schema.SortUNSIGNED || indices.NullN() != 0 || dict.NullN() != 0 {
		return false
	}
	switch idx := indices.(type) {
	case *array.Int8:
		return updateByteArrayStatsForIndices(stats, idx.Int8Values(), dict)
	case *array.Int16:
		return updateByteArrayStatsForIndices(stats, idx.Int16Values(), dict)
	case *array.Int32:
		return updateByteArrayStatsForIndices(stats, idx.Int32Values(), dict)
	default:
		return false
	}
}

func updateByteArrayStatsForIndices[T int8 | int16 | int32](stats *metadata.ByteArrayStatistics, indices []T, dict arrow.Array) bool {
	// Bound the bitmap to roughly one byte per input row.
	if len(indices) == 0 || dict.Len() == 0 || (dict.Len()-1)/8 >= len(indices) {
		return false
	}
	var values []byte
	var offsets []int32
	switch d := dict.(type) {
	case *array.String:
		values, offsets = d.ValueBytes(), d.ValueOffsets()
	case *array.Binary:
		values, offsets = d.ValueBytes(), d.ValueOffsets()
	default:
		return false
	}
	if values == nil {
		return false
	}
	seen := make([]uint64, (dict.Len()-1)/64+1)
	var lo, hi []byte
	for i, index := range indices {
		// Widen before computing v+1 at the largest representable index.
		v := int(index)
		if v < 0 || v >= dict.Len() {
			return false
		}
		word, mask := v>>6, uint64(1)<<(v&63)
		if seen[word]&mask != 0 {
			continue
		}
		seen[word] |= mask
		value := values[offsets[v]-offsets[0] : offsets[v+1]-offsets[0]]
		if i == 0 || bytes.Compare(value, lo) < 0 {
			lo = value
		}
		if i == 0 || bytes.Compare(value, hi) > 0 {
			hi = value
		}
	}
	stats.SetMinMax(lo, hi)
	return true
}

// A null struct can mask a valid dictionary index. For statistics, use the
// same definition levels as WriteDictIndices without changing the input array.
func dictionaryStatsIndices(mem memory.Allocator, indices arrow.Array, defLevels []int16, info file.LevelInfo) (arrow.Array, error) {
	validity := memory.NewResizableBuffer(mem)
	defer validity.Release()
	validity.Resize(int(bitutil.BytesForBits(int64(len(defLevels)))))
	io := file.ValidityBitmapInputOutput{ValidBits: validity.Bytes(), ReadUpperBound: int64(len(defLevels))}
	file.DefLevelsToBitmap(defLevels, info, &io)
	if io.Read != int64(indices.Len()) {
		return nil, fmt.Errorf("%w: definition levels describe %d dictionary indices, got %d", arrow.ErrInvalid, io.Read, indices.Len())
	}
	if io.NullCount == 0 && indices.NullN() == 0 {
		indices.Retain()
		return indices, nil
	}

	// The bitmap starts at bit zero, even when the indices are sliced.
	data := indices.Data()
	values := data.Buffers()[1]
	if data.Offset() != 0 {
		width := indices.DataType().(arrow.FixedWidthDataType).Bytes()
		values = memory.SliceBuffer(values, data.Offset()*width, indices.Len()*width)
		defer values.Release()
	}
	masked := array.NewData(indices.DataType(), indices.Len(), []*memory.Buffer{validity, values}, nil, int(io.NullCount), 0)
	defer masked.Release()
	return array.MakeFromData(masked), nil
}

func writeDictionaryArrow(ctx *arrowWriteContext, cw file.ColumnChunkWriter, leafArr arrow.Array, defLevels, repLevels []int16, maybeParentNulls bool) (err error) {
	// if this is the first time writing a dictionary array,
	// then there's a few possible paths to take:
	//
	// - If dictionary encoding is not enabled, just convert to densely
	//   encoded and call writeDenseArrow
	// - Dictionary Encoding is enabled:
	//   - If this is the first time this is called, then we
	//     call PutDictionary into the encoder and PutIndices on each
	//     chunk. We store the dictionary that was written so that
	//     subsequent calls to this method can make sure the dictionary
	//     hasn't changed.
	//   - on subsequent calls, we have to check whether the dictionary
	//     has changed. If it has, then we trigger the varying dictionary
	//     path and materialize each chunk and call writeDenseArrow with that
	writeDense := func() error {
		denseArr, err := convertDictionaryToDense(ctx.props.mem, leafArr)
		if err != nil {
			return err
		}
		defer denseArr.Release()
		return writeDenseArrow(ctx, cw, denseArr, defLevels, repLevels, maybeParentNulls)
	}

	if !isDictEncoding(cw.CurrentEncoder().Encoding()) || !dictionaryDirectWriteSupported(cw, leafArr) {
		// no longer dictionary-encoding for whatever reason, maybe we never were
		// or we decided to stop. Note that writeArrowToColumn can be invoked multiple
		// times with both dense and dictionary-encoded versions of the same data
		// without a problem. Any dense data will be hashed to indices until the
		// dictionary page limit is reached, at which everything (dict and dense)
		// will fall back to plain encoding
		return writeDense()
	}

	var (
		dictEncoder = cw.CurrentEncoder().(encoding.DictEncoder)
		data        = leafArr.(*array.Dictionary)
		dict        = data.Dictionary()
		indices     = data.Indices()
		preserved   = dictEncoder.PreservedDictionary()
		pageStats   = cw.PageStatistics()
	)

	normalized, err := dictEncoder.NormalizeDict(dict)
	if err != nil {
		return err
	}
	defer normalized.Release()

	updateStats := func(indices arrow.Array) error {
		if maybeParentNulls && indices.Len() != 0 {
			masked, err := dictionaryStatsIndices(ctx.props.mem, indices, defLevels, cw.LevelInfo())
			if err != nil {
				return err
			}
			defer masked.Release()
			indices = masked
		}

		nonNullCount := indices.Len() - indices.NullN()
		nullCount := max(int64(len(defLevels)-nonNullCount), 0)
		if nonNullCount == 0 {
			pageStats.IncNulls(nullCount)
			return nil
		}

		// Reusing the dictionary does not mean this batch references every entry.
		byteStats, ok := pageStats.(*metadata.ByteArrayStatistics)
		if !ok || !updateByteArrayDictStats(byteStats, indices, normalized) {
			ctx := compute.WithAllocator(context.Background(), ctx.props.mem)
			referencedIndices, err := compute.UniqueArray(ctx, indices)
			if err != nil {
				return err
			}
			defer referencedIndices.Release()

			// A null counts toward UniqueArray length but references no dictionary entry.
			referencedDict := normalized
			if referencedIndices.Len()-referencedIndices.NullN() != normalized.Len() {
				referencedDict, err = compute.TakeArrayOpts(ctx, normalized, referencedIndices, compute.TakeOptions{BoundsCheck: true})
				if err != nil {
					return err
				}
				defer referencedDict.Release()
			}
			if err := pageStats.UpdateFromArrow(referencedDict, false); err != nil {
				return err
			}
		}
		pageStats.IncNulls(nullCount)
		pageStats.IncNumValues(int64(nonNullCount))
		return nil
	}

	switch {
	case preserved == nil:
		if err := dictEncoder.PutDictionary(normalized); err != nil {
			return err
		}

		// if there were duplicate values in the dictionary, the encoder's
		// memo table will be out of sync with the indices in the arrow array
		// the easiest solution for this uncommon case is to fallback to plain
		// encoding
		if dictEncoder.NumEntries() != normalized.Len() {
			cw.FallbackToPlain()
			return writeDense()
		}

	// Slices of one dictionary array share its dictionary data, so they skip
	// the comparison.
	case preserved.Data() != normalized.Data() && !array.Equal(normalized, preserved):
		// dictionary has changed
		cw.FallbackToPlain()
		return writeDense()
	}

	if pageStats != nil {
		if err := updateStats(indices); err != nil {
			return err
		}
	}
	return cw.WriteDictIndices(indices, defLevels, repLevels)
}
