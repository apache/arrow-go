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
	case arrow.DecimalType:
		stored, ok := cw.Descr().LogicalType().(schema.DecimalLogicalType)
		if !ok || stored.Precision() != dt.GetPrecision() || stored.Scale() != dt.GetScale() {
			return false
		}
		return (dt.ID() == arrow.DECIMAL32 && cw.Type() == parquet.Types.Int32) ||
			(dt.ID() == arrow.DECIMAL64 && cw.Type() == parquet.Types.Int64)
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

// decimalDictionaryView exposes the unscaled integers without a numeric cast,
// which would divide by 10^scale. Return nil to use the dense writer whenever
// conversion or row-wise validation is needed.
func decimalDictionaryView(cw file.ColumnChunkWriter, data *array.Dictionary, dt arrow.DecimalType) arrow.Array {
	// The dense writer can abandon a costly dictionary after one write
	// batch. Only pre-seed a dictionary that is reused within that batch.
	batchSize := min(int64(data.Len()), cw.Properties().WriteBatchSize())
	dict := data.Dictionary()
	if dict == nil || dict.Len() == 0 || dict.NullN() != 0 || int64(dict.Len()) >= batchSize {
		return nil
	}
	// WriteDictIndices doesn't account for raw decimal bytes. Keep the
	// dictionary below its limit and the batch within the first page.
	width := int64(dt.BitWidth() / 8)
	pageRows := cw.Properties().DataPageSize() / width
	if int64(dict.Len())*width >= cw.Properties().DictionaryPageSizeLimit() ||
		int64(data.Len()) > pageRows-int64(cw.RowsWritten()) {
		return nil
	}

	// An out-of-precision dictionary entry may be unreferenced. Let the dense
	// path validate only present rows and report the original row index.
	var physical arrow.DataType
	precision := dt.GetPrecision()
	switch values := dict.(type) {
	case *array.Decimal32:
		for _, v := range values.Values() {
			if !decimal32FitsTargetPrecision(v, precision) {
				return nil
			}
		}
		physical = arrow.PrimitiveTypes.Int32
	case *array.Decimal64:
		for _, v := range values.Values() {
			if !decimal64FitsTargetPrecision(v, precision) {
				return nil
			}
		}
		physical = arrow.PrimitiveTypes.Int64
	default:
		return nil
	}
	// A slice can refer to only part of its dictionary. Never write unused
	// values to the file or include them in its min/max statistics.
	if !usesEntireDictionary(data, int(batchSize)) {
		return nil
	}
	view := array.NewData(physical, dict.Len(), dict.Data().Buffers(), nil, 0, dict.Data().Offset())
	defer view.Release()
	return array.MakeFromData(view)
}

func usesEntireDictionary(data *array.Dictionary, rows int) bool {
	// Check bounds before using the indices as bit offsets.
	if array.ValidateFull(data) != nil {
		return false
	}
	missing := data.Dictionary().Len()
	seen := make([]byte, bitutil.BytesForBits(int64(missing)))
	for i := 0; i < rows; i++ {
		if data.IsValid(i) && !bitutil.SetBitSwap(seen, data.GetValueIndex(i)) {
			missing--
			if missing == 0 {
				return true
			}
		}
	}
	return false
}

// For non-null signed indices up to 32 bits, compare each referenced value once without
// materializing a second dictionary. Leave nullable batches to UniqueArray
// since its null entry affects when the whole dictionary is used.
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
		indices     = data.Indices()
		preserved   = dictEncoder.PreservedDictionary()
		pageStats   = cw.PageStatistics()
		normalized  arrow.Array
	)

	dt, isDecimal := data.DataType().(*arrow.DictionaryType).ValueType.(arrow.DecimalType)
	if isDecimal {
		// A dense batch may already have populated the encoder without
		// preserving a dictionary. Its indices need not match this batch.
		if maybeParentNulls || len(repLevels) != 0 || (preserved == nil && dictEncoder.NumEntries() != 0) {
			return writeDense()
		}
		normalized = decimalDictionaryView(cw, data, dt)
		if normalized == nil {
			return writeDense()
		}
	} else {
		normalized, err = dictEncoder.NormalizeDict(data.Dictionary())
		if err != nil {
			return err
		}
	}
	defer normalized.Release()

	updateStats := func() error {
		var referencedDict arrow.Array

		ctx := compute.WithAllocator(context.Background(), ctx.props.mem)
		var handled bool
		// Decimal views are only created when every entry is referenced.
		if isDecimal || (preserved != nil && preserved == normalized) {
			referencedDict = normalized
		} else if byteStats, ok := pageStats.(*metadata.ByteArrayStatistics); ok && updateByteArrayDictStats(byteStats, indices, normalized) {
			handled = true
		} else {
			referencedIndices, err := compute.UniqueArray(ctx, indices)
			if err != nil {
				return err
			}

			// on first run, we might be able to re-use the existing dict
			if referencedIndices.Len() == normalized.Len() {
				referencedDict = normalized
			} else {
				referencedDict, err = compute.TakeArrayOpts(ctx, normalized, referencedIndices, compute.TakeOptions{BoundsCheck: true})
				if err != nil {
					return err
				}
				defer referencedDict.Release()
			}
			referencedIndices.Release()
		}

		nonNullCount := indices.Len() - indices.NullN()
		nullCount := max(int64(len(defLevels)-nonNullCount), 0)

		pageStats.IncNulls(nullCount)
		pageStats.IncNumValues(int64(nonNullCount))
		if handled {
			return nil
		}
		return pageStats.UpdateFromArrow(referencedDict, false)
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

		if pageStats != nil {
			if err := updateStats(); err != nil {
				return err
			}
		}

	// Slices of one dictionary array share its dictionary data, so they skip
	// the comparison.
	case preserved.Data() != normalized.Data() && !array.Equal(normalized, preserved):
		// dictionary has changed
		cw.FallbackToPlain()
		return writeDense()
	default:
		// dictionary is the same but we need to update stats
		if pageStats != nil {
			if err := updateStats(); err != nil {
				return err
			}
		}
	}

	return cw.WriteDictIndices(indices, defLevels, repLevels)
}
