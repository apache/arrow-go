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

// Package cdc implements content-defined chunking (CDC) of Parquet data pages, a
// port of the Arrow C++ ContentDefinedChunker.
//
// The chunker rolls a gear hash over the (def level, rep level, value) triplets
// of a leaf column and ends a chunk where the hash matches a mask, so the
// boundaries depend only on the data. Each chunk is written as its own data page:
// an edit changes the pages around it, while the others stay byte-identical and
// deduplicate in content-addressable storage. The pqarrow FileWriter keeps one
// Chunker per leaf column for the whole file.
//
// References:
//   - FastCDC: https://www.usenix.org/system/files/conference/atc16/atc16-paper-xia.pdf
//   - Git is for Data, section 6.2.1: https://www.cidrdb.org/cidr2023/papers/p43-low.pdf
package cdc

import (
	"fmt"
	"math/bits"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
)

// Chunk is a run of levels, and the value slots they cover, written as one data
// page. Its offsets are relative to the levels and values passed to GetChunks.
type Chunk struct {
	LevelOffset int64
	ValueOffset int64
	NumLevels   int64
	NumValues   int64
}

// Chunker splits the data of a leaf column into content-defined chunks.
type Chunker struct {
	// The hash isn't updated until a chunk reaches minChunkSize bytes, levels
	// included, and a chunk ends at maxChunkSize bytes.
	minChunkSize    int64
	maxChunkSize    int64
	rollingHashMask uint64
	// gearhash carries over between calls, across pages and row groups.
	gearhash gearHash
}

// gearHash is the part of C++'s GearHash that changes while rolling. The loops
// pass a local copy by value so that the compiler keeps it in registers: it must
// have at most 4 fields and never have its address taken.
type gearHash struct {
	rollingHash uint64
	nthRun      int   // consecutive mask matches, see needNewChunk
	chunkSize   int64 // bytes rolled into the current chunk
	hasMatched  bool  // the mask matched since the last needNewChunk
}

// NewChunker validates opts and returns a Chunker that uses them.
func NewChunker(opts parquet.CDCOptions) (*Chunker, error) {
	mask, err := calculateMask(opts.MinChunkSize, opts.MaxChunkSize, opts.NormLevel)
	if err != nil {
		return nil, err
	}
	return &Chunker{
		minChunkSize:    opts.MinChunkSize,
		maxChunkSize:    opts.MaxChunkSize,
		rollingHashMask: mask,
	}, nil
}

// calculateMask returns the mask the rolling hash is matched against. A mask of
// the top N bits matches with a probability of 1/2^N.
func calculateMask(minChunkSize, maxChunkSize int64, normLevel int) (uint64, error) {
	if minChunkSize < 0 {
		return 0, fmt.Errorf("%w: cdc: min chunk size must be non-negative, got %d", arrow.ErrInvalid, minChunkSize)
	}
	if maxChunkSize <= minChunkSize {
		return 0, fmt.Errorf("%w: cdc: max chunk size must be greater than min chunk size, got min %d and max %d", arrow.ErrInvalid, minChunkSize, maxChunkSize)
	}
	// Reach the average size of (minChunkSize+maxChunkSize)/2 after the skipped
	// minChunkSize bytes, in numGearhashTables matches.
	target := uint64((maxChunkSize - minChunkSize) / 2 / numGearhashTables)
	maskBits := max(bits.Len64(target)-1, 0) // floor(log2(target))
	// A higher normLevel matches more often, so the sizes vary less.
	effectiveBits := maskBits - normLevel
	if effectiveBits < 1 || effectiveBits > 63 {
		return 0, fmt.Errorf("%w: cdc: the number of bits in the CDC mask must be between 1 and 63, got %d", arrow.ErrInvalid, effectiveBits)
	}
	return ^uint64(0) << (64 - effectiveBits), nil
}

// roll feeds the bytes of a value into the rolling hash.
func (c *Chunker) roll(gh gearHash, value []byte) gearHash {
	gh.chunkSize += int64(len(value))
	if gh.chunkSize < c.minChunkSize {
		return gh
	}
	// The mask is the top bits, so a hash matches it when the lowest one does:
	// tracking the lowest takes no branch per byte.
	table, lowest := &gearhashTable[gh.nthRun], ^uint64(0)
	for _, b := range value {
		gh.rollingHash = gh.rollingHash<<1 + table[b]
		lowest = min(lowest, gh.rollingHash)
	}
	gh.hasMatched = gh.hasMatched || lowest&c.rollingHashMask == 0
	return gh
}

// rollLevel feeds a level as 2 little-endian bytes.
func (c *Chunker) rollLevel(gh gearHash, level int16) gearHash {
	gh.chunkSize += 2
	if gh.chunkSize < c.minChunkSize {
		return gh
	}
	table := &gearhashTable[gh.nthRun]
	h1 := gh.rollingHash<<1 + table[byte(level)]
	gh.rollingHash = h1<<1 + table[byte(level>>8)]
	gh.hasMatched = gh.hasMatched || min(h1, gh.rollingHash)&c.rollingHashMask == 0
	return gh
}

// rollFixed feeds a value of 1, 2, 4 or 8 bytes least significant byte first,
// C++'s Roll<kByteWidth>. It is small enough to be inlined. An 8-byte type of
// several fields, such as a DAY_TIME interval, is read as one native word, so it
// hashes different bytes on big-endian hosts.
func rollFixed[T uint8 | uint16 | uint32 | uint64](c *Chunker, gh gearHash, x T) gearHash {
	if gh.chunkSize += int64(unsafe.Sizeof(x)); gh.chunkSize < c.minChunkSize {
		return gh
	}
	v, table, lowest := uint64(x), &gearhashTable[gh.nthRun], ^uint64(0)
	for range unsafe.Sizeof(x) {
		gh.rollingHash = gh.rollingHash<<1 + table[byte(v)]
		lowest = min(lowest, gh.rollingHash)
		v >>= 8
	}
	gh.hasMatched = gh.hasMatched || lowest&c.rollingHashMask == 0
	return gh
}

// needNewChunk reports whether a chunk ends before the value just rolled: when the
// mask matched numGearhashTables times in a row, each time with the next gear
// table, which normalizes the chunk sizes, or at maxChunkSize.
func (c *Chunker) needNewChunk(gh gearHash) (gearHash, bool) {
	if gh.hasMatched {
		gh.hasMatched = false
		gh.nthRun++
		if gh.nthRun >= numGearhashTables {
			gh.nthRun = 0
			gh.chunkSize = 0
			return gh, true
		}
	}
	if gh.chunkSize >= c.maxChunkSize {
		gh.chunkSize = 0
		return gh, true
	}
	return gh, false
}

// calculate rolls the (def level, rep level, value) triplets and ends a chunk
// where needNewChunk says so, at record boundaries for nested columns. rollValue
// rolls the value in slot i, C++'s RollFunc.
func (c *Chunker) calculate(levels file.LevelInfo, defLevels, repLevels []int16, numLevels int64, rollValue func(gh gearHash, i int64) gearHash) []Chunk {
	var (
		chunks                                   []Chunk
		prevOffset, prevValueOffset, valueOffset int64
		cut                                      bool
		gh                                       = c.gearhash
	)
	switch {
	case levels.DefLevel == 0:
		// fastest path for non-nested non-null data
		for offset := int64(0); offset < numLevels; offset++ {
			gh = rollValue(gh, offset)
			if gh, cut = c.needNewChunk(gh); cut {
				chunks = append(chunks, Chunk{prevOffset, prevOffset, offset - prevOffset, offset - prevOffset})
				prevOffset = offset
			}
		}
		prevValueOffset, valueOffset = prevOffset, numLevels
	case levels.RepLevel == 0:
		// non-nested data with nulls
		for offset := int64(0); offset < numLevels; offset++ {
			defLevel := defLevels[offset]
			gh = c.rollLevel(gh, defLevel)
			if defLevel == levels.DefLevel {
				gh = rollValue(gh, offset)
			}
			if gh, cut = c.needNewChunk(gh); cut {
				chunks = append(chunks, Chunk{prevOffset, prevOffset, offset - prevOffset, offset - prevOffset})
				prevOffset = offset
			}
		}
		prevValueOffset, valueOffset = prevOffset, numLevels
	default:
		// nested data with nulls
		for offset := int64(0); offset < numLevels; offset++ {
			defLevel, repLevel := defLevels[offset], repLevels[offset]
			gh = c.rollLevel(gh, defLevel)
			gh = c.rollLevel(gh, repLevel)
			if defLevel == levels.DefLevel {
				gh = rollValue(gh, valueOffset)
			}
			if repLevel == 0 {
				if gh, cut = c.needNewChunk(gh); cut {
					chunks = append(chunks, Chunk{prevOffset, prevValueOffset, offset - prevOffset, valueOffset - prevValueOffset})
					prevOffset, prevValueOffset = offset, valueOffset
				}
			}
			if defLevel >= levels.RepeatedAncestorDefLevel {
				valueOffset++
			}
		}
	}
	// add the last chunk if we have any levels left
	if prevOffset < numLevels {
		chunks = append(chunks, Chunk{prevOffset, prevValueOffset, numLevels - prevOffset, valueOffset - prevValueOffset})
	}
	c.gearhash = gh
	return chunks
}

// calculateNull chunks the levels of a null array, which has no values to roll.
func calculateNull(c *Chunker, levels file.LevelInfo, defLevels, repLevels []int16, numLevels int64) []Chunk {
	return c.calculate(levels, defLevels, repLevels, numLevels, func(gh gearHash, _ int64) gearHash { return gh })
}

// calculateBoolean chunks booleans, rolled as a single 0 or 1 byte.
func calculateBoolean(c *Chunker, levels file.LevelInfo, defLevels, repLevels []int16, numLevels int64, arr *array.Boolean) []Chunk {
	return c.calculate(levels, defLevels, repLevels, numLevels, func(gh gearHash, i int64) gearHash {
		var b byte
		if arr.Value(int(i)) {
			b = 1
		}
		return c.roll(gh, []byte{b})
	})
}

// calculateFixedWidth is calculate for values of 1, 2, 4 or 8 bytes, with its own
// loops because Go doesn't inline the rollValue closure.
func calculateFixedWidth[T uint8 | uint16 | uint32 | uint64](c *Chunker, levels file.LevelInfo, defLevels, repLevels []int16, numLevels int64, arr arrow.Array) []Chunk {
	var values []T
	if buf := arr.Data().Buffers()[1]; buf != nil {
		values = arrow.GetData[T](buf.Bytes())[arr.Data().Offset():]
	}
	var (
		chunks                                   []Chunk
		prevOffset, prevValueOffset, valueOffset int64
		cut                                      bool
		gh                                       = c.gearhash
	)
	switch {
	case levels.DefLevel == 0:
		// fastest path for non-nested non-null data
		for offset := int64(0); offset < numLevels; offset++ {
			gh = rollFixed(c, gh, values[offset])
			if gh, cut = c.needNewChunk(gh); cut {
				chunks = append(chunks, Chunk{prevOffset, prevOffset, offset - prevOffset, offset - prevOffset})
				prevOffset = offset
			}
		}
		prevValueOffset, valueOffset = prevOffset, numLevels
	case levels.RepLevel == 0:
		// non-nested data with nulls
		for offset := int64(0); offset < numLevels; offset++ {
			defLevel := defLevels[offset]
			gh = c.rollLevel(gh, defLevel)
			if defLevel == levels.DefLevel {
				gh = rollFixed(c, gh, values[offset])
			}
			if gh, cut = c.needNewChunk(gh); cut {
				chunks = append(chunks, Chunk{prevOffset, prevOffset, offset - prevOffset, offset - prevOffset})
				prevOffset = offset
			}
		}
		prevValueOffset, valueOffset = prevOffset, numLevels
	default:
		// nested data with nulls
		for offset := int64(0); offset < numLevels; offset++ {
			defLevel, repLevel := defLevels[offset], repLevels[offset]
			gh = c.rollLevel(gh, defLevel)
			gh = c.rollLevel(gh, repLevel)
			if defLevel == levels.DefLevel {
				gh = rollFixed(c, gh, values[valueOffset])
			}
			if repLevel == 0 {
				if gh, cut = c.needNewChunk(gh); cut {
					chunks = append(chunks, Chunk{prevOffset, prevValueOffset, offset - prevOffset, valueOffset - prevValueOffset})
					prevOffset, prevValueOffset = offset, valueOffset
				}
			}
			if defLevel >= levels.RepeatedAncestorDefLevel {
				valueOffset++
			}
		}
	}
	// add the last chunk if we have any levels left
	if prevOffset < numLevels {
		chunks = append(chunks, Chunk{prevOffset, prevValueOffset, numLevels - prevOffset, valueOffset - prevValueOffset})
	}
	c.gearhash = gh
	return chunks
}

// calculateBinaryLike chunks binary and string values, read from their offsets.
func calculateBinaryLike[O int32 | int64](c *Chunker, levels file.LevelInfo, defLevels, repLevels []int16, numLevels int64, arr arrow.Array) []Chunk {
	var (
		offsets []O
		values  []byte
	)
	// An empty array may have no buffers.
	if arr.Len() > 0 {
		offsets = arrow.GetOffsets[O](arr.Data(), 1)
		if buf := arr.Data().Buffers()[2]; buf != nil {
			values = buf.Bytes()
		}
	}
	return c.calculate(levels, defLevels, repLevels, numLevels, func(gh gearHash, i int64) gearHash {
		return c.roll(gh, values[offsets[i]:offsets[i+1]])
	})
}

// calculateBinaryView chunks binary and string views, which have the same layout.
func calculateBinaryView(c *Chunker, levels file.LevelInfo, defLevels, repLevels []int16, numLevels int64, arr arrow.Array) []Chunk {
	views := array.NewBinaryViewData(arr.Data())
	defer views.Release()
	return c.calculate(levels, defLevels, repLevels, numLevels, func(gh gearHash, i int64) gearHash {
		return c.roll(gh, views.Value(int(i)))
	})
}

// calculateFixedSizeBinary chunks values of a fixed number of bytes, rolled as
// they are in memory, as in C++.
func calculateFixedSizeBinary(c *Chunker, levels file.LevelInfo, defLevels, repLevels []int16, numLevels int64, arr arrow.Array) []Chunk {
	width := arr.DataType().(arrow.FixedWidthDataType).Bytes()
	var data []byte
	if buf := arr.Data().Buffers()[1]; buf != nil {
		data = buf.Bytes()[arr.Data().Offset()*width:]
	}
	return c.calculate(levels, defLevels, repLevels, numLevels, func(gh gearHash, i int64) gearHash {
		return c.roll(gh, data[int(i)*width:][:width])
	})
}

// GetChunks splits the levels of a column write, and the value slots they cover,
// into content-defined chunks, continuing from the previous calls. values has a
// slot per level for flat columns, and one per level with def >=
// levels.RepeatedAncestorDefLevel for nested ones. A boundary at the first level
// yields an empty first chunk, which ends the page of the previous call.
func (c *Chunker) GetChunks(levels file.LevelInfo, defLevels, repLevels []int16, values arrow.Array) ([]Chunk, error) {
	numValues, numLevels := int64(values.Len()), int64(len(defLevels))
	if levels.DefLevel == 0 {
		// A required column has no levels: there is one per value.
		numLevels = numValues
	}
	// A flat column has a value slot per level, a nested one at most as many.
	if levels.RepLevel == 0 && numLevels != numValues ||
		levels.RepLevel > 0 && (numLevels < numValues || int64(len(repLevels)) != numLevels) {
		return nil, fmt.Errorf("%w: cdc: got %d definition and %d repetition levels for %d values",
			arrow.ErrInvalid, len(defLevels), len(repLevels), numValues)
	}

	switch arr := values.(type) {
	case array.ExtensionArray:
		return c.GetChunks(levels, defLevels, repLevels, arr.Storage())
	case *array.Dictionary:
		return c.GetChunks(levels, defLevels, repLevels, arr.Indices())
	case *array.Null:
		return calculateNull(c, levels, defLevels, repLevels, numLevels), nil
	case *array.Boolean:
		return calculateBoolean(c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.Int8, *array.Uint8:
		return calculateFixedWidth[uint8](c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.Int16, *array.Uint16, *array.Float16:
		return calculateFixedWidth[uint16](c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.Int32, *array.Uint32, *array.Float32, *array.Date32, *array.Time32, *array.MonthInterval, *array.Decimal32:
		return calculateFixedWidth[uint32](c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.Int64, *array.Uint64, *array.Float64, *array.Date64, *array.Time64, *array.Timestamp, *array.Duration, *array.DayTimeInterval, *array.Decimal64:
		return calculateFixedWidth[uint64](c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.FixedSizeBinary, *array.Decimal128, *array.Decimal256, *array.MonthDayNanoInterval:
		return calculateFixedSizeBinary(c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.String, *array.Binary:
		return calculateBinaryLike[int32](c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.LargeString, *array.LargeBinary:
		return calculateBinaryLike[int64](c, levels, defLevels, repLevels, numLevels, arr), nil
	case *array.BinaryView, *array.StringView:
		return calculateBinaryView(c, levels, defLevels, repLevels, numLevels, arr), nil
	}
	return nil, fmt.Errorf("%w: cdc: unsupported type %s for content-defined chunking", arrow.ErrNotImplemented, values.DataType())
}
