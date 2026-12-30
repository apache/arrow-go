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

package metadata

import (
	"bytes"

	shared_utils "github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
)

// HasMinMax reports whether both extrema are available without clipping.
func (s *ByteArrayStatistics) HasMinMax() bool {
	return s.minMaxState == statPresent && !s.minClipped && !s.maxClipped
}

// Reset clears accumulated statistics while preserving the collection size limit.
func (s *ByteArrayStatistics) Reset() {
	s.statistics.Reset()
	s.minClipped = false
	s.maxClipped = false
}

// MinMaxEqual returns true if both stat objects have the same Min and Max values
// For clipped extrema, it compares the retained prefixes and clipping flags.
func (s *ByteArrayStatistics) MinMaxEqual(rhs *ByteArrayStatistics) bool {
	if s.minClipped != rhs.minClipped || s.maxClipped != rhs.maxClipped {
		return false
	}
	return s.equal(s.min, rhs.min) && s.equal(s.max, rhs.max)
}

// Min returns the current minimum value.
//
// The returned slice references a statistics-owned buffer that is reused on
// subsequent updates, so it is only valid until the next update that replaces
// the minimum. Copy it if you need to retain it.
// It returns nil when the minimum exceeds the configured collection size limit.
func (s *ByteArrayStatistics) Min() parquet.ByteArray {
	if s.minClipped {
		return nil
	}
	return s.min
}

// Max returns the current maximum value.
//
// The returned slice references a statistics-owned buffer that is reused on
// subsequent updates, so it is only valid until the next update that replaces
// the maximum. Copy it if you need to retain it.
// It returns nil when the maximum exceeds the configured collection size limit.
func (s *ByteArrayStatistics) Max() parquet.ByteArray {
	if s.maxClipped {
		return nil
	}
	return s.max
}

// Merge merges the stats from other into this stat object, updating
// the null count, distinct count, number of values and the min/max if
// appropriate.
// Both statistics must have the same collection size limit.
func (s *ByteArrayStatistics) Merge(other TypedStatistics) {
	rhs, ok := other.(*ByteArrayStatistics)
	if !ok {
		panic("incompatible stat type merge")
	}

	if s.sizeLimit != rhs.sizeLimit {
		panic("incompatible statistics size limits")
	}
	s.merge(&rhs.statistics)
	if rhs.minMaxState != statPresent {
		return
	}
	if s.sizeLimit < 0 {
		// Statistics decoded from metadata carry exactness flags, never clipped prefixes.
		s.mergeMinMax(rhs.min, rhs.max, &rhs.statistics)
		return
	}
	s.mergeBounded(rhs.min, rhs.minClipped, rhs.max, rhs.maxClipped)
}

// SetMinMax updates the min and max values only if they are not currently set
// or if argMin is less than the current min / argMax is greater than the current max
//
// The min and max are copied into statistics-owned buffers rather than retaining
// the provided slices. Those slices typically alias the source column data (e.g.
// an Arrow value buffer) which may be released before the statistics are
// serialized during Close, so aliasing them would leave dangling references.
func (s *ByteArrayStatistics) SetMinMax(argMin, argMax parquet.ByteArray) {
	if s.sizeLimit < 0 {
		s.mergeMinMax(argMin, argMax, nil)
		return
	}
	minMax, ok := s.cleanStat([2]parquet.ByteArray{argMin, argMax})
	if !ok {
		return
	}
	min, max := minMax[0], minMax[1]
	minClipped := int64(len(min)) > s.sizeLimit
	maxClipped := int64(len(max)) > s.sizeLimit
	if minClipped {
		min = min[:s.sizeLimit]
	}
	if maxClipped {
		max = max[:s.sizeLimit]
	}
	s.mergeBounded(min, minClipped, max, maxClipped)
}

// A clipped prefix sorts after the complete value with the same bytes. Two
// clipped values with equal prefixes are interchangeable: neither can be emitted,
// and every value small enough to be emitted compares identically against them.
func (s *ByteArrayStatistics) lessStat(a parquet.ByteArray, aClipped bool, b parquet.ByteArray, bClipped bool) bool {
	return s.less(a, b) || (!aClipped && bClipped && bytes.Equal(a, b))
}

func (s *ByteArrayStatistics) mergeBounded(min parquet.ByteArray, minClipped bool, max parquet.ByteArray, maxClipped bool) {
	if s.minMaxState == statUnset || !s.lessStat(s.min, s.minClipped, min, minClipped) {
		s.min = append(s.min[:0], min...)
		s.minClipped = minClipped
	}
	if s.minMaxState == statUnset || s.lessStat(s.max, s.maxClipped, max, maxClipped) {
		s.max = append(s.max[:0], max...)
		s.maxClipped = maxClipped
	}
	s.minMaxState = statPresent
}

// EncodeMin returns the encoded min value with plain encoding.
//
// ByteArray stats do not include the length in the encoding.
func (s *ByteArrayStatistics) EncodeMin() []byte {
	if s.minMaxState == statPresent && !s.minClipped {
		return s.plainEncode(s.min)
	}
	return nil
}

// EncodeMax returns the current encoded max value with plain encoding
//
// ByteArray stats do not include the length in the encoding
func (s *ByteArrayStatistics) EncodeMax() []byte {
	if s.minMaxState == statPresent && !s.maxClipped {
		return s.plainEncode(s.max)
	}
	return nil
}

// Encode returns a populated EncodedStatistics object
func (s *ByteArrayStatistics) Encode() (enc EncodedStatistics, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = shared_utils.FormatRecoveredError("unknown error type thrown from panic", r)
		}
	}()
	if max := s.EncodeMax(); max != nil {
		enc.SetMax(max)
		if s.stats.HasIsMaxValueExact {
			enc.SetIsMaxValueExact(s.stats.IsMaxValueExact)
		}
	}
	if min := s.EncodeMin(); min != nil {
		enc.SetMin(min)
		if s.stats.HasIsMinValueExact {
			enc.SetIsMinValueExact(s.stats.IsMinValueExact)
		}
	}
	if s.HasNullCount() {
		enc.SetNullCount(s.NullCount())
		enc.AllNullValue = s.NumValues() == 0
	}
	if s.HasDistinctCount() {
		enc.SetDistinctCount(s.DistinctCount())
	}
	return
}
