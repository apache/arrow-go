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

	"github.com/apache/arrow-go/v18/internal/bitutils"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

type byteArrayArrowOffset interface {
	~int32 | ~int64
}

func byteArrayArrowOffsetsMinMax[T byteArrayArrowOffset](values []byte, offsets []T, unsigned bool) (minVal, maxVal []byte) {
	numValues := len(offsets) - 1
	if numValues <= 0 {
		return nil, nil
	}
	minVal = values[int(offsets[0]):int(offsets[1])]
	maxVal = minVal
	if unsigned {
		for i := 1; i < numValues; i++ {
			value := values[int(offsets[i]):int(offsets[i+1])]
			if bytes.Compare(value, minVal) < 0 {
				minVal = value
			} else if bytes.Compare(value, maxVal) > 0 {
				maxVal = value
			}
		}
		return minVal, maxVal
	}
	for i := 1; i < numValues; i++ {
		value := values[int(offsets[i]):int(offsets[i+1])]
		if signedByteLess(value, minVal) {
			minVal = value
		} else if signedByteLess(maxVal, value) {
			maxVal = value
		}
	}
	return minVal, maxVal
}

func updateByteArrayStatisticsFromArrowOffsets[T byteArrayArrowOffset](s *ByteArrayStatistics, values []byte, offsets []T, numNull int64, validBits []byte, validBitsOffset int64, spaced bool) {
	numValues := 0
	if len(offsets) > 0 {
		numValues = len(offsets) - 1
	}

	s.IncNulls(numNull)
	if spaced {
		s.nvalues += int64(numValues) - numNull
	} else {
		s.nvalues += int64(numValues)
	}
	if numValues == 0 {
		return
	}
	if values == nil {
		// cleanStat treats nil as unset. Non-nil empty slice preserves "" bounds.
		values = []byte{}
	}

	unsigned := s.order == schema.SortUNSIGNED
	if validBits == nil {
		minVal, maxVal := byteArrayArrowOffsetsMinMax(values, offsets, unsigned)
		s.SetMinMax(minVal, maxVal)
		return
	}

	if s.bitSetReader == nil {
		s.bitSetReader = bitutils.NewSetBitRunReader(validBits, validBitsOffset, int64(numValues))
	} else {
		s.bitSetReader.Reset(validBits, validBitsOffset, int64(numValues))
	}

	var minVal, maxVal []byte
	for {
		run := s.bitSetReader.NextRun()
		if run.Length == 0 {
			break
		}
		runMin, runMax := byteArrayArrowOffsetsMinMax(values, offsets[run.Pos:run.Pos+run.Length+1], unsigned)
		if minVal == nil {
			minVal, maxVal = runMin, runMax
		} else if unsigned {
			if bytes.Compare(runMin, minVal) < 0 {
				minVal = runMin
			}
			if bytes.Compare(runMax, maxVal) > 0 {
				maxVal = runMax
			}
		} else {
			if signedByteLess(runMin, minVal) {
				minVal = runMin
			}
			if signedByteLess(maxVal, runMax) {
				maxVal = runMax
			}
		}
	}
	if minVal != nil {
		s.SetMinMax(minVal, maxVal)
	}
}

// UpdateFromArrowOffsets updates byte-array statistics from an Arrow value buffer
// and 32-bit offsets without materializing parquet.ByteArray values.
func (s *ByteArrayStatistics) UpdateFromArrowOffsets(values []byte, offsets []int32, numNull int64) {
	updateByteArrayStatisticsFromArrowOffsets(s, values, offsets, numNull, nil, 0, false)
}

// UpdateFromArrowOffsets64 updates byte-array statistics from an Arrow value buffer
// and 64-bit offsets without materializing parquet.ByteArray values.
func (s *ByteArrayStatistics) UpdateFromArrowOffsets64(values []byte, offsets []int64, numNull int64) {
	updateByteArrayStatisticsFromArrowOffsets(s, values, offsets, numNull, nil, 0, false)
}

// UpdateFromArrowOffsetsSpaced updates byte-array statistics from spaced Arrow
// values using a validity bitmap and 32-bit offsets.
func (s *ByteArrayStatistics) UpdateFromArrowOffsetsSpaced(values []byte, offsets []int32, validBits []byte, validBitsOffset, numNull int64) {
	updateByteArrayStatisticsFromArrowOffsets(s, values, offsets, numNull, validBits, validBitsOffset, true)
}

// UpdateFromArrowOffsetsSpaced64 updates byte-array statistics from spaced Arrow
// values using a validity bitmap and 64-bit offsets.
func (s *ByteArrayStatistics) UpdateFromArrowOffsetsSpaced64(values []byte, offsets []int64, validBits []byte, validBitsOffset, numNull int64) {
	updateByteArrayStatisticsFromArrowOffsets(s, values, offsets, numNull, validBits, validBitsOffset, true)
}
