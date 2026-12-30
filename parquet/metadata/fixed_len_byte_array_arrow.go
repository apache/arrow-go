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
	"encoding/binary"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/internal/bitutils"
	shared_utils "github.com/apache/arrow-go/v18/internal/utils"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

func arrowFixedLenValueCount(values []byte, byteWidth int) int64 {
	if byteWidth <= 0 || len(values)%byteWidth != 0 {
		panic("parquet: Arrow fixed-length values are not aligned to the type length")
	}
	return int64(len(values) / byteWidth)
}

func (s *FixedLenByteArrayStatistics) setMinMaxFromArrowFixedWidth(values []byte, byteWidth int) {
	min, max := s.defaultMin(), s.defaultMax()
	for offset := 0; offset < len(values); offset += byteWidth {
		value := parquet.FixedLenByteArray(values[offset : offset+byteWidth])
		min = s.minval(min, value)
		max = s.maxval(max, value)
	}
	s.SetMinMax(min, max)
}

func (s *FixedLenByteArrayStatistics) setMinMaxFromArrowFixedWidthSpaced(values []byte, byteWidth int, validBits []byte, validBitsOffset int64) {
	nvalues := int64(len(values) / byteWidth)
	if s.bitSetReader == nil {
		s.bitSetReader = bitutils.NewSetBitRunReader(validBits, validBitsOffset, nvalues)
	} else {
		s.bitSetReader.Reset(validBits, validBitsOffset, nvalues)
	}

	min, max := s.defaultMin(), s.defaultMax()
	for {
		run := s.bitSetReader.NextRun()
		if run.Length == 0 {
			break
		}
		for pos := run.Pos; pos < run.Pos+run.Length; pos++ {
			start := int(pos) * byteWidth
			value := parquet.FixedLenByteArray(values[start : start+byteWidth])
			min = s.minval(min, value)
			max = s.maxval(max, value)
		}
	}
	s.SetMinMax(min, max)
}

type arrowDecimal[T any] interface {
	decimal.DecimalTypes
	Cmp(T) int
	ToString(int32) string
}

type decimalStatsOps[T arrowDecimal[T]] struct {
	maxBytes     int
	typeName     string
	scanSigned   func([]T, bitutils.SetBitRunReader) (T, T, bool)
	scanUnsigned func([]T) (T, T, T, T)
	unsignedLess func(T, T) bool
	putBE        func(T) [arrow.Decimal256SizeBytes]byte
}

var (
	decimal32Ops = decimalStatsOps[decimal.Decimal32]{
		maxBytes:     arrow.Decimal32SizeBytes,
		typeName:     "decimal32",
		scanSigned:   scanSmallDecimalSigned[decimal.Decimal32],
		scanUnsigned: minMaxSmallDecimalUnsignedRun[decimal.Decimal32],
		unsignedLess: smallDecimalUnsignedLess[decimal.Decimal32],
		putBE: func(v decimal.Decimal32) (buf [arrow.Decimal256SizeBytes]byte) {
			binary.BigEndian.PutUint32(buf[:], uint32(v))
			return buf
		},
	}
	decimal64Ops = decimalStatsOps[decimal.Decimal64]{
		maxBytes:     arrow.Decimal64SizeBytes,
		typeName:     "decimal64",
		scanSigned:   scanSmallDecimalSigned[decimal.Decimal64],
		scanUnsigned: minMaxSmallDecimalUnsignedRun[decimal.Decimal64],
		unsignedLess: smallDecimalUnsignedLess[decimal.Decimal64],
		putBE: func(v decimal.Decimal64) (buf [arrow.Decimal256SizeBytes]byte) {
			binary.BigEndian.PutUint64(buf[:], uint64(v))
			return buf
		},
	}
	decimal128Ops = decimalStatsOps[decimal.Decimal128]{
		maxBytes:     arrow.Decimal128SizeBytes,
		typeName:     "decimal128",
		scanSigned:   scanDecimal128Signed,
		scanUnsigned: minMaxDecimal128UnsignedRun,
		unsignedLess: decimal128UnsignedLess,
		putBE:        putDecimal128BE,
	}
	decimal256Ops = decimalStatsOps[decimal.Decimal256]{
		maxBytes:     arrow.Decimal256SizeBytes,
		typeName:     "decimal256",
		scanSigned:   scanDecimal256Signed,
		scanUnsigned: minMaxDecimal256UnsignedRun,
		unsignedLess: decimal256UnsignedLess,
		putBE:        putDecimal256BE,
	}
)

func (s *FixedLenByteArrayStatistics) updateFromArrow(values arrow.Array, updateCounts bool) error {
	applyCounts := func() {
		if updateCounts {
			s.IncNulls(int64(values.NullN()))
			s.nvalues += int64(values.Len() - values.NullN())
		}
	}

	switch values.DataType().ID() {
	case arrow.FIXED_SIZE_BINARY:
		if values.NullN() == values.Len() {
			applyCounts()
			return nil
		}
		width := values.DataType().(arrow.FixedWidthDataType).Bytes()
		start := values.Data().Offset() * width
		data := values.Data().Buffers()[1].Bytes()[start : start+values.Len()*width]
		if values.NullN() > 0 && len(values.NullBitmapBytes()) > 0 {
			s.setMinMaxFromArrowFixedWidthSpaced(data, width, values.NullBitmapBytes(), int64(values.Data().Offset()))
		} else {
			s.setMinMaxFromArrowFixedWidth(data, width)
		}
	case arrow.DECIMAL32:
		arr := values.(*array.Decimal32)
		if err := setMinMaxFromArrowDecimal(s, arr, arr.Values(), decimal32Ops); err != nil {
			return err
		}
	case arrow.DECIMAL64:
		arr := values.(*array.Decimal64)
		if err := setMinMaxFromArrowDecimal(s, arr, arr.Values(), decimal64Ops); err != nil {
			return err
		}
	case arrow.DECIMAL128:
		arr := values.(*array.Decimal128)
		if err := setMinMaxFromArrowDecimal(s, arr, arr.Values(), decimal128Ops); err != nil {
			return err
		}
	case arrow.DECIMAL256:
		arr := values.(*array.Decimal256)
		if err := setMinMaxFromArrowDecimal(s, arr, arr.Values(), decimal256Ops); err != nil {
			return err
		}
	default:
		return fmt.Errorf("%w: only fixed size binary and decimal arrays are supported to update stats from arrow",
			arrow.ErrInvalid)
	}
	applyCounts()
	return nil
}

func decimalFitsBigEndian(buf []byte, offset int) bool {
	if offset == 0 {
		return true
	}
	var sign byte
	if buf[offset]&0x80 != 0 {
		sign = 0xFF
	}
	for _, b := range buf[:offset] {
		if b != sign {
			return false
		}
	}
	return true
}

func putDecimal128BE(v decimal.Decimal128) (buf [arrow.Decimal256SizeBytes]byte) {
	binary.BigEndian.PutUint64(buf[:arrow.Uint64SizeBytes], uint64(v.HighBits()))
	binary.BigEndian.PutUint64(buf[arrow.Uint64SizeBytes:arrow.Decimal128SizeBytes], v.LowBits())
	return buf
}

func putDecimal256BE(v decimal.Decimal256) (buf [arrow.Decimal256SizeBytes]byte) {
	words := v.Array()
	binary.BigEndian.PutUint64(buf[:arrow.Uint64SizeBytes], words[3])
	binary.BigEndian.PutUint64(buf[arrow.Uint64SizeBytes:2*arrow.Uint64SizeBytes], words[2])
	binary.BigEndian.PutUint64(buf[2*arrow.Uint64SizeBytes:3*arrow.Uint64SizeBytes], words[1])
	binary.BigEndian.PutUint64(buf[3*arrow.Uint64SizeBytes:], words[0])
	return buf
}

func encodeDecimalFit[T arrowDecimal[T]](v T, typeLen int, ops decimalStatsOps[T], buf *[arrow.Decimal256SizeBytes]byte) ([]byte, error) {
	*buf = ops.putBE(v)
	raw := buf[:ops.maxBytes]
	offset := ops.maxBytes - typeLen
	if !decimalFitsBigEndian(raw, offset) {
		return nil, fmt.Errorf("%w: %s value %s does not fit in %d bytes", arrow.ErrInvalid, ops.typeName, v.ToString(0), typeLen)
	}
	return raw[offset:], nil
}

type smallDecimal interface {
	decimal.Decimal32 | decimal.Decimal64
}

// Decimal32 and Decimal64 have the same in-memory layout as int32 and int64.
func minMaxSmallDecimalSignedRun[T smallDecimal](vals []T) (T, T) {
	switch v := any(vals).(type) {
	case []decimal.Decimal32:
		lo, hi := shared_utils.GetMinMaxInt32(arrow.GetData[int32](arrow.GetBytes(v)))
		return T(lo), T(hi)
	case []decimal.Decimal64:
		lo, hi := shared_utils.GetMinMaxInt64(arrow.GetData[int64](arrow.GetBytes(v)))
		return T(lo), T(hi)
	}
	panic("unreachable")
}

func scanSmallDecimalSigned[T smallDecimal](vals []T, reader bitutils.SetBitRunReader) (minVal, maxVal T, ok bool) {
	scan := func(run []T) {
		if !ok {
			minVal, maxVal, ok = run[0], run[0], true
		}
		// Avoid dispatching to the integer kernels for short runs between nulls.
		if len(run) >= 16 {
			lo, hi := minMaxSmallDecimalSignedRun(run)
			minVal, maxVal = min(minVal, lo), max(maxVal, hi)
			return
		}
		for _, v := range run {
			minVal = min(minVal, v)
			maxVal = max(maxVal, v)
		}
	}
	if reader == nil {
		scan(vals)
	} else {
		for run := reader.NextRun(); run.Length != 0; run = reader.NextRun() {
			scan(vals[run.Pos : run.Pos+run.Length])
		}
	}
	return
}

func smallDecimalUnsignedLess[T smallDecimal](a, b T) bool {
	// Sign extension preserves the unsigned ordering of the narrower values.
	return uint64(a) < uint64(b)
}

func minMaxSmallDecimalUnsignedRun[T smallDecimal](vals []T) (minVal, maxVal, sMin, sMax T) {
	minVal, maxVal, sMin, sMax = vals[0], vals[0], vals[0], vals[0]
	for _, v := range vals[1:] {
		if smallDecimalUnsignedLess(v, minVal) {
			minVal = v
		} else if smallDecimalUnsignedLess(maxVal, v) {
			maxVal = v
		}
		sMin = min(sMin, v)
		sMax = max(sMax, v)
	}
	return
}

func decimal128UnsignedLess(a, b decimal.Decimal128) bool {
	return uint64(a.HighBits()) < uint64(b.HighBits()) || (a.HighBits() == b.HighBits() && a.LowBits() < b.LowBits())
}

func decimal256UnsignedLess(a, b decimal.Decimal256) bool {
	aa, ba := a.Array(), b.Array()
	switch {
	case aa[3] != ba[3]:
		return aa[3] < ba[3]
	case aa[2] != ba[2]:
		return aa[2] < ba[2]
	case aa[1] != ba[1]:
		return aa[1] < ba[1]
	}
	return aa[0] < ba[0]
}

func minMaxDecimal128Run(vals []decimal.Decimal128) (minVal, maxVal decimal.Decimal128) {
	minVal, maxVal = vals[0], vals[0]
	for _, v := range vals[1:] {
		if v.Less(minVal) {
			minVal = v
		} else if maxVal.Less(v) {
			maxVal = v
		}
	}
	return minVal, maxVal
}

func scanDecimal128Signed(vals []decimal.Decimal128, reader bitutils.SetBitRunReader) (minVal, maxVal decimal.Decimal128, ok bool) {
	if reader == nil {
		minVal, maxVal = minMaxDecimal128Run(vals)
		return minVal, maxVal, true
	}
	for {
		run := reader.NextRun()
		if run.Length == 0 {
			return minVal, maxVal, ok
		}
		rMin, rMax := minMaxDecimal128Run(vals[int(run.Pos):int(run.Pos+run.Length)])
		if !ok {
			minVal, maxVal = rMin, rMax
			ok = true
		} else {
			if rMin.Less(minVal) {
				minVal = rMin
			}
			if maxVal.Less(rMax) {
				maxVal = rMax
			}
		}
	}
}

func minMaxDecimal128UnsignedRun(vals []decimal.Decimal128) (minVal, maxVal, sMin, sMax decimal.Decimal128) {
	minVal, maxVal = vals[0], vals[0]
	sMin, sMax = vals[0], vals[0]
	for _, v := range vals[1:] {
		if decimal128UnsignedLess(v, minVal) {
			minVal = v
		} else if decimal128UnsignedLess(maxVal, v) {
			maxVal = v
		}
		if v.Less(sMin) {
			sMin = v
		} else if sMax.Less(v) {
			sMax = v
		}
	}
	return minVal, maxVal, sMin, sMax
}

func minMaxDecimal256Run(vals []decimal.Decimal256) (minVal, maxVal decimal.Decimal256) {
	minVal, maxVal = vals[0], vals[0]
	for _, v := range vals[1:] {
		if v.Less(minVal) {
			minVal = v
		} else if maxVal.Less(v) {
			maxVal = v
		}
	}
	return minVal, maxVal
}

func scanDecimal256Signed(vals []decimal.Decimal256, reader bitutils.SetBitRunReader) (minVal, maxVal decimal.Decimal256, ok bool) {
	if reader == nil {
		minVal, maxVal = minMaxDecimal256Run(vals)
		return minVal, maxVal, true
	}
	for {
		run := reader.NextRun()
		if run.Length == 0 {
			return minVal, maxVal, ok
		}
		rMin, rMax := minMaxDecimal256Run(vals[int(run.Pos):int(run.Pos+run.Length)])
		if !ok {
			minVal, maxVal = rMin, rMax
			ok = true
		} else {
			if rMin.Less(minVal) {
				minVal = rMin
			}
			if maxVal.Less(rMax) {
				maxVal = rMax
			}
		}
	}
}

func minMaxDecimal256UnsignedRun(vals []decimal.Decimal256) (minVal, maxVal, sMin, sMax decimal.Decimal256) {
	minVal, maxVal = vals[0], vals[0]
	sMin, sMax = vals[0], vals[0]
	for _, v := range vals[1:] {
		if decimal256UnsignedLess(v, minVal) {
			minVal = v
		} else if decimal256UnsignedLess(maxVal, v) {
			maxVal = v
		}
		if v.Less(sMin) {
			sMin = v
		} else if sMax.Less(v) {
			sMax = v
		}
	}
	return minVal, maxVal, sMin, sMax
}

func setMinMaxFromArrowDecimal[T arrowDecimal[T]](s *FixedLenByteArrayStatistics, arr arrow.Array, vals []T, ops decimalStatsOps[T]) error {
	typeLen := int(s.descr.TypeLength())
	if typeLen < 1 || typeLen > ops.maxBytes {
		return fmt.Errorf("%w: invalid FixedLenByteArray length %d for %s", arrow.ErrInvalid, typeLen, arr.DataType())
	}
	if arr.NullN() == arr.Len() {
		return nil
	}
	if len(vals) < arr.Len() {
		return fmt.Errorf("%w: %s value buffer is missing or truncated", arrow.ErrInvalid, ops.typeName)
	}

	var reader bitutils.SetBitRunReader
	if arr.NullN() > 0 && len(arr.NullBitmapBytes()) > 0 {
		if s.bitSetReader == nil {
			s.bitSetReader = bitutils.NewSetBitRunReader(arr.NullBitmapBytes(), int64(arr.Data().Offset()), int64(len(vals)))
		} else {
			s.bitSetReader.Reset(arr.NullBitmapBytes(), int64(arr.Data().Offset()), int64(len(vals)))
		}
		reader = s.bitSetReader
	}

	var minVal, maxVal, sMin, sMax T
	// Match FixedLenByteArrayStatistics.less: SortSIGNED and SortUNKNOWN use signed comparison.
	signed := s.order != schema.SortUNSIGNED
	if signed {
		var ok bool
		minVal, maxVal, ok = ops.scanSigned(vals, reader)
		if !ok {
			return nil
		}
	} else if reader != nil {
		hasValid := false
		for {
			run := reader.NextRun()
			if run.Length == 0 {
				break
			}
			rMin, rMax, rsMin, rsMax := ops.scanUnsigned(vals[int(run.Pos):int(run.Pos+run.Length)])
			if !hasValid {
				minVal, maxVal, sMin, sMax = rMin, rMax, rsMin, rsMax
				hasValid = true
			} else {
				if ops.unsignedLess(rMin, minVal) {
					minVal = rMin
				}
				if ops.unsignedLess(maxVal, rMax) {
					maxVal = rMax
				}
				if rsMin.Cmp(sMin) < 0 {
					sMin = rsMin
				}
				if sMax.Cmp(rsMax) < 0 {
					sMax = rsMax
				}
			}
		}
		if !hasValid {
			return nil
		}
	} else {
		minVal, maxVal, sMin, sMax = ops.scanUnsigned(vals)
	}

	var minBuf, maxBuf [arrow.Decimal256SizeBytes]byte
	if !signed && typeLen < ops.maxBytes {
		if _, err := encodeDecimalFit(sMin, typeLen, ops, &minBuf); err != nil {
			return err
		}
		if _, err := encodeDecimalFit(sMax, typeLen, ops, &maxBuf); err != nil {
			return err
		}
	}
	minBytes, err := encodeDecimalFit(minVal, typeLen, ops, &minBuf)
	if err != nil {
		return err
	}
	maxBytes, err := encodeDecimalFit(maxVal, typeLen, ops, &maxBuf)
	if err != nil {
		return err
	}
	s.SetMinMax(minBytes, maxBytes)
	return nil
}

// UpdateFromArrowFixedWidth updates fixed-length byte-array statistics from
// values laid out in an Arrow value buffer.
func (s *FixedLenByteArrayStatistics) UpdateFromArrowFixedWidth(values []byte, byteWidth int, numNull int64) {
	nvalues := arrowFixedLenValueCount(values, byteWidth)
	s.IncNulls(numNull)
	s.nvalues += nvalues
	if nvalues == 0 {
		return
	}

	s.setMinMaxFromArrowFixedWidth(values, byteWidth)
}

// UpdateFromArrowFixedWidthSpaced updates fixed-length byte-array statistics
// from an Arrow value buffer whose null positions are described by validBits.
// numNull is the null count within values.
func (s *FixedLenByteArrayStatistics) UpdateFromArrowFixedWidthSpaced(values []byte, byteWidth int, validBits []byte, validBitsOffset, numNull int64) {
	nvalues := arrowFixedLenValueCount(values, byteWidth)
	if validBits == nil {
		s.UpdateFromArrowFixedWidth(values, byteWidth, numNull)
		return
	}

	s.IncNulls(numNull)
	s.nvalues += nvalues - numNull
	if nvalues == 0 || nvalues == numNull {
		return
	}

	s.setMinMaxFromArrowFixedWidthSpaced(values, byteWidth, validBits, validBitsOffset)
}

func (s *Float16Statistics) setMinMaxFromArrowFixedWidth(values []byte) {
	defMin, defMax := s.defaultMin(), s.defaultMax()
	min, max := defMin, defMax
	for offset := 0; offset < len(values); offset += arrow.Float16SizeBytes {
		value := parquet.FixedLenByteArray(values[offset : offset+arrow.Float16SizeBytes])
		min = s.minval(min, s.coalesce(value, defMin))
		max = s.maxval(max, s.coalesce(value, defMax))
	}
	s.SetMinMax(min, max)
}

func (s *Float16Statistics) setMinMaxFromArrowFixedWidthSpaced(values []byte, validBits []byte, validBitsOffset int64) {
	nvalues := int64(len(values) / arrow.Float16SizeBytes)
	if s.bitSetReader == nil {
		s.bitSetReader = bitutils.NewSetBitRunReader(validBits, validBitsOffset, nvalues)
	} else {
		s.bitSetReader.Reset(validBits, validBitsOffset, nvalues)
	}

	defMin, defMax := s.defaultMin(), s.defaultMax()
	min, max := defMin, defMax
	for {
		run := s.bitSetReader.NextRun()
		if run.Length == 0 {
			break
		}
		for pos := run.Pos; pos < run.Pos+run.Length; pos++ {
			start := int(pos) * arrow.Float16SizeBytes
			value := parquet.FixedLenByteArray(values[start : start+arrow.Float16SizeBytes])
			min = s.minval(min, s.coalesce(value, defMin))
			max = s.maxval(max, s.coalesce(value, defMax))
		}
	}
	s.SetMinMax(min, max)
}

// UpdateFromArrowFixedWidth updates float16 statistics from values laid out in
// an Arrow value buffer.
func (s *Float16Statistics) UpdateFromArrowFixedWidth(values []byte, byteWidth int, numNull int64) {
	if byteWidth != arrow.Float16SizeBytes {
		panic("parquet: Arrow float16 values must have byte width 2")
	}
	nvalues := arrowFixedLenValueCount(values, byteWidth)
	s.IncNulls(numNull)
	s.nvalues += nvalues
	if nvalues == 0 {
		return
	}

	s.setMinMaxFromArrowFixedWidth(values)
}

// UpdateFromArrowFixedWidthSpaced updates float16 statistics from an Arrow
// value buffer whose null positions are described by validBits.
// numNull is the null count within values.
func (s *Float16Statistics) UpdateFromArrowFixedWidthSpaced(values []byte, byteWidth int, validBits []byte, validBitsOffset, numNull int64) {
	if byteWidth != arrow.Float16SizeBytes {
		panic("parquet: Arrow float16 values must have byte width 2")
	}
	nvalues := arrowFixedLenValueCount(values, byteWidth)
	if validBits == nil {
		s.UpdateFromArrowFixedWidth(values, byteWidth, numNull)
		return
	}

	s.IncNulls(numNull)
	s.nvalues += nvalues - numNull
	if nvalues == 0 || nvalues == numNull {
		return
	}

	s.setMinMaxFromArrowFixedWidthSpaced(values, validBits, validBitsOffset)
}

// InsertArrowFixedLenHashes inserts hashes for fixed-length values laid out in
// an Arrow value buffer.
func InsertArrowFixedLenHashes(b BloomFilterBuilder, values []byte, byteWidth int) {
	if len(values) == 0 {
		return
	}
	arrowFixedLenValueCount(values, byteWidth)

	h := b.Hasher()
	var (
		byteBatch [bloomFilterHashBatchSize][]byte
		hashBatch [bloomFilterHashBatchSize]uint64
	)
	for offset := 0; offset < len(values); offset += bloomFilterHashBatchSize * byteWidth {
		end := min(offset+bloomFilterHashBatchSize*byteWidth, len(values))
		n := (end - offset) / byteWidth
		for i := 0; i < n; i++ {
			start := offset + i*byteWidth
			byteBatch[i] = values[start : start+byteWidth]
		}
		b.InsertBulk(sum64s(h, byteBatch[:n], hashBatch[:n]))
	}
}

// InsertSpacedArrowFixedLenHashes inserts hashes for valid fixed-length values
// from an Arrow value buffer.
func InsertSpacedArrowFixedLenHashes(b BloomFilterBuilder, numValid int64, values []byte, byteWidth int, validBits []byte, validBitsOffset int64) {
	if numValid == 0 {
		return
	}
	if validBits == nil {
		InsertArrowFixedLenHashes(b, values, byteWidth)
		return
	}

	nvalues := arrowFixedLenValueCount(values, byteWidth)
	h := b.Hasher()
	var (
		byteBatch [bloomFilterHashBatchSize][]byte
		hashBatch [bloomFilterHashBatchSize]uint64
	)
	setReader := bitutils.NewSetBitRunReader(validBits, validBitsOffset, nvalues)
	for {
		run := setReader.NextRun()
		if run.Length == 0 {
			break
		}
		for pos := run.Pos; pos < run.Pos+run.Length; pos += bloomFilterHashBatchSize {
			end := min(pos+int64(bloomFilterHashBatchSize), run.Pos+run.Length)
			n := int(end - pos)
			for i := 0; i < n; i++ {
				start := int(pos+int64(i)) * byteWidth
				byteBatch[i] = values[start : start+byteWidth]
			}
			b.InsertBulk(sum64s(h, byteBatch[:n], hashBatch[:n]))
		}
	}
}
