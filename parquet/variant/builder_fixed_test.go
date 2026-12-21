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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package variant_test

import (
	"encoding/hex"
	"math"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuilderPrimitiveEncoding(t *testing.T) {
	tests := []struct {
		name  string
		build func(*variant.Builder) error
		want  string
	}{
		{"int8 min", func(b *variant.Builder) error { return b.AppendInt(math.MinInt8) }, "0c80"},
		{"int16 -129", func(b *variant.Builder) error { return b.AppendInt(-129) }, "107fff"},
		{"int32 32768", func(b *variant.Builder) error { return b.AppendInt(32768) }, "1400800000"},
		{"int64 -2147483649", func(b *variant.Builder) error { return b.AppendInt(-2147483649) }, "18ffffff7fffffffff"},
		{"int64 max", func(b *variant.Builder) error { return b.AppendInt(math.MaxInt64) }, "18ffffffffffffff7f"},
		{"float32 -1.5", func(b *variant.Builder) error { return b.AppendFloat32(-1.5) }, "380000c0bf"},
		{"float64 neg zero", func(b *variant.Builder) error { return b.AppendFloat64(math.Copysign(0, -1)) }, "1c0000000000000080"},
		{"date -1", func(b *variant.Builder) error { return b.AppendDate(arrow.Date32(-1)) }, "2cffffffff"},
		{"time micros", func(b *variant.Builder) error { return b.AppendTimeMicro(arrow.Time64(45296123456)) }, "4440fedb8b0a000000"},
		{"timestamp utc micros", func(b *variant.Builder) error {
			return b.AppendTimestamp(arrow.Timestamp(1700000000123456), true, true)
		}, "3040222018240a0600"},
		{"timestamp ntz nanos -1", func(b *variant.Builder) error {
			return b.AppendTimestamp(-1, false, false)
		}, "4cffffffffffffffff"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var b variant.Builder
			require.NoError(t, tc.build(&b))
			value, err := b.Build()
			require.NoError(t, err)
			assert.Equal(t, tc.want, hex.EncodeToString(value.Bytes()))
		})
	}
}

func TestBuilderPrimitiveEncodingBoundaries(t *testing.T) {
	tests := []struct {
		v   int64
		typ variant.Type
	}{
		{math.MinInt64, variant.Int64}, {math.MinInt64 + 1, variant.Int64},
		{math.MinInt32 - 1, variant.Int64}, {math.MinInt32, variant.Int32},
		{math.MinInt16 - 1, variant.Int32}, {math.MinInt16, variant.Int16},
		{-129, variant.Int16}, {math.MinInt8, variant.Int8},
		{-1, variant.Int8}, {0, variant.Int8}, {1, variant.Int8},
		{math.MaxInt8, variant.Int8}, {math.MaxInt8 + 1, variant.Int16},
		{math.MaxInt16, variant.Int16}, {math.MaxInt16 + 1, variant.Int32},
		{math.MaxInt32, variant.Int32}, {math.MaxInt32 + 1, variant.Int64},
		{math.MaxInt64 - 1, variant.Int64}, {math.MaxInt64, variant.Int64},
	}
	for _, tc := range tests {
		var b variant.Builder
		require.NoError(t, b.AppendInt(tc.v))
		value, err := b.Build()
		require.NoError(t, err)
		roundtrip, err := variant.NewWithMetadata(value.Metadata(), value.Bytes())
		require.NoError(t, err)
		assert.Equal(t, tc.typ, roundtrip.Type(), "value %d", tc.v)
		assert.Equal(t, strconv.FormatInt(tc.v, 10), roundtrip.String())
	}
}

func BenchmarkBuilderAppendIntArray(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		var vb variant.Builder
		start := vb.Offset()
		offsets := make([]int, 0, 256)
		for i := 0; i < 256; i++ {
			offsets = append(offsets, vb.NextElement(start))
			if err := vb.AppendInt(int64(i)); err != nil {
				b.Fatal(err)
			}
		}
		if err := vb.FinishArray(start, offsets); err != nil {
			b.Fatal(err)
		}
		if _, err := vb.Build(); err != nil {
			b.Fatal(err)
		}
	}
}
