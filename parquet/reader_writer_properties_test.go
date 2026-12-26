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

package parquet_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/stretchr/testify/assert"
)

func TestReaderPropBasics(t *testing.T) {
	props := parquet.NewReaderProperties(nil)
	assert.Equal(t, parquet.DefaultBufSize, props.BufferSize)
	assert.False(t, props.BufferedStreamEnabled)
}

func TestWriterPropBasics(t *testing.T) {
	props := parquet.NewWriterProperties()

	assert.Equal(t, parquet.DefaultDataPageSize, props.DataPageSize())
	assert.Equal(t, parquet.DefaultDictionaryPageSizeLimit, props.DictionaryPageSizeLimit())
	assert.Equal(t, parquet.V2_LATEST, props.Version())
	assert.Equal(t, parquet.DataPageV1, props.DataPageVersion())
}

func TestWriterPropAdvanced(t *testing.T) {
	props := parquet.NewWriterProperties(
		parquet.WithCompressionFor("gzip", compress.Codecs.Gzip),
		parquet.WithCompressionFor("zstd", compress.Codecs.Zstd),
		parquet.WithCompression(compress.Codecs.Snappy),
		parquet.WithEncoding(parquet.Encodings.DeltaBinaryPacked),
		parquet.WithEncodingFor("delta-length", parquet.Encodings.DeltaLengthByteArray),
		parquet.WithDataPageVersion(parquet.DataPageV2),
		parquet.WithRootName("test2"),
		parquet.WithRootRepetition(parquet.Repetitions.Required))

	assert.Equal(t, compress.Codecs.Gzip, props.CompressionPath(parquet.ColumnPathFromString("gzip")))
	assert.Equal(t, compress.Codecs.Zstd, props.CompressionFor("zstd"))
	assert.Equal(t, compress.Codecs.Snappy, props.CompressionPath(parquet.ColumnPathFromString("delta-length")))
	assert.Equal(t, parquet.Encodings.DeltaBinaryPacked, props.EncodingFor("gzip"))
	assert.Equal(t, parquet.Encodings.DeltaLengthByteArray, props.EncodingPath(parquet.ColumnPathFromString("delta-length")))
	assert.Equal(t, parquet.DataPageV2, props.DataPageVersion())
	assert.Equal(t, "test2", props.RootName())
	assert.Equal(t, parquet.Repetitions.Required, props.RootRepetition())
}

func TestBloomFilterPropertiesValidateOptions(t *testing.T) {
	for _, fpp := range []float64{0, 1, -0.1, 2, math.NaN()} {
		t.Run("invalid false-positive probability", func(t *testing.T) {
			assert.Panics(t, func() {
				parquet.NewWriterProperties(parquet.WithBloomFilterFPP(fpp))
			})
			assert.Panics(t, func() {
				parquet.NewWriterProperties(parquet.WithBloomFilterFPPFor("column", fpp))
			})
		})
	}

	for _, maxBytes := range []int64{0, 31, 128*1024*1024 + 1} {
		t.Run("invalid maximum size", func(t *testing.T) {
			assert.Panics(t, func() {
				parquet.NewWriterProperties(parquet.WithMaxBloomFilterBytes(maxBytes))
			})
		})
	}
}

func TestReaderPropsGetStreamInsufficient(t *testing.T) {
	data := "shorter than expected"
	buf := memory.NewBufferBytes([]byte(data))
	rdr := bytes.NewReader(buf.Bytes())

	props := parquet.NewReaderProperties(nil)
	_, err := props.GetStream(rdr, 12, 15)
	assert.Error(t, err)
}

func TestWriterPropALPEncodingOptIn(t *testing.T) {
	assert.Panics(t, func() {
		parquet.NewWriterProperties(parquet.WithEncoding(parquet.Encodings.ALP))
	}, "the default encoding cannot be ALP without the flag")
	assert.Panics(t, func() {
		parquet.NewWriterProperties(parquet.WithEncodingFor("price", parquet.Encodings.ALP))
	}, "a column cannot ask for ALP without the flag")

	// The flag may be given before or after the encoding it allows.
	for _, opts := range [][]parquet.WriterProperty{
		{parquet.WithALPEncoding(true), parquet.WithEncodingFor("price", parquet.Encodings.ALP)},
		{parquet.WithEncodingFor("price", parquet.Encodings.ALP), parquet.WithALPEncoding(true)},
	} {
		props := parquet.NewWriterProperties(opts...)
		assert.Equal(t, parquet.Encodings.ALP, props.EncodingFor("price"))
		assert.Equal(t, parquet.Encodings.Plain, props.EncodingFor("other"),
			"the flag allows ALP without selecting it")
	}
}

func TestWriterPropALPEncodingPerColumn(t *testing.T) {
	assert.Panics(t, func() {
		parquet.NewWriterProperties(
			parquet.WithALPEncodingFor("price", true),
			parquet.WithEncodingFor("volume", parquet.Encodings.ALP))
	}, "permission for one column does not carry to another")

	assert.NotPanics(t, func() {
		parquet.NewWriterProperties(
			parquet.WithALPEncodingFor("price", true),
			parquet.WithEncodingFor("price", parquet.Encodings.ALP))
	})

	// A column may also be taken out of a permission given to every column.
	assert.NotPanics(t, func() {
		parquet.NewWriterProperties(
			parquet.WithALPEncoding(true),
			parquet.WithALPEncodingFor("volume", false),
			parquet.WithEncodingFor("price", parquet.Encodings.ALP))
	})
	assert.Panics(t, func() {
		parquet.NewWriterProperties(
			parquet.WithALPEncoding(true),
			parquet.WithALPEncodingFor("volume", false),
			parquet.WithEncodingFor("volume", parquet.Encodings.ALP))
	}, "the column-specific setting wins over the default one")
}

func TestWriterPropPFOREncodingOptIn(t *testing.T) {
	assert.Panics(t, func() {
		parquet.NewWriterProperties(parquet.WithEncoding(parquet.Encodings.PFOR))
	}, "the default encoding cannot be PFOR without the flag")
	assert.Panics(t, func() {
		parquet.NewWriterProperties(parquet.WithEncodingFor("id", parquet.Encodings.PFOR))
	}, "a column cannot ask for PFOR without the flag")

	for _, opts := range [][]parquet.WriterProperty{
		{parquet.WithPFOREncoding(true), parquet.WithEncodingFor("id", parquet.Encodings.PFOR)},
		{parquet.WithEncodingFor("id", parquet.Encodings.PFOR), parquet.WithPFOREncoding(true)},
	} {
		props := parquet.NewWriterProperties(opts...)
		assert.Equal(t, parquet.Encodings.PFOR, props.EncodingFor("id"))
		assert.Equal(t, parquet.Encodings.Plain, props.EncodingFor("other"),
			"the flag allows PFOR without selecting it")
	}

	assert.NotPanics(t, func() {
		parquet.NewWriterProperties(
			parquet.WithPFOREncodingFor("id", true),
			parquet.WithEncodingFor("id", parquet.Encodings.PFOR))
	})
	assert.Panics(t, func() {
		parquet.NewWriterProperties(
			parquet.WithPFOREncoding(true),
			parquet.WithPFOREncodingFor("ts", false),
			parquet.WithEncodingFor("ts", parquet.Encodings.PFOR))
	}, "the column-specific setting wins over the default one")
}

func TestWriterPropALPVectorSize(t *testing.T) {
	props := parquet.NewWriterProperties(
		parquet.WithALPVectorSize(4096),
		parquet.WithALPVectorSizeFor("price", 32),
		parquet.WithEncodingFor("volume", parquet.Encodings.Plain))
	assert.Equal(t, 32, props.ALPVectorSizeFor("price"))
	assert.Equal(t, 4096, props.ALPVectorSizeFor("volume"),
		"a column configured for something else keeps the default size")
	assert.Equal(t, 4096, props.ALPVectorSizeFor("other"))

	for _, size := range []int{0, 4, 1000, 1 << 16} {
		assert.Panics(t, func() { parquet.NewWriterProperties(parquet.WithALPVectorSize(size)) }, "size %d", size)
		assert.Panics(t, func() { parquet.NewWriterProperties(parquet.WithALPVectorSizeFor("price", size)) }, "size %d", size)
	}
	for _, size := range []int{8, 1 << 15} {
		assert.NotPanics(t, func() { parquet.NewWriterProperties(parquet.WithALPVectorSize(size)) }, "size %d", size)
	}
}

func TestWriterPropContentDefinedChunking(t *testing.T) {
	_, enabled := parquet.NewWriterProperties().ContentDefinedChunking()
	assert.False(t, enabled)
	assert.Equal(t, parquet.CDCOptions{MinChunkSize: 256 * 1024, MaxChunkSize: 1024 * 1024}, parquet.DefaultCDCOptions())

	opts := parquet.CDCOptions{MinChunkSize: 512 * 1024, MaxChunkSize: 2048 * 1024, NormLevel: 1}
	got, enabled := parquet.NewWriterProperties(parquet.WithContentDefinedChunking(opts)).ContentDefinedChunking()
	assert.True(t, enabled)
	assert.Equal(t, opts, got)
}

func TestWriterPropStatsSizeAndTruncation(t *testing.T) {
	def := parquet.NewWriterProperties()
	assert.Equal(t, parquet.DefaultMaxStatsSize, def.MaxStatsSize())
	assert.Equal(t, parquet.DefaultMaxStatsSize, def.MaxStatsSizeFor("col"))
	assert.Equal(t, int64(0), def.StatsTruncateLength())
	assert.Equal(t, int64(0), def.StatsTruncateLengthFor("col"))
	assert.Equal(t, int64(0), def.ColumnIndexTruncateLength())
	assert.Equal(t, int64(0), def.ColumnIndexTruncateLengthFor("col"))

	pB := parquet.ColumnPathFromString("nested.b")
	pC := parquet.ColumnPathFromString("nested.c")
	props := parquet.NewWriterProperties(
		parquet.WithMaxStatsSize(2048),
		parquet.WithMaxStatsSizeFor("a", 128),
		parquet.WithMaxStatsSizePath(pB, 256),
		parquet.WithStatsTruncateLength(64),
		parquet.WithStatsTruncateLengthFor("a", 0),
		parquet.WithStatsTruncateLengthPath(pB, 32),
		parquet.WithColumnIndexTruncateLength(16),
		parquet.WithColumnIndexTruncateLengthFor("a", 48),
		parquet.WithColumnIndexTruncateLengthPath(pC, 0),
	)

	assert.Equal(t, int64(2048), props.MaxStatsSize())
	assert.Equal(t, int64(128), props.MaxStatsSizeFor("a"))
	assert.Equal(t, int64(256), props.MaxStatsSizePath(pB))
	assert.Equal(t, int64(2048), props.MaxStatsSizePath(pC))

	assert.Equal(t, int64(64), props.StatsTruncateLength())
	assert.Equal(t, int64(0), props.StatsTruncateLengthFor("a"))
	assert.Equal(t, int64(32), props.StatsTruncateLengthPath(pB))
	assert.Equal(t, int64(64), props.StatsTruncateLengthPath(pC))

	assert.Equal(t, int64(16), props.ColumnIndexTruncateLength())
	assert.Equal(t, int64(48), props.ColumnIndexTruncateLengthFor("a"))
	assert.Equal(t, int64(16), props.ColumnIndexTruncateLengthPath(pB))
	assert.Equal(t, int64(0), props.ColumnIndexTruncateLengthPath(pC))

	for _, opt := range []parquet.WriterProperty{
		parquet.WithMaxStatsSize(-1),
		parquet.WithMaxStatsSizeFor("a", -1),
		parquet.WithMaxStatsSizePath(pB, -5),
		parquet.WithStatsTruncateLength(-1),
		parquet.WithStatsTruncateLengthFor("a", -1),
		parquet.WithStatsTruncateLengthPath(pB, -5),
		parquet.WithColumnIndexTruncateLength(-1),
		parquet.WithColumnIndexTruncateLengthFor("a", -1),
		parquet.WithColumnIndexTruncateLengthPath(pB, -5),
	} {
		assert.Panics(t, func() { parquet.NewWriterProperties(opt) })
	}
}
