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

package compress_test

import (
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnappyDecodeBoundedByDestination(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Snappy)
	require.NoError(t, err)

	// A block whose length header claims 1 GiB but carries no data.
	block := binary.AppendUvarint(nil, 1<<30)
	_, err = compress.Decode(codec, make([]byte, 64), block)
	assert.ErrorContains(t, err, "exceeds destination size 64")
	_, err = compress.Decode(codec, []byte{}, block)
	assert.ErrorContains(t, err, "exceeds destination size 0")

	data := makeCompressibleData(1024)
	compressed := codec.Encode(nil, data)
	out, err := compress.Decode(codec, make([]byte, len(data)), compressed)
	require.NoError(t, err)
	assert.Equal(t, data, out)
}

func TestZstdDecodeBoundedByDestination(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Zstd)
	require.NoError(t, err)

	data := makeCompressibleData(64 * 1024)
	compressed := codec.Encode(nil, data)

	_, err = compress.Decode(codec, make([]byte, 1024), compressed)
	assert.Error(t, err)
	// Spare capacity must not let the output grow past the destination length.
	_, err = compress.Decode(codec, make([]byte, 1024, len(data)), compressed)
	assert.Error(t, err)

	out, err := compress.Decode(codec, make([]byte, len(data)), compressed)
	require.NoError(t, err)
	assert.Equal(t, data, out)
}

func TestGzipDecodeDestinationSize(t *testing.T) {
	codec, err := compress.GetCodec(compress.Codecs.Gzip)
	require.NoError(t, err)

	data := makeCompressibleData(1024)
	compressed := codec.Encode(nil, data)

	// Oversized destination buffer (matching the Codec.Decode contract and other codecs).
	oversized := make([]byte, len(data)+64)
	out, err := compress.Decode(codec, oversized, compressed)
	require.NoError(t, err)
	assert.Equal(t, data, out)
	assert.Same(t, &oversized[0], &out[0])

	// Exact fit.
	exact := make([]byte, len(data))
	out, err = compress.Decode(codec, exact, compressed)
	require.NoError(t, err)
	assert.Equal(t, data, out)
	assert.Same(t, &exact[0], &out[0])

	// Undersized destination buffer must report an error.
	_, err = compress.Decode(codec, make([]byte, len(data)-1), compressed)
	assert.ErrorContains(t, err, "exceeds destination size")

	// Empty payload into oversized and empty non-nil destination buffers.
	emptyCompressed := codec.Encode(nil, nil)
	out, err = compress.Decode(codec, make([]byte, 16), emptyCompressed)
	require.NoError(t, err)
	assert.Empty(t, out)
	out, err = compress.Decode(codec, []byte{}, emptyCompressed)
	require.NoError(t, err)
	assert.Empty(t, out)
	_, err = compress.Decode(codec, []byte{}, codec.Encode(nil, []byte{1}))
	assert.ErrorContains(t, err, "exceeds destination size 0")

	// Truncated stream with an oversized destination buffer must still fail.
	_, err = compress.Decode(codec, make([]byte, len(data)+64), compressed[:len(compressed)-4])
	assert.Error(t, err)
}
