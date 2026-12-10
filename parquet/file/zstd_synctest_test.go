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

package file_test

import (
	"bytes"
	"os"
	"os/exec"
	"testing"
	"testing/synctest"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const zstdSynctestEnv = "ARROW_ZSTD_SYNCTEST_CASE"

// Three values make one data page of about 1.8 MiB, above the streaming threshold.
func zstdSynctestValues() []parquet.ByteArray {
	return makeStreamTestValues([]int{600 << 10, 600 << 10, 600 << 10})
}

func writeZstdSynctestFile(t *testing.T, values []parquet.ByteArray, buffered bool) []byte {
	t.Helper()
	return writeByteArrayRowGroup(t, values, nil, nil, parquet.Repetitions.Required,
		parquet.DataPageV1, compress.Codecs.Zstd, 8<<20, buffered)
}

// readZstdSynctestFile reads data through DecodeAll, or through the streaming
// decoder when streaming is true.
func readZstdSynctestFile(t *testing.T, data []byte, values []parquet.ByteArray, streaming bool) {
	t.Helper()
	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	props.PageStreamingEnabled = streaming
	rdr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(props))
	require.NoError(t, err)
	defer rdr.Close()

	cr, err := rdr.RowGroup(0).Column(0)
	require.NoError(t, err)
	defer cr.Close()

	got := collectByteArray(t, cr.(*file.ByteArrayColumnChunkReader), len(values))
	for i, want := range values {
		require.True(t, bytes.Equal(want, got[i]), "value %d", i)
	}
}

// A channel made inside a testing/synctest bubble must not be used outside it, so
// no zstd state may outlive its file in the process (apache/arrow-go#1631). The
// state that broke this is created once per process, so each case runs in a
// process of its own.
func TestZstdAcrossSynctestBubbles(t *testing.T) {
	values := zstdSynctestValues()
	roundTrip := func(t *testing.T, buffered bool) {
		data := writeZstdSynctestFile(t, values, buffered)
		readZstdSynctestFile(t, data, values, false)
		readZstdSynctestFile(t, data, values, true)
	}
	// readOnly writes outside any bubble first, which leaves only the reader to fail.
	readOnly := func(streaming bool) func(*testing.T) {
		return func(t *testing.T) {
			data := writeZstdSynctestFile(t, values, false)
			read := func(t *testing.T) { readZstdSynctestFile(t, data, values, streaming) }
			synctest.Test(t, read)
			read(t)
		}
	}
	cases := map[string]func(*testing.T){
		"bubble first": func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { roundTrip(t, false) })
			roundTrip(t, false)
		},
		"buffered write in bubble first": func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { roundTrip(t, true) })
			roundTrip(t, true)
		},
		"outside first": func(t *testing.T) {
			roundTrip(t, false)
			synctest.Test(t, func(t *testing.T) { roundTrip(t, false) })
		},
		"read in bubble first":           readOnly(false),
		"streaming read in bubble first": readOnly(true),
	}

	if name := os.Getenv(zstdSynctestEnv); name != "" {
		*file.StreamingThreshold = 1 << 20
		run := cases[name]
		require.NotNil(t, run)
		run(t)
		return
	}
	for name := range cases {
		t.Run(name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestZstdAcrossSynctestBubbles$", "-test.timeout=2m")
			// One P and no GC keep the baseline sync.Pools deterministic.
			cmd.Env = append(os.Environ(), zstdSynctestEnv+"="+name, "GOMAXPROCS=1", "GOGC=off")
			out, err := cmd.CombinedOutput()
			assert.NoError(t, err, "%.4000s", out)
		})
	}
}

func TestZstdReadAfterReaderClose(t *testing.T) {
	data := writeZstdSynctestFile(t, zstdSynctestValues(), false)
	for _, streaming := range []bool{false, true} {
		props := parquet.NewReaderProperties(memory.DefaultAllocator)
		props.PageStreamingEnabled = streaming
		rdr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(props))
		require.NoError(t, err)
		cr, err := rdr.RowGroup(0).Column(0)
		require.NoError(t, err)
		defer cr.Close()

		require.NoError(t, rdr.Close())
		_, _, err = cr.(*file.ByteArrayColumnChunkReader).ReadBatch(1, make([]parquet.ByteArray, 1), nil, nil)
		assert.ErrorIs(t, err, zstd.ErrDecoderClosed, "streaming=%v", streaming)
	}
}
