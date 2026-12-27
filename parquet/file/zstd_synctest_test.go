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
	"github.com/apache/arrow-go/v18/parquet/schema"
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
		parquet.DataPageV1, compress.Codecs.Zstd, 8<<20, buffered, parquet.WithZstdPerFile(true))
}

// readZstdSynctestFile reads data through DecodeAll, or through the streaming
// decoder when streaming is true.
func readZstdSynctestFile(t *testing.T, data []byte, values []parquet.ByteArray, streaming bool) {
	t.Helper()
	props := parquet.NewReaderProperties(memory.DefaultAllocator)
	props.PageStreamingEnabled = streaming
	props.ZstdPerFile = true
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

// writeZstdTwoColumns exercises serial page-writer reuse for the second column.
func writeZstdTwoColumns(t *testing.T) {
	t.Helper()
	fields := schema.FieldList{schema.NewInt32Node("x", parquet.Repetitions.Required, -1), schema.NewInt32Node("y", parquet.Repetitions.Required, -1)}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)
	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root, file.WithWriterProps(parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithZstdPerFile(true))))
	rg := w.AppendRowGroup()
	for range fields {
		col, err := rg.NextColumn()
		require.NoError(t, err)
		_, err = col.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1, 2, 3}, nil, nil)
		require.NoError(t, err)
		require.NoError(t, col.Close())
	}
	require.NoError(t, rg.Close())
	require.NoError(t, w.Close())
}

func encryptedZstdReadCase(t *testing.T, columnKey bool) {
	t.Helper()
	footer := "0123456789abcdef"
	key := "abcdef0123456789"
	encOpts := []parquet.EncryptOption{}
	if columnKey {
		encOpts = append(encOpts, parquet.WithEncryptedColumns(parquet.ColumnPathToEncryptionPropsMap{"x": parquet.NewColumnEncryptionProperties("x", parquet.WithKey(key), parquet.WithKeyID("kx"))}))
	}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, schema.FieldList{schema.NewInt32Node("x", parquet.Repetitions.Required, -1)}, -1)
	require.NoError(t, err)
	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root, file.WithWriterProps(parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithZstdPerFile(true), parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(footer, encOpts...)))))
	rg := w.AppendRowGroup()
	col, err := rg.NextColumn()
	require.NoError(t, err)
	_, err = col.(*file.Int32ColumnChunkWriter).WriteBatch([]int32{1, 2, 3}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, col.Close())
	require.NoError(t, rg.Close())
	require.NoError(t, w.Close())
	read := func(t *testing.T) {
		props := parquet.NewReaderProperties(memory.DefaultAllocator)
		props.ZstdPerFile = true
		decOpts := []parquet.FileDecryptionOption{parquet.WithFooterKey(footer)}
		if columnKey {
			decOpts = append(decOpts, parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{"x": parquet.NewColumnDecryptionProperties("x", parquet.WithDecryptKey(key))}))
		}
		props.FileDecryptProps = parquet.NewFileDecryptionProperties(decOpts...)
		r, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(props))
		require.NoError(t, err)
		defer r.Close()
		col, err := r.RowGroup(0).Column(0)
		require.NoError(t, err)
		defer col.Close()
		got := make([]int32, 3)
		_, n, err := col.(*file.Int32ColumnChunkReader).ReadBatch(3, got, nil, nil)
		require.NoError(t, err)
		require.Equal(t, 3, n)
		require.Equal(t, []int32{1, 2, 3}, got)
	}
	synctest.Test(t, read)
	read(t)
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
		"two serial columns":   func(t *testing.T) { synctest.Test(t, writeZstdTwoColumns); writeZstdTwoColumns(t) },
		"encrypted footer key": func(t *testing.T) { encryptedZstdReadCase(t, false) },
		"encrypted column key": func(t *testing.T) { encryptedZstdReadCase(t, true) },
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
