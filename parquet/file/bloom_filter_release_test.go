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
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeBloomFilterTestFile(t *testing.T, opts ...parquet.WriterProperty) []byte {
	t.Helper()

	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("a", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
		schema.Must(schema.NewPrimitiveNode("b", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
	}, -1))

	props := parquet.NewWriterProperties(opts...)
	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))
	rgw := w.AppendRowGroup()

	cw0, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw0.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{10, 20, 30}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw0.Close())

	cw1, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw1.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{100, 200, 300}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw1.Close())

	require.NoError(t, rgw.Close())
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestWriterCloseReleasesBloomFilters(t *testing.T) {
	tests := []struct {
		name string
		opts func(mem memory.Allocator) []parquet.WriterProperty
	}{
		{
			name: "fixed NDV and FPP",
			opts: func(mem memory.Allocator) []parquet.WriterProperty {
				return []parquet.WriterProperty{
					parquet.WithAllocator(mem),
					parquet.WithBloomFilterEnabledFor("a", true),
					parquet.WithBloomFilterNDVFor("a", 100),
				}
			},
		},
		{
			name: "fixed max bytes",
			opts: func(mem memory.Allocator) []parquet.WriterProperty {
				return []parquet.WriterProperty{
					parquet.WithAllocator(mem),
					parquet.WithBloomFilterEnabledFor("a", true),
					parquet.WithAdaptiveBloomFilterEnabledFor("a", false),
					parquet.WithMaxBloomFilterBytes(1024),
				}
			},
		},
		{
			name: "adaptive",
			opts: func(mem memory.Allocator) []parquet.WriterProperty {
				return []parquet.WriterProperty{
					parquet.WithAllocator(mem),
					parquet.WithBloomFilterEnabledFor("a", true),
					parquet.WithAdaptiveBloomFilterEnabledFor("a", true),
					parquet.WithMaxBloomFilterBytes(1024),
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			_ = writeBloomFilterTestFile(t, tc.opts(mem)...)
			mem.AssertSize(t, 0)
		})
	}
}

func TestWriterFlushWithFooterAndBloomFilters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())

	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("fixed", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
		schema.Must(schema.NewPrimitiveNode("adaptive", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
	}, -1))

	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithBloomFilterEnabledFor("fixed", true),
		parquet.WithBloomFilterNDVFor("fixed", 100),
		parquet.WithBloomFilterEnabledFor("adaptive", true),
		parquet.WithAdaptiveBloomFilterEnabledFor("adaptive", true),
		parquet.WithMaxBloomFilterBytes(1024),
	)

	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))

	writeRG := func(fixedVals, adaptiveVals []int64) {
		rgw := w.AppendRowGroup()
		cw0, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw0.(*file.Int64ColumnChunkWriter).WriteBatch(fixedVals, nil, nil)
		require.NoError(t, err)
		require.NoError(t, cw0.Close())

		cw1, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = cw1.(*file.Int64ColumnChunkWriter).WriteBatch(adaptiveVals, nil, nil)
		require.NoError(t, err)
		require.NoError(t, cw1.Close())

		require.NoError(t, rgw.Close())
	}

	writeRG([]int64{1, 2, 3}, []int64{10, 20, 30})
	require.NoError(t, w.FlushWithFooter())

	writeRG([]int64{4, 5, 6}, []int64{40, 50, 60})
	require.NoError(t, w.Close())

	mem.AssertSize(t, 0)

	readMem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()),
		file.WithReadProps(parquet.NewReaderProperties(readMem)))
	require.NoError(t, err)
	require.Equal(t, 2, rdr.NumRowGroups())

	checkRG := func(rgIdx int, fixedVal, adaptiveVal int64) {
		bfr, err := rdr.GetBloomFilterReader().RowGroup(rgIdx)
		require.NoError(t, err)
		require.NoError(t, bfr.VisitColumnBloomFilter(0, func(bf metadata.BloomFilter) error {
			require.NotNil(t, bf)
			assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), fixedVal)))
			return nil
		}))
		require.NoError(t, bfr.VisitColumnBloomFilter(1, func(bf metadata.BloomFilter) error {
			require.NotNil(t, bf)
			assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), adaptiveVal)))
			return nil
		}))
	}

	checkRG(0, 2, 20)
	checkRG(1, 5, 50)
	require.NoError(t, rdr.Close())
	readMem.AssertSize(t, 0)
}

func TestWriterDiscardInvalidRowGroupReleasesBloomFilters(t *testing.T) {
	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("a", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
		schema.Must(schema.NewPrimitiveNode("b", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
	}, -1))

	t.Run("buffered row mismatch", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		props := parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithBloomFilterEnabledFor("a", true),
			parquet.WithBloomFilterNDVFor("a", 100),
			parquet.WithBloomFilterEnabledFor("b", true),
			parquet.WithAdaptiveBloomFilterEnabledFor("b", true),
			parquet.WithMaxBloomFilterBytes(1024),
		)

		var buf bytes.Buffer
		w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))
		rgw := w.AppendBufferedRowGroup()

		c0, err := rgw.Column(0)
		require.NoError(t, err)
		_, err = c0.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
		require.NoError(t, err)

		c1, err := rgw.Column(1)
		require.NoError(t, err)
		_, err = c1.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1}, nil, nil)
		require.NoError(t, err)

		require.Error(t, rgw.Close())
		require.Error(t, w.Close())
		mem.AssertSize(t, 0)
	})

	t.Run("serial row mismatch", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		props := parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithBloomFilterEnabledFor("a", true),
			parquet.WithBloomFilterNDVFor("a", 100),
			parquet.WithBloomFilterEnabledFor("b", true),
			parquet.WithAdaptiveBloomFilterEnabledFor("b", true),
			parquet.WithMaxBloomFilterBytes(1024),
		)

		var buf bytes.Buffer
		w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))
		rgw := w.AppendRowGroup()

		c0, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = c0.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
		require.NoError(t, err)

		c1, err := rgw.NextColumn()
		require.NoError(t, err)
		_, err = c1.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1}, nil, nil)
		require.NoError(t, err)

		require.Error(t, rgw.Close())
		require.Error(t, w.Close())
		mem.AssertSize(t, 0)
	})

	t.Run("partial buffered row group init error", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		props := parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithBloomFilterEnabledFor("a", true),
			parquet.WithBloomFilterNDVFor("a", 100),
			parquet.WithCompressionFor("b", compress.Codecs.Lzo),
		)

		var buf bytes.Buffer
		w := file.NewParquetWriter(&buf, sc, file.WithWriterProps(props))
		_, err := w.AppendBufferedRowGroupChecked()
		require.Error(t, err)
		require.Error(t, w.Close())
		mem.AssertSize(t, 0)
	})
}

type failAfterNWriter struct {
	buf       bytes.Buffer
	limit     int
	failAfter bool
	err       error
}

func (f *failAfterNWriter) Write(p []byte) (int, error) {
	if f.failAfter && f.buf.Len()+len(p) > f.limit {
		return 0, f.err
	}
	return f.buf.Write(p)
}

func TestWriterSinkErrorReleasesBloomFilters(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	sc := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.Must(schema.NewPrimitiveNode("a", parquet.Repetitions.Required, parquet.Types.Int64, -1, -1)),
	}, -1))

	props := parquet.NewWriterProperties(
		parquet.WithAllocator(mem),
		parquet.WithBloomFilterEnabledFor("a", true),
		parquet.WithBloomFilterNDVFor("a", 100),
	)

	sink := &failAfterNWriter{err: errors.New("injected sink write error")}
	w := file.NewParquetWriter(sink, sc, file.WithWriterProps(props))
	rgw := w.AppendRowGroup()
	cw, err := rgw.NextColumn()
	require.NoError(t, err)
	_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rgw.Close())

	// Fail when writing the bloom filter / footer.
	sink.limit = sink.buf.Len()
	sink.failAfter = true

	require.ErrorIs(t, w.Close(), sink.err)
	mem.AssertSize(t, 0)
}

func TestReaderCloseReleasesVisitBloomFilterBuffers(t *testing.T) {
	data := writeBloomFilterTestFile(t,
		parquet.WithBloomFilterEnabledFor("a", true),
		parquet.WithBloomFilterNDVFor("a", 100),
		parquet.WithBloomFilterEnabledFor("b", true),
		parquet.WithBloomFilterNDVFor("b", 100),
	)

	t.Run("single-threaded and idempotent close", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr, err := file.NewParquetReader(bytes.NewReader(data),
			file.WithReadProps(parquet.NewReaderProperties(mem)))
		require.NoError(t, err)

		bfr, err := rdr.GetBloomFilterReader().RowGroup(0)
		require.NoError(t, err)
		require.NoError(t, bfr.VisitColumnBloomFilter(0, func(bf metadata.BloomFilter) error {
			require.NotNil(t, bf)
			assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), int64(20))))
			return nil
		}))
		require.NoError(t, rdr.Close())
		require.NoError(t, rdr.Close())
		mem.AssertSize(t, 0)
	})

	t.Run("concurrent visitors", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr, err := file.NewParquetReader(bytes.NewReader(data),
			file.WithReadProps(parquet.NewReaderProperties(mem)))
		require.NoError(t, err)

		var wg sync.WaitGroup
		const workers = 8
		const iters = 16
		for g := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				bfr, err := rdr.GetBloomFilterReader().RowGroup(0)
				assert.NoError(t, err)
				for i := range iters {
					col := (id + i) % 2
					want := int64(20)
					if col == 1 {
						want = 200
					}
					err := bfr.VisitColumnBloomFilter(col, func(bf metadata.BloomFilter) error {
						assert.NotNil(t, bf)
						assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), want)))
						return nil
					})
					assert.NoError(t, err)
				}
			}(g)
		}
		wg.Wait()

		require.NoError(t, rdr.Close())
		mem.AssertSize(t, 0)
	})

	t.Run("close while visitor is in flight", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr, err := file.NewParquetReader(bytes.NewReader(data),
			file.WithReadProps(parquet.NewReaderProperties(mem)))
		require.NoError(t, err)

		bfr, err := rdr.GetBloomFilterReader().RowGroup(0)
		require.NoError(t, err)

		entered := make(chan struct{})
		release := make(chan struct{})
		done := make(chan error, 1)

		go func() {
			done <- bfr.VisitColumnBloomFilter(0, func(bf metadata.BloomFilter) error {
				close(entered)
				<-release
				assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), int64(20))))
				return nil
			})
		}()

		<-entered
		require.NoError(t, rdr.Close())
		close(release)
		require.NoError(t, <-done)

		mem.AssertSize(t, 0)
	})

	t.Run("close while GetColumnBloomFilter result is live", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr, err := file.NewParquetReader(bytes.NewReader(data),
			file.WithReadProps(parquet.NewReaderProperties(mem)))
		require.NoError(t, err)

		func() {
			bfr, err := rdr.GetBloomFilterReader().RowGroup(0)
			require.NoError(t, err)
			bf, err := bfr.GetColumnBloomFilter(0)
			require.NoError(t, err)
			require.NotNil(t, bf)

			require.NoError(t, rdr.Close())
			assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), int64(20))))
		}()

		require.Eventually(t, func() bool {
			runtime.GC()
			return mem.CurrentAlloc() == 0
		}, 5*time.Second, 10*time.Millisecond)
		mem.AssertSize(t, 0)
	})
}

func TestEncryptedBloomFilterVisitAndClose(t *testing.T) {
	const footerKey = "0123456789012345"

	encProps := parquet.NewFileEncryptionProperties(footerKey,
		parquet.WithFooterKeyID("kf"))

	decProps := parquet.NewFileDecryptionProperties(
		parquet.WithFooterKey(footerKey))

	writeMem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	data := writeBloomFilterTestFile(t,
		parquet.WithAllocator(writeMem),
		parquet.WithEncryptionProperties(encProps),
		parquet.WithBloomFilterEnabledFor("a", true),
		parquet.WithBloomFilterNDVFor("a", 100),
	)
	writeMem.AssertSize(t, 0)

	readMem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	readProps := parquet.NewReaderProperties(readMem)
	readProps.FileDecryptProps = decProps

	rdr, err := file.NewParquetReader(bytes.NewReader(data), file.WithReadProps(readProps))
	require.NoError(t, err)

	bfr, err := rdr.GetBloomFilterReader().RowGroup(0)
	require.NoError(t, err)
	require.NoError(t, bfr.VisitColumnBloomFilter(0, func(bf metadata.BloomFilter) error {
		require.NotNil(t, bf)
		assert.True(t, bf.CheckHash(metadata.GetHash(bf.Hasher(), int64(20))))
		return nil
	}))
	require.NoError(t, rdr.Close())
	readMem.AssertSize(t, 0)
}
