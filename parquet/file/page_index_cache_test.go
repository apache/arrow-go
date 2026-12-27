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
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

type countingPageIndexSource struct {
	*bytes.Reader
	totalReads, rangeReads atomic.Int64
	watchStart, watchEnd   int64
}

func (s *countingPageIndexSource) ReadAt(p []byte, off int64) (int, error) {
	s.totalReads.Add(1)
	if s.watchEnd > s.watchStart && off < s.watchEnd && off+int64(len(p)) > s.watchStart {
		s.rangeReads.Add(1)
	}
	return s.Reader.ReadAt(p, off)
}

func buildPageIndexTestParquet(tb testing.TB, numRowGroups, rowsPerRG int, opts ...parquet.WriterProperty) []byte {
	tb.Helper()
	root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("c0", parquet.Repetitions.Required, -1),
		schema.NewInt32Node("c1", parquet.Repetitions.Required, -1),
	}, -1))
	baseOpts := append([]parquet.WriterProperty{
		parquet.WithDictionaryDefault(false),
		parquet.WithDataPageSize(64),
		parquet.WithPageIndexEnabled(true),
	}, opts...)

	var buf bytes.Buffer
	pw := file.NewParquetWriter(&buf, root, file.WithWriterProps(parquet.NewWriterProperties(baseOpts...)))
	c0, c1 := make([]int64, rowsPerRG), make([]int32, rowsPerRG)
	for rg := range numRowGroups {
		rgw, err := pw.AppendRowGroupChecked()
		require.NoError(tb, err)
		for i := range rowsPerRG {
			c0[i] = int64(rg*rowsPerRG + i)
			c1[i] = int32(c0[i] * 10)
		}
		cw0, err := rgw.NextColumn()
		require.NoError(tb, err)
		_, err = cw0.(*file.Int64ColumnChunkWriter).WriteBatch(c0, nil, nil)
		require.NoError(tb, err)
		require.NoError(tb, cw0.Close())

		cw1, err := rgw.NextColumn()
		require.NoError(tb, err)
		_, err = cw1.(*file.Int32ColumnChunkWriter).WriteBatch(c1, nil, nil)
		require.NoError(tb, err)
		require.NoError(tb, cw1.Close())
		require.NoError(tb, rgw.Close())
	}
	require.NoError(tb, pw.Close())
	return buf.Bytes()
}

func readMetaAndOffsetRange(tb testing.TB, raw []byte, opts ...file.ReadOption) (*metadata.FileMetaData, int64, int64) {
	tb.Helper()
	probe, err := file.NewParquetReader(bytes.NewReader(raw), opts...)
	require.NoError(tb, err)
	meta := probe.MetaData()
	require.NoError(tb, probe.Close())

	rgMeta := meta.RowGroup(0)
	var start, end int64 = -1, 0
	for c := range rgMeta.NumColumns() {
		if loc, ok := rgMeta.OffsetIndexLocation(c); ok {
			if start == -1 || loc.Offset < start {
				start = loc.Offset
			}
			end = max(end, loc.Offset+int64(loc.Length))
		}
	}
	require.Greater(tb, end, start)
	return meta, start, end
}

func seekAndReadInt64(rdr *file.Reader, rg, col int, rowIdx int64) (int64, error) {
	colRdr, err := rdr.RowGroup(rg).Column(col)
	if err != nil {
		return 0, err
	}
	defer colRdr.Close()
	if err := colRdr.SeekToRow(rowIdx); err != nil {
		return 0, err
	}
	var out [1]int64
	if _, n, err := colRdr.(*file.Int64ColumnChunkReader).ReadBatch(1, out[:], nil, nil); err != nil {
		return 0, err
	} else if n != 1 {
		return 0, fmt.Errorf("expected 1 value, read %d", n)
	}
	return out[0], nil
}

func mustSeekAndRead(tb testing.TB, rdr *file.Reader, rg, col int, rowIdx int64) int64 {
	tb.Helper()
	v, err := seekAndReadInt64(rdr, rg, col, rowIdx)
	require.NoError(tb, err)
	return v
}

func TestPageIndexCacheSameReaderAndReopen(t *testing.T) {
	raw := buildPageIndexTestParquet(t, 2, 256)
	meta, oiStart, oiEnd := readMetaAndOffsetRange(t, raw)
	newSource := func() *countingPageIndexSource {
		return &countingPageIndexSource{Reader: bytes.NewReader(raw), watchStart: oiStart, watchEnd: oiEnd}
	}

	t.Run("same reader caches across RowGroup and SeekToRow without PageIndexCache", func(t *testing.T) {
		src := newSource()
		rdr, err := file.NewParquetReader(src, file.WithMetadata(meta), file.WithPageIndexCache(nil))
		require.NoError(t, err)
		defer rdr.Close()

		assert.Equal(t, int64(100), mustSeekAndRead(t, rdr, 0, 0, 100))
		assert.Equal(t, int64(1), src.rangeReads.Load())

		assert.Equal(t, int64(200), mustSeekAndRead(t, rdr, 0, 0, 200))
		assert.Equal(t, int64(1), src.rangeReads.Load())
	})

	t.Run("reopened readers share PageIndexCache with and without WithMetadata", func(t *testing.T) {
		var cache metadata.PageIndexCache // zero value is usable
		openAndCheck := func(opts []file.ReadOption, rowIdx int64, wantReads int64) metadata.ColumnIndex {
			src := newSource()
			rdr, err := file.NewParquetReader(src, opts...)
			require.NoError(t, err)
			defer func() { require.NoError(t, rdr.Close()) }()

			assert.Equal(t, rowIdx, mustSeekAndRead(t, rdr, 0, 0, rowIdx))
			rg, err := rdr.GetPageIndexReader().RowGroup(0)
			require.NoError(t, err)
			ci, err := rg.GetColumnIndex(0)
			require.NoError(t, err)
			require.NotNil(t, ci)
			assert.Equal(t, wantReads, src.rangeReads.Load())
			return ci
		}

		ci1 := openAndCheck([]file.ReadOption{file.WithMetadata(meta), file.WithPageIndexCache(&cache)}, 150, 1)
		assert.Same(t, ci1, openAndCheck([]file.ReadOption{file.WithMetadata(meta), file.WithPageIndexCache(&cache)}, 210, 0))
		assert.Same(t, ci1, openAndCheck([]file.ReadOption{file.WithPageIndexCache(&cache)}, 75, 0))
	})
}

func exercisePageIndexReader(rdr *file.Reader, rg, col int, rowIdx int64) error {
	rgIdx, err := rdr.GetPageIndexReader().RowGroup(rg)
	if err != nil || rgIdx == nil {
		return fmt.Errorf("row group %d reader=%v err=%w", rg, rgIdx, err)
	}
	if oi, err := rgIdx.GetOffsetIndex(col); err != nil || oi == nil {
		return fmt.Errorf("rg %d col %d offset index=%v err=%w", rg, col, oi, err)
	}
	if ci, err := rgIdx.GetColumnIndex(col); err != nil || ci == nil {
		return fmt.Errorf("rg %d col %d column index=%v err=%w", rg, col, ci, err)
	}
	got, err := seekAndReadInt64(rdr, rg, 0, rowIdx)
	if err != nil {
		return err
	}
	if want := int64(rg*256) + rowIdx; got != want {
		return fmt.Errorf("rg %d row %d: got %d, want %d", rg, rowIdx, got, want)
	}
	return nil
}

func TestPageIndexCacheConcurrent(t *testing.T) {
	raw := buildPageIndexTestParquet(t, 2, 256)
	meta, _, _ := readMetaAndOffsetRange(t, raw)

	t.Run("shared single Reader with concurrent WillNeed and WillNotNeed", func(t *testing.T) {
		rdr, err := file.NewParquetReader(bytes.NewReader(raw), file.WithMetadata(meta))
		require.NoError(t, err)
		defer rdr.Close()

		var eg errgroup.Group
		for id := range 8 {
			eg.Go(func() error {
				pir := rdr.GetPageIndexReader()
				for iter := range 20 {
					rg := (id + iter) % 2
					if id%4 == 0 {
						if iter%2 == 0 {
							if err := pir.WillNeed([]int32{int32(rg)}, nil, metadata.PageIndexSelection{ColumnIndex: true, OffsetIndex: true}); err != nil {
								return err
							}
						} else {
							pir.WillNotNeed([]int32{int32(rg)})
						}
					}
					if err := exercisePageIndexReader(rdr, rg, iter%2, int64((id*17+iter*7)%256)); err != nil {
						return err
					}
				}
				return nil
			})
		}
		require.NoError(t, eg.Wait())
	})

	t.Run("multiple Readers sharing PageIndexCache", func(t *testing.T) {
		cache := metadata.NewPageIndexCache()
		var eg errgroup.Group
		for id := range 8 {
			eg.Go(func() error {
				for iter := range 15 {
					rdr, err := file.NewParquetReader(bytes.NewReader(raw), file.WithMetadata(meta), file.WithPageIndexCache(cache))
					if err != nil {
						return err
					}
					err = exercisePageIndexReader(rdr, (id+iter)%2, iter%2, int64((id*13+iter*11)%256))
					if closeErr := rdr.Close(); err == nil {
						err = closeErr
					}
					if err != nil {
						return err
					}
				}
				return nil
			})
		}
		require.NoError(t, eg.Wait())
	})
}

func TestPageIndexCacheEncryptedBypassesCache(t *testing.T) {
	const (
		footerKey = "0123456789012345"
		colKey    = "1234567890123456"
	)

	checkBypass := func(t *testing.T, raw []byte, readProps *parquet.ReaderProperties) {
		t.Helper()
		var opts []file.ReadOption
		if readProps != nil {
			opts = append(opts, file.WithReadProps(readProps))
		}
		_, oiStart, oiEnd := readMetaAndOffsetRange(t, raw, opts...)
		cache := metadata.NewPageIndexCache()

		open := func() (*countingPageIndexSource, *file.Reader) {
			src := &countingPageIndexSource{Reader: bytes.NewReader(raw), watchStart: oiStart, watchEnd: oiEnd}
			rdr, err := file.NewParquetReader(src, append(opts, file.WithPageIndexCache(cache))...)
			require.NoError(t, err)
			return src, rdr
		}
		readOffsetIndex := func(rdr *file.Reader) (*metadata.RowGroupPageIndexReader, metadata.OffsetIndex) {
			rg, err := rdr.GetPageIndexReader().RowGroup(0)
			require.NoError(t, err)
			oi, err := rg.GetOffsetIndex(0)
			require.NoError(t, err)
			require.NotNil(t, oi)
			return rg, oi
		}

		src1, rdr1 := open()
		rg1A, oi1A := readOffsetIndex(rdr1)
		assert.Equal(t, int64(1), src1.rangeReads.Load())
		readsAfterOI := src1.totalReads.Load()

		// Repeated calls on the same encrypted RowGroupPageIndexReader memoize locally without re-reading or re-decoding.
		oi1AAgain, err := rg1A.GetOffsetIndex(0)
		require.NoError(t, err)
		assert.Same(t, oi1A, oi1AAgain)
		assert.Equal(t, readsAfterOI, src1.totalReads.Load())

		ci1A, err := rg1A.GetColumnIndex(0)
		require.NoError(t, err)
		require.NotNil(t, ci1A)
		readsAfterCI := src1.totalReads.Load()
		ci1AAgain, err := rg1A.GetColumnIndex(0)
		require.NoError(t, err)
		assert.Same(t, ci1A, ci1AAgain)
		assert.Equal(t, readsAfterCI, src1.totalReads.Load())

		// A new RowGroup(0) on the same reader still bypasses PageIndexCache.
		rg1B, oi1B := readOffsetIndex(rdr1)
		assert.NotSame(t, rg1A, rg1B)
		assert.NotSame(t, oi1A, oi1B)
		assert.Equal(t, int64(2), src1.rangeReads.Load())
		require.NoError(t, rdr1.Close())

		src2, rdr2 := open()
		_, oi2 := readOffsetIndex(rdr2)
		assert.NotSame(t, oi1A, oi2)
		assert.Equal(t, int64(1), src2.rangeReads.Load())
		require.NoError(t, rdr2.Close())
	}

	t.Run("encrypted footer", func(t *testing.T) {
		raw := buildPageIndexTestParquet(t, 1, 256,
			parquet.WithEncryptionProperties(parquet.NewFileEncryptionProperties(footerKey)))
		readProps := parquet.NewReaderProperties(memory.DefaultAllocator)
		readProps.FileDecryptProps = parquet.NewFileDecryptionProperties(parquet.WithFooterKey(footerKey))
		checkBypass(t, raw, readProps)
	})

	t.Run("plaintext footer", func(t *testing.T) {
		encProps := parquet.NewFileEncryptionProperties(footerKey,
			parquet.WithPlaintextFooter(),
			parquet.WithEncryptedColumns(parquet.ColumnPathToEncryptionPropsMap{
				"c1": parquet.NewColumnEncryptionProperties("c1", parquet.WithKey(colKey)),
			}),
		)
		raw := buildPageIndexTestParquet(t, 1, 256, parquet.WithEncryptionProperties(encProps))

		readProps := parquet.NewReaderProperties(memory.DefaultAllocator)
		readProps.FileDecryptProps = parquet.NewFileDecryptionProperties(
			parquet.WithFooterKey(footerKey),
			parquet.WithColumnKeys(parquet.ColumnPathToDecryptionPropsMap{
				"c1": parquet.NewColumnDecryptionProperties("c1", parquet.WithDecryptKey(colKey)),
			}),
		)
		checkBypass(t, raw, readProps)
		// Plaintext mode (no FileDecryptProps, IsSetEncryptionAlgorithm() == true) also bypasses cache.
		checkBypass(t, raw, nil)
	})
}

func TestPageIndexCacheMissingPageIndex(t *testing.T) {
	rawNoIdx := buildPageIndexTestParquet(t, 1, 64, parquet.WithPageIndexEnabled(false))
	rdr0, err := file.NewParquetReader(bytes.NewReader(rawNoIdx), file.WithPageIndexCache(metadata.NewPageIndexCache()))
	require.NoError(t, err)
	defer rdr0.Close()
	rg0, err := rdr0.GetPageIndexReader().RowGroup(0)
	require.NoError(t, err)
	assert.Nil(t, rg0)

	rawPartial := buildPageIndexTestParquet(t, 1, 64,
		parquet.WithPageIndexEnabled(true),
		parquet.WithPageIndexEnabledFor("c0", true),
		parquet.WithPageIndexEnabledFor("c1", false),
	)
	src := &countingPageIndexSource{Reader: bytes.NewReader(rawPartial)}
	rdr1, err := file.NewParquetReader(src, file.WithPageIndexCache(metadata.NewPageIndexCache()))
	require.NoError(t, err)
	defer rdr1.Close()

	readsBefore := src.totalReads.Load()
	rg1, err := rdr1.GetPageIndexReader().RowGroup(0)
	require.NoError(t, err)
	require.NotNil(t, rg1)
	oi1, err := rg1.GetOffsetIndex(1)
	require.NoError(t, err)
	assert.Nil(t, oi1)
	ci1, err := rg1.GetColumnIndex(1)
	require.NoError(t, err)
	assert.Nil(t, ci1)
	assert.Equal(t, readsBefore, src.totalReads.Load())
}

func TestPageIndexCacheOutOfRange(t *testing.T) {
	raw := buildPageIndexTestParquet(t, 1, 64)
	rdr, err := file.NewParquetReader(bytes.NewReader(raw), file.WithPageIndexCache(metadata.NewPageIndexCache()))
	require.NoError(t, err)
	defer rdr.Close()

	rg, err := rdr.GetPageIndexReader().RowGroup(0)
	require.NoError(t, err)
	for _, idx := range []int{-1, 1} {
		_, err = rdr.GetPageIndexReader().RowGroup(idx)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	}
	for _, col := range []int{-1, 2} {
		_, err = rg.GetOffsetIndex(col)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
		_, err = rg.GetColumnIndex(col)
		assert.ErrorIs(t, err, arrow.ErrInvalid)
	}
}

func BenchmarkPageIndexCache(b *testing.B) {
	raw := buildPageIndexTestParquet(b, 4, 2048)
	meta, _, _ := readMetaAndOffsetRange(b, raw)

	for _, tc := range []struct {
		name                       string
		sameReader, useCache, seek bool
	}{
		{"UncachedReopen/GetOffsetIndex", false, false, false},
		{"SameReaderCached/GetOffsetIndex", true, false, false},
		{"WithPageIndexCacheReopen/GetOffsetIndex", false, true, false},
		{"UncachedReopen/SeekToRow", false, false, true},
		{"WithPageIndexCacheReopen/SeekToRow", false, true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			opts := []file.ReadOption{file.WithMetadata(meta)}
			if tc.useCache {
				opts = append(opts, file.WithPageIndexCache(metadata.NewPageIndexCache()))
			}
			var sharedRdr *file.Reader
			if tc.sameReader {
				var err error
				sharedRdr, err = file.NewParquetReader(bytes.NewReader(raw), opts...)
				require.NoError(b, err)
				defer sharedRdr.Close()
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				rdr := sharedRdr
				if rdr == nil {
					var err error
					if rdr, err = file.NewParquetReader(bytes.NewReader(raw), opts...); err != nil {
						b.Fatal(err)
					}
				}
				if tc.seek {
					if _, err := seekAndReadInt64(rdr, i%4, 0, int64((i*37)%2048)); err != nil {
						b.Fatal(err)
					}
				} else {
					rg, err := rdr.GetPageIndexReader().RowGroup(i % 4)
					if err != nil {
						b.Fatal(err)
					}
					if _, err := rg.GetOffsetIndex(0); err != nil {
						b.Fatal(err)
					}
				}
				if sharedRdr == nil {
					_ = rdr.Close()
				}
			}
		})
	}
}
