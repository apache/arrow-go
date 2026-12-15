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

package metadata_test

import (
	"fmt"
	"sync"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encryption"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func finishTestColumnChunk(tb testing.TB, rgBldr *metadata.RowGroupMetaDataBuilder, stats metadata.TypedStatistics, colIdx int, numValues int64) {
	tb.Helper()
	colBldr := rgBldr.NextColumnChunk()
	enc, err := stats.Encode()
	require.NoError(tb, err)
	colBldr.SetStats(enc)
	require.NoError(tb, colBldr.Finish(metadata.ChunkMetaInfo{
		NumValues:        numValues,
		DataPageOffset:   int64(4 + colIdx*64),
		CompressedSize:   64,
		UncompressedSize: 128,
	}, false, false, metadata.EncodingStats{
		DataEncodingStats: map[parquet.Encoding]int32{parquet.Encodings.Plain: 1},
	}))
}

func buildTestFileMetaData(tb testing.TB, numRowGroups, numCols int, opts ...parquet.WriterProperty) *metadata.FileMetaData {
	tb.Helper()
	fields := make(schema.FieldList, numCols)
	for i := range numCols {
		fields[i] = schema.NewInt64Node(fmt.Sprintf("c%d", i), parquet.Repetitions.Required, -1)
	}
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Repeated, fields, -1)
	require.NoError(tb, err)
	sc := schema.NewSchema(root)
	bldr := metadata.NewFileMetadataBuilder(sc, parquet.NewWriterProperties(opts...), nil)

	for rgIdx := range numRowGroups {
		rgBldr := bldr.AppendRowGroup()
		rgBldr.SetNumRows(100)
		for colIdx := range numCols {
			stats := metadata.NewInt64Statistics(sc.Column(colIdx), memory.DefaultAllocator)
			stats.Update([]int64{int64(rgIdx*100 + colIdx), int64(rgIdx*100 + colIdx + 50)}, 0)
			finishTestColumnChunk(tb, rgBldr, stats, colIdx, 100)
		}
		require.NoError(tb, rgBldr.Finish(int64(numCols*128), int16(rgIdx)))
	}

	fm, err := bldr.Finish()
	require.NoError(tb, err)
	return fm
}

func buildMultiTypeFileMetaData(t *testing.T) *metadata.FileMetaData {
	t.Helper()
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Repeated, schema.FieldList{
		schema.NewInt64Node("i64", parquet.Repetitions.Required, -1),
		schema.NewBooleanNode("b", parquet.Repetitions.Required, -1),
		schema.NewFloat64Node("f64", parquet.Repetitions.Required, -1),
		schema.NewByteArrayNode("ba", parquet.Repetitions.Required, -1),
		schema.NewFixedLenByteArrayNode("flba", parquet.Repetitions.Required, 4, -1),
	}, -1)
	require.NoError(t, err)
	sc := schema.NewSchema(root)
	bldr := metadata.NewFileMetadataBuilder(sc, parquet.NewWriterProperties(), nil)
	rgBldr := bldr.AppendRowGroup()
	rgBldr.SetNumRows(2)

	s0 := metadata.NewInt64Statistics(sc.Column(0), memory.DefaultAllocator)
	s0.Update([]int64{10, 42}, 0)
	finishTestColumnChunk(t, rgBldr, s0, 0, 2)

	s1 := metadata.NewBooleanStatistics(sc.Column(1), memory.DefaultAllocator)
	s1.Update([]bool{false, true}, 0)
	finishTestColumnChunk(t, rgBldr, s1, 1, 2)

	s2 := metadata.NewFloat64Statistics(sc.Column(2), memory.DefaultAllocator)
	s2.Update([]float64{1.5, 9.5}, 0)
	finishTestColumnChunk(t, rgBldr, s2, 2, 2)

	s3 := metadata.NewByteArrayStatistics(sc.Column(3), memory.DefaultAllocator)
	s3.Update([]parquet.ByteArray{parquet.ByteArray("alpha"), parquet.ByteArray("omega")}, 0)
	finishTestColumnChunk(t, rgBldr, s3, 3, 2)

	s4 := metadata.NewFixedLenByteArrayStatistics(sc.Column(4), memory.DefaultAllocator)
	s4.Update([]parquet.FixedLenByteArray{parquet.FixedLenByteArray("aaaa"), parquet.FixedLenByteArray("zzzz")}, 0)
	finishTestColumnChunk(t, rgBldr, s4, 4, 2)

	require.NoError(t, rgBldr.Finish(5*128, 0))
	fm, err := bldr.Finish()
	require.NoError(t, err)
	return fm
}

func TestRowGroupCacheConcurrentAccess(t *testing.T) {
	fm := buildMultiTypeFileMetaData(t)
	createdBy := "parquet-go version 18.0.0"
	manualFM := &metadata.FileMetaData{
		FileMetaData: &format.FileMetaData{CreatedBy: &createdBy},
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				assert.NotNil(t, manualFM.WriterVersion())
				rg := fm.RowGroup(0)
				for c := range rg.NumColumns() {
					cc, err := rg.ColumnChunk(c)
					assert.NoError(t, err)
					ok, err := cc.StatsSet()
					assert.NoError(t, err)
					assert.True(t, ok)
					stats, err := cc.Statistics()
					assert.NoError(t, err)
					if !assert.NotNil(t, stats) {
						return
					}

					enc, err := stats.Encode()
					assert.NoError(t, err)
					assert.Equal(t, stats.EncodeMin(), enc.Min)
					assert.Equal(t, stats.EncodeMax(), enc.Max)

					switch s := stats.(type) {
					case *metadata.Int64Statistics:
						assert.Equal(t, int64(10), s.Min())
						assert.Equal(t, int64(42), s.Max())
					case *metadata.BooleanStatistics:
						assert.False(t, s.Min())
						assert.True(t, s.Max())
					case *metadata.Float64Statistics:
						assert.Equal(t, 1.5, s.Min())
						assert.Equal(t, 9.5, s.Max())
					case *metadata.ByteArrayStatistics:
						assert.Equal(t, parquet.ByteArray("alpha"), s.Min())
						assert.Equal(t, parquet.ByteArray("omega"), s.Max())
					case *metadata.FixedLenByteArrayStatistics:
						assert.Equal(t, parquet.FixedLenByteArray("aaaa"), s.Min())
						assert.Equal(t, parquet.FixedLenByteArray("zzzz"), s.Max())
					}
					assert.NotEmpty(t, cc.Encodings())
					assert.Len(t, cc.EncodingStats(), 1)
				}
			}
		}()
	}
	wg.Wait()
}

func TestRowGroupCacheInvalidationAndSafety(t *testing.T) {
	fm := buildTestFileMetaData(t, 1, 2)
	rg0 := fm.RowGroup(0)
	assert.Same(t, rg0, fm.RowGroup(0))
	assert.NotNil(t, rg0.SortingColumns())
	assert.Empty(t, rg0.SortingColumns())

	cc0, err := rg0.ColumnChunk(0)
	require.NoError(t, err)
	cc0Again, err := rg0.ColumnChunk(0)
	require.NoError(t, err)
	assert.Same(t, cc0, cc0Again)
	assert.Equal(t, []metadata.PageEncodingStats{
		{Encoding: parquet.Encodings.Plain, PageType: format.PageType_DATA_PAGE},
	}, cc0.EncodingStats())

	sortFM := buildTestFileMetaData(t, 1, 2, parquet.WithSortingColumns([]parquet.SortingColumn{{ColumnIdx: 0}}))
	assert.Equal(t, []parquet.SortingColumn{{ColumnIdx: 0}}, sortFM.RowGroup(0).SortingColumns())

	// AppendRowGroups grows the cache and preserves existing entries.
	other := buildTestFileMetaData(t, 1, 2)
	require.NoError(t, fm.AppendRowGroups(other))
	assert.Same(t, rg0, fm.RowGroup(0))
	rg1 := fm.RowGroup(1)
	assert.Same(t, rg1, fm.RowGroup(1))

	// Subset constructs a distinct FileMetaData with its own cache.
	sub, err := fm.Subset([]int{1})
	require.NoError(t, err)
	assert.NotSame(t, rg1, sub.RowGroup(0))
	assert.Same(t, sub.RowGroup(0), sub.RowGroup(0))

	// SetFilePath mutates the underlying thrift ColumnChunk; cached proxy reflects it.
	fm.SetFilePath("part-0.parquet")
	assert.Equal(t, "part-0.parquet", cc0.FilePath())

	// Encrypted metadata (FileDecryptor != nil) bypasses caching.
	decProps := parquet.NewFileDecryptionProperties(parquet.WithFooterKey("0123456789012345"))
	fm.FileDecryptor = encryption.NewFileDecryptor(decProps, "aad", parquet.AesGcm, "", memory.DefaultAllocator)
	rg0Dec1 := fm.RowGroup(0)
	rg0Dec2 := fm.RowGroup(0)
	assert.NotSame(t, rg0, rg0Dec1)
	assert.NotSame(t, rg0Dec1, rg0Dec2)
	ccDec1, err := rg0Dec1.ColumnChunk(0)
	require.NoError(t, err)
	ccDec2, err := rg0Dec1.ColumnChunk(0)
	require.NoError(t, err)
	assert.NotSame(t, ccDec1, ccDec2)

	// Clearing FileDecryptor resumes using the cached unencrypted proxy.
	fm.FileDecryptor = nil
	assert.Same(t, rg0, fm.RowGroup(0))
}

func TestRowGroupCachePointerIdentityValidation(t *testing.T) {
	fm := buildTestFileMetaData(t, 2, 2)
	rg0 := fm.RowGroup(0)
	rg1 := fm.RowGroup(1)
	assert.Equal(t, int16(0), rg0.Ordinal())
	assert.Equal(t, int16(1), rg1.Ordinal())

	// Replacing a RowGroup slice element invalidates the cached proxy for that slot.
	fm.RowGroups[0] = fm.RowGroups[1]
	rg0Replaced := fm.RowGroup(0)
	assert.NotSame(t, rg0, rg0Replaced)
	assert.Equal(t, int16(1), rg0Replaced.Ordinal())
	assert.Same(t, rg0Replaced, fm.RowGroup(0))

	// Truncating and appending RowGroups invalidates stale entries without shrinking the cache.
	fm.RowGroups = fm.RowGroups[:0]
	other := buildTestFileMetaData(t, 1, 2)
	ord := int16(7)
	other.RowGroups[0].Ordinal = &ord
	require.NoError(t, fm.AppendRowGroups(other))

	rg0Appended := fm.RowGroup(0)
	assert.NotSame(t, rg0Replaced, rg0Appended)
	assert.Equal(t, int16(7), rg0Appended.Ordinal())
	assert.Same(t, rg0Appended, fm.RowGroup(0))

	// Replacing a ColumnChunk slice element invalidates the cached proxy for that slot.
	fm2 := buildTestFileMetaData(t, 1, 2)
	rg := fm2.RowGroup(0)
	cc0, err := rg.ColumnChunk(0)
	require.NoError(t, err)
	cc1, err := rg.ColumnChunk(1)
	require.NoError(t, err)
	assert.Equal(t, parquet.ColumnPath{"c0"}, cc0.PathInSchema())
	assert.Equal(t, parquet.ColumnPath{"c1"}, cc1.PathInSchema())

	fm2.RowGroups[0].Columns[0] = fm2.RowGroups[0].Columns[1]
	cc0Replaced, err := rg.ColumnChunk(0)
	require.NoError(t, err)
	assert.NotSame(t, cc0, cc0Replaced)
	assert.Equal(t, parquet.ColumnPath{"c1"}, cc0Replaced.PathInSchema())

	cc0ReplacedAgain, err := rg.ColumnChunk(0)
	require.NoError(t, err)
	assert.Same(t, cc0Replaced, cc0ReplacedAgain)

	assert.Less(t, unsafe.Sizeof(metadata.ColumnChunkMetaData{}), unsafe.Sizeof(format.ColumnMetaData{}))
}

func BenchmarkRowGroupColumnChunkMetaData(b *testing.B) {
	fm := buildTestFileMetaData(b, 1, 16)

	b.Run("ColumnChunk", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rg := fm.RowGroup(0)
			for j := range 16 {
				if _, err := rg.ColumnChunk(j); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("StatsSet", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rg := fm.RowGroup(0)
			for j := range 16 {
				cc, err := rg.ColumnChunk(j)
				if err != nil {
					b.Fatal(err)
				}
				ok, err := cc.StatsSet()
				if err != nil || !ok {
					b.Fatalf("StatsSet: ok=%v err=%v", ok, err)
				}
			}
		}
	})

	b.Run("Statistics", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			rg := fm.RowGroup(0)
			for j := range 16 {
				cc, err := rg.ColumnChunk(j)
				if err != nil {
					b.Fatal(err)
				}
				if _, err := cc.Statistics(); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
