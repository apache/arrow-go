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
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBlockSplitBloomFilterReleaseDisarmsFinalizer(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())

	pool := &sync.Pool{
		New: func() any {
			buf := memory.NewResizableBuffer(mem)
			runtime.SetFinalizer(buf, func(obj *memory.Buffer) {
				obj.Release()
			})
			return buf
		},
	}

	func() {
		buf := pool.Get().(*memory.Buffer)
		buf.ResizeNoShrink(1024)
		bf := &blockSplitBloomFilter{
			data:     buf,
			bitset32: arrow.Uint32Traits.CastFromBytes(buf.Bytes()),
		}
		addCleanup(bf, pool)
		bf.Release()
		bf.Release()
	}()

	runtime.GC()
	require.Eventually(t, func() bool {
		runtime.GC()
		return mem.CurrentAlloc() == 0
	}, 5*time.Second, 10*time.Millisecond)
	mem.AssertSize(t, 0)
}

func TestFileBloomFilterBuilderRelease(t *testing.T) {
	var nilBuilder *FileBloomFilterBuilder
	nilBuilder.Release()

	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("c1", parquet.Repetitions.Optional, -1),
		schema.NewByteArrayNode("c2", parquet.Repetitions.Optional, -1),
	}, -1)))

	metaBldr := NewFileMetadataBuilder(sc, parquet.NewWriterProperties(), nil)
	rgMeta := metaBldr.AppendRowGroup()

	bldr := &FileBloomFilterBuilder{Schema: sc}
	bldr.AppendRowGroup(rgMeta, map[string]BloomFilterBuilder{
		"c1": NewBloomFilter(64, 1024, mem),
		"c2": NewAdaptiveBlockSplitBloomFilter(1024, 4, 0.01, sc.Column(1), mem),
	})

	bldr.Release()
	bldr.Release()
}

func TestStandaloneBloomFilterReaderModes(t *testing.T) {
	sc := schema.NewSchema(schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewByteArrayNode("c1", parquet.Repetitions.Optional, -1),
	}, -1)))

	writeMem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	metaBldr := NewFileMetadataBuilder(sc, parquet.NewWriterProperties(), nil)
	rgMeta := metaBldr.AppendRowGroup()
	rgMeta.NextColumnChunk()
	require.NoError(t, rgMeta.Finish(0, 0))

	bf := NewBloomFilter(64, 1024, writeMem)
	targetHash := GetHash(bf.Hasher(), parquet.ByteArray("standalone"))
	bf.InsertHash(targetHash)

	bldr := &FileBloomFilterBuilder{Schema: sc}
	bldr.AppendRowGroup(rgMeta, map[string]BloomFilterBuilder{"c1": bf})

	var buf bytes.Buffer
	wr := &utils.TellWrapper{Writer: &buf}
	_, err := wr.Write([]byte("PAR1"))
	require.NoError(t, err)
	require.NoError(t, bldr.WriteTo(wr))
	bldr.Release()
	writeMem.AssertSize(t, 0)

	fileMeta, err := metaBldr.Finish()
	require.NoError(t, err)
	fileMeta.SetSourceFileSize(int64(buf.Len()))

	t.Run("NewBloomFilterReader", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr := NewBloomFilterReader(bytes.NewReader(buf.Bytes()), fileMeta, parquet.NewReaderProperties(mem), nil)
		rg, err := rdr.RowGroup(0)
		require.NoError(t, err)
		require.NoError(t, rg.VisitColumnBloomFilter(0, func(f BloomFilter) error {
			require.NotNil(t, f)
			require.True(t, f.CheckHash(targetHash))
			return nil
		}))
		require.NoError(t, rdr.Close())
		require.NoError(t, rdr.Close())
		mem.AssertSize(t, 0)
	})

	t.Run("struct literal with nil BufferPool", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr := &BloomFilterReader{
			Input:        bytes.NewReader(buf.Bytes()),
			FileMetadata: fileMeta,
			Props:        parquet.NewReaderProperties(mem),
		}
		rg, err := rdr.RowGroup(0)
		require.NoError(t, err)
		require.NoError(t, rg.VisitColumnBloomFilter(0, func(f BloomFilter) error {
			require.NotNil(t, f)
			require.True(t, f.CheckHash(targetHash))
			return nil
		}))
		require.NoError(t, rdr.Close())
		mem.AssertSize(t, 0)
	})

	t.Run("struct literal closed before RowGroup", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr := &BloomFilterReader{
			Input:        bytes.NewReader(buf.Bytes()),
			FileMetadata: fileMeta,
			Props:        parquet.NewReaderProperties(mem),
		}
		require.NoError(t, rdr.Close())
		rg, err := rdr.RowGroup(0)
		require.NoError(t, err)
		require.NoError(t, rg.VisitColumnBloomFilter(0, func(f BloomFilter) error {
			require.NotNil(t, f)
			require.True(t, f.CheckHash(targetHash))
			return nil
		}))
		mem.AssertSize(t, 0)
	})

	t.Run("nil receiver Close", func(t *testing.T) {
		var nilReader *BloomFilterReader
		require.NoError(t, nilReader.Close())
	})

	t.Run("unclosed reader GC cleanup fallback", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		func() {
			rdr := NewBloomFilterReader(bytes.NewReader(buf.Bytes()), fileMeta, parquet.NewReaderProperties(mem), nil)
			rg, err := rdr.RowGroup(0)
			require.NoError(t, err)
			require.NoError(t, rg.VisitColumnBloomFilter(0, func(f BloomFilter) error {
				require.NotNil(t, f)
				require.True(t, f.CheckHash(targetHash))
				return nil
			}))
			require.Greater(t, mem.CurrentAlloc(), 0)
		}()

		require.Eventually(t, func() bool {
			runtime.GC()
			return mem.CurrentAlloc() == 0
		}, 5*time.Second, 10*time.Millisecond)
		mem.AssertSize(t, 0)
	})

	t.Run("concurrent RowGroup and Visit racing with Close", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
		rdr := NewBloomFilterReader(bytes.NewReader(buf.Bytes()), fileMeta, parquet.NewReaderProperties(mem), nil)

		var wg sync.WaitGroup
		start := make(chan struct{})
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for range 16 {
					rg, err := rdr.RowGroup(0)
					if !assert.NoError(t, err) {
						return
					}
					err = rg.VisitColumnBloomFilter(0, func(f BloomFilter) error {
						assert.NotNil(t, f)
						assert.True(t, f.CheckHash(targetHash))
						return nil
					})
					assert.NoError(t, err)
				}
			}()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 4 {
				assert.NoError(t, rdr.Close())
			}
		}()

		close(start)
		wg.Wait()
		require.NoError(t, rdr.Close())
		mem.AssertSize(t, 0)
	})
}
