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

package file

import (
	"bytes"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

type panicFlushColumnWriter struct {
	ColumnChunkWriter
	active   *atomic.Int64
	panicVal any
}

func (p *panicFlushColumnWriter) flushPagesForClose() error {
	p.active.Add(1)
	defer p.active.Add(-1)
	panic(p.panicVal)
}

func (p *panicFlushColumnWriter) discard() {
	if d, ok := p.ColumnChunkWriter.(interface{ discard() }); ok {
		d.discard()
	}
}

func TestRowGroupCloseParallelPanicRecovery(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	fields := schema.FieldList{
		schema.NewInt64Node("c0", parquet.Repetitions.Required, -1),
		schema.NewInt64Node("c1", parquet.Repetitions.Required, -1),
		schema.NewInt64Node("c2", parquet.Repetitions.Required, -1),
		schema.NewInt64Node("c3", parquet.Repetitions.Required, -1),
	}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Required, fields, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	fw := NewParquetWriter(&buf, root, WithWriterProps(
		parquet.NewWriterProperties(
			parquet.WithAllocator(mem),
			parquet.WithCompression(compress.Codecs.Zstd),
			parquet.WithBloomFilterEnabledFor("c0", true),
			parquet.WithBloomFilterNDVFor("c0", 100),
			parquet.WithBloomFilterEnabledFor("c2", true),
			parquet.WithAdaptiveBloomFilterEnabledFor("c2", true),
			parquet.WithMaxBloomFilterBytes(1024),
		),
	))
	rgw := fw.AppendBufferedRowGroup().(*rowGroupWriter)

	vals := []int64{1, 2, 3, 4, 5, 6, 7, 8}
	for c := range len(fields) {
		cw, err := rgw.Column(c)
		require.NoError(t, err)
		_, err = cw.(*Int64ColumnChunkWriter).WriteBatch(vals, nil, nil)
		require.NoError(t, err)
	}

	const boom = "flush panic"
	var active atomic.Int64
	rgw.columnWriters[1] = &panicFlushColumnWriter{
		ColumnChunkWriter: rgw.columnWriters[1],
		active:            &active,
		panicVal:          boom,
	}

	var recovered any
	func() {
		defer func() {
			recovered = recover()
		}()
		_ = rgw.CloseParallel(4)
	}()

	recoveredErr, ok := recovered.(error)
	require.True(t, ok, "expected recovered panic to implement error, got %T", recovered)
	require.Contains(t, recoveredErr.Error(), boom)
	require.Contains(t, recoveredErr.Error(), "worker stack:")
	require.Contains(t, recoveredErr.Error(), "flushPagesForClose")
	require.Equal(t, int64(0), active.Load(), "all flush workers must have exited before caller recovers")
	require.Nil(t, rgw.columnWriters)
	require.Empty(t, rgw.bloomFilters)
	require.ErrorIs(t, fw.Close(), errRowGroupClosePanicked)
	require.Equal(t, []byte("PAR1"), buf.Bytes())
}
