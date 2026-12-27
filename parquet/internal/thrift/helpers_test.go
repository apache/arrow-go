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

package thrift_test

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	pqthrift "github.com/apache/arrow-go/v18/parquet/internal/thrift"
	"github.com/stretchr/testify/require"
)

func TestSerializeThriftStreamRoundTrip(t *testing.T) {
	in := &parquet.PageHeader{
		Type:                 parquet.PageType_DATA_PAGE,
		UncompressedPageSize: 1024,
		CompressedPageSize:   512,
	}

	var buf bytes.Buffer
	require.NoError(t, pqthrift.SerializeThriftStream(in, &buf))

	var out parquet.PageHeader
	remain, err := pqthrift.DeserializeThrift(&out, buf.Bytes())
	require.NoError(t, err)
	require.Zero(t, remain)
	require.Equal(t, in.Type, out.Type)
	require.Equal(t, in.UncompressedPageSize, out.UncompressedPageSize)
	require.Equal(t, in.CompressedPageSize, out.CompressedPageSize)
}

func BenchmarkSerializeThriftStream(b *testing.B) {
	hdr := &parquet.PageHeader{
		Type:                 parquet.PageType_DATA_PAGE,
		UncompressedPageSize: 1024,
		CompressedPageSize:   512,
	}
	var buf bytes.Buffer
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		buf.Reset()
		if err := pqthrift.SerializeThriftStream(hdr, &buf); err != nil {
			b.Fatal(err)
		}
	}
}
