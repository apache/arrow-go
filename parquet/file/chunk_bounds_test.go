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
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestColumnChunkOutsideSource(t *testing.T) {
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{
		schema.NewInt64Node("x", parquet.Repetitions.Required, -1),
	}, -1)
	require.NoError(t, err)

	var buf bytes.Buffer
	wr := file.NewParquetWriter(&buf, root)
	rg := wr.AppendRowGroup()
	cw, err := rg.NextColumn()
	require.NoError(t, err)
	_, err = cw.(*file.Int64ColumnChunkWriter).WriteBatch([]int64{1, 2, 3}, nil, nil)
	require.NoError(t, err)
	require.NoError(t, cw.Close())
	require.NoError(t, rg.Close())
	require.NoError(t, wr.Close())

	full, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	md := full.MetaData()

	// The metadata describes a column chunk past the end of this source, so
	// the reader must refuse it before sizing a read from the metadata.
	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()[:8]), file.WithMetadata(md))
	require.NoError(t, err)
	_, err = rdr.RowGroup(0).Column(0)
	require.ErrorContains(t, err, "exceed source size")
}
