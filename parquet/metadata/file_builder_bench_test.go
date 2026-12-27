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
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

func TestFileMetaDataBuilderFinishReusesSchema(t *testing.T) {
	fields := make(schema.FieldList, 50)
	for i := range fields {
		fields[i] = schema.NewByteArrayNode(fmt.Sprintf("c%d", i), parquet.Repetitions.Optional, -1)
	}
	root, err := schema.NewGroupNode("root", parquet.Repetitions.Repeated, fields, -1)
	require.NoError(t, err)
	sc := schema.NewSchema(root)

	b := metadata.NewFileMetadataBuilder(sc, parquet.NewWriterProperties(), nil)
	meta, err := b.Finish()
	require.NoError(t, err)
	require.Same(t, sc, meta.Schema)
	require.Equal(t, 50, meta.Schema.NumColumns())
}
