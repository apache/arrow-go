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

package ipc

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/internal/flatbuf"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/stretchr/testify/require"
)

// A footer whose block vector offset points outside the footer must be
// rejected by the bounds check, not by recovering a panic.
func TestValidateFooterBlocksVectorOffset(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int64}}, nil)
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer bldr.Release()
	bldr.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	w, err := NewFileWriter(&buf, WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	file := buf.Bytes()

	const trailer = 4 + len("ARROW1")
	footerLen := int(binary.LittleEndian.Uint32(file[len(file)-trailer:]))
	footerStart := len(file) - trailer - footerLen

	for _, slot := range []flatbuffers.VOffsetT{8, 10} {
		corrupt := bytes.Clone(file)
		footer := flatbuf.GetRootAsFooter(corrupt[footerStart:len(file)-trailer], 0)
		tbl := footer.Table()
		o := tbl.Offset(slot)
		require.NotZero(t, o, "slot %d", slot)
		binary.LittleEndian.PutUint32(corrupt[footerStart+int(tbl.Pos)+int(o):], 0x7fff0000)

		_, err := NewFileReader(bytes.NewReader(corrupt))
		require.ErrorContains(t, err, "exceeds footer size", "slot %d", slot)
		require.NotContains(t, err.Error(), "runtime error", "slot %d", slot)
	}
}
