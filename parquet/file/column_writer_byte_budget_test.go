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
	"testing"

	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

type binaryBatchBudgetCase struct {
	shape                     string
	fixed, spaced, dictionary bool
	version                   parquet.DataPageVersion
}

func TestBinaryWriteBatchByteBudget(t *testing.T) {
	var cases []binaryBatchBudgetCase
	for _, shape := range []string{"required", "nullable", "list", "large-repeated", "oversized"} {
		for _, fixed := range []bool{false, true} {
			for _, version := range []parquet.DataPageVersion{parquet.DataPageV1, parquet.DataPageV2} {
				for _, spaced := range []bool{false, true} {
					for _, dictionary := range []bool{false, true} {
						cases = append(cases, binaryBatchBudgetCase{shape, fixed, spaced, dictionary, version})
					}
				}
			}
		}
	}
	for _, tc := range cases {
		name := fmt.Sprintf("%s/fixed=%t/v%d/spaced=%t/dict=%t", tc.shape, tc.fixed, tc.version, tc.spaced, tc.dictionary)
		t.Run(name, func(t *testing.T) {
			want := testBinaryWriteBatchByteBudget(t, tc, "slice")
			if tc.version == parquet.DataPageV2 && (tc.shape == "list" || tc.shape == "nullable") {
				require.Equal(t, want, testBinaryWriteBatchByteBudget(t, tc, "arrow"))
				if !tc.fixed {
					require.Equal(t, want, testBinaryWriteBatchByteBudget(t, tc, "arrow64"))
				}
			}
		})
	}
}

func testBinaryWriteBatchByteBudget(t *testing.T, tc binaryBatchBudgetCase, input string) []int32 {
	const batchLimit = 4 << 20
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	valueSize, rows := 40<<10, 144
	switch tc.shape {
	case "list":
		rows = 24
	case "oversized":
		valueSize, rows = batchLimit+1, 2
	case "large-repeated":
		// A one-value first batch would discard the dictionary before
		// seeing the second copy of this value.
		valueSize, rows = 600<<10, 12
	}
	value := bytes.Repeat([]byte("a"), valueSize)
	other := bytes.Repeat([]byte("b"), valueSize)
	repetition := parquet.Repetitions.Required
	if tc.shape == "nullable" || tc.shape == "list" {
		repetition = parquet.Repetitions.Optional
	}
	physical, width := parquet.Types.ByteArray, -1
	if tc.fixed {
		physical, width = parquet.Types.FixedLenByteArray, valueSize
	}
	leaf := schema.MustPrimitive(schema.NewPrimitiveNode("value", repetition, physical, -1, int32(width)))
	var node schema.Node = leaf
	if tc.shape == "list" {
		node = schema.Must(schema.ListOf(leaf, parquet.Repetitions.Optional, -1))
	}
	root := schema.MustGroup(schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{node}, -1))
	descr := schema.NewSchema(root).Column(0)
	var defs, reps []int16
	var slots, expected []parquet.ByteArray
	add := func(def, rep int16, data parquet.ByteArray, slot bool) {
		defs = append(defs, def)
		reps = append(reps, rep)
		if slot {
			slots = append(slots, data)
		}
		if def == descr.MaxDefinitionLevel() {
			expected = append(expected, data)
		}
	}
	maxRowBytes := valueSize + 4
	for row := range rows {
		if tc.shape == "list" {
			switch row % 4 {
			case 0:
				add(0, 0, nil, false)
			case 1:
				add(1, 0, nil, false)
			default:
				rowWidth := 3
				if row%4 == 3 {
					rowWidth = 20
				}
				for i := range rowWidth {
					rep := int16(1)
					if i == 0 {
						rep = 0
					}
					if i == 1 {
						add(2, rep, nil, true)
					} else {
						add(3, rep, value, true)
					}
				}
			}
			maxRowBytes = 20 * (valueSize + 4)
		} else if tc.shape == "nullable" && row%4 == 0 {
			add(0, 0, nil, true)
		} else {
			data := value
			if tc.shape != "large-repeated" && row%2 == 0 {
				data = other
			}
			add(descr.MaxDefinitionLevel(), 0, data, true)
		}
	}
	values := expected
	if tc.spaced {
		values = slots
	}
	const bitOffset = 5
	valid := make([]byte, bitutil.BytesForBits(int64(len(slots)+bitOffset)))
	for i, data := range slots {
		if data != nil {
			bitutil.SetBit(valid, i+bitOffset)
		}
	}
	props := parquet.NewWriterProperties(parquet.WithAllocator(mem),
		parquet.WithDataPageVersion(tc.version), parquet.WithPageIndexEnabled(true),
		parquet.WithDictionaryDefault(tc.dictionary), parquet.WithCompression(compress.Codecs.Uncompressed))
	var buf bytes.Buffer
	w := file.NewParquetWriter(&buf, root, file.WithWriterProps(props))
	rg := w.AppendRowGroup()
	cw, err := rg.NextColumn()
	require.NoError(t, err)
	var written int64
	if input != "slice" {
		written, err = writeArrowBudgetBatch(cw, values, defs, reps, valid, bitOffset, valueSize, tc.spaced, input == "arrow64")
	} else {
		switch writer := cw.(type) {
		case *file.ByteArrayColumnChunkWriter:
			if tc.spaced {
				written, err = writer.WriteBatchSpacedWithError(values, defs, reps, valid, bitOffset)
			} else {
				written, err = writer.WriteBatch(values, defs, reps)
			}
		case *file.FixedLenByteArrayColumnChunkWriter:
			fixedValues := make([]parquet.FixedLenByteArray, len(values))
			for i, v := range values {
				fixedValues[i] = parquet.FixedLenByteArray(v)
			}
			if tc.spaced {
				written, err = writer.WriteBatchSpacedWithError(fixedValues, defs, reps, valid, bitOffset)
			} else {
				written, err = writer.WriteBatch(fixedValues, defs, reps)
			}
		}
	}
	require.NoError(t, err)
	require.EqualValues(t, len(values), written)
	require.NoError(t, cw.Close())
	require.NoError(t, rg.Close())
	require.NoError(t, w.Close())
	r, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()), file.WithReadProps(parquet.NewReaderProperties(mem)))
	require.NoError(t, err)
	defer r.Close()
	pages, err := r.RowGroup(0).GetColumnPageReader(0)
	require.NoError(t, err)
	defer pages.Close()
	var pageLevels []int32
	dictCount := 0
	for pages.Next() {
		if _, ok := pages.Page().(*file.DictionaryPage); ok {
			dictCount++
			continue
		}
		page := pages.Page().(file.DataPage)
		pageLevels = append(pageLevels, page.NumValues())
		require.LessOrEqual(t, int(page.UncompressedSize()), batchLimit+maxRowBytes+4096)
		if tc.shape == "list" {
			var dec encoding.LevelDecoder
			switch page := page.(type) {
			case *file.DataPageV1:
				_, err = dec.SetData(page.RepetitionLevelEncoding(), descr.MaxRepetitionLevel(), int(page.NumValues()), page.Data())
			case *file.DataPageV2:
				err = dec.SetDataV2(page.RepetitionLevelByteLen(), descr.MaxRepetitionLevel(), int(page.NumValues()), page.Data())
			}
			require.NoError(t, err)
			level := make([]int16, 1)
			_, _, err = dec.Decode(level)
			require.NoError(t, err)
			require.Zero(t, level[0], "indexed pages must begin on a row boundary")
		}
	}
	require.NoError(t, pages.Err())
	require.Greater(t, len(pageLevels), 1)
	require.Equal(t, tc.dictionary && tc.shape != "oversized", dictCount > 0)
	reader, err := r.RowGroup(0).Column(0)
	require.NoError(t, err)
	actual := make([]parquet.ByteArray, len(expected))
	readDefs, readReps := make([]int16, len(defs)), make([]int16, len(reps))
	var levels int64
	var count int
	switch reader := reader.(type) {
	case *file.ByteArrayColumnChunkReader:
		levels, count, err = reader.ReadBatch(int64(len(defs)), actual, readDefs, readReps)
	case *file.FixedLenByteArrayColumnChunkReader:
		fixedActual := make([]parquet.FixedLenByteArray, len(expected))
		levels, count, err = reader.ReadBatch(int64(len(defs)), fixedActual, readDefs, readReps)
		for i, v := range fixedActual {
			actual[i] = parquet.ByteArray(v)
		}
	}
	require.NoError(t, err)
	require.EqualValues(t, len(defs), levels)
	require.EqualValues(t, len(expected), count)
	require.Equal(t, expected, actual)
	if descr.MaxDefinitionLevel() > 0 {
		require.Equal(t, defs, readDefs)
	}
	if descr.MaxRepetitionLevel() > 0 {
		require.Equal(t, reps, readReps)
	}
	return pageLevels
}

func writeArrowBudgetBatch(cw file.ColumnChunkWriter, values []parquet.ByteArray, defs, reps []int16, valid []byte, bitOffset int64, width int, spaced, large bool) (int64, error) {
	data := make([]byte, len(values)*width)
	offsets := make([]int32, len(values)+1)
	offsets64 := make([]int64, len(values)+1)
	for i, v := range values {
		// Leave a full width of padding for null slots. These bytes must
		// not count towards the page budget.
		copy(data[i*width:], v)
		offsets[i+1] = int32((i + 1) * width)
		offsets64[i+1] = int64((i + 1) * width)
	}
	if writer, ok := cw.(*file.FixedLenByteArrayColumnChunkWriter); ok {
		if spaced {
			return writer.WriteBatchSpacedArrow(data, defs, reps, valid, bitOffset)
		}
		return writer.WriteBatchArrow(data, defs, reps)
	}
	writer := cw.(*file.ByteArrayColumnChunkWriter)
	if large {
		if spaced {
			return writer.WriteBatchSpacedArrow64(data, offsets64, defs, reps, valid, bitOffset)
		}
		return writer.WriteBatchArrow64(data, offsets64, defs, reps)
	}
	if spaced {
		return writer.WriteBatchSpacedArrow(data, offsets, defs, reps, valid, bitOffset)
	}
	return writer.WriteBatchArrow(data, offsets, defs, reps)
}
