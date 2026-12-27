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

package pqarrow_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/json"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type ShreddedVariantTestSuite struct {
	suite.Suite

	generate bool

	dirPrefix string
	outDir    string
	cases     []Case

	errorCases    []Case
	singleVariant []Case
	multiVariant  []Case
}

func (s *ShreddedVariantTestSuite) SetupSuite() {
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		s.T().Skip("PARQUET_TEST_DATA environment variable not set")
	}

	s.dirPrefix = filepath.Join(dir, "..", "shredded_variant")
	s.outDir = filepath.Join(dir, "..", "go_variant")
	if s.generate {
		s.Require().NoError(os.MkdirAll(s.outDir, 0o755), "Failed to create output directory: %s", s.outDir)
	}

	cases, err := os.Open(filepath.Join(s.dirPrefix, "cases.json"))
	s.Require().NoError(err, "Failed to open cases.json")
	defer cases.Close()

	s.Require().NoError(json.NewDecoder(cases).Decode(&s.cases))

	s.errorCases = slices.DeleteFunc(slices.Clone(s.cases), func(c Case) bool {
		return c.ErrorMessage == ""
	})

	s.singleVariant = slices.DeleteFunc(slices.Clone(s.cases), func(c Case) bool {
		return c.ErrorMessage != "" || c.VariantFile == "" || len(c.VariantFiles) > 0
	})

	s.multiVariant = slices.DeleteFunc(slices.Clone(s.cases), func(c Case) bool {
		return c.ErrorMessage != "" || c.VariantFile != "" || len(c.VariantFiles) == 0
	})

	if s.generate {
		cases.Seek(0, io.SeekStart)
		outCases, err := os.Create(filepath.Join(s.outDir, "cases.json"))
		s.Require().NoError(err, "Failed to create cases.json")
		defer outCases.Close()

		io.Copy(outCases, cases)
		outCases.Sync()
	}
}

type Case struct {
	Number       int       `json:"case_number"`
	Title        string    `json:"test"`
	Notes        string    `json:"notes,omitempty"`
	ParquetFile  string    `json:"parquet_file"`
	VariantFile  string    `json:"variant_file,omitempty"`
	VariantFiles []*string `json:"variant_files,omitempty"`
	VariantData  string    `json:"variant,omitempty"`
	Variants     string    `json:"variants,omitempty"`
	ErrorMessage string    `json:"error_message,omitempty"`
}

func readUnsigned(b []byte) (result uint32) {
	v := (*[4]byte)(unsafe.Pointer(&result))
	copy(v[:], b)
	return endian.FromLE(result)
}

func (s *ShreddedVariantTestSuite) readVariant(filename string) variant.Value {
	data, err := os.ReadFile(filename)
	s.Require().NoError(err, "Failed to read variant file: %s", filename)

	hdr := data[0]
	offsetSize := int(1 + ((hdr & 0b11000000) >> 6))
	dictSize := int(readUnsigned(data[1 : 1+offsetSize]))
	offsetListOffset := 1 + offsetSize
	dataOffset := offsetListOffset + ((1 + dictSize) * offsetSize)

	idx := offsetListOffset + (offsetSize * dictSize)
	endOffset := dataOffset + int(readUnsigned(data[idx:idx+offsetSize]))
	val, err := variant.New(data[:endOffset], data[endOffset:])
	s.Require().NoError(err, "Failed to create variant from data: %s", filename)
	return val
}

func (s *ShreddedVariantTestSuite) readParquet(filename string) arrow.Table {
	file, err := os.Open(filepath.Join(s.dirPrefix, filename))
	s.Require().NoError(err, "Failed to open Parquet file: %s", filename)
	defer file.Close()

	tbl, err := pqarrow.ReadTable(context.Background(), file, nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	s.Require().NoError(err, "Failed to read Parquet file: %s", filename)
	return tbl
}

func (s *ShreddedVariantTestSuite) writeVariantFile(filename string, val variant.Value) {
	out, err := os.Create(filepath.Join(s.outDir, filename))
	s.Require().NoError(err)
	defer out.Close()

	_, err = out.Write(val.Metadata().Bytes())
	s.Require().NoError(err)
	_, err = out.Write(val.Bytes())
	s.Require().NoError(err)
}

func (s *ShreddedVariantTestSuite) writeParquetFile(filename string, tbl arrow.Table) {
	out, err := os.Create(filepath.Join(s.outDir, filename))
	s.Require().NoError(err)
	defer out.Close()

	s.Require().NoError(pqarrow.WriteTable(tbl, out, max(1, tbl.NumRows()), parquet.NewWriterProperties(
		parquet.WithDictionaryDefault(false), parquet.WithStats(false),
		parquet.WithStoreDecimalAsInteger(true),
	), pqarrow.DefaultWriterProps()))
}

func zip[T, U any](a iter.Seq[T], b iter.Seq[U]) iter.Seq2[T, U] {
	return func(yield func(T, U) bool) {
		nexta, stopa := iter.Pull(a)
		nextb, stopb := iter.Pull(b)
		defer stopa()
		defer stopb()

		for {
			a, ok := nexta()
			if !ok {
				return
			}
			b, ok := nextb()
			if !ok {
				return
			}
			if !yield(a, b) {
				return
			}
		}
	}
}

func (s *ShreddedVariantTestSuite) assertVariantEqual(expected, actual variant.Value) {
	switch expected.BasicType() {
	case variant.BasicObject:
		exp := expected.Value().(variant.ObjectValue)
		act := actual.Value().(variant.ObjectValue)

		s.Equal(exp.NumElements(), act.NumElements(), "Expected %d elements in object, got %d", exp.NumElements(), act.NumElements())
		for i := range exp.NumElements() {
			expectedField, err := exp.FieldAt(i)
			s.Require().NoError(err, "Failed to get expected field at index %d", i)
			actualField, err := act.FieldAt(i)
			s.Require().NoError(err, "Failed to get actual field at index %d", i)

			s.Equal(expectedField.Key, actualField.Key, "Expected field key %s, got %s", expectedField.Key, actualField.Key)
			s.assertVariantEqual(expectedField.Value, actualField.Value)
		}
	case variant.BasicArray:
		exp := expected.Value().(variant.ArrayValue)
		act := actual.Value().(variant.ArrayValue)

		s.Equal(exp.Len(), act.Len(), "Expected array length %d, got %d", exp.Len(), act.Len())
		for e, a := range zip(exp.Values(), act.Values()) {
			s.assertVariantEqual(e, a)
		}
	default:
		switch expected.Type() {
		case variant.Decimal4, variant.Decimal8, variant.Decimal16:
			e, err := json.Marshal(expected.Value())
			s.Require().NoError(err, "Failed to marshal expected value")
			a, err := json.Marshal(actual.Value())
			s.Require().NoError(err, "Failed to marshal actual value")
			s.JSONEq(string(e), string(a), "Expected variant value %s, got %s", e, a)
		default:
			s.EqualValues(expected.Value(), actual.Value(), "Expected variant value %v, got %v", expected.Value(), actual.Value())
		}
	}
}

func (s *ShreddedVariantTestSuite) TestSingleVariantCases() {
	for _, c := range s.singleVariant {
		s.Run(c.Title, func() {
			s.Run(fmt.Sprint(c.Number), func() {
				if strings.Contains(c.ParquetFile, "-INVALID") {
					s.T().Skip(c.Notes)
				}

				expected := s.readVariant(filepath.Join(s.dirPrefix, c.VariantFile))
				if s.generate {
					s.writeVariantFile(c.VariantFile, expected)
				}

				tbl := s.readParquet(c.ParquetFile)
				defer tbl.Release()

				if s.generate {
					s.writeParquetFile(c.ParquetFile, tbl)
				}

				col := tbl.Column(1).Data().Chunk(0)
				s.Require().IsType(&extensions.VariantArray{}, col)

				variantArray := col.(*extensions.VariantArray)
				s.Require().Equal(1, variantArray.Len(), "Expected single variant value")

				val, err := variantArray.Value(0)
				s.Require().NoError(err, "Failed to get variant value from array")
				s.assertVariantEqual(expected, val)
			})
		})
	}
}

func (s *ShreddedVariantTestSuite) TestMultiVariantCases() {
	for _, c := range s.multiVariant {
		s.Run(c.Title, func() {
			s.Run(fmt.Sprint(c.Number), func() {
				tbl := s.readParquet(c.ParquetFile)
				defer tbl.Release()

				if s.generate {
					s.writeParquetFile(c.ParquetFile, tbl)
				}

				s.Require().EqualValues(len(c.VariantFiles), tbl.NumRows(), "Expected number of rows to match number of variant files")
				col := tbl.Column(1).Data().Chunk(0)
				s.Require().IsType(&extensions.VariantArray{}, col)

				variantArray := col.(*extensions.VariantArray)
				for i, variantFile := range c.VariantFiles {
					if variantFile == nil {
						s.True(variantArray.IsNull(i), "Expected null value at index %d", i)
						continue
					}

					expected := s.readVariant(filepath.Join(s.dirPrefix, *variantFile))
					if s.generate {
						s.writeVariantFile(*variantFile, expected)
					}

					actual, err := variantArray.Value(i)
					s.Require().NoError(err, "Failed to get variant value at index %d", i)
					s.assertVariantEqual(expected, actual)
				}
			})
		})
	}
}

func (s *ShreddedVariantTestSuite) TestErrorCases() {
	for _, c := range s.errorCases {
		s.Run(c.Title, func() {
			s.Run(fmt.Sprint(c.Number), func() {
				switch c.Number {
				case 127:
					// INTEGER(32,false) is not a shredded variant type. Reading
					// fails while building the extension type, before any value
					// is reconstructed.
					file, err := os.Open(filepath.Join(s.dirPrefix, c.ParquetFile))
					s.Require().NoError(err)
					defer file.Close()
					_, err = pqarrow.ReadTable(context.Background(), file, nil, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
					s.Require().Error(err)
					s.ErrorContains(err, "unsigned typed_value")
					return
				case 137:
					s.T().Skip("Skipping case 137: test says flba(4) should error, we just treat it as a binary variant")
				}

				tbl := s.readParquet(c.ParquetFile)
				defer tbl.Release()

				if s.generate {
					s.writeParquetFile(c.ParquetFile, tbl)
				}

				col := tbl.Column(1).Data().Chunk(0)
				s.Require().IsType(&extensions.VariantArray{}, col)

				variantArray := col.(*extensions.VariantArray)
				_, err := variantArray.Value(0)
				s.Error(err, "Expected error for case %d: %s", c.Number, c.ErrorMessage)
			})
		})
	}
}

func TestShreddedVariantExamples(t *testing.T) {
	suite.Run(t, &ShreddedVariantTestSuite{generate: false})
}

// A missing list below a null struct must not introduce skipped child values.
func TestShreddedVariantListsUnderMissingParent(t *testing.T) {
	for name, middle := range map[string]string{
		"null_parent":    `{"obj":null}`,
		"missing_parent": `{}`,
		"scalar_parent":  `{"obj":"other"}`,
	} {
		t.Run(name, func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer alloc.AssertSize(t, 0)
			typ := extensions.NewShreddedVariantType(arrow.StructOf(
				arrow.Field{Name: "obj", Nullable: true, Type: arrow.StructOf(
					arrow.Field{Name: "items", Nullable: true, Type: arrow.ListOf(arrow.PrimitiveTypes.Int64)},
				)},
			))
			builder := extensions.NewVariantBuilder(alloc, typ)
			defer builder.Release()
			input := []string{`{"obj":{"items":[1]}}`, middle, `{"obj":{"items":[2]}}`}
			require.NoError(t, builder.UnmarshalJSON([]byte("["+strings.Join(input, ",")+"]")))
			values := builder.NewArray()
			defer values.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "event", Type: typ, Nullable: true}}, nil)
			rec := array.NewRecordBatch(schema, []arrow.Array{values}, int64(len(input)))
			defer rec.Release()
			tbl := array.NewTableFromRecords(schema, []arrow.RecordBatch{rec})
			defer tbl.Release()
			var encoded bytes.Buffer
			require.NoError(t, pqarrow.WriteTable(tbl, &encoded, 1024, parquet.NewWriterProperties(parquet.WithAllocator(alloc)), pqarrow.DefaultWriterProps()))
			result, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(encoded.Bytes()), nil, pqarrow.ArrowReadProperties{}, alloc)
			require.NoError(t, err)
			defer result.Release()
			require.EqualValues(t, len(input), result.NumRows())
			reader := array.NewTableReader(result, 1024)
			defer reader.Release()
			row := 0
			for reader.Next() {
				variants := reader.RecordBatch().Column(0).(*extensions.VariantArray)
				for i := 0; i < variants.Len(); i++ {
					value, err := variants.Value(i)
					require.NoError(t, err)
					decoded, err := value.MarshalJSON()
					require.NoError(t, err)
					require.JSONEq(t, input[row], string(decoded))
					row++
				}
			}
			require.NoError(t, reader.Err())
			require.Len(t, input, row)
		})
	}
}

func assertVariantValueEqual(t *testing.T, want, got variant.Value) {
	t.Helper()
	require.Equal(t, want.Type(), got.Type())
	switch want.BasicType() {
	case variant.BasicObject:
		exp := want.Value().(variant.ObjectValue)
		act := got.Value().(variant.ObjectValue)
		require.Equal(t, exp.NumElements(), act.NumElements())
		for key, wantVal := range exp.Values() {
			gotField, err := act.ValueByKey(key)
			require.NoError(t, err, "missing key %q", key)
			assertVariantValueEqual(t, wantVal, gotField.Value)
		}
	case variant.BasicArray:
		exp := want.Value().(variant.ArrayValue)
		act := got.Value().(variant.ArrayValue)
		require.Equal(t, exp.Len(), act.Len())
		for e, a := range zip(exp.Values(), act.Values()) {
			assertVariantValueEqual(t, e, a)
		}
	default:
		require.Equal(t, want.Value(), got.Value())
	}
}

func TestShreddedVariantOmitValueParquetRoundTrip(t *testing.T) {
	shredType := arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "nested", Type: arrow.StructOf(
			arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int64},
		)},
		arrow.Field{Name: "items", Type: arrow.ListOf(arrow.StructOf(
			arrow.Field{Name: "k", Type: arrow.BinaryTypes.String},
		))},
	)

	groupField := func(t *testing.T, g *schema.GroupNode, names ...string) *schema.GroupNode {
		t.Helper()
		cur := g
		for _, name := range names {
			idx := cur.FieldIndexByName(name)
			require.GreaterOrEqual(t, idx, 0, "expected field %q in %s", name, cur.Name())
			child, ok := cur.Field(idx).(*schema.GroupNode)
			require.True(t, ok, "expected group node for %q", name)
			cur = child
		}
		return cur
	}

	cases := []struct {
		name               string
		opt                extensions.ShreddedVariantOption
		rows               []string
		wantContainerValue bool
		wantListElemValue  bool
	}{
		{
			name: "omit_leaf_value",
			opt:  extensions.WithOmitLeafValue(),
			rows: []string{
				`{"id":1,"nested":{"x":10,"extra":"ok"},"items":[{"k":"a"},null,{"k":"b","z":2}]}`,
				`{"id":2,"nested":"fallback","items":[],"root_extra":true}`,
				`{}`,
				"",
				`"scalar"`,
			},
			wantContainerValue: true,
			wantListElemValue:  true,
		},
		{
			name: "omit_all_field_values",
			opt:  extensions.WithOmitAllFieldValues(),
			rows: []string{
				`{"id":1,"nested":{"x":10},"items":[{"k":"a"},{"k":"b"}]}`,
				`{"id":2,"nested":{},"items":[],"root_extra":true}`,
				`{}`,
				"",
				`"scalar"`,
			},
			wantContainerValue: false,
			wantListElemValue:  false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer alloc.AssertSize(t, 0)

			vt, err := extensions.NewShreddedVariantTypeWithOptions(shredType, tc.opt)
			require.NoError(t, err)

			bldr := extensions.NewVariantBuilder(alloc, vt)
			defer bldr.Release()

			expected := make([]variant.Value, len(tc.rows))
			for i, row := range tc.rows {
				if row == "" {
					bldr.AppendNull()
					continue
				}
				v, err := variant.ParseJSON(row, false)
				require.NoError(t, err)
				expected[i] = v
				bldr.Append(v)
			}

			arr := bldr.NewArray()
			defer arr.Release()

			arrowSchema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: vt, Nullable: true}}, nil)
			rec := array.NewRecordBatch(arrowSchema, []arrow.Array{arr}, int64(len(tc.rows)))
			defer rec.Release()
			tbl := array.NewTableFromRecords(arrowSchema, []arrow.RecordBatch{rec})
			defer tbl.Release()

			var encoded bytes.Buffer
			require.NoError(t, pqarrow.WriteTable(
				tbl, &encoded, 1024,
				parquet.NewWriterProperties(parquet.WithAllocator(alloc)),
				pqarrow.DefaultWriterProps(),
			))

			readProps := parquet.NewReaderProperties(alloc)
			pqReader, err := file.NewParquetReader(bytes.NewReader(encoded.Bytes()), file.WithReadProps(readProps))
			require.NoError(t, err)
			rootGroup := groupField(t, pqReader.MetaData().Schema.Root(), "v")
			require.GreaterOrEqual(t, rootGroup.FieldIndexByName("value"), 0, "root value must be present")
			typedRoot := groupField(t, rootGroup, "typed_value")

			idGroup := groupField(t, typedRoot, "id")
			require.Equal(t, -1, idGroup.FieldIndexByName("value"), "leaf id must omit value")
			require.GreaterOrEqual(t, idGroup.FieldIndexByName("typed_value"), 0)

			nestedGroup := groupField(t, typedRoot, "nested")
			require.Equal(t, tc.wantContainerValue, nestedGroup.FieldIndexByName("value") >= 0)
			nestedX := groupField(t, nestedGroup, "typed_value", "x")
			require.Equal(t, -1, nestedX.FieldIndexByName("value"), "nested leaf x must omit value")

			itemsGroup := groupField(t, typedRoot, "items")
			require.Equal(t, tc.wantContainerValue, itemsGroup.FieldIndexByName("value") >= 0)
			listElem := groupField(t, itemsGroup, "typed_value", "list", "element")
			require.Equal(t, tc.wantListElemValue, listElem.FieldIndexByName("value") >= 0)
			elemK := groupField(t, listElem, "typed_value", "k")
			require.Equal(t, -1, elemK.FieldIndexByName("value"), "list struct leaf k must omit value")
			require.NoError(t, pqReader.Close())

			result, err := pqarrow.ReadTable(t.Context(), bytes.NewReader(encoded.Bytes()), readProps, pqarrow.ArrowReadProperties{}, alloc)
			require.NoError(t, err)
			defer result.Release()
			require.EqualValues(t, len(tc.rows), result.NumRows())

			reader := array.NewTableReader(result, 1024)
			defer reader.Release()

			row := 0
			for reader.Next() {
				variants := reader.RecordBatch().Column(0).(*extensions.VariantArray)
				for i := range variants.Len() {
					if tc.rows[row] == "" {
						require.True(t, variants.IsNull(i))
					} else {
						require.False(t, variants.IsNull(i))
						got, err := variants.Value(i)
						require.NoError(t, err)
						assertVariantValueEqual(t, expected[row], got)
					}
					row++
				}
			}
			require.NoError(t, reader.Err())
			require.Equal(t, len(tc.rows), row)
		})
	}
}
