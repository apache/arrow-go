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

package csv_test

import (
	"bytes"
	enccsv "encoding/csv"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/csv"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCSVReaderListBodies(t *testing.T) {
	listStr := arrow.ListOf(arrow.BinaryTypes.String)
	listI64 := arrow.ListOf(arrow.PrimitiveTypes.Int64)
	fixedStr := arrow.FixedSizeListOf(3, arrow.BinaryTypes.String)
	tests := []struct {
		name     string
		typ      arrow.DataType
		cells    []string
		wantJSON string
		nulls    []string
		wantErr  string
	}{
		{"plain ints", listI64, []string{"{1,2,3}", "{}", "NULL"}, `[[1,2,3],[],null]`, []string{"NULL"}, ""},
		{"plain strings with empty items", listStr, []string{"{,}", "{a}", "{ a }"}, `[["",""],["a"],[" a "]]`, nil, ""},
		{"quoted items", listStr, []string{`{"a,b","c"}`, `{"",""}`}, `[["a,b","c"],["",""]]`, nil, ""},
		{"escaped quote", listStr, []string{`{"a""b",c}`, `{"a""""b"}`}, `[["a\"b","c"],["a\"\"b"]]`, nil, ""},
		{"multiline item", listStr, []string{"{\"line1\nline2\",x}"}, `[["line1\nline2","x"]]`, nil, ""},
		{"quoted null marker", listStr, []string{`{NULL,"NULL"}`, `{"NULL"}`}, `[[null,"NULL"],["NULL"]]`, []string{"NULL"}, ""},
		{"fixed size", fixedStr, []string{`{a,b,"c"}`, `{1,2,3}`}, `[["a","b","c"],["1","2","3"]]`, nil, ""},
		{"invalid list format", listStr, []string{"{a,b", "{}"}, `[null,[]]`, nil, "invalid list format"},
		{"fixed size length", fixedStr, []string{"{a,b}", "{a,b,c}"}, `[null,["a","b","c"]]`, nil, "expected 3, got 2"},
		{"bare quote", listStr, []string{`{a"b}`}, `[null]`, nil, `bare " in non-quoted-field`},
		{"missing quote", listStr, []string{`{"a}`}, `[null]`, nil, "extraneous or missing"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())

			var raw bytes.Buffer
			w := enccsv.NewWriter(&raw)
			for _, cell := range tc.cells {
				require.NoError(t, w.Write([]string{cell}))
			}
			w.Flush()
			require.NoError(t, w.Error())

			schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: tc.typ, Nullable: true}}, nil)
			opts := []csv.Option{csv.WithAllocator(mem), csv.WithChunk(-1)}
			if tc.nulls != nil {
				opts = append(opts, csv.WithNullReader(true, tc.nulls...))
			}
			r := csv.NewReader(bytes.NewReader(raw.Bytes()), schema, opts...)
			require.True(t, r.Next())
			if tc.wantErr == "" {
				require.NoError(t, r.Err())
			} else {
				require.ErrorContains(t, r.Err(), tc.wantErr)
			}

			want, _, err := array.FromJSON(mem, tc.typ, strings.NewReader(tc.wantJSON))
			require.NoError(t, err)
			assert.Truef(t, array.Equal(want, r.RecordBatch().Column(0)),
				"expected %s, got %s", want, r.RecordBatch().Column(0))
			assert.False(t, r.Next())
			want.Release()
			r.Release()
			mem.AssertSize(t, 0)
		})
	}
}

func BenchmarkCSVReadAllLists(b *testing.B) {
	const rows = 20000
	listI64 := arrow.ListOf(arrow.PrimitiveTypes.Int64)
	listStr := arrow.ListOf(arrow.BinaryTypes.String)
	for _, tc := range []struct {
		name   string
		typ    arrow.DataType
		values func(i int) string
	}{
		{"ints", listI64, func(i int) string {
			return "{" + strconv.Itoa(i) + "," + strconv.Itoa(i+1) + "," + strconv.Itoa(i+2) + "," + strconv.Itoa(i+3) + "}"
		}},
		{"quoted strings", listStr, func(int) string { return `{"a,b","c","d,e"}` }},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var raw bytes.Buffer
			w := enccsv.NewWriter(&raw)
			for i := 0; i < rows; i++ {
				if err := w.Write([]string{strconv.Itoa(i), tc.values(i)}); err != nil {
					b.Fatal(err)
				}
			}
			w.Flush()
			if err := w.Error(); err != nil {
				b.Fatal(err)
			}
			data := raw.String()
			schema := arrow.NewSchema([]arrow.Field{
				{Name: "id", Type: arrow.PrimitiveTypes.Int64},
				{Name: "vals", Type: tc.typ},
			}, nil)

			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				r := csv.NewReader(strings.NewReader(data), schema, csv.WithChunk(-1))
				if !r.Next() {
					err := r.Err()
					r.Release()
					b.Fatalf("read CSV: %v", err)
				}
				if got := r.RecordBatch().NumRows(); got != rows {
					r.Release()
					b.Fatalf("expected %d rows, got %d", rows, got)
				}
				r.Release()
			}
		})
	}
}
