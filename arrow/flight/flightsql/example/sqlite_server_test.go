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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package example

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestCreateDBIsolation(t *testing.T) {
	db1, err := CreateDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db1.Close()

	db2, err := CreateDB()
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()

	if _, err := db1.Exec("CREATE TABLE sentinel (value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db2.Exec("SELECT * FROM sentinel"); err == nil {
		t.Fatal("separate CreateDB calls unexpectedly shared state")
	}

	ctx := context.Background()
	conn1, err := db1.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn1.Close()
	conn2, err := db1.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()

	if _, err := conn1.ExecContext(ctx, "INSERT INTO sentinel VALUES (42)"); err != nil {
		t.Fatal(err)
	}
	var value int
	if err := conn2.QueryRowContext(ctx, "SELECT value FROM sentinel").Scan(&value); err != nil {
		t.Fatal(err)
	}
	if value != 42 {
		t.Fatalf("unexpected sentinel value: got %d, want 42", value)
	}
}

// poisoningAllocator overwrites freed memory so that reads through a stale
// buffer return corrupted bytes instead of silently succeeding.
type poisoningAllocator struct{ mem memory.Allocator }

func (a poisoningAllocator) Allocate(size int) []byte { return a.mem.Allocate(size) }

func (a poisoningAllocator) Reallocate(size int, b []byte) []byte {
	return a.mem.Reallocate(size, b)
}

func (a poisoningAllocator) Free(b []byte) {
	for i := range b {
		b[i] = 0xdd
	}
	a.mem.Free(b)
}

type staticMessageReader struct{ array.RecordReader }

func (staticMessageReader) Chunk() flight.StreamChunk { return flight.StreamChunk{} }

func (staticMessageReader) LatestFlightDescriptor() *flight.FlightDescriptor { return nil }

func (staticMessageReader) LatestAppMetadata() []byte { return nil }

func (r staticMessageReader) Read() (arrow.RecordBatch, error) {
	if !r.Next() {
		return nil, io.EOF
	}
	return r.RecordBatch(), nil
}

func checkParamsMatch(t *testing.T, params [][]interface{}) {
	t.Helper()

	want := []interface{}{
		int64(42),
		"hello",
		[]byte{0x00, 0x01, 0xfe, 0xff},
		nil,
		[]byte{0x10, 0x20, 0x30},
		[]byte{0xaa, 0xbb, 0xcc},
	}
	if len(params) != 1 {
		t.Fatalf("expected 1 row of parameters, got %d", len(params))
	}
	if len(params[0]) != len(want) {
		t.Fatalf("expected %d columns of parameters, got %d", len(want), len(params[0]))
	}
	for i, w := range want {
		if b, ok := w.([]byte); ok {
			got, ok := params[0][i].([]byte)
			if !ok || !bytes.Equal(got, b) {
				t.Errorf("column %d: got %v, want %v", i, params[0][i], b)
			}
			continue
		}
		if params[0][i] != w {
			t.Errorf("column %d: got %v, want %v", i, params[0][i], w)
		}
	}
}

func TestGetParamsForStatementParameterValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(poisoningAllocator{memory.NewGoAllocator()})
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "int", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "str", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "bin", Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: "null", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "dict_bin", Type: &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.Binary}, Nullable: true},
		{Name: "union_bin", Type: arrow.DenseUnionOf([]arrow.Field{{Name: "b", Type: arrow.BinaryTypes.Binary, Nullable: true}}, []arrow.UnionTypeCode{0}), Nullable: true},
	}, nil)

	bldr := array.NewRecordBuilder(mem, schema)
	bldr.Field(0).(*array.Int64Builder).Append(42)
	bldr.Field(1).(*array.StringBuilder).Append("hello")
	bldr.Field(2).(*array.BinaryBuilder).Append([]byte{0x00, 0x01, 0xfe, 0xff})
	bldr.Field(3).(*array.StringBuilder).AppendNull()
	if err := bldr.Field(4).(*array.BinaryDictionaryBuilder).Append([]byte{0x10, 0x20, 0x30}); err != nil {
		t.Fatal(err)
	}
	ub := bldr.Field(5).(*array.DenseUnionBuilder)
	ub.Append(0)
	ub.Child(0).(*array.BinaryBuilder).Append([]byte{0xaa, 0xbb, 0xcc})
	rec := bldr.NewRecordBatch()
	bldr.Release()

	rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	if err != nil {
		t.Fatal(err)
	}

	params, err := getParamsForStatement(staticMessageReader{rdr})
	if err != nil {
		t.Fatal(err)
	}
	checkParamsMatch(t, params)

	// Parameters outlive the reader that produced them: the caller stores them
	// on the prepared statement and executes it later.
	rdr.Release()
	rec.Release()
	checkParamsMatch(t, params)
}
