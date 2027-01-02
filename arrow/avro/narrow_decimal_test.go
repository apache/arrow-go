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

package avro

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

func decimalFile(t *testing.T, precision, scale int, values ...int64) []byte {
	t.Helper()
	schema := fmt.Sprintf(`{"type":"record","name":"r","fields":[{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":%d,"scale":%d}}]}`, precision, scale)
	rows := make([]any, len(values))
	for i, v := range values {
		rows[i] = map[string]any{"amount": big.NewRat(v, 1)}
	}
	return writeOCF(t, schema, rows...)
}

func TestNarrowDecimalWidths(t *testing.T) {
	for _, tc := range []struct{ precision, width int }{{1, 32}, {9, 32}, {10, 64}, {18, 64}, {19, 128}, {38, 128}, {39, 256}, {76, 256}} {
		t.Run(fmt.Sprint(tc.precision), func(t *testing.T) {
			data := decimalFile(t, tc.precision, 0, -1)
			for _, narrow := range []bool{false, true} {
				var opts []Option
				width := tc.width
				if narrow {
					opts = append(opts, WithNarrowDecimals())
				} else if width < 128 {
					width = 128
				}
				r, err := NewOCFReader(bytes.NewReader(data), opts...)
				require.NoError(t, err)
				defer r.Release()
				require.True(t, r.Next())
				col := r.RecordBatch().Column(0)
				typ := col.DataType().(arrow.DecimalType)
				require.Equal(t, width, typ.BitWidth())
				require.EqualValues(t, tc.precision, typ.GetPrecision())
				require.Equal(t, "-1", col.ValueStr(0))
				require.False(t, r.Next())
				require.NoError(t, r.Err())
			}
		})
	}
}

func TestNarrowDecimalReuseOptions(t *testing.T) {
	data := decimalFile(t, 9, 2, 1, 2, 3)
	for _, tc := range []struct {
		name    string
		options []Option
		edit    Option
	}{
		{"precision", []Option{WithNarrowDecimals()}, WithSchemaEdit("set", "fields.0.type.precision", 10)},
		{"width", nil, WithNarrowDecimals()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewOCFReader(bytes.NewReader(data), append(tc.options, WithChunk(3))...)
			require.NoError(t, err)
			defer r.Release()
			require.ErrorIs(t, r.Reuse(bytes.NewReader(data), WithChunk(1), tc.edit), arrow.ErrInvalid)
			require.NoError(t, r.Reuse(bytes.NewReader(data)))
			require.True(t, r.Next())
			require.EqualValues(t, 3, r.RecordBatch().NumRows())
			require.False(t, r.Next())
			require.NoError(t, r.Err())
			require.NoError(t, r.Reuse(bytes.NewReader(data), WithChunk(1)))
			require.True(t, r.Next())
			require.EqualValues(t, 1, r.RecordBatch().NumRows())
		})
	}
}

func TestNarrowDecimalScale(t *testing.T) {
	for _, prec := range []int{9, 18} {
		t.Run(fmt.Sprint(prec), func(t *testing.T) {
			schema := fmt.Sprintf(`{"type":"record","name":"r","fields":[{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":%d,"scale":2}}]}`, prec)
			file := func(n int64) []byte { return writeOCF(t, schema, map[string]any{"amount": big.NewRat(n, 100)}) }
			r, err := NewOCFReader(bytes.NewReader(file(1)), WithNarrowDecimals(), WithSchemaEdit("set", "fields.0.type.scale", 0))
			require.NoError(t, err)
			defer r.Release()
			require.False(t, r.Next())
			require.ErrorContains(t, r.Err(), "scale")
			require.NoError(t, r.Reuse(bytes.NewReader(file(-1))))
			require.False(t, r.Next())
			require.ErrorContains(t, r.Err(), "scale")
			require.NoError(t, r.Reuse(bytes.NewReader(file(200))))
			require.True(t, r.Next())
			require.Equal(t, "2", r.RecordBatch().Column(0).ValueStr(0))
			require.False(t, r.Next())
			require.NoError(t, r.Err())
		})
	}
}

func TestNarrowDecimalOverflowRecovery(t *testing.T) {
	for _, v := range []int64{1000000000, 4294967297, -4294967297} {
		data := decimalFile(t, 12, 0, 1, v)
		alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		func() {
			r, err := NewOCFReader(bytes.NewReader(data), WithAllocator(alloc), WithNarrowDecimals(), WithSchemaEdit("set", "fields.0.type.precision", 9), WithChunk(1))
			require.NoError(t, err)
			defer r.Release()
			for r.Next() {
				require.Equal(t, "1", r.RecordBatch().Column(0).ValueStr(0))
			}
			require.ErrorContains(t, r.Err(), "precision")
			require.NoError(t, r.Reuse(bytes.NewReader(decimalFile(t, 12, 0, -999999999))))
			require.True(t, r.Next())
			require.Equal(t, "-999999999", r.RecordBatch().Column(0).ValueStr(0))
			require.False(t, r.Next())
			require.NoError(t, r.Err())
		}()
		alloc.AssertSize(t, 0)
	}
}

func TestNarrowDecimalNested(t *testing.T) {
	const schema = `{"type":"record","name":"root","fields":[
 {"name":"detail","type":{"type":"record","name":"entry","fields":[
 {"name":"prices","type":{"type":"array","items":["null",{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}]}}]}},
 {"name":"totals","type":{"type":"map","values":{"type":"fixed","name":"money","size":8,"logicalType":"decimal","precision":18,"scale":2}}}]}`
	data := writeOCF(t, schema, map[string]any{
		"detail": map[string]any{"prices": []any{big.NewRat(-123, 100), nil, big.NewRat(0, 1)}},
		"totals": map[string]any{"x": big.NewRat(123456789012345678, 100)},
	})
	r, err := NewOCFReader(bytes.NewReader(data), WithNarrowDecimals())
	require.NoError(t, err)
	defer r.Release()
	require.True(t, r.Next(), r.Err())
	rec := r.RecordBatch()
	prices := rec.Column(0).(*array.Struct).Field(0).(*array.List).ListValues().(*array.Decimal32)
	require.Equal(t, 3, prices.Len())
	require.EqualValues(t, 2, prices.DataType().(arrow.DecimalType).GetScale())
	require.EqualValues(t, -123, prices.Value(0))
	require.True(t, prices.IsNull(1))
	require.EqualValues(t, 0, prices.Value(2))
	totals := rec.Column(1).(*array.Map).Items().(*array.Decimal64)
	require.EqualValues(t, int64(123456789012345678), totals.Value(0))
	require.False(t, r.Next())
	require.NoError(t, r.Err())
}

type changingPrecision int

func (p *changingPrecision) MarshalJSON() ([]byte, error) {
	*p++
	if *p == 1 {
		return []byte("9"), nil
	}
	return []byte("8"), nil
}

func TestNarrowDecimalReuseSnapshotsEdits(t *testing.T) {
	data := decimalFile(t, 9, 0, 42)
	raw := json.RawMessage(`{"type":"bytes","logicalType":"decimal","precision":9,"scale":0}`)
	field := map[string]any{"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 0}
	typ := []byte("bytes")
	var calls changingPrecision
	for _, tc := range []struct {
		name   string
		path   string
		value  any
		mutate func()
	}{
		{"raw", "fields.0.type", raw, func() { raw[bytes.IndexByte(raw, '9')] = '8' }},
		{"map", "fields.0.type", field, func() { field["precision"] = 8 }},
		{"bytes", "fields.0.type.type", typ, func() { typ[0] = 'x' }},
		{"marshaler", "fields.0.type.precision", &calls, func() {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewOCFReader(bytes.NewReader(data), WithSchemaEdit("set", tc.path, tc.value), WithNarrowDecimals())
			require.NoError(t, err)
			defer r.Release()
			tc.mutate()
			require.NoError(t, r.Reuse(bytes.NewReader(data)))
			require.True(t, r.Next())
			col := r.RecordBatch().Column(0)
			require.EqualValues(t, 9, col.DataType().(arrow.DecimalType).GetPrecision())
			require.Equal(t, "42", col.ValueStr(0))
			require.False(t, r.Next())
			require.NoError(t, r.Err())
		})
	}
	require.EqualValues(t, 1, calls)
}

func TestNarrowDecimalReuseSchema(t *testing.T) {
	for _, p := range []int{8, 17} {
		data := decimalFile(t, p, 2, 1)
		r, err := NewOCFReader(bytes.NewReader(data), WithNarrowDecimals())
		require.NoError(t, err)
		defer r.Release()
		// Both changes leave the width unchanged.
		for _, other := range [][]byte{decimalFile(t, p+1, 2, 1), decimalFile(t, p, 1, 1)} {
			require.ErrorIs(t, r.Reuse(bytes.NewReader(other)), arrow.ErrInvalid)
		}
		require.NoError(t, r.Reuse(bytes.NewReader(data)))
		require.True(t, r.Next())
		col := r.RecordBatch().Column(0)
		require.EqualValues(t, 2, col.DataType().(arrow.DecimalType).GetScale())
		require.Equal(t, "1", col.ValueStr(0))
	}
}

func TestNarrowDecimalNestedRecovery(t *testing.T) {
	const schema = `{"type":"record","name":"r","fields":[{"name":"prices","type":{"type":"array","items":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}}]}`
	file := func(v *big.Rat) []byte {
		return writeOCF(t, schema, map[string]any{"prices": []any{big.NewRat(2, 1), v}})
	}
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	r, err := NewOCFReader(bytes.NewReader(file(big.NewRat(1, 100))), WithAllocator(alloc),
		WithNarrowDecimals(), WithSchemaEdit("set", "fields.0.type.items.scale", 0))
	require.NoError(t, err)
	defer r.Release()
	require.False(t, r.Next())
	require.ErrorContains(t, r.Err(), "scale")
	require.NoError(t, r.Reuse(bytes.NewReader(file(big.NewRat(3, 1)))))
	require.True(t, r.Next())
	values := r.RecordBatch().Column(0).(*array.List).ListValues()
	require.Equal(t, 2, values.Len())
	require.Equal(t, "2", values.ValueStr(0))
	require.Equal(t, "3", values.ValueStr(1))
	require.False(t, r.Next())
	require.NoError(t, r.Err())
}

// An edit can hide a change in the source scale from the resulting Arrow
// schema. The reader must still check every incoming coefficient.
func TestNarrowDecimalEditedReuse(t *testing.T) {
	data := decimalFile(t, 9, 0, 1)
	r, err := NewOCFReader(bytes.NewReader(data), WithNarrowDecimals(), WithSchemaEdit("set", "fields.0.type.scale", 0))
	require.NoError(t, err)
	defer r.Release()
	require.True(t, r.Next())
	const schema = `{"type":"record","name":"r","fields":[{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}}]}`
	other := writeOCF(t, schema, map[string]any{"amount": big.NewRat(1, 100)})
	require.NoError(t, r.Reuse(bytes.NewReader(other)))
	require.False(t, r.Next())
	require.ErrorContains(t, r.Err(), "scale")
	require.NoError(t, r.Reuse(bytes.NewReader(data)))
	require.True(t, r.Next())
	require.Equal(t, "1", r.RecordBatch().Column(0).ValueStr(0))
}

func TestNarrowDecimalBeyondInt64(t *testing.T) {
	const schema = `{"type":"record","name":"r","fields":[{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":21,"scale":0}}]}`
	// Truncating to 64 bits before checking the precision would yield 1.
	value, ok := new(big.Rat).SetString("18446744073709551617")
	require.True(t, ok)
	data := writeOCF(t, schema, map[string]any{"amount": value})
	r, err := NewOCFReader(bytes.NewReader(data), WithNarrowDecimals(), WithSchemaEdit("set", "fields.0.type.precision", 18))
	require.NoError(t, err)
	defer r.Release()
	require.False(t, r.Next())
	require.ErrorContains(t, r.Err(), "precision")
}
