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
package array_test

import (
	"bytes"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	ijson "github.com/apache/arrow-go/v18/internal/json"
	"github.com/stretchr/testify/require"
)

type jsonMarshaler interface{ MarshalJSON() ([]byte, error) }

func mustJSON(t *testing.T, v jsonMarshaler) string {
	b, err := v.MarshalJSON()
	require.NoError(t, err)
	return string(b)
}
func backendLines(t *testing.T, vals []any) string {
	if len(vals) == 0 {
		return "[]"
	}
	parts := make([]string, len(vals))
	for i, v := range vals {
		b, err := ijson.Marshal(v)
		require.NoError(t, err)
		parts[i] = string(b)
	}
	return "[" + strings.Join(parts, "\n,") + "\n]"
}

func checkReference(t *testing.T, arr arrow.Array) {
	vals := make([]any, arr.Len())
	for i := range vals {
		vals[i] = arr.GetOneForMarshal(i)
	}
	want, err := ijson.Marshal(vals)
	require.NoError(t, err)
	got, err := ijson.Marshal(arr)
	require.NoError(t, err)
	require.Equal(t, string(want), string(got))
	direct := mustJSON(t, arr)
	switch arr.(type) {
	case *array.List, *array.LargeList, *array.ListView, *array.LargeListView, *array.FixedSizeList,
		*array.Map, *array.Struct, *array.SparseUnion, *array.DenseUnion, *array.RunEndEncoded:
		want = []byte(backendLines(t, vals))
	}
	require.Equal(t, string(want), direct)
}
func checkSlices(t *testing.T, arr arrow.Array) {
	checkReference(t, arr)
	n := arr.Len()
	for _, s := range [][2]int{{0, 0}, {n, n}, {n / 2, n}, {min(1, n), min(n, max(1, n-1))}} {
		sub := array.NewSlice(arr, int64(s[0]), int64(s[1]))
		checkReference(t, sub)
		sub.Release()
	}
}
func checkRecordReference(t *testing.T, rec arrow.RecordBatch) {
	rows := make([]any, rec.NumRows())
	for i := range rows {
		m := make(map[string]any)
		for j := 0; j < int(rec.NumCols()); j++ {
			m[rec.Schema().Field(j).Name] = rec.Column(j).GetOneForMarshal(i)
		}
		rows[i] = m
	}
	want, err := ijson.Marshal(rows)
	require.NoError(t, err)
	got, err := ijson.Marshal(rec)
	require.NoError(t, err)
	require.Equal(t, string(want), string(got))
	require.Equal(t, backendLines(t, rows), mustJSON(t, rec))
}
func recordOf(t *testing.T, cols ...arrow.Array) arrow.RecordBatch {
	fields := make([]arrow.Field, len(cols))
	for i, c := range cols {
		fields[i] = arrow.Field{Name: string(rune('a' + i)), Type: c.DataType(), Nullable: true}
	}
	var rows int64
	if len(cols) > 0 {
		rows = int64(cols[0].Len())
	}
	rec := array.NewRecordBatch(arrow.NewSchema(fields, nil), append([]arrow.Array(nil), cols...), rows)
	t.Cleanup(rec.Release)
	return rec
}
func fromJSON(t *testing.T, mem memory.Allocator, dt arrow.DataType, text string) arrow.Array {
	arr, _, err := array.FromJSON(mem, dt, strings.NewReader(text))
	require.NoError(t, err)
	return arr
}
func listOver(t *testing.T, child arrow.Array) arrow.Array {
	offs := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, int32(child.Len())}))
	d := array.NewData(arrow.ListOf(child.DataType()), 1, []*memory.Buffer{nil, offs}, []arrow.ArrayData{child.Data()}, 0, 0)
	defer d.Release()
	return array.NewListData(d)
}
func structOver(t *testing.T, child arrow.Array) arrow.Array {
	d := array.NewData(arrow.StructOf(arrow.Field{Name: "x", Type: child.DataType(), Nullable: true}), child.Len(), []*memory.Buffer{nil}, []arrow.ArrayData{child.Data()}, 0, 0)
	defer d.Release()
	return array.NewStructData(d)
}
func checkAll(t *testing.T, arr arrow.Array) {
	checkSlices(t, arr)
	checkRecordReference(t, recordOf(t, arr))
	for _, nested := range []arrow.Array{listOver(t, arr), structOver(t, arr)} {
		checkReference(t, nested)
		nested.Release()
	}
}
func releaseAll(rs ...interface{ Release() }) {
	for _, r := range rs {
		r.Release()
	}
}
func TestJSONWriterTable(t *testing.T) {
	mem := memory.DefaultAllocator
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	structType := arrow.StructOf(arrow.Field{Name: "z", Type: arrow.BinaryTypes.String, Nullable: true}, arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true}, arrow.Field{Name: "m<&>", Type: arrow.FixedWidthTypes.Boolean, Nullable: true}, arrow.Field{Name: "l", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true}, arrow.Field{Name: "st", Type: arrow.StructOf(arrow.Field{Name: "x", Type: arrow.PrimitiveTypes.Int32, Nullable: true}), Nullable: true})
	cases := []struct {
		name string
		dt   arrow.DataType
		js   string
	}{
		{"null", arrow.Null, `[null,null,null]`},
		{"boolean", arrow.FixedWidthTypes.Boolean, `[true,false,null]`},
		{"int8", arrow.PrimitiveTypes.Int8, `[1,-2,null]`},
		{"int16", arrow.PrimitiveTypes.Int16, `[1,-2,null]`},
		{"int32", arrow.PrimitiveTypes.Int32, `[1,-2,null]`},
		{"int64", arrow.PrimitiveTypes.Int64, `[1,-2,9223372036854775807,null]`},
		{"uint8", arrow.PrimitiveTypes.Uint8, `[1,255,null]`},
		{"uint16", arrow.PrimitiveTypes.Uint16, `[1,255,null]`},
		{"uint32", arrow.PrimitiveTypes.Uint32, `[1,255,null]`},
		{"uint64", arrow.PrimitiveTypes.Uint64, `[1,18446744073709551615,null]`},
		{"float16", arrow.FixedWidthTypes.Float16, `[1.5,-2,null]`},
		{"float32", arrow.PrimitiveTypes.Float32, `[1.5,-2,null]`},
		{"float64", arrow.PrimitiveTypes.Float64, `[1.5,-0,1e-7,1e21,"NaN","+Inf","-Inf",null]`},
		{"date32", arrow.FixedWidthTypes.Date32, `["1970-01-01","1970-01-02",null]`},
		{"date64", arrow.FixedWidthTypes.Date64, `["1970-01-01",null]`},
		{"time32s", arrow.FixedWidthTypes.Time32s, `["00:00:01",null]`},
		{"time32ms", arrow.FixedWidthTypes.Time32ms, `["00:00:01.001",null]`},
		{"time64us", arrow.FixedWidthTypes.Time64us, `["01:02:03.000004",null]`},
		{"time64ns", arrow.FixedWidthTypes.Time64ns, `["01:02:03.000000005",null]`},
		{"duration", arrow.FixedWidthTypes.Duration_s, `["42s",null]`},
		{"timestamp", arrow.FixedWidthTypes.Timestamp_s, `["2023-11-14T22:13:20Z",null]`},
		{"timestamp-tz", &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}, `["2023-11-14T22:13:20.123Z",null]`},
		{"month-interval", arrow.FixedWidthTypes.MonthInterval, `[{"months":1},null]`},
		{"day-time-interval", arrow.FixedWidthTypes.DayTimeInterval, `[{"days":1,"milliseconds":2},null]`},
		{"month-day-nano", arrow.FixedWidthTypes.MonthDayNanoInterval, `[{"months":1,"days":2,"nanoseconds":3},null]`},
		{"decimal128", &arrow.Decimal128Type{Precision: 30, Scale: 2}, `["123.45",null]`},
		{"string", arrow.BinaryTypes.String, `["a<&>","q\"b\\c",null]`},
		{"large-string", arrow.BinaryTypes.LargeString, `["a<&>","q\"b\\c",null]`},
		{"string-view", arrow.BinaryTypes.StringView, `["a<&>","longlonglonglonglonglonglonglonglonglong",null]`},
		{"binary", arrow.BinaryTypes.Binary, `["AQI=",null,""]`},
		{"large-binary", arrow.BinaryTypes.LargeBinary, `["AQI=",null,""]`},
		{"binary-view", arrow.BinaryTypes.BinaryView, `["AQI=",null,""]`},
		{"fixed-size-binary", &arrow.FixedSizeBinaryType{ByteWidth: 4}, `["AAECAw==",null,"/wD/AA=="]`},
		{"list", arrow.ListOf(arrow.BinaryTypes.String), `[["a","b<"],null,[]]`},
		{"large-list", arrow.LargeListOf(arrow.BinaryTypes.String), `[["a"],null,[]]`},
		{"list-view", arrow.ListViewOf(arrow.BinaryTypes.String), `[["c","d"],["a","b"],[],null]`},
		{"large-list-view", arrow.LargeListViewOf(arrow.PrimitiveTypes.Int64), `[[30,40],[10,20],[],null]`},
		{"fixed-size-list", arrow.FixedSizeListOf(2, arrow.BinaryTypes.String), `[["a","b"],null,["c","d"]]`},
		{"nested-list", arrow.ListOf(arrow.ListOf(arrow.PrimitiveTypes.Int64)), `[[[1,2],[]],null,[[3]]]`},
		{"map", arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64), `[[{"key":"b","value":2},{"key":"a<","value":1}],null,[]]`},
		{"struct", structType, `[{"z":"z<0>","a":7,"m<&>":true,"l":["q0"],"st":{"x":5}},null,{"z":null,"a":null,"m<&>":null,"l":[],"st":null}]`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			arr := fromJSON(t, mem, tc.dt, tc.js)
			defer arr.Release()
			checkAll(t, arr)
		})
	}
	t.Run("dictionary", func(t *testing.T) {
		arr, err := array.DictArrayFromJSON(mem, dictType, `[0,1,2,0,null]`, `["zero","two<&>","zero"]`)
		require.NoError(t, err)
		defer arr.Release()
		checkAll(t, arr)
	})
}
func TestJSONWriterRecordEdgeCases(t *testing.T) {
	mem := memory.DefaultAllocator
	int32Field := arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
	cols := []arrow.Array{fromJSON(t, mem, arrow.BinaryTypes.String, `["s0","s1","s2"]`), fromJSON(t, mem, arrow.BinaryTypes.String, `["a0","a1","a2"]`), fromJSON(t, mem, arrow.PrimitiveTypes.Int64, `[10,null,30]`)}
	schema := arrow.NewSchema([]arrow.Field{{Name: "z", Type: arrow.BinaryTypes.String, Nullable: true}, {Name: "a", Type: arrow.BinaryTypes.String, Nullable: true}, {Name: "z", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil)
	rec := array.NewRecordBatch(schema, cols, 3)
	checkRecordReference(t, rec)
	sliced := rec.NewSlice(1, 3)
	checkRecordReference(t, sliced)
	releaseAll(sliced, rec)
	for _, c := range cols {
		c.Release()
	}
	rec = array.NewRecordBatch(int32Field, nil, 0)
	require.Equal(t, "[]", mustJSON(t, rec))
	rec.Release()
	rec = array.NewRecordBatch(arrow.NewSchema(nil, nil), nil, 3)
	checkRecordReference(t, rec)
	rec.Release()
	col := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1,2,3]`)
	for _, rows := range []int64{0, 2} {
		rec = array.NewRecordBatch(int32Field, []arrow.Array{col}, rows)
		checkRecordReference(t, rec)
		rec.Release()
	}
	col.Release()
	dt := &arrow.TimestampType{Unit: arrow.Second, TimeZone: "UTC"}
	b := array.NewTimestampBuilderWithValueStrLayout(mem, dt, "2006/01/02 15:04")
	b.Append(arrow.Timestamp(1700000000))
	ts := b.NewTimestampArray()
	b.Release()
	rec = array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "ts", Type: dt}}, nil), []arrow.Array{ts}, 1)
	require.Equal(t, "[{\"ts\":\"2023-11-14T22:13:20Z\"}\n]", mustJSON(t, rec))
	require.Equal(t, `["2023/11/14 22:13"]`, mustJSON(t, ts))
	releaseAll(rec, ts)
	st := arrow.StructOf(arrow.Field{Name: "i", Type: arrow.PrimitiveTypes.Int64, Nullable: true}, arrow.Field{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true})
	for _, tc := range []struct {
		dt       arrow.DataType
		idx, val string
	}{
		{st, `[0,1,0,null]`, `[{"i":1,"s":"a"},{"i":2,"s":"b"}]`},
		{arrow.FixedWidthTypes.DayTimeInterval, `[1,0,1,null]`, `[{"days":1,"milliseconds":0},{"days":-2,"milliseconds":5}]`},
	} {
		darr, err := array.DictArrayFromJSON(mem, &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: tc.dt}, tc.idx, tc.val)
		require.NoError(t, err)
		checkSlices(t, darr)
		checkRecordReference(t, recordOf(t, darr))
		darr.Release()
	}
}

type jwExtType struct {
	arrow.ExtensionBase
	t reflect.Type
}

func (t *jwExtType) ArrayType() reflect.Type                                         { return t.t }
func (t *jwExtType) ExtensionName() string                                           { return "json_writer_test" }
func (t *jwExtType) ExtensionEquals(o arrow.ExtensionType) bool                      { return o == t }
func (t *jwExtType) Serialize() string                                               { return "" }
func (t *jwExtType) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) { return t, nil }
func newJWExt(arr arrow.Array, obj any) arrow.Array {
	return array.NewExtensionArrayWithStorage(&jwExtType{arrow.ExtensionBase{Storage: arr.DataType()}, reflect.TypeOf(obj)}, arr)
}

type jwLists struct{ array.ExtensionArrayBase }

func (a *jwLists) ListValues() arrow.Array { return a.Storage().(*array.List).ListValues() }
func (a *jwLists) ValueOffsets(i int) (int64, int64) {
	return a.Storage().(*array.List).ValueOffsets(i)
}
func (a *jwLists) GetOneForMarshal(int) any { return "custom" }

type jwStorage struct{ array.ExtensionArrayBase }

type jwExtra struct{ *array.Int32 }
type jwPromoted struct {
	array.ExtensionArrayBase
	jwExtra
}

func (a *jwPromoted) GetOneForMarshal(int) any { return "custom" }

type jwWrap struct{ *array.Int32 }

func (w jwWrap) GetOneForMarshal(int) any { return "override" }

type jwOpaque struct{ arrow.Array }

func (w jwOpaque) GetOneForMarshal(int) any { return "override" }
func TestJSONWriterExternalTypes(t *testing.T) {
	mem := memory.DefaultAllocator
	la := fromJSON(t, mem, arrow.ListOf(arrow.PrimitiveTypes.Int32), `[[42]]`)
	listsArr := newJWExt(la, jwLists{})
	promArr := newJWExt(la.(*array.List).ListValues(), jwPromoted{})
	require.Equal(t, "[{\"a\":\"custom\"}\n]", mustJSON(t, recordOf(t, listsArr)))
	require.Equal(t, "[{\"a\":\"custom\"}\n]", mustJSON(t, recordOf(t, promArr)))
	require.Equal(t, "[[42]]", mustJSON(t, listsArr))
	nested := listOver(t, listsArr)
	require.Equal(t, "[[[42]]]", strings.ReplaceAll(mustJSON(t, nested), "\n", ""))
	ia := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[42]`).(*array.Int32)
	require.Equal(t, "[{\"a\":42}\n]", mustJSON(t, recordOf(t, jwWrap{ia})))
	require.Equal(t, "[{\"a\":42}\n]", mustJSON(t, recordOf(t, jwOpaque{ia})))
	releaseAll(promArr, listsArr, la, ia, nested)
}
func TestJSONWriterBinaryNil(t *testing.T) {
	d := array.NewData(arrow.BinaryTypes.Binary, 1, []*memory.Buffer{nil, memory.NewBufferBytes(make([]byte, 8)), nil}, nil, 0, 0)
	arr := array.NewBinaryData(d)
	require.True(t, arr.Value(0) == nil)
	checkReference(t, arr)
	require.Equal(t, "[{\"a\":\"\"}\n]", mustJSON(t, recordOf(t, arr)))
	releaseAll(arr, d)
	bin := fromJSON(t, memory.DefaultAllocator, arrow.BinaryTypes.Binary, `["",null]`)
	checkReference(t, bin)
	require.Equal(t, "[{\"a\":\"\"}\n,{\"a\":null}\n]", mustJSON(t, recordOf(t, bin)))
	fsb := fromJSON(t, memory.DefaultAllocator, &arrow.FixedSizeBinaryType{ByteWidth: 0}, `[null]`)
	require.Equal(t, "[null]", mustJSON(t, fsb))
	releaseAll(bin, fsb)
}
func TestJSONWriterEmptyBinaryWithoutData(t *testing.T) {
	mem := memory.DefaultAllocator
	for _, tc := range []struct {
		dt      arrow.DataType
		offsets []byte
	}{
		{arrow.BinaryTypes.Binary, make([]byte, 4*arrow.Int32SizeBytes)},
		{arrow.BinaryTypes.LargeBinary, make([]byte, 4*arrow.Int64SizeBytes)},
		{&arrow.FixedSizeBinaryType{ByteWidth: 0}, nil},
	} {
		// none of these arrays has a data buffer
		newArray := func(nulls int, validity *memory.Buffer) arrow.Array {
			buffers := []*memory.Buffer{validity}
			if tc.offsets != nil {
				buffers = append(buffers, memory.NewBufferBytes(tc.offsets))
			}
			d := array.NewData(tc.dt, 3, append(buffers, nil), nil, nulls, 0)
			defer d.Release()
			return array.MakeFromData(d)
		}
		check := func(t *testing.T, arr arrow.Array, want string) {
			defer arr.Release()
			checkSlices(t, arr)
			checkRecordReference(t, recordOf(t, arr))
			got := mustJSON(t, arr)
			require.Equal(t, want, strings.ReplaceAll(got, "\n", ""))
			back := fromJSON(t, mem, arr.DataType(), got)
			defer back.Release()
			require.True(t, array.Equal(arr, back), "got %s, want %s", back, arr)
		}
		t.Run(tc.dt.String(), func(t *testing.T) {
			check(t, newArray(0, nil), `["","",""]`)
			check(t, newArray(0, memory.NewBufferBytes([]byte{0b111})), `["","",""]`)

			arr := newArray(1, memory.NewBufferBytes([]byte{0b101}))
			defer arr.Release()
			check(t, array.NewSlice(arr, 0, 3), `["",null,""]`)
			check(t, array.NewSlice(arr, 1, 3), `[null,""]`)
			check(t, listOver(t, arr), `[["",null,""]]`)
			check(t, structOver(t, arr), `[{"x":""},{"x":null},{"x":""}]`)

			indices := fromJSON(t, mem, arrow.PrimitiveTypes.Int8, `[2,null,0]`)
			defer indices.Release()
			dict := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: indices.DataType(), ValueType: tc.dt}, indices, arr)
			defer dict.Release()
			checkAll(t, dict)
			require.Equal(t, `["",null,""]`, mustJSON(t, dict))

			ext := newJWExt(arr, jwStorage{})
			defer ext.Release()
			checkAll(t, ext)
			require.Equal(t, `["",null,""]`, mustJSON(t, ext))

			runEnds := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1,2,4]`)
			defer runEnds.Release()
			ree := array.NewRunEndEncodedArray(runEnds, arr, 4, 0)
			defer ree.Release()
			checkAll(t, ree)
			require.Equal(t, `["",null,"",""]`, strings.ReplaceAll(mustJSON(t, ree), "\n", ""))

			var buf bytes.Buffer
			require.NoError(t, array.RecordToJSON(recordOf(t, arr), &buf))
			require.Equal(t, "{\"a\":\"\"}\n{\"a\":null}\n{\"a\":\"\"}\n", buf.String())
		})
	}
}
func TestJSONWriterLongStrings(t *testing.T) {
	mem := memory.DefaultAllocator
	base := strings.Repeat("abcdefghijklmnopqrstuvwxyz0123456789 ", 300)[:10240]
	longs := []string{base, "start" + `"quoted"\<&>` + "\u2028" + base[30:], "bad\xff" + base[10:] + "\xc3(" + "\n\t" + base[50:], ""}
	for _, dt := range []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView} {
		t.Run(dt.Name(), func(t *testing.T) {
			b := array.NewBuilder(mem, dt)
			sb := b.(array.StringLikeBuilder)
			sb.AppendValues(longs, nil)
			sb.AppendNull()
			sb.AppendValues(longs, nil)
			arr := b.NewArray()
			b.Release()
			checkSlices(t, arr)
			rec := recordOf(t, arr)
			checkRecordReference(t, rec)
			sub := rec.NewSlice(1, 5)
			checkRecordReference(t, sub)
			mixed := array.NewBuilder(mem, dt)
			mixed.(array.StringLikeBuilder).AppendValues(append(slices.Repeat([]string{"short"}, 64), base), nil)
			mar := mixed.NewArray()
			mixed.Release()
			checkSlices(t, mar)
			checkRecordReference(t, recordOf(t, mar))
			releaseAll(sub, mar, arr)
		})
	}
	t.Run("containers", func(t *testing.T) {
		lb := array.NewStringBuilder(mem)
		lb.AppendValues(longs, nil)
		vals := lb.NewArray()
		lb.Release()
		idx := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[0,1,2,3,0,1]`)
		darr := array.NewDictionaryArray(&arrow.DictionaryType{IndexType: idx.DataType(), ValueType: vals.DataType()}, idx, vals)
		la := listOver(t, vals)
		inner := structOver(t, vals)
		outer := structOver(t, inner)
		checkAll(t, darr)
		checkAll(t, la)
		checkAll(t, outer)
		releaseAll(darr, la, inner, outer, idx, vals)
	})
	t.Run("long-field-name", func(t *testing.T) {
		col := fromJSON(t, mem, arrow.PrimitiveTypes.Int32, `[1]`)
		rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: strings.Repeat("n", 2048), Type: col.DataType()}}, nil), []arrow.Array{col}, 1)
		checkRecordReference(t, rec)
		rec.Release()
		col.Release()
	})
}
func TestJSONWriterNilValueBuffers(t *testing.T) {
	for _, dt := range []arrow.DataType{
		arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date64, arrow.FixedWidthTypes.Time32s, arrow.FixedWidthTypes.Time32ms,
		arrow.FixedWidthTypes.Time64us, arrow.FixedWidthTypes.Time64ns, arrow.FixedWidthTypes.Duration_s, arrow.FixedWidthTypes.Duration_ms,
		arrow.FixedWidthTypes.Duration_us, arrow.FixedWidthTypes.Duration_ns,
	} {
		d := array.NewData(dt, 2, []*memory.Buffer{nil, nil}, nil, 0, 0)
		arr := array.MakeFromData(d)
		require.Equal(t, "[null,null]", mustJSON(t, arr), dt.Name())
		sub := array.NewSlice(arr, 0, 1)
		require.Equal(t, "[null]", mustJSON(t, sub), dt.Name())
		nested := listOver(t, arr)
		require.Equal(t, "[[null,null]\n]", mustJSON(t, nested), dt.Name())
		if dt == arrow.FixedWidthTypes.Date32 {
			rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "c", Type: dt}}, nil), []arrow.Array{arr}, 1)
			require.Panics(t, func() { _, _ = rec.MarshalJSON() })
			rec.Release()
		}
		releaseAll(nested, sub, arr, d)
	}
}
func TestJSONWriterSizeAndBadLengths(t *testing.T) {
	mem := memory.DefaultAllocator
	for _, n := range []int{1000000, math.MaxInt} {
		col := array.NewNull(n)
		rec := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "a", Type: arrow.Null, Nullable: true}}, nil), []arrow.Array{col}, 1)
		got := mustJSON(t, rec)
		require.Equal(t, "[{\"a\":null}\n]", got)
		require.LessOrEqual(t, cap([]byte(got)), 1024)
		releaseAll(rec, col)
	}
	nulls := array.NewNull(1 << 20)
	offs := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 0}))
	ld := array.NewData(arrow.ListOf(arrow.Null), 1, []*memory.Buffer{nil, offs}, []arrow.ArrayData{nulls.Data()}, 0, 0)
	la := array.NewListData(ld)
	got := mustJSON(t, la)
	require.Equal(t, "[[]\n]", got)
	require.LessOrEqual(t, cap([]byte(got)), 1024)
	releaseAll(la, ld, offs, nulls)
	b := array.NewStringBuilder(mem)
	for i := 0; i < 100; i++ {
		b.Append(strings.Repeat("x", 100))
	}
	big := b.NewArray()
	b.Release()
	require.LessOrEqual(t, cap([]byte(mustJSON(t, big))), 64<<10)
	checkRecordReference(t, recordOf(t, big))
	col := array.NewNull(2)
	badOffs := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 5}))
	badLd := array.NewData(arrow.ListOf(arrow.Null), 1, []*memory.Buffer{nil, badOffs}, []arrow.ArrayData{col.Data()}, 0, 0)
	badLa := array.NewListData(badLd)
	require.PanicsWithValue(t, "arrow/array: index out of range", func() { _, _ = badLa.MarshalJSON() })
	releaseAll(badLa, badLd, badOffs, col, big)
}
func TestJSONWriterExtensions(t *testing.T) {
	mem := memory.DefaultAllocator
	jsType, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	require.NoError(t, err)
	for _, tc := range []struct {
		ext arrow.ExtensionType
		js  string
	}{
		{extensions.NewUUIDType(), `["AQEBAQEBAQEBAQEBAQEBAQ==",null]`},
		{extensions.NewBool8Type(), `[1,0,null]`},
		{extensions.NewOpaqueType(arrow.PrimitiveTypes.Int64, "t", "v"), `[5,6,null]`},
		{jsType, `["{\"a\":1}",null]`},
	} {
		storage := fromJSON(t, mem, tc.ext.StorageType(), tc.js)
		arr := array.NewExtensionArrayWithStorage(tc.ext, storage)
		checkSlices(t, arr)
		checkRecordReference(t, recordOf(t, arr))
		la := listOver(t, arr)
		checkReference(t, la)
		releaseAll(la, arr, storage)
	}
}
func TestJSONWriterStringEscaping(t *testing.T) {
	var values []string
	for i := 0; i < 1<<16; i++ {
		values = append(values, string([]byte{byte(i >> 8)}), string([]byte{byte(i >> 8), byte(i)}))
	}
	var all strings.Builder
	for i := 0; i < 128; i++ {
		all.WriteByte(byte(i))
	}
	values = append(values, all.String(), "\u2028", "\u2029", "\u2028\u2029", "a\u2028b\u2029c", "é😀日本",
		string([]byte{0xc0, 0xaf}), string([]byte{0xe0, 0x80, 0xaf}), string([]byte{0xed, 0xa0, 0x80}),
		string([]byte{0xe2, 0x82}), string([]byte{0xf0, 0x9f, 0x98}), string([]byte{0xf4, 0x90, 0x80, 0x80}))
	b := array.NewStringBuilder(memory.DefaultAllocator)
	b.AppendValues(values, nil)
	arr := b.NewArray()
	b.Release()
	vals := make([]any, arr.Len())
	for i := range vals {
		vals[i] = arr.GetOneForMarshal(i)
	}
	want, err := ijson.Marshal(vals)
	require.NoError(t, err)
	require.Equal(t, string(want), mustJSON(t, arr))
	arr.Release()
	n1, n2 := array.NewNull(1), array.NewNull(1)
	fields := []arrow.Field{{Name: "bad\xffname", Type: arrow.Null, Nullable: true}, {Name: "<&>\u2028", Type: arrow.Null, Nullable: true}}
	rec := array.NewRecordBatch(arrow.NewSchema(fields, nil), []arrow.Array{n1, n2}, 1)
	require.Equal(t, backendLines(t, []any{map[string]any{"bad\xffname": nil, "<&>\u2028": nil}}), mustJSON(t, rec))
	rec.Release()
	n1.Release()
	n2.Release()
}
func TestJSONWriterStructConcurrent(t *testing.T) {
	dt := arrow.StructOf(arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true}, arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true})
	rows := strings.TrimSuffix(strings.Repeat(`{"b":"value","a":1},`, 100), ",")
	arr := fromJSON(t, memory.DefaultAllocator, dt, "["+rows+"]")
	want := mustJSON(t, arr)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if got, err := arr.MarshalJSON(); err != nil || !bytes.Equal(got, []byte(want)) {
					t.Errorf("concurrent MarshalJSON mismatch: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	arr.Release()
}

func TestJSONWriterSlicedCapacity(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	hidden := strings.Repeat("x", 1<<20)
	sb := array.NewStringBuilder(mem)
	sb.AppendValues([]string{hidden, "a", "b", hidden}, nil)
	strs := sb.NewArray()
	sb.Release()
	defer strs.Release()

	bb := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
	bb.AppendValues([][]byte{[]byte(hidden), []byte("a"), []byte("bc"), []byte(hidden)}, nil)
	bins := bb.NewArray()
	bb.Release()
	defer bins.Release()
	for _, tc := range []struct {
		arr  arrow.Array
		want string
	}{{strs, `["a","b"]`}, {bins, `["YQ==","YmM="]`}} {
		sub := array.NewSlice(tc.arr, 1, 3)
		defer sub.Release()
		out, err := sub.MarshalJSON()
		require.NoError(t, err)
		require.Equal(t, tc.want, string(out))
		require.Less(t, cap(out), 1024)
	}
}

func TestJSONWriterEscapedCapacity(t *testing.T) {
	b := array.NewStringBuilder(memory.DefaultAllocator)
	for i := 0; i < 4096; i++ {
		b.Append("field<value-with-a-reasonably-long-tail")
	}
	arr := b.NewArray()
	b.Release()
	defer arr.Release()
	var out []byte
	allocs := testing.AllocsPerRun(5, func() {
		var err error
		out, err = arr.MarshalJSON()
		if err != nil {
			t.Fatal(err)
		}
	})
	require.NotEmpty(t, out)
	require.Less(t, allocs, 4.0)
}
