// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package compute_test

import (
	"context"
	"fmt"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/stretchr/testify/require"
)

type dictTestIndex struct {
	val int64
	ok  bool
}

func buildDictTestStringArray(t *testing.T, mem memory.Allocator, dt arrow.DataType, vals []string, valid []bool) arrow.Array {
	t.Helper()
	b := array.NewBuilder(mem, dt).(interface {
		array.Builder
		AppendString(string)
	})
	defer b.Release()
	for i, v := range vals {
		if valid != nil && !valid[i] {
			b.AppendNull()
		} else {
			b.AppendString(v)
		}
	}
	return b.NewArray()
}

func buildDictTestIndices(t *testing.T, mem memory.Allocator, dt arrow.DataType, indices []dictTestIndex) arrow.Array {
	t.Helper()
	b := array.NewBuilder(mem, dt)
	defer b.Release()
	for _, idx := range indices {
		if !idx.ok {
			b.AppendNull()
			continue
		}
		switch bb := b.(type) {
		case *array.Int8Builder:
			bb.Append(int8(idx.val))
		case *array.Int16Builder:
			bb.Append(int16(idx.val))
		case *array.Int32Builder:
			bb.Append(int32(idx.val))
		case *array.Int64Builder:
			bb.Append(idx.val)
		case *array.Uint8Builder:
			bb.Append(uint8(idx.val))
		case *array.Uint16Builder:
			bb.Append(uint16(idx.val))
		case *array.Uint32Builder:
			bb.Append(uint32(idx.val))
		case *array.Uint64Builder:
			bb.Append(uint64(idx.val))
		default:
			t.Fatalf("unsupported index builder %T", b)
		}
	}
	return b.NewArray()
}

func buildDictTestArray(t *testing.T, mem memory.Allocator, values arrow.Array, idxType arrow.DataType, indices []dictTestIndex) *array.Dictionary {
	t.Helper()
	idx := buildDictTestIndices(t, mem, idxType, indices)
	defer idx.Release()
	dt := &arrow.DictionaryType{IndexType: idxType, ValueType: values.DataType()}
	return array.NewDictionaryArray(dt, idx, values)
}

func summarizeCall(fn func() (compute.Datum, error)) string {
	d, err := fn()
	if err != nil {
		return "ERR:" + err.Error()
	}
	return summarizeDatum(d)
}

func summarizeDatum(d compute.Datum) string {
	defer d.Release()
	var chunks []arrow.Array
	switch dd := d.(type) {
	case *compute.ArrayDatum:
		arr := dd.MakeArray()
		defer arr.Release()
		chunks = []arrow.Array{arr}
	case *compute.ChunkedDatum:
		chunks = dd.Value.Chunks()
	default:
		return fmt.Sprintf("%T", d)
	}
	out := fmt.Sprintf("type=%s chunks=%d", d.(compute.ArrayLikeDatum).Type(), len(chunks))
	for _, arr := range chunks {
		out += fmt.Sprintf(" len=%d nulls=%d [", arr.Len(), arr.NullN())
		for i := 0; i < arr.Len(); i++ {
			if arr.IsNull(i) {
				out += "N,"
			} else {
				out += fmt.Sprintf("%v,", arr.GetOneForMarshal(i))
			}
		}
		out += "]"
	}
	return out
}

func TestDictionaryCastUnusedInvalidValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	checkCast := func(t *testing.T, dict *array.Dictionary, opts *compute.CastOptions) {
		t.Helper()
		got := summarizeCall(func() (compute.Datum, error) {
			return compute.CastDatum(ctx, compute.NewDatumWithoutOwning(dict), opts)
		})
		want := summarizeCall(func() (compute.Datum, error) {
			decoded, err := compute.TakeArray(ctx, dict.Dictionary(), dict.Indices())
			if err != nil {
				return nil, err
			}
			defer decoded.Release()
			out, err := compute.CastArray(ctx, decoded, opts)
			if err != nil {
				return nil, err
			}
			defer out.Release()
			return compute.NewDatum(out), nil
		})
		require.Equal(t, want, got)
	}

	t.Run("unused invalid string succeeds and used invalid matches error", func(t *testing.T) {
		values := buildDictTestStringArray(t, mem, arrow.BinaryTypes.String,
			[]string{"12", "not-a-number", "7", "", "99999999999999999999999999"}, nil)
		defer values.Release()
		validIdx := []dictTestIndex{{0, true}, {2, true}, {0, true}, {2, true}, {0, true}}
		dict := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32, validIdx)
		defer dict.Release()
		opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int32)
		require.Equal(t, "type=int32 chunks=1 len=5 nulls=0 [12,7,12,7,12,]", summarizeCall(func() (compute.Datum, error) {
			return compute.CastDatum(ctx, compute.NewDatumWithoutOwning(dict), opts)
		}))
		checkCast(t, dict, opts)

		usedIdx := []dictTestIndex{{0, true}, {1, true}, {0, true}}
		usedDict := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32, usedIdx)
		defer usedDict.Release()
		checkCast(t, usedDict, opts)
		gotErr := summarizeCall(func() (compute.Datum, error) {
			return compute.CastDatum(ctx, compute.NewDatumWithoutOwning(usedDict), opts)
		})
		require.Contains(t, gotErr, "ERR:")

		overflowIdx := []dictTestIndex{{0, true}, {4, true}, {0, true}}
		overflowDict := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32, overflowIdx)
		defer overflowDict.Release()
		checkCast(t, overflowDict, opts)
	})

	t.Run("unused int64 overflow for int32 succeeds", func(t *testing.T) {
		b := array.NewInt64Builder(mem)
		b.AppendValues([]int64{1, math.MaxInt64, 3}, nil)
		values := b.NewArray()
		b.Release()
		defer values.Release()
		opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int32)

		unused := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32,
			[]dictTestIndex{{0, true}, {2, true}, {0, true}, {2, true}})
		defer unused.Release()
		checkCast(t, unused, opts)

		used := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32,
			[]dictTestIndex{{0, true}, {1, true}, {0, true}})
		defer used.Release()
		checkCast(t, used, opts)
	})

	t.Run("unused invalid float succeeds", func(t *testing.T) {
		values := buildDictTestStringArray(t, mem, arrow.BinaryTypes.String,
			[]string{"1.5", "bad", "-2.25", ""}, nil)
		defer values.Release()
		opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Float64)
		unused := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32,
			[]dictTestIndex{{0, true}, {2, true}, {0, true}, {2, true}})
		defer unused.Release()
		checkCast(t, unused, opts)
		used := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int64,
			[]dictTestIndex{{0, true}, {1, true}, {2, true}})
		defer used.Release()
		checkCast(t, used, opts)
	})

	t.Run("extension values", func(t *testing.T) {
		strs := buildDictTestStringArray(t, mem, arrow.BinaryTypes.String, []string{"a", "b"}, nil)
		defer strs.Release()
		views, err := compute.CastArray(ctx, strs, compute.SafeCastOptions(arrow.BinaryTypes.StringView))
		require.NoError(t, err)
		defer views.Release()
		for _, storage := range []arrow.Array{strs, views} {
			ext := array.NewExtensionArrayWithStorage(extensions.NewOpaqueType(storage.DataType(), "t", "v"), storage)
			dict := buildDictTestArray(t, mem, ext, arrow.PrimitiveTypes.Int32,
				[]dictTestIndex{{0, true}, {1, true}, {0, true}})
			checkCast(t, dict, compute.SafeCastOptions(arrow.BinaryTypes.String))
			dict.Release()
			ext.Release()
		}
	})

	t.Run("all index types and slices", func(t *testing.T) {
		values := buildDictTestStringArray(t, mem, arrow.BinaryTypes.LargeString,
			[]string{"11", "bad-unused", "22", "33"}, nil)
		defer values.Release()
		idx := []dictTestIndex{{0, true}, {2, true}, {-1, false}, {0, true}, {3, true}, {2, true}}
		for _, idxType := range []arrow.DataType{
			arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
			arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Uint64,
		} {
			dict := buildDictTestArray(t, mem, values, idxType, idx)
			opts := compute.SafeCastOptions(arrow.PrimitiveTypes.Int64)
			checkCast(t, dict, opts)
			sliced := array.NewSlice(dict, 1, 5)
			checkCast(t, sliced.(*array.Dictionary), opts)
			sliced.Release()
			dict.Release()
		}
	})
}

func TestDictionaryLiftedOperationsMatchDecoded(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(context.Background(), mem)

	valueSets := []struct {
		dt     arrow.DataType
		values []string
		valid  []bool
	}{
		{arrow.BinaryTypes.String, []string{"alpha", "Beta", "gamma", "", "unused-\xff-bad"}, []bool{true, true, true, true, true}},
		{arrow.BinaryTypes.String, []string{"alpha", "Beta", "unused-null", "gamma", ""}, []bool{true, true, false, true, true}},
		{arrow.BinaryTypes.LargeString, []string{"alpha", "Beta", "gamma", "", "unused-\xff-bad"}, nil},
		{arrow.BinaryTypes.Binary, []string{"alpha", "Beta", "\xff\xfe", "", "unused"}, nil},
		{arrow.BinaryTypes.LargeBinary, []string{"alpha", "Beta", "gamma", "", "unused"}, nil},
	}
	idxTypes := []arrow.DataType{
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint16,
	}
	indices := []dictTestIndex{
		{0, true}, {1, true}, {-1, false}, {2, true}, {0, true}, {3, true}, {4, true},
		{1, true}, {0, true}, {2, true}, {3, true}, {0, true},
	}
	indexOps := []struct {
		fn   string
		opts compute.FunctionOptions
	}{
		{"starts_with", &compute.MatchSubstringOptions{Pattern: "al"}},
		{"starts_with", &compute.MatchSubstringOptions{Pattern: "AL", IgnoreCase: true}},
		{"ends_with", &compute.MatchSubstringOptions{Pattern: "a"}},
		{"ends_with", &compute.MatchSubstringOptions{Pattern: "A", IgnoreCase: true}},
		{"match_substring", &compute.MatchSubstringOptions{Pattern: "pha"}},
		{"match_substring", &compute.MatchSubstringOptions{Pattern: "PH", IgnoreCase: true}},
		{"match_substring", &compute.MatchSubstringOptions{Pattern: "\xff"}},
		{"match_substring", &compute.MatchSubstringOptions{Pattern: "\xff", IgnoreCase: true}},
		{"utf8_length", nil},
		{"binary_length", nil},
		{"utf8_upper", nil},
		{"utf8_lower", nil},
	}
	compareOps := []string{"equal", "not_equal", "less", "less_equal", "greater", "greater_equal"}
	scalars := []scalar.Scalar{
		scalar.MakeScalar("alpha"), scalar.MakeScalar("ALPHA"), scalar.MakeScalar(""),
		scalar.MakeScalar("gamma"), scalar.MakeScalar("zzz"), scalar.MakeScalar("\xff\xfe"),
		scalar.MakeNullScalar(arrow.BinaryTypes.String),
	}

	checkAgainstDecoded := func(t *testing.T, cctx context.Context, dict *array.Dictionary, fn func(context.Context, compute.Datum) (compute.Datum, error)) {
		t.Helper()
		got := summarizeCall(func() (compute.Datum, error) {
			return fn(cctx, compute.NewDatumWithoutOwning(dict))
		})
		want := summarizeCall(func() (compute.Datum, error) {
			decoded, err := compute.TakeArray(ctx, dict.Dictionary(), dict.Indices())
			if err != nil {
				return nil, err
			}
			defer decoded.Release()
			return fn(cctx, compute.NewDatumWithoutOwning(decoded))
		})
		require.Equal(t, want, got)
	}

	for _, vs := range valueSets {
		values := buildDictTestStringArray(t, mem, vs.dt, vs.values, vs.valid)
		for _, idxType := range idxTypes {
			dict := buildDictTestArray(t, mem, values, idxType, indices)
			for _, op := range indexOps {
				op := op
				t.Run(fmt.Sprintf("%s/%s/%s", vs.dt, idxType, op.fn), func(t *testing.T) {
					checkAgainstDecoded(t, ctx, dict, func(c context.Context, d compute.Datum) (compute.Datum, error) {
						return compute.CallFunction(c, op.fn, op.opts, d)
					})
				})
			}
			for _, cmp := range compareOps {
				for _, sc := range scalars {
					for _, scalarFirst := range []bool{false, true} {
						cmp, sc, scalarFirst := cmp, sc, scalarFirst
						checkAgainstDecoded(t, ctx, dict, func(c context.Context, d compute.Datum) (compute.Datum, error) {
							sd := compute.NewDatumWithoutOwning(sc)
							if scalarFirst {
								return compute.CallFunction(c, cmp, nil, sd, d)
							}
							return compute.CallFunction(c, cmp, nil, d, sd)
						})
					}
				}
			}
			// Sliced dictionary.
			sliced := array.NewSlice(dict, 2, 11).(*array.Dictionary)
			checkAgainstDecoded(t, ctx, sliced, func(c context.Context, d compute.Datum) (compute.Datum, error) {
				return compute.StartsWith(c, compute.MatchSubstringOptions{Pattern: "al"}, d)
			})
			// Forced row-wise/chunked fallback with a small chunk size.
			ectx := compute.DefaultExecCtx()
			ectx.ChunkSize = 3
			smallCtx := compute.SetExecCtx(ctx, ectx)
			checkAgainstDecoded(t, smallCtx, dict, func(c context.Context, d compute.Datum) (compute.Datum, error) {
				return compute.CallFunction(c, "match_substring", &compute.MatchSubstringOptions{Pattern: "a"}, d)
			})
			// Out-of-bounds index must fall back and report the take error.
			badIdx := buildDictTestArray(t, mem, values, idxType, []dictTestIndex{{0, true}, {99, true}, {0, true}})
			checkAgainstDecoded(t, ctx, badIdx, func(c context.Context, d compute.Datum) (compute.Datum, error) {
				return compute.StartsWith(c, compute.MatchSubstringOptions{Pattern: "al"}, d)
			})
			badIdx.Release()
			// K >= N: values are not smaller than the number of rows.
			bigDict := buildDictTestArray(t, mem, values, idxType, []dictTestIndex{{0, true}, {1, true}, {2, true}})
			checkAgainstDecoded(t, ctx, bigDict, func(c context.Context, d compute.Datum) (compute.Datum, error) {
				return compute.StartsWith(c, compute.MatchSubstringOptions{Pattern: "alpha"}, d)
			})
			bigDict.Release()
			sliced.Release()
			dict.Release()
		}
		values.Release()
	}

	t.Run("unused invalid utf8 succeeds for lifted utf8 case functions", func(t *testing.T) {
		values := buildDictTestStringArray(t, mem, arrow.BinaryTypes.String, []string{"ok", "\xffbad"}, nil)
		defer values.Release()
		dict := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32,
			[]dictTestIndex{{0, true}, {0, true}, {0, true}})
		defer dict.Release()
		got := summarizeCall(func() (compute.Datum, error) {
			return compute.CallFunction(ctx, "utf8_upper", nil, compute.NewDatumWithoutOwning(dict))
		})
		require.Equal(t, "type=utf8 chunks=1 len=3 nulls=0 [OK,OK,OK,]", got)

		used := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32,
			[]dictTestIndex{{0, true}, {1, true}, {0, true}})
		defer used.Release()
		checkAgainstDecoded(t, ctx, used, func(c context.Context, d compute.Datum) (compute.Datum, error) {
			return compute.CallFunction(c, "utf8_upper", nil, d)
		})
	})

	t.Run("chunked dictionary input falls back", func(t *testing.T) {
		values := buildDictTestStringArray(t, mem, arrow.BinaryTypes.String, []string{"alpha", "beta", "gamma"}, nil)
		defer values.Release()
		chunk1 := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32, []dictTestIndex{{0, true}, {1, true}, {0, true}})
		chunk2 := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32, []dictTestIndex{{2, true}, {0, true}, {2, true}})
		defer chunk1.Release()
		defer chunk2.Release()
		chunked := arrow.NewChunked(chunk1.DataType(), []arrow.Array{chunk1, chunk2})
		defer chunked.Release()
		got := summarizeCall(func() (compute.Datum, error) {
			return compute.StartsWith(ctx, compute.MatchSubstringOptions{Pattern: "al"}, compute.NewDatumWithoutOwning(chunked))
		})
		dec1, err := compute.TakeArray(ctx, chunk1.Dictionary(), chunk1.Indices())
		require.NoError(t, err)
		defer dec1.Release()
		dec2, err := compute.TakeArray(ctx, chunk2.Dictionary(), chunk2.Indices())
		require.NoError(t, err)
		defer dec2.Release()
		decChunked := arrow.NewChunked(dec1.DataType(), []arrow.Array{dec1, dec2})
		defer decChunked.Release()
		want := summarizeCall(func() (compute.Datum, error) {
			return compute.StartsWith(ctx, compute.MatchSubstringOptions{Pattern: "al"}, compute.NewDatumWithoutOwning(decChunked))
		})
		require.Equal(t, want, got)
	})

	t.Run("fixed size binary dictionary comparisons", func(t *testing.T) {
		fsb := &arrow.FixedSizeBinaryType{ByteWidth: 3}
		b := array.NewFixedSizeBinaryBuilder(mem, fsb)
		b.Append([]byte("abc"))
		b.Append([]byte("abd"))
		b.Append([]byte("zzz"))
		values := b.NewArray()
		b.Release()
		defer values.Release()
		dict := buildDictTestArray(t, mem, values, arrow.PrimitiveTypes.Int32,
			[]dictTestIndex{{0, true}, {1, true}, {-1, false}, {2, true}, {0, true}, {1, true}})
		defer dict.Release()
		for _, val := range [][]byte{[]byte("abc"), []byte("abd"), []byte("zzz")} {
			sc, err := scalar.MakeScalarParam(val, fsb)
			require.NoError(t, err)
			for _, fn := range compareOps {
				for _, scalarFirst := range []bool{false, true} {
					fn, scalarFirst := fn, scalarFirst
					checkAgainstDecoded(t, ctx, dict, func(c context.Context, d compute.Datum) (compute.Datum, error) {
						sd := compute.NewDatumWithoutOwning(sc)
						if scalarFirst {
							return compute.CallFunction(c, fn, nil, sd, d)
						}
						return compute.CallFunction(c, fn, nil, d, sd)
					})
				}
			}
		}
	})
}

func BenchmarkDictionaryValues(b *testing.B) {
	const rows = 16384
	values := []string{"100", "200", "300", "400", "500", "600", "700", "800"}
	dt := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	bldr := array.NewDictionaryBuilder(memory.DefaultAllocator, dt).(*array.BinaryDictionaryBuilder)
	defer bldr.Release()
	for i := range rows {
		require.NoError(b, bldr.AppendString(values[i%len(values)]))
	}
	dict := bldr.NewDictionaryArray()
	defer dict.Release()
	input := compute.NewDatumWithoutOwning(dict)

	for _, bm := range []struct {
		name string
		fn   func(context.Context) (compute.Datum, error)
	}{
		{"cast to int32", func(ctx context.Context) (compute.Datum, error) {
			return compute.CastDatum(ctx, input, compute.SafeCastOptions(arrow.PrimitiveTypes.Int32))
		}},
		{"match_substring", func(ctx context.Context) (compute.Datum, error) {
			return compute.MatchSubstring(ctx, compute.MatchSubstringOptions{Pattern: "50"}, input)
		}},
		{"equal", func(ctx context.Context) (compute.Datum, error) {
			return compute.CallFunction(ctx, "equal", nil, input, compute.NewDatumWithoutOwning(scalar.MakeScalar("500")))
		}},
	} {
		b.Run(bm.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				out, err := bm.fn(context.Background())
				if err != nil {
					b.Fatal(err)
				}
				out.Release()
			}
		})
	}
}
