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

package dictutils_test

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/internal/dictutils"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// randomDelta returns up to 40 values, sometimes as a slice of a larger array.
func randomDelta(t *testing.T, r *rand.Rand, mem memory.Allocator, dt arrow.DataType, nulls bool) arrow.Array {
	b := array.NewBuilder(mem, dt)
	defer b.Release()
	for range r.IntN(40) {
		if nulls && r.IntN(4) == 0 {
			b.AppendNull()
			continue
		}
		var v string
		switch dt.ID() {
		case arrow.BOOL:
			v = fmt.Sprint(r.IntN(2) == 0)
		case arrow.STRING, arrow.LARGE_STRING:
			v = "a longer value"[:r.IntN(15)]
		case arrow.BINARY, arrow.LARGE_BINARY, arrow.FIXED_SIZE_BINARY:
			v = "AQID" // base64 of 3 bytes
		default:
			v = fmt.Sprint(r.IntN(200))
		}
		require.NoError(t, b.AppendValueFromString(v))
	}
	arr := b.NewArray()
	if !nulls {
		// Drop the bitmap that builders add, like the IPC reader does.
		bufs := append([]*memory.Buffer{nil}, arr.Data().Buffers()[1:]...)
		data := array.NewData(dt, arr.Len(), bufs, nil, 0, 0)
		arr.Release()
		arr = array.MakeFromData(data)
		data.Release()
	}
	if r.IntN(2) == 0 {
		start := r.IntN(arr.Len() + 1)
		slice := array.NewSlice(arr, int64(start), int64(start+r.IntN(arr.Len()-start+1)))
		arr.Release()
		return slice
	}
	return arr
}

func TestMemoDeltasMatchConcatenate(t *testing.T) {
	for _, dt := range []arrow.DataType{
		arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Uint8, arrow.FixedWidthTypes.Boolean,
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.Binary,
		arrow.BinaryTypes.LargeBinary,
		&arrow.FixedSizeBinaryType{ByteWidth: 3}, &arrow.Decimal128Type{Precision: 10},
	} {
		t.Run(dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			defer mem.AssertSize(t, 0)
			r := rand.New(rand.NewPCG(1, 2))
			for trial := range 100 {
				memo := dictutils.NewMemo()
				var deltas, got, want []arrow.Array
				for i := range 10 {
					// Every other trial has nulls in about a fifth of the deltas.
					delta := randomDelta(t, r, mem, dt, trial%2 == 1 && r.IntN(5) == 0)
					switch {
					case i == 0:
						memo.Add(1, delta.Data())
					case r.IntN(12) == 0:
						memo.AddOrReplace(1, delta.Data())
						for _, d := range deltas {
							d.Release()
						}
						deltas = nil
					default:
						memo.AddDelta(1, delta.Data())
					}
					deltas = append(deltas, delta)
					if r.IntN(3) == 0 {
						continue // leave several deltas pending
					}

					data, err := memo.Dict(1, mem)
					require.NoError(t, err)
					all, err := array.Concatenate(deltas, mem)
					require.NoError(t, err)
					got, want = append(got, array.MakeFromData(data)), append(want, all)
				}
				memo.Clear()
				for _, d := range deltas {
					d.Release()
				}
				// Later deltas and Clear must not change dictionaries still in use.
				for i := range got {
					require.Truef(t, array.Equal(want[i], got[i]), "want %v\ngot  %v", want[i], got[i])
					require.Equal(t, want[i].NullN(), got[i].NullN())
					got[i].Release()
					want[i].Release()
				}
			}
		})
	}
}

// A batch can be read while the reader adds the next delta. Run with -race.
func TestMemoDeltasWhileReading(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)
	r := rand.New(rand.NewPCG(3, 4))
	memo := dictutils.NewMemo()
	var wg sync.WaitGroup
	for i := range 50 {
		delta := randomDelta(t, r, mem, arrow.BinaryTypes.String, false)
		if i == 0 {
			memo.Add(1, delta.Data())
		} else {
			memo.AddDelta(1, delta.Data())
		}
		delta.Release()
		data, err := memo.Dict(1, mem)
		require.NoError(t, err)
		arr := array.MakeFromData(data).(*array.String)
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer arr.Release()
			total := 0
			for i := range arr.Len() {
				total += len(arr.Value(i))
			}
			assert.Equal(t, len(arr.ValueBytes()), total)
		}()
	}
	wg.Wait()
	memo.Clear()
}

func TestMemoUnusualDeltas(t *testing.T) {
	offsets := func(v ...int32) *memory.Buffer {
		return memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(v))
	}
	str := func(n int, bufs ...*memory.Buffer) arrow.ArrayData {
		return array.NewData(arrow.BinaryTypes.String, n, append([]*memory.Buffer{nil}, bufs...), nil, 0, 0)
	}
	abc := memory.NewBufferBytes([]byte("abc"))
	int8s := func(bufs ...*memory.Buffer) arrow.ArrayData {
		return array.NewData(arrow.PrimitiveTypes.Int8, 1, append([]*memory.Buffer{nil}, bufs...), nil, 0, 0)
	}
	hello := str(1, offsets(0, 5), memory.NewBufferBytes([]byte("hello")))

	for _, tt := range []struct {
		name  string
		first arrow.ArrayData
		delta arrow.ArrayData
	}{
		{"no value buffer", hello, str(2, offsets(0, 0, 0), nil)},
		{"offsets not from zero", hello, str(1, offsets(2, 4), memory.NewBufferBytes([]byte("abcd")))},
		{"negative offset", hello, str(1, offsets(-1, 3), abc)},
		{"decreasing offsets", hello, str(1, offsets(3, 1), abc)},
		{"other type", hello, int8s(abc)},
		{"extra buffer", int8s(abc), int8s(abc, memory.NewBufferBytes([]byte("x")))},
		{"unknown null count", hello, array.NewData(arrow.BinaryTypes.String, 1,
			[]*memory.Buffer{nil, offsets(0, 3), abc}, nil, array.UnknownNullCount, 0)},
		{"negative array offset", hello, array.NewData(arrow.BinaryTypes.String, 1,
			[]*memory.Buffer{nil, offsets(0, 3), abc}, nil, 0, -1)},
		{"negative length", hello, str(-1, offsets(0, 3), abc)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Try it as the first delta and on a dictionary that already grew.
			for _, before := range [][]arrow.ArrayData{{tt.first}, {tt.first, tt.first}} {
				memo := dictutils.NewMemo()
				var arrs []arrow.Array
				for i, d := range append(before, tt.delta) {
					if i == 0 {
						memo.Add(1, d)
					} else {
						memo.AddDelta(1, d)
						if i < len(before) {
							_, err := memo.Dict(1, memory.DefaultAllocator)
							require.NoError(t, err)
						}
					}
					arrs = append(arrs, array.MakeFromData(d))
				}
				want, wantErr := array.Concatenate(arrs, memory.DefaultAllocator)
				got, err := memo.Dict(1, memory.DefaultAllocator)
				if wantErr != nil {
					require.EqualError(t, err, wantErr.Error())
					continue
				}
				require.NoError(t, err)
				require.True(t, array.Equal(want, array.MakeFromData(got)))
			}
		})
	}
}
