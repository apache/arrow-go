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

package encoding_test

import (
	"encoding/binary"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/encoding"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/stretchr/testify/require"
)

type deltaTypedEncoder[T int32 | int64] interface {
	encoding.TypedEncoder
	Put([]T)
}

type deltaTypedDecoder[T int32 | int64] interface {
	encoding.TypedDecoder
	Decode([]T) (int, error)
}

func deltaColumn[T int32 | int64]() (parquet.Type, *schema.Column) {
	var zero T
	if _, ok := any(zero).(int32); ok {
		return parquet.Types.Int32, schema.NewColumn(schema.NewInt32Node("c", parquet.Repetitions.Required, -1), 0, 0)
	}
	return parquet.Types.Int64, schema.NewColumn(schema.NewInt64Node("c", parquet.Repetitions.Required, -1), 0, 0)
}

func encodeDeltaPage[T int32 | int64](t testing.TB, vals []T) []byte {
	t.Helper()
	typ, descr := deltaColumn[T]()
	enc := encoding.NewEncoder(typ, parquet.Encodings.DeltaBinaryPacked, false, descr, memory.DefaultAllocator).(deltaTypedEncoder[T])
	defer enc.Release()
	enc.Put(vals)
	buf, err := enc.FlushValues()
	require.NoError(t, err)
	defer buf.Release()
	return append([]byte(nil), buf.Bytes()...)
}

func encodeLevelsPage(t testing.TB, encType parquet.Encoding, maxLvl int16, lvls []int16) []byte {
	t.Helper()
	prefix := 0
	if encType == parquet.Encodings.RLE {
		prefix = 4
	}
	buf := make([]byte, prefix+encoding.LevelEncodingMaxBufferSize(encType, maxLvl, len(lvls)))
	var enc encoding.LevelEncoder
	enc.Init(encType, maxLvl, utils.NewWriterAtBuffer(buf[prefix:]))
	n, err := enc.Encode(lvls)
	require.NoError(t, err)
	require.Equal(t, len(lvls), n)
	if encType == parquet.Encodings.RLE {
		binary.LittleEndian.PutUint32(buf[:4], uint32(enc.Len()))
		return buf[:4+enc.Len()]
	}
	return buf
}

func testDeltaBitPackDecoderReuse[T int32 | int64](t *testing.T, pages [][]T, partialPage, partialLen int) {
	encoded := make([][]byte, len(pages))
	for i, p := range pages {
		encoded[i] = encodeDeltaPage(t, p)
	}

	typ, descr := deltaColumn[T]()
	reused := encoding.NewDecoder(typ, parquet.Encodings.DeltaBinaryPacked, descr, memory.DefaultAllocator).(deltaTypedDecoder[T])

	// Partially decode a page so leftover bits remain buffered before switching pages.
	require.NoError(t, reused.SetData(len(pages[partialPage]), encoded[partialPage]))
	partial := make([]T, partialLen)
	n, err := reused.Decode(partial)
	require.NoError(t, err)
	require.Equal(t, partialLen, n)
	require.Equal(t, pages[partialPage][:partialLen], partial)

	for i, want := range pages {
		require.NoError(t, reused.SetData(len(want), encoded[i]))
		got := make([]T, len(want))
		n, err := reused.Decode(got)
		require.NoError(t, err)
		require.Equal(t, len(want), n)
		require.Equal(t, want, got)
	}
}

func TestDeltaBitPackDecoderReuseAcrossPages(t *testing.T) {
	t.Run("int32", func(t *testing.T) {
		wide := make([]int32, 317)
		for i := range wide {
			wide[i] = int32((i*37)%10000 - 5000 + i*13)
		}
		pages := [][]int32{
			{10, 12, 14, 16, 18, 20, 22, 24, 26},
			{1000, 995, 1003, 990, 1050, 900, 1200, 1199, 1198, 1250, 1251, 1252, 1253},
			wide,
			{-42},
		}
		testDeltaBitPackDecoderReuse(t, pages, 2, 19)
	})

	t.Run("int64", func(t *testing.T) {
		wide := make([]int64, 275)
		for i := range wide {
			wide[i] = int64(i)*1000003 - int64((i%11)*99991)
		}
		pages := [][]int64{
			{1 << 40, (1 << 40) + 7, (1 << 40) + 14, (1 << 40) + 21},
			wide,
			{0, -1, 1, -1 << 35, 1 << 35, 5},
		}
		testDeltaBitPackDecoderReuse(t, pages, 1, 13)
	})
}

func TestLevelDecoderReuseAcrossPages(t *testing.T) {
	type levelPage struct {
		maxLvl int16
		lvls   []int16
	}
	wide := make([]int16, 137)
	for i := range wide {
		wide[i] = int16((i*5 + 1) % 8)
	}
	pages := []levelPage{
		{maxLvl: 1, lvls: []int16{1, 0, 1, 1, 0, 1, 0, 0, 1, 1, 1, 0, 1}},
		{maxLvl: 3, lvls: []int16{0, 1, 2, 3, 3, 2, 1, 0, 3, 1, 2, 0, 3, 3, 3, 3, 2, 1, 0}},
		{maxLvl: 7, lvls: wide},
		{maxLvl: 1, lvls: []int16{0, 0, 0, 0, 1, 1, 1, 1, 0}},
	}

	assertPage := func(t *testing.T, dec *encoding.LevelDecoder, p levelPage) {
		t.Helper()
		got := make([]int16, len(p.lvls))
		n, maxCount, err := dec.Decode(got)
		require.NoError(t, err)
		require.Equal(t, len(p.lvls), n)
		require.Equal(t, p.lvls, got)
		require.Equal(t, int64(countLevels(p.lvls, p.maxLvl)), maxCount)
	}

	for _, mode := range []string{"RLE", "BitPacked", "SetDataV2"} {
		t.Run(mode, func(t *testing.T) {
			var dec encoding.LevelDecoder
			setPage := func(p levelPage) {
				switch mode {
				case "RLE":
					raw := encodeLevelsPage(t, parquet.Encodings.RLE, p.maxLvl, p.lvls)
					_, err := dec.SetData(parquet.Encodings.RLE, p.maxLvl, len(p.lvls), raw)
					require.NoError(t, err)
				case "BitPacked":
					raw := encodeLevelsPage(t, parquet.Encodings.BitPacked, p.maxLvl, p.lvls)
					_, err := dec.SetData(parquet.Encodings.BitPacked, p.maxLvl, len(p.lvls), raw)
					require.NoError(t, err)
				case "SetDataV2":
					raw := encodeLevelsPage(t, parquet.Encodings.RLE, p.maxLvl, p.lvls)[4:]
					require.NoError(t, dec.SetDataV2(int32(len(raw)), p.maxLvl, len(p.lvls), raw))
				}
			}

			// Partial decode on page 2 to leave buffered state before resetting.
			setPage(pages[2])
			partial := make([]int16, 11)
			n, _, err := dec.Decode(partial)
			require.NoError(t, err)
			require.Equal(t, len(partial), n)
			require.Equal(t, pages[2].lvls[:len(partial)], partial)

			for _, p := range pages {
				setPage(p)
				assertPage(t, &dec, p)
			}
		})
	}

	t.Run("SwitchEncodingsAndRecover", func(t *testing.T) {
		var dec encoding.LevelDecoder
		rleRaw := encodeLevelsPage(t, parquet.Encodings.RLE, pages[0].maxLvl, pages[0].lvls)
		bpRaw := encodeLevelsPage(t, parquet.Encodings.BitPacked, pages[1].maxLvl, pages[1].lvls)
		v2Raw := encodeLevelsPage(t, parquet.Encodings.RLE, pages[2].maxLvl, pages[2].lvls)[4:]

		_, err := dec.SetData(parquet.Encodings.RLE, pages[0].maxLvl, len(pages[0].lvls), rleRaw)
		require.NoError(t, err)
		assertPage(t, &dec, pages[0])

		_, err = dec.SetData(parquet.Encodings.BitPacked, pages[1].maxLvl, len(pages[1].lvls), bpRaw)
		require.NoError(t, err)
		assertPage(t, &dec, pages[1])

		require.NoError(t, dec.SetDataV2(int32(len(v2Raw)), pages[2].maxLvl, len(pages[2].lvls), v2Raw))
		assertPage(t, &dec, pages[2])

		// Corrupt page followed by a valid RLE page must still decode cleanly.
		_, err = dec.SetData(parquet.Encodings.RLE, pages[0].maxLvl, len(pages[0].lvls), []byte{0x01})
		require.Error(t, err)

		_, err = dec.SetData(parquet.Encodings.RLE, pages[0].maxLvl, len(pages[0].lvls), rleRaw)
		require.NoError(t, err)
		assertPage(t, &dec, pages[0])
	})
}

func TestRleBooleanDecoderReuseAcrossPages(t *testing.T) {
	mixed := make([]bool, 131)
	for i := range mixed {
		mixed[i] = i%3 == 0 || i%7 == 0
	}
	pages := [][]bool{
		{true, false, true, true, false, false, true},
		mixed,
		{false, false, false, false, false, false, false, false, false, false, true},
		{true},
	}

	encoded := make([][]byte, len(pages))
	for i, p := range pages {
		encoded[i] = encodeRleBooleanValues(t, p)
	}

	descr := schema.NewColumn(schema.NewBooleanNode("b", parquet.Repetitions.Required, -1), 0, 0)
	reused := encoding.NewDecoder(parquet.Types.Boolean, parquet.Encodings.RLE, descr, memory.DefaultAllocator).(encoding.BooleanDecoder)

	// Partial decode on page 1 to leave buffered bits before switching pages.
	require.NoError(t, reused.SetData(len(pages[1]), encoded[1]))
	partial := make([]bool, 13)
	n, err := reused.Decode(partial)
	require.NoError(t, err)
	require.Equal(t, len(partial), n)
	require.Equal(t, pages[1][:len(partial)], partial)

	for i, want := range pages {
		require.NoError(t, reused.SetData(len(want), encoded[i]))
		got := make([]bool, len(want))
		n, err := reused.Decode(got)
		require.NoError(t, err)
		require.Equal(t, len(want), n)
		require.Equal(t, want, got)
	}
}

func benchDeltaBitPackMultiPage[T int32 | int64](b *testing.B, vals []T) {
	encoded := encodeDeltaPage(b, vals)
	typ, descr := deltaColumn[T]()
	dec := encoding.NewDecoder(typ, parquet.Encodings.DeltaBinaryPacked, descr, memory.DefaultAllocator).(deltaTypedDecoder[T])
	out := make([]T, len(vals))

	if err := dec.SetData(len(vals), encoded); err != nil {
		b.Fatal(err)
	}
	if _, err := dec.Decode(out); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		if err := dec.SetData(len(vals), encoded); err != nil {
			b.Fatal(err)
		}
		if _, err := dec.Decode(out); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDeltaBitPackDecoderMultiPage(b *testing.B) {
	const pageSize = 256
	b.Run("Int32", func(b *testing.B) {
		vals := make([]int32, pageSize)
		for i := range vals {
			vals[i] = int32(i*17 + (i % 7))
		}
		benchDeltaBitPackMultiPage(b, vals)
	})
	b.Run("Int64", func(b *testing.B) {
		vals := make([]int64, pageSize)
		for i := range vals {
			vals[i] = int64(i)*100003 + int64(i%11)
		}
		benchDeltaBitPackMultiPage(b, vals)
	})
}

func BenchmarkLevelDecoderMultiPage(b *testing.B) {
	const pageSize = 256
	lvls := make([]int16, pageSize)
	for i := range lvls {
		lvls[i] = int16(i % 4)
	}
	rleRaw := encodeLevelsPage(b, parquet.Encodings.RLE, 3, lvls)
	bpRaw := encodeLevelsPage(b, parquet.Encodings.BitPacked, 3, lvls)
	v2Raw := rleRaw[4:]

	cases := []struct {
		name string
		set  func(*encoding.LevelDecoder) error
	}{
		{"RLE", func(d *encoding.LevelDecoder) error {
			_, err := d.SetData(parquet.Encodings.RLE, 3, pageSize, rleRaw)
			return err
		}},
		{"BitPacked", func(d *encoding.LevelDecoder) error {
			_, err := d.SetData(parquet.Encodings.BitPacked, 3, pageSize, bpRaw)
			return err
		}},
		{"V2", func(d *encoding.LevelDecoder) error {
			return d.SetDataV2(int32(len(v2Raw)), 3, pageSize, v2Raw)
		}},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var dec encoding.LevelDecoder
			out := make([]int16, pageSize)
			if err := tc.set(&dec); err != nil {
				b.Fatal(err)
			}
			if _, _, err := dec.Decode(out); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			for b.Loop() {
				if err := tc.set(&dec); err != nil {
					b.Fatal(err)
				}
				if _, _, err := dec.Decode(out); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func encodeDeltaBytesPage(t testing.TB, kind parquet.Encoding, values []parquet.ByteArray) []byte {
	t.Helper()
	enc := encoding.NewEncoder(parquet.Types.ByteArray, kind, false, nil, memory.DefaultAllocator).(encoding.ByteArrayEncoder)
	defer enc.Release()
	enc.Put(values)
	buf, err := enc.FlushValues()
	require.NoError(t, err)
	defer buf.Release()
	return append([]byte(nil), buf.Bytes()...)
}

func BenchmarkDeltaBytesSetDataMultiPage(b *testing.B) {
	for _, kind := range []parquet.Encoding{parquet.Encodings.DeltaLengthByteArray, parquet.Encodings.DeltaByteArray} {
		b.Run(kind.String(), func(b *testing.B) {
			values := make([]parquet.ByteArray, 256)
			for i := range values {
				values[i] = parquet.ByteArray("shared-prefix-value"[:10+i%10])
			}
			data := encodeDeltaBytesPage(b, kind, values)
			dec := encoding.NewDecoder(parquet.Types.ByteArray, kind, nil, memory.DefaultAllocator)
			require.NoError(b, dec.SetData(len(values), data))
			b.ReportAllocs()
			for b.Loop() {
				if err := dec.SetData(len(values), data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestDeltaBytesMultiPage(t *testing.T) {
	for _, kind := range []parquet.Encoding{parquet.Encodings.DeltaLengthByteArray, parquet.Encodings.DeltaByteArray} {
		t.Run(kind.String(), func(t *testing.T) {
			dec := encoding.NewDecoder(parquet.Types.ByteArray, kind, nil, memory.DefaultAllocator).(encoding.ByteArrayDecoder)
			for _, size := range []int{257, 1, 33, 512} {
				values := make([]parquet.ByteArray, size)
				for i := range values {
					values[i] = parquet.ByteArray("shared-prefix-value"[:1+(i+size)%19])
				}
				data := encodeDeltaBytesPage(t, kind, values)
				require.NoError(t, dec.SetData(size, data))
				got := make([]parquet.ByteArray, size)
				n, err := dec.Decode(got)
				require.NoError(t, err)
				require.Equal(t, size, n)
				require.Equal(t, values, got)
				require.Zero(t, dec.ValuesLeft())
			}
		})
	}
}
