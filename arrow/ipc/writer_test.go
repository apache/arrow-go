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
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/internal/flatbuf"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

type failingPayloadWriter struct {
	err       error
	closeErr  error
	failAfter int
	payloads  int
	closeCall int
}

type shortWriteWriter struct{}

type failingCompressor struct {
	err      error
	closeErr error
}

func (failingCompressor) MaxCompressedLen(n int) int { return n }
func (failingCompressor) Reset(io.Writer)            {}
func (f failingCompressor) Write(p []byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	return len(p), nil
}
func (f failingCompressor) Close() error { return f.closeErr }
func (failingCompressor) Type() flatbuf.CompressionType {
	return flatbuf.CompressionTypeZSTD
}

type failingWriter struct {
	err error
}

type closeFailWriter struct {
	bytes.Buffer
	err  error
	fail bool
}

func (w *closeFailWriter) Write(p []byte) (int, error) {
	if w.fail {
		return 0, w.err
	}

	return w.Buffer.Write(p)
}

func (shortWriteWriter) Write(p []byte) (int, error) {
	return len(p) - 1, io.ErrShortWrite
}

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestPayloadWriteRejectsShortWrites(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := array.NewRecordBuilder(mem, arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int8}}, nil))
	bldr.Field(0).(*array.Int8Builder).Append(1)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	payload, err := GetRecordBatchPayload(rec, WithAllocator(mem))
	require.NoError(t, err)
	defer payload.Release()

	_, err = payload.WritePayload(shortWriteWriter{})
	require.ErrorIs(t, err, io.ErrShortWrite)
}

func (w *failingPayloadWriter) Start() error { return nil }
func (w *failingPayloadWriter) WritePayload(Payload) error {
	w.payloads++
	if w.failAfter == 0 || w.payloads >= w.failAfter {
		return w.err
	}
	return nil
}
func (w *failingPayloadWriter) Close() error {
	w.closeCall++
	return w.closeErr
}

func TestWriterCloseFailureIsTerminal(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	want := errors.New("close failed")
	payloadWriter := &failingPayloadWriter{closeErr: want}
	writer := NewWriterWithPayloadWriter(payloadWriter, WithSchema(schema))

	require.ErrorIs(t, writer.Close(), want)
	require.ErrorIs(t, writer.Close(), want)
	require.Equal(t, 1, payloadWriter.closeCall)
}

func TestWriterCloseReleasesRecordEncoder(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	record := builder.NewRecordBatch()
	defer record.Release()

	var output bytes.Buffer
	writer := NewWriter(&output, WithSchema(schema))
	require.NoError(t, writer.Write(record))
	require.NotNil(t, writer.encoder)

	require.NoError(t, writer.Close())
	require.Nil(t, writer.encoder)
}

func TestWriterCloseAfterFailureReleasesRecordEncoder(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	record := builder.NewRecordBatch()
	defer record.Release()

	want := errors.New("payload failed")
	payloadWriter := &failingPayloadWriter{err: want, failAfter: 2}
	writer := NewWriterWithPayloadWriter(payloadWriter, WithSchema(schema))
	require.ErrorIs(t, writer.Write(record), want)
	require.NotNil(t, writer.encoder)

	require.ErrorIs(t, writer.Close(), want)
	require.Nil(t, writer.encoder)
}

func TestFileWriterCloseFailureIsTerminal(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	want := errors.New("write failed")
	writer, err := NewFileWriter(failingWriter{err: want}, WithSchema(schema))
	require.NoError(t, err)

	require.ErrorIs(t, writer.Close(), want)
	require.ErrorIs(t, writer.Close(), want)
}

func TestFileWriterCloseReleasesRecordEncoder(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	record := builder.NewRecordBatch()
	defer record.Release()

	var output bytes.Buffer
	writer, err := NewFileWriter(&output, WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NotNil(t, writer.encoder)

	require.NoError(t, writer.Close())
	require.Nil(t, writer.encoder)
}

func TestFileWriterCloseFailureReleasesRecordEncoder(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	record := builder.NewRecordBatch()
	defer record.Release()

	want := errors.New("close failed")
	output := &closeFailWriter{err: want}
	writer, err := NewFileWriter(output, WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, writer.Write(record))
	require.NotNil(t, writer.encoder)

	output.fail = true
	require.ErrorIs(t, writer.Close(), want)
	require.Nil(t, writer.encoder)
}

func TestWriterSchemaFailureIsTerminal(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	record := builder.NewRecordBatch()
	defer record.Release()

	want := errors.New("schema write failed")
	payloadWriter := &failingPayloadWriter{err: want}
	writer := NewWriterWithPayloadWriter(payloadWriter, WithSchema(schema))

	require.ErrorIs(t, writer.Write(record), want)
	require.ErrorIs(t, writer.Write(record), want)
	require.Equal(t, 1, payloadWriter.payloads)
	require.ErrorIs(t, writer.Close(), want)
	require.Equal(t, 1, payloadWriter.closeCall)
}

func TestWriterCloseSchemaFailureClosesStartedPayloadWriter(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	want := errors.New("schema write failed")
	payloadWriter := &failingPayloadWriter{err: want}
	writer := NewWriterWithPayloadWriter(payloadWriter, WithSchema(schema))

	require.ErrorIs(t, writer.Close(), want)
	require.Equal(t, 1, payloadWriter.payloads)
	require.Equal(t, 1, payloadWriter.closeCall)
}

func TestWriterRecordEncodingFailureIsTerminal(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	deepType := arrow.PrimitiveTypes.Int32
	for i := 0; i < kMaxNestingDepth+1; i++ {
		deepType = arrow.ListOf(deepType)
	}
	jsonValue := strings.Repeat("[", kMaxNestingDepth+2) + "1" + strings.Repeat("]", kMaxNestingDepth+2)
	deepArray, _, err := array.FromJSON(mem, deepType, strings.NewReader(jsonValue))
	require.NoError(t, err)
	defer deepArray.Release()

	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	dictArray, _, err := array.FromJSON(mem, dictType, strings.NewReader(`["value"]`))
	require.NoError(t, err)
	defer dictArray.Release()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "dict", Type: dictType},
		{Name: "deep", Type: deepType},
	}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{dictArray, deepArray}, 1)
	defer record.Release()

	payloadWriter := &failingPayloadWriter{}
	writer := NewWriterWithPayloadWriter(payloadWriter, WithSchema(schema))

	firstErr := writer.Write(record)
	require.Error(t, firstErr)
	require.Equal(t, 2, payloadWriter.payloads)

	secondErr := writer.Write(record)
	require.EqualError(t, secondErr, firstErr.Error())
	require.Equal(t, 2, payloadWriter.payloads)
	require.Error(t, writer.Close())
}

func TestWriterPayloadFailureClosesStartedPayloadWriter(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	record := builder.NewRecordBatch()
	defer record.Release()

	payloadErr := errors.New("payload failed")
	closeErr := errors.New("close failed")
	payloadWriter := &failingPayloadWriter{err: payloadErr, closeErr: closeErr, failAfter: 2}
	writer := NewWriterWithPayloadWriter(payloadWriter, WithSchema(schema))

	require.ErrorIs(t, writer.Write(record), payloadErr)
	err := writer.Close()
	require.ErrorIs(t, err, payloadErr)
	require.ErrorIs(t, err, closeErr)
	require.Equal(t, 2, payloadWriter.payloads)
	require.Equal(t, 1, payloadWriter.closeCall)
	require.ErrorIs(t, writer.Close(), payloadErr)
	require.Equal(t, 1, payloadWriter.closeCall)
}

func TestWriterCloseWithoutSchemaReturnsError(t *testing.T) {
	payloadWriter := &failingPayloadWriter{}
	writer := NewWriterWithPayloadWriter(payloadWriter)

	require.ErrorIs(t, writer.Close(), arrow.ErrInvalid)
	require.Zero(t, payloadWriter.payloads)
	require.Zero(t, payloadWriter.closeCall)
}

func TestWriterUsesRecordBatchLength(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	b := array.NewStringBuilder(mem)
	b.AppendValues([]string{"skip", "east", "west", "unused"}, []bool{true, true, false, true})
	values := b.NewArray()
	b.Release()
	defer values.Release()

	col := array.NewSlice(values, 1, 4)
	defer col.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "region", Type: col.DataType(), Nullable: true}}, nil)
	for _, n := range []int64{2, 0} {
		t.Run(fmt.Sprintf("rows=%d", n), func(t *testing.T) {
			rec := array.NewRecordBatch(schema, []arrow.Array{col}, n)
			defer rec.Release()
			want := array.NewSlice(col, 0, n)
			defer want.Release()

			check := func(got arrow.RecordBatch) {
				t.Helper()
				assert.Equal(t, n, got.NumRows())
				assert.Truef(t, array.Equal(want, got.Column(0)), "want %v, got %v", want, got.Column(0))
			}

			var stream, file bytes.Buffer
			w := NewWriter(&stream, WithSchema(schema), WithAllocator(mem))
			require.NoError(t, w.Write(rec))
			require.NoError(t, w.Close())
			r, err := NewReader(&stream, WithAllocator(mem))
			require.NoError(t, err)
			defer r.Release()
			require.True(t, r.Next(), "%v", r.Err())
			check(r.RecordBatch())

			fw, err := NewFileWriter(&file, WithSchema(schema), WithAllocator(mem))
			require.NoError(t, err)
			require.NoError(t, fw.Write(rec))
			require.NoError(t, fw.Close())
			fr, err := NewFileReader(bytes.NewReader(file.Bytes()), WithAllocator(mem))
			require.NoError(t, err)
			defer fr.Close()
			got, err := fr.RecordBatchAt(0)
			require.NoError(t, err)
			defer got.Release()
			check(got)
		})
	}
}

// reproducer from ARROW-13529
func TestSliceAndWrite(t *testing.T) {
	alloc := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(alloc, schema)
	defer b.Release()

	b.Field(0).(*array.StringBuilder).AppendValues([]string{"foo", "bar", "baz"}, nil)
	rec := b.NewRecordBatch()
	defer rec.Release()

	sliceAndWrite := func(rec arrow.RecordBatch, schema *arrow.Schema) {
		slice := rec.NewSlice(1, 2)
		defer slice.Release()

		fmt.Println(slice.Columns()[0].(*array.String).Value(0))

		var buf bytes.Buffer
		w := NewWriter(&buf, WithSchema(schema))
		w.Write(slice)
		w.Close()
	}

	assert.NotPanics(t, func() {
		for i := 0; i < 2; i++ {
			sliceAndWrite(rec, schema)
		}
	})
}

func TestWriteSlicedListView(t *testing.T) {
	roundTrip := func(t *testing.T, mem memory.Allocator, arr arrow.Array) {
		t.Helper()
		schema := arrow.NewSchema([]arrow.Field{{Name: "lv", Type: arr.DataType(), Nullable: true}}, nil)
		rec := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
		defer rec.Release()

		var buf bytes.Buffer
		w := NewWriter(&buf, WithSchema(schema), WithAllocator(mem))
		require.NoError(t, w.Write(rec))
		require.NoError(t, w.Close())

		r, err := NewReader(&buf, WithAllocator(mem))
		require.NoError(t, err)
		defer r.Release()

		require.True(t, r.Next(), "%v", r.Err())
		got := r.RecordBatch().Column(0)
		require.NoError(t, array.ValidateFull(got))
		assert.Truef(t, array.Equal(arr, got), "expected %v, got %v", arr, got)

		// the offsets of null and empty views must stay within the
		// written values too
		var offsets []int64
		switch got := got.(type) {
		case *array.ListView:
			for _, o := range got.Offsets()[:got.Len()] {
				offsets = append(offsets, int64(o))
			}
		case *array.LargeListView:
			offsets = got.Offsets()[:got.Len()]
		}
		numValues := int64(got.(array.VarLenListLike).ListValues().Len())
		for i, o := range offsets {
			assert.GreaterOrEqualf(t, o, int64(0), "offset %d", i)
			assert.LessOrEqualf(t, o, numValues, "offset %d", i)
		}
	}

	for _, dt := range []arrow.DataType{
		arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListViewOf(arrow.PrimitiveTypes.Int32),
	} {
		t.Run(dt.String(), func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)

			arr, _, err := array.FromJSON(mem, dt, strings.NewReader(`[[1, 2], [3], null, [], [4, 5, 6], [7]]`))
			require.NoError(t, err)
			defer arr.Release()

			for beg := 0; beg <= arr.Len(); beg++ {
				for end := beg; end <= arr.Len(); end++ {
					t.Run(fmt.Sprintf("slice[%d:%d]", beg, end), func(t *testing.T) {
						slice := array.NewSlice(arr, int64(beg), int64(end))
						defer slice.Release()
						roundTrip(t, mem, slice)
					})
				}
			}
		})
	}

	t.Run("out of order offsets", func(t *testing.T) {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)

		values, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32, strings.NewReader(`[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]`))
		require.NoError(t, err)
		defer values.Release()

		offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{6, 4, 1, 8, 0}))
		sizes := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{2, 3, 2, 0, 1}))
		data := array.NewData(arrow.ListViewOf(arrow.PrimitiveTypes.Int32), 5,
			[]*memory.Buffer{nil, offsets, sizes}, []arrow.ArrayData{values.Data()}, 0, 0)
		defer data.Release()
		arr := array.NewListViewData(data)
		defer arr.Release()

		// [[4, 5, 6], [1, 2], []]: the first view does not start at the
		// smallest offset and the empty view's offset is past the others
		slice := array.NewSlice(arr, 1, 4)
		defer slice.Release()
		roundTrip(t, mem, slice)
	})
}

func TestNewTruncatedBitmap(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	assert.Nil(t, newTruncatedBitmap(alloc, 0, 0, nil), "input bitmap is null")

	buf := memory.NewBufferBytes(make([]byte, bitutil.BytesForBits(8)))
	defer buf.Release()

	bitutil.SetBit(buf.Bytes(), 0)
	bitutil.SetBit(buf.Bytes(), 2)
	bitutil.SetBit(buf.Bytes(), 4)
	bitutil.SetBit(buf.Bytes(), 6)

	assert.Same(t, buf, newTruncatedBitmap(alloc, 0, 8, buf), "no truncation necessary")

	result := newTruncatedBitmap(alloc, 1, 7, buf)
	defer result.Release()
	for i, exp := range []bool{false, true, false, true, false, true, false} {
		assert.Equal(t, exp, bitutil.BitIsSet(result.Bytes(), i), "truncate for offset")
	}

	buf = memory.NewBufferBytes(make([]byte, 128))
	defer buf.Release()
	bitutil.SetBitsTo(buf.Bytes(), 0, 128*8, true)

	result = newTruncatedBitmap(alloc, 0, 8, buf)
	defer result.Release()
	assert.Equal(t, 64, result.Len(), "truncate to smaller buffer")
	assert.Equal(t, 8, bitutil.CountSetBits(result.Bytes(), 0, 8))
}

func TestNewTruncatedBitmapAlignedZeroCopy(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	parent := memory.NewResizableBuffer(alloc)
	parent.Resize(256)
	defer parent.Release()
	for i := range parent.Bytes() {
		parent.Bytes()[i] = byte(0x81 | (i % 0x7f))
	}

	for _, tc := range []struct {
		name     string
		offset   int64
		length   int64
		zeroCopy bool
		wantLen  int
	}{
		{"offset0_len512", 0, 512, true, 64},
		{"offset8_len512", 8, 512, true, 64},
		{"offset512_len1024", 512, 1024, true, 128},
		{"offset1536_len512_exact_end", 1536, 512, true, 64},
		{"unaligned_offset1_len512", 1, 512, false, 64},
		{"partial_trailing_byte", 8, 509, false, 64},
		{"non_64b_padded_offset8", 8, 8, false, 64},
		{"zero_length", 512, 0, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			beforeAlloc := alloc.CurrentAlloc()
			res := newTruncatedBitmap(alloc, tc.offset, tc.length, parent)
			defer res.Release()

			assert.Equal(t, tc.wantLen, res.Len())
			if tc.zeroCopy {
				assert.Equal(t, beforeAlloc, alloc.CurrentAlloc())
				assert.Same(t, parent, res.Parent())
				assert.Same(t, &parent.Bytes()[tc.offset/8], &res.Bytes()[0])
				assert.Equal(t, parent.Bytes()[tc.offset/8:tc.offset/8+tc.length/8], res.Bytes())
				return
			}
			assert.Nil(t, res.Parent())
			for i := range int(tc.length) {
				assert.Equal(t, bitutil.BitIsSet(parent.Bytes(), int(tc.offset)+i), bitutil.BitIsSet(res.Bytes(), i))
			}
			if paddingBits := res.Len()*8 - int(tc.length); paddingBits > 0 {
				assert.Zero(t, bitutil.CountSetBits(res.Bytes(), int(tc.length), paddingBits))
			}
		})
	}
}

func TestIPCWriteSlicedAlignedBitmaps(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	const totalRows = 2048
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "ints", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "bools", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
	}, nil)

	buildBatch := func(mem memory.Allocator) arrow.RecordBatch {
		ib, bb := array.NewInt32Builder(mem), array.NewBooleanBuilder(mem)
		defer ib.Release()
		defer bb.Release()
		for i := range totalRows {
			if i%7 == 0 {
				ib.AppendNull()
			} else {
				ib.Append(int32(i))
			}
			if i%11 == 0 {
				bb.AppendNull()
			} else {
				bb.Append(i%3 != 0)
			}
		}
		ia, ba := ib.NewArray(), bb.NewArray()
		defer ia.Release()
		defer ba.Release()
		return array.NewRecordBatch(schema, []arrow.Array{ia, ba}, totalRows)
	}

	assertRoundTrip := func(t *testing.T, batch arrow.RecordBatch, opts ...Option) {
		t.Helper()
		var wire bytes.Buffer
		w := NewWriter(&wire, append([]Option{WithSchema(batch.Schema()), WithAllocator(alloc)}, opts...)...)
		require.NoError(t, w.Write(batch))
		require.NoError(t, w.Close())

		r, err := NewReader(&wire, WithAllocator(alloc))
		require.NoError(t, err)
		defer r.Release()
		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(batch, r.RecordBatch()))
		assert.False(t, r.Next())
		require.NoError(t, r.Err())
	}

	batch := buildBatch(alloc)
	defer batch.Release()

	for _, tc := range []struct {
		name     string
		offset   int64
		length   int64
		zeroCopy bool
	}{
		{"offset512_len512", 512, 512, true},
		{"offset8_len512", 8, 512, true},
		{"offset5_len512_unaligned", 5, 512, false},
		{"offset512_len500_unpadded", 512, 500, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sliced := batch.NewSlice(tc.offset, tc.offset+tc.length)
			defer sliced.Release()

			payload, err := GetRecordBatchPayload(sliced, WithAllocator(alloc))
			require.NoError(t, err)
			defer payload.Release()

			require.Len(t, payload.body, 4)
			if tc.zeroCopy {
				start := tc.offset / 8
				assert.Same(t, &sliced.Column(0).Data().Buffers()[0].Bytes()[start], &payload.body[0].Bytes()[0])
				assert.Same(t, &sliced.Column(1).Data().Buffers()[0].Bytes()[start], &payload.body[2].Bytes()[0])
				assert.Same(t, &sliced.Column(1).Data().Buffers()[1].Bytes()[start], &payload.body[3].Bytes()[0])
			} else {
				assert.Nil(t, payload.body[0].Parent())
				assert.Nil(t, payload.body[2].Parent())
				assert.Nil(t, payload.body[3].Parent())
			}
			assertRoundTrip(t, sliced)
		})
	}

	t.Run("compressed_aligned_slice", func(t *testing.T) {
		sliced := batch.NewSlice(512, 512+1024)
		defer sliced.Release()
		assertRoundTrip(t, sliced, WithZstd())
	})

	t.Run("release_source_before_payload", func(t *testing.T) {
		subAlloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer subAlloc.AssertSize(t, 0)

		src := buildBatch(subAlloc)
		sliced := src.NewSlice(512, 512+512)
		payload, err := GetRecordBatchPayload(sliced, WithAllocator(subAlloc))
		require.NoError(t, err)
		wantVal := append([]byte(nil), sliced.Column(1).Data().Buffers()[1].Bytes()[64:128]...)
		sliced.Release()
		src.Release()

		assert.Greater(t, subAlloc.CurrentAlloc(), 0)
		assert.Equal(t, wantVal, payload.body[3].Bytes())
		payload.Release()
	})
}

func TestGetTruncatedBuffer(t *testing.T) {
	assert.Nil(t, getTruncatedBuffer(0, 0, 1, nil), "input buffer is null")

	// the buffer is exactly as long as the data, with no padding after it
	buf := memory.NewBufferBytes([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9})
	defer buf.Release()

	result := getTruncatedBuffer(0, 10, 1, buf)
	defer result.Release()
	assert.Same(t, buf, result, "no truncation necessary")

	result = getTruncatedBuffer(6, 4, 1, buf)
	defer result.Release()
	assert.Equal(t, []byte{6, 7, 8, 9}, result.Bytes(), "truncate for offset")

	result = getTruncatedBuffer(1, 2, 4, buf)
	defer result.Release()
	assert.Equal(t, []byte{4, 5, 6, 7, 8, 9}, result.Bytes(), "truncate for offset with byte width")

	buf = memory.NewBufferBytes(make([]byte, 128))
	defer buf.Release()

	result = getTruncatedBuffer(0, 8, 1, buf)
	defer result.Release()
	assert.Equal(t, 64, result.Len(), "truncate to smaller buffer")

	result = getTruncatedBuffer(100, 8, 1, buf)
	defer result.Release()
	assert.Equal(t, 28, result.Len(), "truncate for offset to the end of the buffer")
}

func TestWriteSlicedUnion(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const n = 10
	// buffers that are exactly as long as the data, as produced for
	// example by the C Data interface, with no padding after them
	typeIDs := memory.NewBufferBytes([]byte{0, 1, 0, 1, 0, 1, 0, 1, 0, 1})
	valueOffsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(
		[]int32{0, 0, 1, 1, 2, 2, 3, 3, 4, 4}))

	sparseInts, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32,
		strings.NewReader(`[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]`))
	require.NoError(t, err)
	defer sparseInts.Release()
	sparseStrs, _, err := array.FromJSON(mem, arrow.BinaryTypes.String,
		strings.NewReader(`["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"]`))
	require.NoError(t, err)
	defer sparseStrs.Release()

	denseInts, _, err := array.FromJSON(mem, arrow.PrimitiveTypes.Int32,
		strings.NewReader(`[0, 2, 4, 6, 8]`))
	require.NoError(t, err)
	defer denseInts.Release()
	denseStrs, _, err := array.FromJSON(mem, arrow.BinaryTypes.String,
		strings.NewReader(`["b", "d", "f", "h", "j"]`))
	require.NoError(t, err)
	defer denseStrs.Release()

	fields := []arrow.Field{
		{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
	}
	codes := []arrow.UnionTypeCode{0, 1}

	sparse := array.NewSparseUnion(arrow.SparseUnionOf(fields, codes), n,
		[]arrow.Array{sparseInts, sparseStrs}, typeIDs, 0)
	defer sparse.Release()
	dense := array.NewDenseUnion(arrow.DenseUnionOf(fields, codes), n,
		[]arrow.Array{denseInts, denseStrs}, typeIDs, valueOffsets, 0)
	defer dense.Release()

	for _, arr := range []arrow.Array{sparse, dense} {
		t.Run(arr.DataType().Name(), func(t *testing.T) {
			for _, sl := range []struct{ beg, end int64 }{{0, 4}, {3, 7}, {5, n}, {9, n}, {0, 0}, {3, 3}, {n, n}} {
				t.Run(fmt.Sprintf("%d-%d", sl.beg, sl.end), func(t *testing.T) {
					slice := array.NewSlice(arr, sl.beg, sl.end)
					defer slice.Release()

					schema := arrow.NewSchema([]arrow.Field{{Name: "u", Type: arr.DataType()}}, nil)
					rec := array.NewRecordBatch(schema, []arrow.Array{slice}, int64(slice.Len()))
					defer rec.Release()

					var buf bytes.Buffer
					w := NewWriter(&buf, WithSchema(schema), WithAllocator(mem))
					require.NoError(t, w.Write(rec))
					require.NoError(t, w.Close())

					r, err := NewReader(&buf, WithAllocator(mem))
					require.NoError(t, err)
					defer r.Release()

					require.True(t, r.Next())
					got := r.RecordBatch().Column(0)
					require.NoError(t, array.ValidateFull(got))
					assert.Truef(t, array.Equal(slice, got), "got %s, want %s", got, slice)
				})
			}
		})
	}
}

func TestGetZeroBasedValueOffsets(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)

	vals := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"}
	b := array.NewStringBuilder(alloc)
	defer b.Release()
	b.AppendValues(vals, nil)

	arr := b.NewArray()
	defer arr.Release()

	env := &recordEncoder{mem: alloc}

	offsets := env.getZeroBasedValueOffsets(arr)
	defer offsets.Release()
	assert.Equal(t, 44, offsets.Len(), "include all offsets if array is not sliced")
	assert.Same(t, arr.Data().Buffers()[1], offsets)

	sl := array.NewSlice(arr, 0, 4)
	defer sl.Release()

	offsets = env.getZeroBasedValueOffsets(sl)
	defer offsets.Release()
	assert.Equal(t, 20, offsets.Len(), "trim trailing offsets after slice")
	assert.Same(t, sl.Data().Buffers()[1], offsets.Parent())

	sl = array.NewSlice(arr, 2, 6)
	defer sl.Release()

	offsets = env.getZeroBasedValueOffsets(sl)
	defer offsets.Release()
	assert.Nil(t, offsets.Parent(), "rebase offsets when the first logical offset is non-zero")
	assert.Equal(t, []int32{0, 1, 2, 3, 4}, arrow.Int32Traits.CastFromBytes(offsets.Bytes()))

	emptyPrefixBuilder := array.NewStringBuilder(alloc)
	emptyPrefixBuilder.AppendValues([]string{"", "", "a"}, nil)
	emptyPrefix := emptyPrefixBuilder.NewArray()
	emptyPrefixBuilder.Release()
	defer emptyPrefix.Release()

	sl = array.NewSlice(emptyPrefix, 1, 3)
	defer sl.Release()

	offsets = env.getZeroBasedValueOffsets(sl)
	defer offsets.Release()
	assert.Same(t, sl.Data().Buffers()[1], offsets.Parent())
	assert.Equal(t, []int32{0, 0, 1}, arrow.Int32Traits.CastFromBytes(offsets.Bytes()))

	largeBuilder := array.NewLargeStringBuilder(alloc)
	largeBuilder.AppendValues(vals, nil)
	large := largeBuilder.NewArray()
	largeBuilder.Release()
	defer large.Release()

	sl = array.NewSlice(large, 0, 4)
	defer sl.Release()

	offsets = env.getZeroBasedValueOffsets(sl)
	defer offsets.Release()
	assert.Same(t, sl.Data().Buffers()[1], offsets.Parent())
	assert.Equal(t, []int64{0, 1, 2, 3, 4}, arrow.Int64Traits.CastFromBytes(offsets.Bytes()))

	sl = array.NewSlice(large, 2, 6)
	defer sl.Release()

	offsets = env.getZeroBasedValueOffsets(sl)
	defer offsets.Release()
	assert.Nil(t, offsets.Parent(), "rebase int64 offsets when the first logical offset is non-zero")
	assert.Equal(t, []int64{0, 1, 2, 3, 4}, arrow.Int64Traits.CastFromBytes(offsets.Bytes()))

	largeEmptyPrefixBuilder := array.NewLargeStringBuilder(alloc)
	largeEmptyPrefixBuilder.AppendValues([]string{"", "", "a"}, nil)
	largeEmptyPrefix := largeEmptyPrefixBuilder.NewArray()
	largeEmptyPrefixBuilder.Release()
	defer largeEmptyPrefix.Release()

	sl = array.NewSlice(largeEmptyPrefix, 1, 3)
	defer sl.Release()

	offsets = env.getZeroBasedValueOffsets(sl)
	defer offsets.Release()
	assert.Same(t, sl.Data().Buffers()[1], offsets.Parent())
	assert.Equal(t, []int64{0, 0, 1}, arrow.Int64Traits.CastFromBytes(offsets.Bytes()))
}

func BenchmarkGetZeroBasedValueOffsets(b *testing.B) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(b, 0)

	const n = 1 << 20
	values := make([]string, n)
	for i := range values {
		values[i] = "x"
	}

	stringBuilder := array.NewStringBuilder(alloc)
	stringBuilder.AppendValues(values, nil)
	strings := stringBuilder.NewArray()
	stringBuilder.Release()
	defer strings.Release()

	largeStringBuilder := array.NewLargeStringBuilder(alloc)
	largeStringBuilder.AppendValues(values, nil)
	largeStrings := largeStringBuilder.NewArray()
	largeStringBuilder.Release()
	defer largeStrings.Release()

	env := &recordEncoder{mem: alloc}
	for _, tc := range []struct {
		name string
		arr  arrow.Array
	}{
		{name: "int32", arr: strings},
		{name: "int64", arr: largeStrings},
	} {
		b.Run(tc.name, func(b *testing.B) {
			for _, slice := range []struct {
				name       string
				begin, end int64
			}{
				{name: "full", begin: 0, end: n},
				{name: "prefix", begin: 0, end: n / 2},
				{name: "middle", begin: n / 4, end: 3 * n / 4},
			} {
				b.Run(slice.name, func(b *testing.B) {
					arr := array.NewSlice(tc.arr, slice.begin, slice.end)
					defer arr.Release()

					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						offsets := env.getZeroBasedValueOffsets(arr)
						offsets.Release()
					}
				})
			}
		})
	}
}

func TestWriterCatchPanic(t *testing.T) {
	alloc := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(alloc, schema)
	defer b.Release()

	b.Field(0).(*array.StringBuilder).AppendValues([]string{"foo", "bar", "baz"}, nil)
	rec := b.NewRecordBatch()
	defer rec.Release()

	// mess up the first offset for the string column
	offsetBuf := rec.Column(0).Data().Buffers()[1]
	bitutil.SetBitsTo(offsetBuf.Bytes(), 0, 32, true)

	buf := new(bytes.Buffer)

	writer := NewWriter(buf, WithSchema(schema))
	assert.EqualError(t, writer.Write(rec), "arrow/ipc: unknown error while writing: runtime error: slice bounds out of range [-1:]")
}

func TestWriterMemCompression(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	b.Field(0).(*array.StringBuilder).AppendValues([]string{"foo", "bar", "baz"}, nil)
	rec := b.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	w := NewWriter(&buf, WithAllocator(mem), WithSchema(schema), WithZstd())
	defer w.Close()

	require.NoError(t, w.Write(rec))
}

func TestNewWriterWithMinSpaceSavings(t *testing.T) {
	const minSpaceSavings = 0.5

	writer := NewWriter(io.Discard, WithMinSpaceSavings(minSpaceSavings))

	assert.Equal(t, minSpaceSavings, writer.minSpaceSavings)
}

func TestRecordEncoderCompressionErrorDoesNotDeadlock(t *testing.T) {
	want := errors.New("compression failed")
	body := make([]*memory.Buffer, 64)
	for i := range body {
		body[i] = memory.NewBufferBytes([]byte("payload"))
	}
	payload := Payload{body: body}
	defer payload.Release()

	encoder := newRecordEncoder(memory.DefaultAllocator, 0, kMaxNestingDepth, true,
		compressionSettings{codec: flatbuf.CompressionTypeZSTD, compressNP: 2}, 0, []compressor{
			failingCompressor{err: want},
			failingCompressor{err: want},
		})

	result := make(chan error, 1)
	go func() {
		result <- encoder.compressBodyBuffers(&payload)
	}()

	select {
	case err := <-result:
		require.ErrorIs(t, err, want)
	case <-time.After(time.Second):
		t.Fatal("compression did not return after timeout")
	}
}

func TestRecordEncoderReturnsCompressionError(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int8}}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int8Builder).Append(1)
	record := builder.NewRecordBatch()
	defer record.Release()

	want := errors.New("compression failed")
	encoder := newRecordEncoder(mem, 0, kMaxNestingDepth, true,
		compressionSettings{codec: flatbuf.CompressionTypeZSTD}, 0, []compressor{failingCompressor{err: want}})
	var payload Payload
	defer payload.Release()

	require.ErrorIs(t, encoder.Encode(&payload, record), want)
}

func TestGetRecordBatchPayloadReturnsCompressionErrorOnClose(t *testing.T) {
	want := errors.New("compression failed")
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int8}}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()
	builder.Field(0).(*array.Int8Builder).Append(1)
	record := builder.NewRecordBatch()
	defer record.Release()

	_, err := GetRecordBatchPayload(record, WithAllocator(mem), WithZstd(),
		withCompressors(failingCompressor{closeErr: want}))
	require.ErrorIs(t, err, want)
}

func TestWriteWithCompressionAndMinSavings(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// a small batch that is known to be compressible
	batch, _, err := array.RecordFromJSON(mem, arrow.NewSchema([]arrow.Field{
		{Name: "n", Type: arrow.PrimitiveTypes.Int64, Nullable: true}}, nil),
		strings.NewReader(`[
			{"n": 0}, {"n": 1}, {"n": 2}, {"n": 3}, {"n": 4},
			{"n": 5}, {"n": 6}, {"n": 7}, {"n": 8}, {"n": 9}]`))
	require.NoError(t, err)
	defer batch.Release()

	prefixedSize := func(buf *memory.Buffer) int64 {
		if buf.Len() < arrow.Int64SizeBytes {
			return 0
		}
		return int64(binary.LittleEndian.Uint64(buf.Bytes()))
	}
	contentSize := func(buf *memory.Buffer) int64 {
		return int64(buf.Len()) - int64(arrow.Int64SizeBytes)
	}

	for _, codec := range []flatbuf.CompressionType{flatbuf.CompressionTypeLZ4_FRAME, flatbuf.CompressionTypeZSTD} {
		compressors := []compressor{getCompressor(codec, 0)}
		enc := newRecordEncoder(mem, 0, 5, true, compressionSettings{codec: codec}, 0, compressors)
		var payload Payload
		require.NoError(t, enc.encode(&payload, batch))
		assert.Len(t, payload.body, 2)

		// compute the savings when body buffers are compressed unconditionally.
		// We also validate that our test batch is indeed compressible.
		uncompressedSize, compressedSize := prefixedSize(payload.body[1]), contentSize(payload.body[1])
		assert.Less(t, compressedSize, uncompressedSize)
		assert.Greater(t, compressedSize, int64(0))
		expectedSavings := 1.0 - float64(compressedSize)/float64(uncompressedSize)

		compressEncoder := newRecordEncoder(mem, 0, 5, true, compressionSettings{codec: codec}, expectedSavings, compressors)
		payload.Release()
		payload.body = payload.body[:0]
		require.NoError(t, compressEncoder.encode(&payload, batch))
		assert.Len(t, payload.body, 2)
		assert.Equal(t, uncompressedSize, prefixedSize(payload.body[1]))
		assert.Equal(t, compressedSize, contentSize(payload.body[1]))

		payload.Release()
		payload.body = payload.body[:0]
		// slightly bump the threshold. the body buffer should now be prefixed
		// with -1 and its content left uncompressed
		minSavings := math.Nextafter(expectedSavings, 1.0)
		compressEncoder.minSpaceSavings = minSavings
		require.NoError(t, compressEncoder.encode(&payload, batch))
		assert.Len(t, payload.body, 2)
		assert.EqualValues(t, -1, prefixedSize(payload.body[1]))
		assert.Equal(t, uncompressedSize, contentSize(payload.body[1]))
		payload.Release()
		payload.body = payload.body[:0]

		for _, outOfRange := range []float64{math.Nextafter(1.0, 2.0), math.Nextafter(0, -1), math.NaN()} {
			compressEncoder.minSpaceSavings = outOfRange
			err := compressEncoder.encode(&payload, batch)
			assert.ErrorIs(t, err, arrow.ErrInvalid)
			assert.ErrorContains(t, err, "minSpaceSavings not in range [0,1]")
		}
	}
}

func TestWriterInferSchema(t *testing.T) {
	bldr := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int8}}, nil))
	bldr.Field(0).(*array.Int8Builder).AppendValues([]int8{1, 2, 3, 4, 5}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	w := NewWriter(&buf)

	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())

	r, err := NewReader(&buf)
	require.NoError(t, err)
	defer r.Release()

	require.True(t, r.Schema().Equal(rec.Schema()))
}

type testMsgReader struct {
	messages []*Message

	curmsg *Message
}

func (r *testMsgReader) Message() (*Message, error) {
	if r.curmsg != nil {
		r.curmsg.Release()
		r.curmsg = nil
	}

	if len(r.messages) == 0 {
		return nil, io.EOF
	}

	r.curmsg = r.messages[0]
	r.messages = r.messages[1:]
	return r.curmsg, nil
}

func (r *testMsgReader) Release() {
	if r.curmsg != nil {
		r.curmsg.Release()
		r.curmsg = nil
	}
	for _, m := range r.messages {
		m.Release()
	}
	r.messages = nil
}

func (r *testMsgReader) Retain() {}

func TestGetPayloads(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "s", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()

	b.Field(0).(*array.StringBuilder).AppendValues([]string{"foo", "bar", "baz"}, nil)
	rec := b.NewRecordBatch()
	defer rec.Release()

	schemaPayload := GetSchemaPayload(rec.Schema(), mem)
	defer schemaPayload.Release()
	dataPayload, err := GetRecordBatchPayload(rec, WithAllocator(mem))
	require.NoError(t, err)
	defer dataPayload.Release()

	var schemaBuf, dataBuf bytes.Buffer
	schemaPayload.SerializeBody(&schemaBuf)
	dataPayload.SerializeBody(&dataBuf)

	msgrdr := &testMsgReader{
		messages: []*Message{
			NewMessage(schemaPayload.meta, memory.NewBufferBytes(schemaBuf.Bytes())),
			NewMessage(dataPayload.meta, memory.NewBufferBytes(dataBuf.Bytes())),
		},
	}

	rdr, err := NewReaderFromMessageReader(msgrdr, WithAllocator(mem))
	require.NoError(t, err)
	defer rdr.Release()

	assert.Truef(t, rdr.Schema().Equal(rec.Schema()), "expected: %s\ngot: %s", rec.Schema(), rdr.Schema())
	got, err := rdr.Read()
	require.NoError(t, err)

	assert.Truef(t, array.RecordEqual(rec, got), "expected: %s\ngot: %s", rec, got)
}

func TestWritePayload(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	bldr := array.NewRecordBuilder(mem, arrow.NewSchema([]arrow.Field{{Name: "col", Type: arrow.PrimitiveTypes.Int8}}, nil))
	bldr.Field(0).(*array.Int8Builder).AppendValues([]int8{1, 2, 3, 4, 5}, nil)
	rec := bldr.NewRecordBatch()
	defer rec.Release()

	var buf bytes.Buffer
	p, err := GetRecordBatchPayload(rec, WithAllocator(mem))
	defer p.Release()
	require.NoError(t, err)

	_, err = p.WritePayload(&buf)
	require.NoError(t, err)

	r := NewMessageReader(&buf, WithAllocator(mem))
	defer r.Release()

	msg, err := r.Message()
	require.NoError(t, err)
	require.True(t, msg.Type() == MessageRecordBatch)
}

type poisonAllocator struct {
	memory.Allocator
}

func (a *poisonAllocator) Free(b []byte) {
	for i := range b {
		b[i] = 0xDE
	}
	a.Allocator.Free(b)
}

func TestSlicedPayloadRetainsParentBuffers(t *testing.T) {
	checked := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer checked.AssertSize(t, 0)
	alloc := &poisonAllocator{Allocator: checked}

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "s", Type: arrow.BinaryTypes.String},
	}, nil)

	b := array.NewRecordBuilder(alloc, schema)
	defer b.Release()

	idB := b.Field(0).(*array.Int64Builder)
	strB := b.Field(1).(*array.StringBuilder)
	for i := range 20 {
		idB.Append(int64(1000 + i))
		strB.Append(fmt.Sprintf("val-%02d", i))
	}
	rec := b.NewRecordBatch()
	sliced := rec.NewSlice(5, 12)

	schemaPayload := GetSchemaPayload(sliced.Schema(), alloc)
	defer schemaPayload.Release()
	dataPayload, err := GetRecordBatchPayload(sliced, WithAllocator(alloc))
	require.NoError(t, err)

	// Retain meta and body buffers independently, then release the batch and payload.
	// If truncated buffers did not retain their parent, Free() would poison them with 0xDE.
	meta := dataPayload.Meta()
	defer meta.Release()

	retained := make([]*memory.Buffer, 0, len(dataPayload.BodyBuffers()))
	for _, buf := range dataPayload.BodyBuffers() {
		if buf != nil {
			buf.Retain()
		}
		retained = append(retained, buf)
	}
	defer func() {
		for _, buf := range retained {
			if buf != nil {
				buf.Release()
			}
		}
	}()

	dataPayload.Release()
	sliced.Release()
	rec.Release()

	var body bytes.Buffer
	for _, buf := range retained {
		if buf == nil || buf.Len() == 0 {
			continue
		}
		body.Write(buf.Bytes())
		if rem := buf.Len() % 8; rem != 0 {
			body.Write(make([]byte, 8-rem))
		}
	}

	schemaMeta := schemaPayload.Meta()
	defer schemaMeta.Release()
	msgrdr := &testMsgReader{
		messages: []*Message{
			NewMessage(schemaMeta, memory.NewBufferBytes(nil)),
			NewMessage(meta, memory.NewBufferBytes(body.Bytes())),
		},
	}
	rdr, err := NewReaderFromMessageReader(msgrdr, WithAllocator(alloc))
	require.NoError(t, err)
	defer rdr.Release()

	got, err := rdr.Read()
	require.NoError(t, err)
	require.EqualValues(t, 7, got.NumRows())
	gotIDs := got.Column(0).(*array.Int64)
	gotStrs := got.Column(1).(*array.String)
	for i := range 7 {
		assert.Equal(t, int64(1005+i), gotIDs.Value(i))
		assert.Equal(t, fmt.Sprintf("val-%02d", 5+i), gotStrs.Value(i))
	}
}

func TestReaderRejectsRecordBatchBeforeInitialDictionary(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "dict", Type: dictType}}, nil)
	bldr := array.NewBuilder(mem, dictType)
	defer bldr.Release()
	require.NoError(t, bldr.UnmarshalJSON([]byte(`["value"]`)))
	arr := bldr.NewArray()
	defer arr.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer rec.Release()

	var stream bytes.Buffer
	schemaPayload := GetSchemaPayload(schema, mem)
	defer schemaPayload.Release()
	_, err := schemaPayload.WritePayload(&stream)
	require.NoError(t, err)
	recordPayload, err := GetRecordBatchPayload(rec, WithAllocator(mem))
	require.NoError(t, err)
	defer recordPayload.Release()
	_, err = recordPayload.WritePayload(&stream)
	require.NoError(t, err)
	streamBytes := append([]byte(nil), stream.Bytes()...)

	rdr, err := NewReader(bytes.NewReader(streamBytes), WithAllocator(mem))
	require.NoError(t, err)
	defer rdr.Release()
	require.False(t, rdr.Next())
	require.EqualError(t, rdr.Err(), "arrow/ipc: IPC stream did not have the expected (1) dictionaries at the start of the stream")

	rdr, err = NewReader(bytes.NewReader(streamBytes), WithAllocator(mem))
	require.NoError(t, err)
	defer rdr.Release()
	_, err = rdr.Read()
	require.EqualError(t, err, "arrow/ipc: IPC stream did not have the expected (1) dictionaries at the start of the stream")
	_, err = rdr.Read()
	require.EqualError(t, err, "arrow/ipc: IPC stream did not have the expected (1) dictionaries at the start of the stream")
}

// TestVariadicCountsNotAccumulatedAcrossEncode verifies that variadicCounts
// does not accumulate across encode calls separated by reset(). Without this,
// each batch's variadic counts would include counts from previous batches,
// producing malformed IPC that other implementations (e.g., arrow-rs) cannot
// read.
func TestVariadicCountsNotAccumulatedAcrossEncode(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	enc := newRecordEncoder(
		mem, 0,
		kMaxNestingDepth,
		false,
		compressionSettings{codec: -1},
		0,
		nil,
	)

	// Create a StringView array with a long string (>12 bytes uses out-of-line
	// storage, which adds to variadicCounts).
	bldr := array.NewStringViewBuilder(mem)
	bldr.Append("this_is_a_long_string_value")
	arr := bldr.NewArray()
	bldr.Release()
	defer arr.Release()

	schema := arrow.NewSchema(
		[]arrow.Field{
			{Name: "sv", Type: arrow.BinaryTypes.StringView},
		}, nil,
	)
	rec := array.NewRecordBatch(schema, []arrow.Array{arr}, 1)
	defer rec.Release()

	expectedCounts := []int64{1}
	for range 2 {
		enc.reset()

		var p Payload
		require.NoError(t, enc.encode(&p, rec))
		require.Equal(t, expectedCounts, enc.variadicCounts)
		p.Release()
	}
}

func TestRecordEncoderResetRestoresDepth(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	childBuilder := array.NewInt32Builder(mem)
	childBuilder.Append(1)
	child := childBuilder.NewArray()
	childBuilder.Release()
	defer child.Release()

	structArr, err := array.NewStructArrayWithFields(
		[]arrow.Array{child},
		[]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}},
	)
	require.NoError(t, err)
	defer structArr.Release()

	structSchema := arrow.NewSchema([]arrow.Field{{
		Name: "struct",
		Type: structArr.DataType(),
	}}, nil)
	structRecord := array.NewRecordBatch(structSchema, []arrow.Array{structArr}, 1)
	defer structRecord.Release()

	enc := newRecordEncoder(mem, 0, 1, true, compressionSettings{codec: -1}, 0, nil)
	var nestedPayload Payload
	require.ErrorIs(t, enc.encode(&nestedPayload, structRecord), errMaxRecursion)
	nestedPayload.Release()

	enc.reset()

	simpleSchema := arrow.NewSchema([]arrow.Field{{
		Name: "value",
		Type: arrow.PrimitiveTypes.Int32,
	}}, nil)
	simpleBuilder := array.NewInt32Builder(mem)
	simpleBuilder.Append(1)
	simple := simpleBuilder.NewArray()
	simpleBuilder.Release()
	defer simple.Release()
	simpleRecord := array.NewRecordBatch(simpleSchema, []arrow.Array{simple}, 1)
	defer simpleRecord.Release()

	var simplePayload Payload
	require.NoError(t, enc.encode(&simplePayload, simpleRecord))
	simplePayload.Release()
}

func TestWithZstdLevel(t *testing.T) {
	rec := benchmarkRecordBatch(4, 4096)
	defer rec.Release()

	// WithZstdLevel should be sufficient on its own — it enables ZSTD.
	t.Run("NewWriter roundtrip with level", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, WithSchema(rec.Schema()), WithZstdLevel(1))
		require.NoError(t, w.Write(rec))
		require.NoError(t, w.Close())

		r, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer r.Release()

		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(rec, r.RecordBatch()), "records differ")
		assert.False(t, r.Next())
		assert.NoError(t, r.Err())
	})

	t.Run("NewFileWriter roundtrip with level", func(t *testing.T) {
		var buf bytes.Buffer
		fw, err := NewFileWriter(&buf, WithSchema(rec.Schema()), WithZstdLevel(1))
		require.NoError(t, err)
		require.NoError(t, fw.Write(rec))
		require.NoError(t, fw.Close())

		r, err := NewFileReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer r.Close()

		require.Equal(t, 1, r.NumRecords())
		got, err := r.RecordBatchAt(0)
		require.NoError(t, err)
		defer got.Release()
		assert.True(t, array.RecordEqual(rec, got), "records differ")
	})

	t.Run("different levels produce different output sizes", func(t *testing.T) {
		// Build a record with sequential integers so the four encoder presets
		// (SpeedFastest through SpeedBestCompression) yield visibly different
		// compressed sizes. All-zeros data is trivially compressible at every
		// level, but sequential values give zstd actual work to do.
		const ncols, nrows = 8, 8192
		fields := make([]arrow.Field, ncols)
		columns := make([]arrow.Array, ncols)
		values := make([]int32, nrows)
		for i := range values {
			values[i] = int32(i)
		}
		for i := range fields {
			fields[i] = arrow.Field{Name: fmt.Sprintf("col%d", i), Type: arrow.PrimitiveTypes.Int32}
			builder := array.NewInt32Builder(memory.DefaultAllocator)
			builder.AppendValues(values, nil)
			columns[i] = builder.NewArray()
			builder.Release()
		}
		compressible := array.NewRecordBatch(arrow.NewSchema(fields, nil), columns, nrows)
		for _, c := range columns {
			c.Release()
		}
		defer compressible.Release()

		// level 1 → SpeedFastest, level 6 → SpeedBetterCompression.
		// These map to different zstd encoder speed presets so they should
		// produce visibly different compressed sizes.
		var fast, slow bytes.Buffer
		w1 := NewWriter(&fast, WithSchema(compressible.Schema()), WithZstdLevel(1))
		require.NoError(t, w1.Write(compressible))
		require.NoError(t, w1.Close())

		w6 := NewWriter(&slow, WithSchema(compressible.Schema()), WithZstdLevel(6))
		require.NoError(t, w6.Write(compressible))
		require.NoError(t, w6.Close())

		assert.Greater(t, fast.Len(), 0)
		assert.Greater(t, slow.Len(), 0)
		assert.NotEqual(t, fast.Len(), slow.Len(),
			"level 1 (SpeedFastest) and level 6 (SpeedBetterCompression) should produce different sizes")

		// Sanity-check that both are round-trippable too.
		for _, label := range []struct {
			name string
			buf  *bytes.Buffer
		}{
			{"level1", &fast}, {"level6", &slow},
		} {
			r, err := NewReader(bytes.NewReader(label.buf.Bytes()))
			require.NoError(t, err, "reader %s", label.name)
			require.True(t, r.Next(), "reader %s", label.name)
			assert.True(t, array.RecordEqual(compressible, r.RecordBatch()), "reader %s record mismatch", label.name)
			r.Release()
		}
	})

	t.Run("WithZstd NewWriter roundtrip", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, WithSchema(rec.Schema()), WithZstd())
		require.NoError(t, w.Write(rec))
		require.NoError(t, w.Close())

		r, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer r.Release()

		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(rec, r.RecordBatch()), "records differ")
		assert.False(t, r.Next())
		assert.NoError(t, r.Err())
	})

	t.Run("WithZstd NewFileWriter roundtrip", func(t *testing.T) {
		var buf bytes.Buffer
		fw, err := NewFileWriter(&buf, WithSchema(rec.Schema()), WithZstd())
		require.NoError(t, err)
		require.NoError(t, fw.Write(rec))
		require.NoError(t, fw.Close())

		r, err := NewFileReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer r.Close()

		require.Equal(t, 1, r.NumRecords())
		got, err := r.RecordBatchAt(0)
		require.NoError(t, err)
		defer got.Release()
		assert.True(t, array.RecordEqual(rec, got), "records differ")
	})

	t.Run("same-preset levels produce identical output", func(t *testing.T) {
		// EncoderLevelFromZstd collapses a range of zstd levels into one of
		// four preset speeds. Two levels that fall into the same preset
		// (e.g. 1 and 2 are both SpeedFastest) should produce byte-identical
		// output after compression.
		const ncols, nrows = 8, 8192
		fields := make([]arrow.Field, ncols)
		columns := make([]arrow.Array, ncols)
		values := make([]int32, nrows)
		for i := range values {
			values[i] = int32(i)
		}
		for i := range fields {
			fields[i] = arrow.Field{Name: fmt.Sprintf("col%d", i), Type: arrow.PrimitiveTypes.Int32}
			builder := array.NewInt32Builder(memory.DefaultAllocator)
			builder.AppendValues(values, nil)
			columns[i] = builder.NewArray()
			builder.Release()
		}
		compressible := array.NewRecordBatch(arrow.NewSchema(fields, nil), columns, nrows)
		for _, c := range columns {
			c.Release()
		}
		defer compressible.Release()

		var a, b bytes.Buffer
		wA := NewWriter(&a, WithSchema(compressible.Schema()), WithZstdLevel(1))
		require.NoError(t, wA.Write(compressible))
		require.NoError(t, wA.Close())

		wB := NewWriter(&b, WithSchema(compressible.Schema()), WithZstdLevel(2))
		require.NoError(t, wB.Write(compressible))
		require.NoError(t, wB.Close())

		assert.Equal(t, a.Len(), b.Len(),
			"levels 1 and 2 both map to SpeedFastest and should produce identical output")
		assert.Equal(t, a.Bytes(), b.Bytes(),
			"levels 1 and 2 should produce byte-identical output")
	})

	t.Run("WithZstd and WithZstdLevel(0) are equivalent", func(t *testing.T) {
		const ncols, nrows = 8, 8192
		fields := make([]arrow.Field, ncols)
		columns := make([]arrow.Array, ncols)
		values := make([]int32, nrows)
		for i := range values {
			values[i] = int32(i)
		}
		for i := range fields {
			fields[i] = arrow.Field{Name: fmt.Sprintf("col%d", i), Type: arrow.PrimitiveTypes.Int32}
			builder := array.NewInt32Builder(memory.DefaultAllocator)
			builder.AppendValues(values, nil)
			columns[i] = builder.NewArray()
			builder.Release()
		}
		compressible := array.NewRecordBatch(arrow.NewSchema(fields, nil), columns, nrows)
		for _, c := range columns {
			c.Release()
		}
		defer compressible.Release()

		var a, b bytes.Buffer
		wA := NewWriter(&a, WithSchema(compressible.Schema()), WithZstd())
		require.NoError(t, wA.Write(compressible))
		require.NoError(t, wA.Close())

		wB := NewWriter(&b, WithSchema(compressible.Schema()), WithZstdLevel(0))
		require.NoError(t, wB.Write(compressible))
		require.NoError(t, wB.Close())

		assert.Equal(t, a.Bytes(), b.Bytes(),
			"WithZstd() and WithZstdLevel(0) should produce byte-identical output")

		for _, buf := range []*bytes.Buffer{&a, &b} {
			r, err := NewReader(bytes.NewReader(buf.Bytes()))
			require.NoError(t, err)
			require.True(t, r.Next())
			assert.True(t, array.RecordEqual(compressible, r.RecordBatch()))
			r.Release()
		}
	})

	t.Run("non-positive level falls back to default", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, WithSchema(rec.Schema()), WithZstdLevel(0))
		require.NoError(t, w.Write(rec))
		require.NoError(t, w.Close())

		r, err := NewReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer r.Release()

		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(rec, r.RecordBatch()), "records differ")
	})
}

func TestZstdEncoderPool(t *testing.T) {
	small := benchmarkRecordBatch(1, 16)
	defer small.Release()
	large := benchmarkRecordBatch(8, 8192)
	defer large.Release()

	// assert, not require: the concurrent subtest calls this from other goroutines.
	write := func(t *testing.T, rec arrow.RecordBatch, opts ...Option) []byte {
		t.Helper()
		var buf bytes.Buffer
		w := NewWriter(&buf, append([]Option{WithSchema(rec.Schema()), WithZstd()}, opts...)...)
		assert.NoError(t, w.Write(rec))
		assert.NoError(t, w.Close())
		return buf.Bytes()
	}

	t.Run("Close returns the encoders", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, WithSchema(large.Schema()), WithZstd(), WithCompressConcurrency(4))
		require.NoError(t, w.Write(large))
		require.NoError(t, w.Close())
		for i, c := range w.compressors {
			assert.Nil(t, c, "Writer compressor %d was not returned to the pool", i)
		}

		fw, err := NewFileWriter(&buf, WithSchema(large.Schema()), WithZstd(), WithCompressConcurrency(4))
		require.NoError(t, err)
		require.NoError(t, fw.Write(large))
		require.NoError(t, fw.Close())
		for i, c := range fw.compressors {
			assert.Nil(t, c, "FileWriter compressor %d was not returned to the pool", i)
		}
	})

	t.Run("Close puts the encoder back in its pool", func(t *testing.T) {
		// A fake pool, because sync.Pool may drop any item it is given.
		w := NewWriter(io.Discard, WithSchema(small.Schema()), WithZstd())
		require.NoError(t, w.Write(small))
		z := w.compressors[0].(*zstdCompressor)
		pool := &recordingPool{}
		z.pool = pool
		require.NoError(t, w.Close())
		assert.Equal(t, []any{z}, pool.put)
	})

	t.Run("reused encoder output does not depend on earlier streams", func(t *testing.T) {
		first := write(t, small)
		_ = write(t, large)
		again := write(t, small)
		assert.Equal(t, first, again)
	})

	t.Run("concurrent writers round trip", func(t *testing.T) {
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() {
				rec := small
				if i%2 == 0 {
					rec = large
				}
				r, err := NewReader(bytes.NewReader(write(t, rec, WithCompressConcurrency(1+i%3))))
				if !assert.NoError(t, err) {
					return
				}
				defer r.Release()
				if assert.True(t, r.Next()) {
					assert.True(t, array.RecordEqual(rec, r.RecordBatch()))
				}
			})
		}
		wg.Wait()
	})
}

type recordingPool struct{ put []any }

func (p *recordingPool) Put(x any) { p.put = append(p.put, x) }

func TestWriterFloatDictionaryExactComparison(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	dictType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.PrimitiveTypes.Float64,
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "x", Type: dictType}}, nil)

	makeBatch := func(vals []float64) arrow.RecordBatch {
		vb := array.NewFloat64Builder(mem)
		defer vb.Release()
		for _, v := range vals {
			vb.Append(v)
		}
		vArr := vb.NewArray()
		defer vArr.Release()

		ib := array.NewInt32Builder(mem)
		defer ib.Release()
		for i := range vals {
			ib.Append(int32(i))
		}
		iArr := ib.NewArray()
		defer iArr.Release()

		dArr := array.NewDictionaryArray(dictType, iArr, vArr)
		defer dArr.Release()
		return array.NewRecordBatch(schema, []arrow.Array{dArr}, int64(len(vals)))
	}

	b1 := makeBatch([]float64{1e-6, 2e-6})
	defer b1.Release()
	b2 := makeBatch([]float64{7e-6, 9e-6})
	defer b2.Release()
	b3 := makeBatch([]float64{7e-6, 9e-6, 1.0})
	defer b3.Release()

	t.Run("stream replacement", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, WithAllocator(mem), WithSchema(schema))
		require.NoError(t, w.Write(b1))
		require.NoError(t, w.Write(b2))
		require.NoError(t, w.Close())

		r, err := NewReader(&buf, WithAllocator(mem))
		require.NoError(t, err)
		defer r.Release()

		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(b1, r.RecordBatch()))
		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(b2, r.RecordBatch()))
		assert.False(t, r.Next())
		assert.NoError(t, r.Err())
	})

	t.Run("stream delta prefix", func(t *testing.T) {
		var buf bytes.Buffer
		w := NewWriter(&buf, WithAllocator(mem), WithSchema(schema), WithDictionaryDeltas(true))
		require.NoError(t, w.Write(b1))
		require.NoError(t, w.Write(b3))
		require.NoError(t, w.Close())

		r, err := NewReader(&buf, WithAllocator(mem))
		require.NoError(t, err)
		defer r.Release()

		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(b1, r.RecordBatch()))
		require.True(t, r.Next())
		assert.True(t, array.RecordEqual(b3, r.RecordBatch()))
		assert.False(t, r.Next())
		assert.NoError(t, r.Err())
	})

	t.Run("file writer detects replacement", func(t *testing.T) {
		var buf bytes.Buffer
		w, err := NewFileWriter(&buf, WithAllocator(mem), WithSchema(schema))
		require.NoError(t, err)
		defer w.Close()
		require.NoError(t, w.Write(b1))
		err = w.Write(b2)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "Dictionary replacement detected")
	})

	t.Run("NaN dictionary values remain equal", func(t *testing.T) {
		nan1 := makeBatch([]float64{math.NaN(), 1e-6})
		defer nan1.Release()
		nan2 := makeBatch([]float64{math.NaN(), 1e-6})
		defer nan2.Release()

		var buf bytes.Buffer
		w, err := NewFileWriter(&buf, WithAllocator(mem), WithSchema(schema))
		require.NoError(t, err)
		require.NoError(t, w.Write(nan1))
		require.NoError(t, w.Write(nan2))
		require.NoError(t, w.Close())
	})
}
