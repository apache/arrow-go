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

package variant

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMarshalJSONUnsortedAndDuplicateObjectKeys(t *testing.T) {
	// Build a valid two-field object {"a": 1, "b": 2}, then mutate field IDs
	// to construct non-spec unsorted and duplicate-key objects.
	var b Builder
	start := b.Offset()
	fields := []FieldEntry{b.NextField(start, "a")}
	require.NoError(t, b.AppendInt(1))
	fields = append(fields, b.NextField(start, "b"))
	require.NoError(t, b.AppendInt(2))
	require.NoError(t, b.FinishObject(start, fields))
	base, err := b.Build()
	require.NoError(t, err)

	t.Run("unsorted_keys", func(t *testing.T) {
		raw := append([]byte(nil), base.Bytes()...)
		// Swap field IDs (at bytes 2 and 3) and their offsets (at bytes 4 and 5)
		// so the object stores ("b": 2, "a": 1) in descending key order.
		raw[2], raw[3] = raw[3], raw[2]
		raw[4], raw[5] = raw[5], raw[4]

		v := Value{meta: base.Metadata(), value: raw}
		out, err := v.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":1,"b":2}`, string(out))

		obj := v.Value().(ObjectValue)
		objOut, err := obj.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":1,"b":2}`, string(objOut))
	})

	t.Run("duplicate_keys_last_wins", func(t *testing.T) {
		raw := append([]byte(nil), base.Bytes()...)
		// Set second field ID equal to first ("a": 1, "a": 2); last-wins => {"a":2}.
		raw[3] = raw[2]

		v := Value{meta: base.Metadata(), value: raw}
		out, err := v.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":2}`, string(out))

		obj := v.Value().(ObjectValue)
		objOut, err := obj.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":2}`, string(objOut))
	})

	t.Run("duplicate_keys_overwritten_nan_succeeds", func(t *testing.T) {
		var nb Builder
		nStart := nb.Offset()
		nFields := []FieldEntry{nb.NextField(nStart, "a")}
		require.NoError(t, nb.AppendFloat64(math.NaN()))
		nFields = append(nFields, nb.NextField(nStart, "b"))
		require.NoError(t, nb.AppendInt(2))
		require.NoError(t, nb.FinishObject(nStart, nFields))
		nanBase, err := nb.Build()
		require.NoError(t, err)

		// Rewrite second field ID to match first ("a": NaN, "a": 2); last-wins => {"a":2}.
		raw := append([]byte(nil), nanBase.Bytes()...)
		raw[3] = raw[2]

		v := Value{meta: nanBase.Metadata(), value: raw}
		out, err := v.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":2}`, string(out))
	})

	t.Run("non_monotonic_object_offsets", func(t *testing.T) {
		raw := append([]byte(nil), base.Bytes()...)
		// Swap field offsets while keeping keys sorted ("a", "b") so "a" points to 2 and "b" to 0.
		raw[4], raw[5] = raw[5], raw[4]

		v := Value{meta: base.Metadata(), value: raw}
		out, err := v.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":2,"b":1}`, string(out))
	})

	t.Run("unsorted_and_duplicate_metadata_dictionary", func(t *testing.T) {
		// Unsorted dictionary with duplicate key "a": ID 0="b", ID 1="a", ID 2="a".
		meta, err := NewMetadata([]byte{0x01, 0x03, 0x00, 0x01, 0x02, 0x03, 'b', 'a', 'a'})
		require.NoError(t, err)
		require.False(t, meta.SortedAndUnique())

		// Sorted object keys referencing unsorted metadata IDs: "a"(1):1, "b"(0):2.
		sortedRaw := []byte{
			objectHeader(false, 1, 1),
			2,
			1, 0,
			0, 2, 4,
			primitiveHeader(PrimitiveInt8), 1,
			primitiveHeader(PrimitiveInt8), 2,
		}
		out, err := (Value{meta: meta, value: sortedRaw}).MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":1,"b":2}`, string(out))

		// Distinct field IDs mapping to the same key string ("a" at ID 1 and ID 2): last wins.
		dupRaw := []byte{
			objectHeader(false, 1, 1),
			3,
			0, 1, 2,
			0, 2, 4, 6,
			primitiveHeader(PrimitiveInt8), 1,
			primitiveHeader(PrimitiveInt8), 2,
			primitiveHeader(PrimitiveInt8), 3,
		}
		out, err = (Value{meta: meta, value: dupRaw}).MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{"a":3,"b":1}`, string(out))
	})

	t.Run("corrupt_field_id_returns_error", func(t *testing.T) {
		raw := append([]byte(nil), base.Bytes()...)
		raw[2] = 0xff

		v := Value{meta: base.Metadata(), value: raw}
		_, err := v.MarshalJSON()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "not in metadata")
	})
}

func TestMarshalJSONZeroAndCorruptValues(t *testing.T) {
	t.Run("zero_value", func(t *testing.T) {
		var zero Value
		_, err := zero.MarshalJSON()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "empty")
	})

	t.Run("zero_object_and_array", func(t *testing.T) {
		var obj ObjectValue
		out, err := obj.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `{}`, string(out))

		var arr ArrayValue
		out, err = arr.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, `[]`, string(out))
	})

	t.Run("truncated_array_element", func(t *testing.T) {
		// Array with 1 element whose offset points to a truncated int64.
		raw := []byte{
			arrayHeader(false, 1),
			1,    // numElements
			0, 1, // offsets
			primitiveHeader(PrimitiveInt64),
		}
		v := Value{meta: Metadata{data: EmptyMetadataBytes[:]}, value: raw}
		_, err := v.MarshalJSON()
		require.Error(t, err)
	})

	t.Run("truncated_object_field_does_not_read_next_field", func(t *testing.T) {
		var b Builder
		idA := b.AddKey("a")
		idB := b.AddKey("b")
		require.NoError(t, b.AppendNull())
		built, err := b.Build()
		require.NoError(t, err)

		raw := []byte{
			objectHeader(false, 1, 1),
			2,                    // numElements
			byte(idA), byte(idB), // field IDs
			0, 2, 11, // offsets: field 0 in [0:2), field 1 in [2:11)
			primitiveHeader(PrimitiveInt64), 0, // truncated int64 for "a"
			primitiveHeader(PrimitiveInt64), 1, 0, 0, 0, 0, 0, 0, 0,
		}
		v := Value{meta: built.Metadata(), value: raw}
		_, err = v.MarshalJSON()
		require.Error(t, err)
	})

	t.Run("duplicate_physical_object_offsets", func(t *testing.T) {
		var b Builder
		idA := b.AddKey("a")
		idB := b.AddKey("b")
		require.NoError(t, b.AppendNull())
		built, err := b.Build()
		require.NoError(t, err)

		raw := []byte{
			objectHeader(false, 1, 1),
			2,
			byte(idA), byte(idB),
			0, 0, 2, // duplicate physical offset 0
			primitiveHeader(PrimitiveInt8), 1,
		}
		_, err = (Value{meta: built.Metadata(), value: raw}).MarshalJSON()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "duplicate field offset")
	})

	t.Run("empty_container_with_invalid_terminal_offset", func(t *testing.T) {
		rawArr := []byte{
			arrayHeader(false, 1),
			0,  // numElements
			99, // out-of-range terminal offset
		}
		vArr := Value{meta: Metadata{data: EmptyMetadataBytes[:]}, value: rawArr}
		_, err := vArr.MarshalJSON()
		require.Error(t, err)
		numElements, offsetSize, offsetStart, dataStart, err := parseArrayHeader(rawArr)
		require.NoError(t, err)
		arr := ArrayValue{
			value:       rawArr,
			meta:        vArr.meta,
			numElements: numElements,
			dataStart:   dataStart,
			offsetSize:  offsetSize,
			offsetStart: offsetStart,
		}
		_, err = arr.MarshalJSON()
		require.Error(t, err)

		rawObj := []byte{
			objectHeader(false, 1, 1),
			0,  // numElements
			99, // out-of-range terminal offset
		}
		vObj := Value{meta: Metadata{data: EmptyMetadataBytes[:]}, value: rawObj}
		_, err = vObj.MarshalJSON()
		require.Error(t, err)
		obj, err := parseObjectHeader(vObj.meta, rawObj)
		require.NoError(t, err)
		_, err = obj.MarshalJSON()
		require.Error(t, err)
	})

	t.Run("excessive_nesting_returns_error", func(t *testing.T) {
		var nested any = int64(1)
		for range maxValidationDepth + 2 {
			nested = []any{nested}
		}
		var b Builder
		require.NoError(t, b.Append(nested))
		v, err := b.Build()
		require.NoError(t, err)

		_, err = v.MarshalJSON()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "maximum nesting depth exceeded")
	})
}

func TestEstimateContainerJSONCapAndOversizedFailFast(t *testing.T) {
	assert.Equal(t, 64, estimateContainerJSONCap(0))
	assert.Equal(t, 64, estimateContainerJSONCap(32))
	assert.Equal(t, 200, estimateContainerJSONCap(100))
	assert.Equal(t, maxInitialContainerJSONCap-2, estimateContainerJSONCap(maxInitialContainerJSONCap/2-1))
	assert.Equal(t, maxInitialContainerJSONCap, estimateContainerJSONCap(maxInitialContainerJSONCap/2))
	assert.Equal(t, maxInitialContainerJSONCap, estimateContainerJSONCap(10<<20))
	assert.Equal(t, maxInitialContainerJSONCap, estimateContainerJSONCap(math.MaxInt))

	var b Builder
	require.NoError(t, b.Append([]any{math.NaN(), make([]byte, 2<<20)}))
	v, err := b.Build()
	require.NoError(t, err)
	require.Greater(t, len(v.Bytes()), 2<<20)

	_, err = v.MarshalJSON()
	require.Error(t, err)

	arr := v.Value().(ArrayValue)
	_, err = arr.MarshalJSON()
	require.Error(t, err)
}

func TestMarshalJSONContainerSizeBoundaries(t *testing.T) {
	for _, n := range []int{31, 32, 255, 256, 257} {
		t.Run(fmt.Sprintf("object_reverse_keys_%d", n), func(t *testing.T) {
			var b Builder
			start := b.Offset()
			fields := make([]FieldEntry, 0, n)
			expected := make(map[string]any, n)
			for i := n - 1; i >= 0; i-- {
				k := fmt.Sprintf("k%03d", i)
				fields = append(fields, b.NextField(start, k))
				require.NoError(t, b.AppendInt(int64(i)))
				expected[k] = i
			}
			require.NoError(t, b.FinishObject(start, fields))
			v, err := b.Build()
			require.NoError(t, err)

			want, err := json.Marshal(expected)
			require.NoError(t, err)

			got, err := v.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, string(want), string(got))

			obj := v.Value().(ObjectValue)
			objGot, err := obj.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, string(want), string(objGot))
		})
	}

	for _, n := range []int{255, 256} {
		t.Run(fmt.Sprintf("array_%d", n), func(t *testing.T) {
			expected := make([]int, n)
			for i := range n {
				expected[i] = i
			}
			var b Builder
			require.NoError(t, b.Append(expected))
			v, err := b.Build()
			require.NoError(t, err)

			want, err := json.Marshal(expected)
			require.NoError(t, err)

			got, err := v.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, string(want), string(got))

			arr := v.Value().(ArrayValue)
			arrGot, err := arr.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, string(want), string(arrGot))
		})
	}
}

func TestJSONTemporalFormatting(t *testing.T) {
	fracTime := time.Date(2026, 1, 2, 3, 4, 5, 600_000_000, time.UTC)
	wholeTime := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	pre1970 := time.Date(1969, 12, 31, 23, 59, 59, 123_456_789, time.UTC)
	nanoFrac := time.Date(2026, 1, 2, 3, 4, 5, 123_456_789, time.UTC)

	tests := []struct {
		name string
		add  func(*Builder) error
		want string
	}{
		{
			name: "timestamp_micros_ntz",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(fracTime.UnixMicro()), true, false) },
			want: `"2026-01-02 03:04:05.6"`,
		},
		{
			name: "timestamp_micros_ntz_whole_second",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(wholeTime.UnixMicro()), true, false) },
			want: `"2026-01-02 03:04:05"`,
		},
		{
			name: "timestamp_micros_ntz_pre1970",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(pre1970.UnixMicro()), true, false) },
			want: `"1969-12-31 23:59:59.123456"`,
		},
		{
			name: "timestamp_nanos_ntz",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(nanoFrac.UnixNano()), false, false) },
			want: `"2026-01-02 03:04:05.123456789"`,
		},
		{
			name: "timestamp_nanos_ntz_whole_second",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(wholeTime.UnixNano()), false, false) },
			want: `"2026-01-02 03:04:05"`,
		},
		{
			name: "timestamp_nanos_ntz_pre1970",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(pre1970.UnixNano()), false, false) },
			want: `"1969-12-31 23:59:59.123456789"`,
		},
		{
			name: "time_micros_ntz",
			add:  func(b *Builder) error { return b.AppendTimeMicro(arrow.Time64((3*3600+4*60+5)*1_000_000 + 600_000)) },
			want: `"03:04:05.6"`,
		},
		{
			name: "time_micros_ntz_whole_second",
			add:  func(b *Builder) error { return b.AppendTimeMicro(arrow.Time64((3*3600 + 4*60 + 5) * 1_000_000)) },
			want: `"03:04:05"`,
		},
		{
			name: "timestamp_micros_utc",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(fracTime.UnixMicro()), true, true) },
			want: `"2026-01-02 03:04:05.6Z"`,
		},
		{
			name: "timestamp_micros_utc_pre1970",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(pre1970.UnixMicro()), true, true) },
			want: `"1969-12-31 23:59:59.123456Z"`,
		},
		{
			name: "timestamp_nanos_utc",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(nanoFrac.UnixNano()), false, true) },
			want: `"2026-01-02 03:04:05.123456789Z"`,
		},
		{
			name: "timestamp_nanos_utc_pre1970",
			add:  func(b *Builder) error { return b.AppendTimestamp(arrow.Timestamp(pre1970.UnixNano()), false, true) },
			want: `"1969-12-31 23:59:59.123456789Z"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var b Builder
			require.NoError(t, tt.add(&b))
			v, err := b.Build()
			require.NoError(t, err)
			out, err := v.MarshalJSON()
			require.NoError(t, err)
			assert.Equal(t, tt.want, string(out))
			assert.Equal(t, tt.want, v.String())
		})
	}
}
