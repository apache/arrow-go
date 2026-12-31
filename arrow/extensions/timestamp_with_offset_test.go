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

package extensions_test

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/internal/json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testTimeUnit = arrow.Microsecond

var epoch = time.Unix(0, 0).In(time.FixedZone("UTC+00:00", 0))

var testDate0 = time.Date(2025, 01, 01, 00, 00, 00, 00, time.FixedZone("UTC+00:00", 0))

var testZone1 = time.FixedZone("UTC-08:30", -8*60*60-30*60)
var testDate1 = testDate0.In(testZone1)

var testZone2 = time.FixedZone("UTC+11:00", +11*60*60)
var testDate2 = testDate0.In(testZone2)

func dict(index arrow.DataType) arrow.DataType {
	return &arrow.DictionaryType{
		IndexType: index,
		ValueType: arrow.PrimitiveTypes.Int16,
		Ordered:   false,
	}
}

func ree(runEnds arrow.DataType) arrow.DataType {
	v := arrow.RunEndEncodedOf(runEnds, arrow.PrimitiveTypes.Int16)
	v.ValueNullable = false
	return v
}

// All tests use this in a for loop to make sure everything works for every possible
// encoding of offsets (primitive, dictionary, run-end)
var allAllowedOffsetTypes = make(map[string]arrow.DataType)

func init() {
	// primitive offsetType
	allAllowedOffsetTypes["primitive-int16"] = arrow.PrimitiveTypes.Int16

	// dict-encoded offsetType
	allAllowedOffsetTypes["dict-Uint8"] = dict(arrow.PrimitiveTypes.Uint8)
	allAllowedOffsetTypes["dict-Uint16"] = dict(arrow.PrimitiveTypes.Uint16)
	allAllowedOffsetTypes["dict-Uint32"] = dict(arrow.PrimitiveTypes.Uint32)
	allAllowedOffsetTypes["dict-Uint64"] = dict(arrow.PrimitiveTypes.Uint64)
	allAllowedOffsetTypes["dict-Int8"] = dict(arrow.PrimitiveTypes.Int8)
	allAllowedOffsetTypes["dict-Int16"] = dict(arrow.PrimitiveTypes.Int16)
	allAllowedOffsetTypes["dict-Int32"] = dict(arrow.PrimitiveTypes.Int32)
	allAllowedOffsetTypes["dict-Int64"] = dict(arrow.PrimitiveTypes.Int64)

	// run-end encoded offsetType
	allAllowedOffsetTypes["ree-Int16"] = ree(arrow.PrimitiveTypes.Int16)
	allAllowedOffsetTypes["ree-Int32"] = ree(arrow.PrimitiveTypes.Int32)
	allAllowedOffsetTypes["ree-Int64"] = ree(arrow.PrimitiveTypes.Int64)
}

func TestTimestampWithOffsetTypePrimitiveBasics(t *testing.T) {
	typ := extensions.NewTimestampWithOffsetType(testTimeUnit)

	assert.Equal(t, "arrow.timestamp_with_offset", typ.ExtensionName())
	assert.True(t, typ.ExtensionEquals(typ))

	assert.True(t, arrow.TypeEqual(typ, typ))
	assert.True(t, arrow.TypeEqual(
		arrow.StructOf(
			arrow.Field{
				Name: "timestamp",
				Type: &arrow.TimestampType{
					Unit:     testTimeUnit,
					TimeZone: "UTC",
				},
				Nullable: false,
			},
			arrow.Field{
				Name:     "offset_minutes",
				Type:     arrow.PrimitiveTypes.Int16,
				Nullable: false,
			},
		),
		typ.StorageType()))

	assert.Equal(t, "extension<arrow.timestamp_with_offset>", typ.String())
}

func TestTimestampWithOffsetTypeDeserializeMetadata(t *testing.T) {
	typ := extensions.NewTimestampWithOffsetType(testTimeUnit)
	storage := typ.StorageType()

	for _, data := range []string{"", "{}"} {
		got, err := typ.Deserialize(storage, data)
		assert.NoError(t, err)
		assert.True(t, typ.ExtensionEquals(got))
	}

	_, err := typ.Deserialize(storage, "not-empty")
	assert.Error(t, err)
}

func TestTimestampWithOffsetTypeDeserializeInvalidStorage(t *testing.T) {
	base := extensions.NewTimestampWithOffsetType(testTimeUnit)

	utcTS := &arrow.TimestampType{Unit: testTimeUnit, TimeZone: "UTC"}
	tsField := arrow.Field{Name: "timestamp", Type: utcTS}
	offField := arrow.Field{Name: "offset_minutes", Type: arrow.PrimitiveTypes.Int16}

	badDict := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Int32}
	badREE := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32)
	nullableREE := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int16)

	valid, err := base.Deserialize(base.StorageType(), "")
	require.NoError(t, err)
	require.NotNil(t, valid)

	invalid := map[string]arrow.DataType{
		"not a struct":                 arrow.PrimitiveTypes.Int16,
		"too few fields":               arrow.StructOf(tsField),
		"too many fields":              arrow.StructOf(tsField, offField, offField),
		"timestamp wrong name":         arrow.StructOf(arrow.Field{Name: "ts", Type: utcTS}, offField),
		"timestamp not a timestamp":    arrow.StructOf(arrow.Field{Name: "timestamp", Type: arrow.PrimitiveTypes.Int64}, offField),
		"timestamp non-UTC zone":       arrow.StructOf(arrow.Field{Name: "timestamp", Type: &arrow.TimestampType{Unit: testTimeUnit, TimeZone: "America/New_York"}}, offField),
		"timestamp empty zone":         arrow.StructOf(arrow.Field{Name: "timestamp", Type: &arrow.TimestampType{Unit: testTimeUnit}}, offField),
		"timestamp nullable":           arrow.StructOf(arrow.Field{Name: "timestamp", Type: utcTS, Nullable: true}, offField),
		"offset wrong name":            arrow.StructOf(tsField, arrow.Field{Name: "offset", Type: arrow.PrimitiveTypes.Int16}),
		"offset wrong primitive type":  arrow.StructOf(tsField, arrow.Field{Name: "offset_minutes", Type: arrow.PrimitiveTypes.Int32}),
		"offset nullable":              arrow.StructOf(tsField, arrow.Field{Name: "offset_minutes", Type: arrow.PrimitiveTypes.Int16, Nullable: true}),
		"offset dict value not int16":  arrow.StructOf(tsField, arrow.Field{Name: "offset_minutes", Type: badDict}),
		"offset ree encoded not int16": arrow.StructOf(tsField, arrow.Field{Name: "offset_minutes", Type: badREE}),
		"offset ree values nullable":   arrow.StructOf(tsField, arrow.Field{Name: "offset_minutes", Type: nullableREE}),
		"fields swapped":               arrow.StructOf(offField, tsField),
	}

	for name, storage := range invalid {
		t.Run(name, func(t *testing.T) {
			_, err := base.Deserialize(storage, "")
			assert.Error(t, err)
		})
	}
}

func TestTimestampWithOffsetTypeRejectsNullableRunEndEncodedOffset(t *testing.T) {
	offsetType := arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int16)
	_, err := extensions.NewTimestampWithOffsetTypeCustomOffset(testTimeUnit, offsetType)
	assert.Error(t, err)
}

func assertDictBasics[I extensions.DictIndexType](t *testing.T, indexType I) {
	typ := extensions.NewTimestampWithOffsetTypeDictionaryEncoded(testTimeUnit, indexType)

	assert.Equal(t, "arrow.timestamp_with_offset", typ.ExtensionName())
	assert.True(t, typ.ExtensionEquals(typ))

	assert.True(t, arrow.TypeEqual(typ, typ))
	assert.True(t, arrow.TypeEqual(
		arrow.StructOf(
			arrow.Field{
				Name: "timestamp",
				Type: &arrow.TimestampType{
					Unit:     testTimeUnit,
					TimeZone: "UTC",
				},
				Nullable: false,
			},
			arrow.Field{
				Name:     "offset_minutes",
				Type:     dict(arrow.DataType(indexType)),
				Nullable: false,
			},
		),
		typ.StorageType()))

	assert.Equal(t, "extension<arrow.timestamp_with_offset>", typ.String())
}

func TestTimestampWithOffsetTypeDictionaryEncodedBasics(t *testing.T) {
	assertDictBasics(t, &arrow.Uint8Type{})
	assertDictBasics(t, &arrow.Uint16Type{})
	assertDictBasics(t, &arrow.Uint32Type{})
	assertDictBasics(t, &arrow.Uint64Type{})
	assertDictBasics(t, &arrow.Int8Type{})
	assertDictBasics(t, &arrow.Int16Type{})
	assertDictBasics(t, &arrow.Int32Type{})
	assertDictBasics(t, &arrow.Int64Type{})
}

func assertReeBasics[E extensions.RunEndsType](t *testing.T, runEndsType E) {
	typ := extensions.NewTimestampWithOffsetTypeRunEndEncoded(testTimeUnit, runEndsType)

	assert.Equal(t, "arrow.timestamp_with_offset", typ.ExtensionName())
	assert.True(t, typ.ExtensionEquals(typ))

	assert.True(t, arrow.TypeEqual(typ, typ))
	assert.True(t, arrow.TypeEqual(
		arrow.StructOf(
			arrow.Field{
				Name: "timestamp",
				Type: &arrow.TimestampType{
					Unit:     testTimeUnit,
					TimeZone: "UTC",
				},
				Nullable: false,
			},
			arrow.Field{
				Name:     "offset_minutes",
				Type:     ree(arrow.DataType(runEndsType)),
				Nullable: false,
			},
		),
		typ.StorageType()))

	assert.Equal(t, "extension<arrow.timestamp_with_offset>", typ.String())
}

func TestTimestampWithOffsetTypeRunEndEncodedBasics(t *testing.T) {
	assertReeBasics(t, &arrow.Int16Type{})
	assertReeBasics(t, &arrow.Int32Type{})
	assertReeBasics(t, &arrow.Int64Type{})
}

func TestTimestampWithOffsetEquals(t *testing.T) {
	// Completely different types are not equal
	assert.False(t, extensions.NewTimestampWithOffsetType(arrow.Nanosecond).ExtensionEquals(extensions.NewBool8Type()))

	// Different time units are not equal
	assert.False(t, extensions.NewTimestampWithOffsetType(arrow.Nanosecond).ExtensionEquals(extensions.NewTimestampWithOffsetType(arrow.Microsecond)))
	assert.False(t, extensions.NewTimestampWithOffsetType(arrow.Nanosecond).ExtensionEquals(extensions.NewTimestampWithOffsetType(arrow.Second)))
	assert.False(t, extensions.NewTimestampWithOffsetType(arrow.Microsecond).ExtensionEquals(extensions.NewTimestampWithOffsetType(arrow.Second)))

	// Different underlying storage type is not equal
	assert.False(t, extensions.NewTimestampWithOffsetType(arrow.Microsecond).ExtensionEquals(extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Int16Type{})))
	assert.False(t, extensions.NewTimestampWithOffsetType(arrow.Microsecond).ExtensionEquals(extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int16Type{})))
	assert.False(t, extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Int16Type{}).ExtensionEquals(extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int16Type{})))

	// Dict-encoding key type is not equal
	assert.False(t, extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Int16Type{}).ExtensionEquals(extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Uint16Type{})))

	// REE index type is not equal
	assert.False(t, extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int16Type{}).ExtensionEquals(extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int32Type{})))

	// Equals OK
	assert.True(t, extensions.NewTimestampWithOffsetType(arrow.Nanosecond).ExtensionEquals(extensions.NewTimestampWithOffsetType(arrow.Nanosecond)))
	assert.True(t, extensions.NewTimestampWithOffsetType(arrow.Microsecond).ExtensionEquals(extensions.NewTimestampWithOffsetType(arrow.Microsecond)))
	assert.True(t, extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Int16Type{}).ExtensionEquals(extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Int16Type{})))
	assert.True(t, extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Uint16Type{}).ExtensionEquals(extensions.NewTimestampWithOffsetTypeDictionaryEncoded(arrow.Microsecond, &arrow.Uint16Type{})))
	assert.True(t, extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int16Type{}).ExtensionEquals(extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int16Type{})))
	assert.True(t, extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int32Type{}).ExtensionEquals(extensions.NewTimestampWithOffsetTypeRunEndEncoded(arrow.Microsecond, &arrow.Int32Type{})))
}

func TestTimestampWithOffsetExtensionBuilder(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for name, offsetType := range allAllowedOffsetTypes {
		t.Run(name, func(t *testing.T) {
			builder, _ := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, offsetType)
			defer builder.Release()

			builder.Append(testDate0)
			builder.AppendNull()
			builder.Append(testDate1)
			builder.Append(testDate2)
			builder.Append(epoch)

			// it should build the array with the correct size
			arr := builder.NewArray()
			typedArr := arr.(*extensions.TimestampWithOffsetArray)
			assert.Equal(t, 5, arr.Data().Len())
			defer arr.Release()

			// typedArr.Value(i) should return values adjusted for their original timezone
			assert.Equal(t, testDate0, typedArr.Value(0))
			assert.Equal(t, testDate1, typedArr.Value(2))
			assert.Equal(t, testDate2, typedArr.Value(3))
			assert.Equal(t, epoch, typedArr.Value(4))

			// storage TimeUnit should be the same as we pass in to the builder, and storage timezone should be UTC
			timestampStructField := typedArr.Storage().(*array.Struct).Field(0)
			timestampStructDataType := timestampStructField.DataType().(*arrow.TimestampType)
			assert.Equal(t, timestampStructDataType.Unit, testTimeUnit)
			assert.Equal(t, timestampStructDataType.TimeZone, "UTC")

			// stored values should be equivalent to the raw values in UTC
			timestampsArr := timestampStructField.(*array.Timestamp)
			assert.Equal(t, testDate0.In(time.UTC), timestampsArr.Value(0).ToTime(testTimeUnit))
			assert.Equal(t, testDate1.In(time.UTC), timestampsArr.Value(2).ToTime(testTimeUnit))
			assert.Equal(t, testDate2.In(time.UTC), timestampsArr.Value(3).ToTime(testTimeUnit))
			assert.Equal(t, epoch.In(time.UTC), timestampsArr.Value(4).ToTime(testTimeUnit))

			// the array should encode itself as JSON and string
			arrStr := arr.String()
			assert.Equal(t, fmt.Sprintf(`["%[1]s" (null) "%[2]s" "%[3]s" "%[4]s"]`, testDate0, testDate1, testDate2, epoch), arrStr)
			jsonStr, err := json.Marshal(arr)
			assert.NoError(t, err)

			// roundtripping from JSON with array.FromJSON should work
			expectedDataType, _ := extensions.NewTimestampWithOffsetTypeCustomOffset(testTimeUnit, offsetType)
			roundtripped, _, err := array.FromJSON(mem, expectedDataType, bytes.NewReader(jsonStr))
			defer roundtripped.Release()
			assert.NoError(t, err)
			assert.Truef(t, array.Equal(arr, roundtripped), "expected %s\n\ngot %s", arr, roundtripped)
		})
	}
}

func TestTimestampWithOffsetBuilderAppendValuesLeadingNull(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for name, offsetType := range allAllowedOffsetTypes {
		t.Run(name, func(t *testing.T) {
			builder, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, offsetType)
			require.NoError(t, err)
			defer builder.Release()

			// A leading null as the very first operation on a fresh builder must not
			// corrupt the offsets. Reading every value below would panic on a
			// run-end encoded array whose run-ends and values children fell out of
			// sync (which happened when a run was continued before one existed).
			builder.AppendValues([]time.Time{epoch, testDate1, testDate2}, []bool{false, true, true})

			arr := builder.NewArray()
			defer arr.Release()
			typedArr := arr.(*extensions.TimestampWithOffsetArray)

			require.Equal(t, 3, arr.Data().Len())
			assert.True(t, typedArr.IsNull(0))
			assert.Equal(t, testDate1, typedArr.Value(1))
			assert.Equal(t, testDate2, typedArr.Value(2))
		})
	}
}

func TestTimestampWithOffsetBuilderRunEndEncodedNullContinuesRun(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	builder, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, ree(arrow.PrimitiveTypes.Int16))
	require.NoError(t, err)

	// The same offset surrounds a null. The null must continue the current run
	// rather than reset the tracked offset, otherwise one logical run is split
	// into two adjacent runs that share the same value.
	builder.AppendValues([]time.Time{testDate1, epoch, testDate1}, []bool{true, false, true})

	arr := builder.NewArray()
	defer arr.Release()
	typedArr := arr.(*extensions.TimestampWithOffsetArray)

	offsets := typedArr.Storage().(*array.Struct).Field(1).(*array.RunEndEncoded)
	assert.Equal(t, 1, offsets.Values().Len())

	assert.Equal(t, testDate1, typedArr.Value(0))
	assert.True(t, typedArr.IsNull(1))
	assert.Equal(t, testDate1, typedArr.Value(2))
}

func TestTimestampWithOffsetBuilderRunEndEncodedResizeContinuesRun(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	builder, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, ree(arrow.PrimitiveTypes.Int16))
	require.NoError(t, err)

	builder.Append(testDate1)
	builder.Resize(builder.Cap() * 2)
	builder.Append(testDate1)

	arr := builder.NewArray()
	defer arr.Release()
	offsets := arr.(*extensions.TimestampWithOffsetArray).Storage().(*array.Struct).Field(1).(*array.RunEndEncoded)
	assert.Equal(t, 1, offsets.Values().Len())
}

func TestTimestampWithOffsetBuilderAppendValuesNilValids(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// nil and empty validity slices must both be treated as all-valid so the
	// parent struct and its child builders stay the same length.
	validsVariants := map[string][]bool{"nil": nil, "empty": {}}

	for name, offsetType := range allAllowedOffsetTypes {
		for validsName, valids := range validsVariants {
			t.Run(name+"/"+validsName, func(t *testing.T) {
				builder, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, offsetType)
				require.NoError(t, err)
				defer builder.Release()

				builder.AppendValues([]time.Time{testDate0, testDate1, testDate2}, valids)

				arr := builder.NewArray()
				defer arr.Release()
				typedArr := arr.(*extensions.TimestampWithOffsetArray)

				require.Equal(t, 3, arr.Data().Len())
				assert.Equal(t, testDate0, typedArr.Value(0))
				assert.Equal(t, testDate1, typedArr.Value(1))
				assert.Equal(t, testDate2, typedArr.Value(2))
			})
		}
	}
}

func TestTimestampWithOffsetBuilderAppendValuesMismatchedValidsPanics(t *testing.T) {
	builder, err := extensions.NewTimestampWithOffsetBuilder(memory.DefaultAllocator, testTimeUnit, arrow.PrimitiveTypes.Int16)
	require.NoError(t, err)
	defer builder.Release()

	assert.Panics(t, func() {
		builder.AppendValues([]time.Time{testDate0, testDate1}, []bool{true})
	})
}

func TestTimestampWithOffsetBuilderReuseAfterNewArray(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for name, offsetType := range allAllowedOffsetTypes {
		t.Run(name, func(t *testing.T) {
			builder, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, offsetType)
			require.NoError(t, err)
			defer builder.Release()

			builder.Append(testDate1)
			arr1 := builder.NewArray()
			defer arr1.Release()

			// Reusing the builder must start a fresh run even when the first value
			// repeats the previous array's offset; otherwise a run-end-encoded
			// offset is continued on a freshly reset (empty) builder.
			builder.Append(testDate1)
			builder.Append(testDate2)
			arr2 := builder.NewArray()
			defer arr2.Release()

			typedArr := arr2.(*extensions.TimestampWithOffsetArray)
			require.Equal(t, 2, arr2.Data().Len())
			assert.Equal(t, testDate1, typedArr.Value(0))
			assert.Equal(t, testDate2, typedArr.Value(1))
		})
	}
}

func TestTimestampWithOffsetBuilderAppendNullBetweenEqualOffsets(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	builder, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, ree(arrow.PrimitiveTypes.Int16))
	require.NoError(t, err)

	// AppendNull appends a null offset run; the following value repeats the
	// pre-null offset and must start its own run instead of being folded into
	// the null run (which would decode the trailing value's offset as null).
	builder.Append(testDate1)
	builder.AppendNull()
	builder.Append(testDate1)

	arr := builder.NewArray()
	defer arr.Release()
	typedArr := arr.(*extensions.TimestampWithOffsetArray)

	require.Equal(t, 3, arr.Data().Len())
	assert.Equal(t, testDate1, typedArr.Value(0))
	assert.True(t, typedArr.IsNull(1))
	assert.Equal(t, testDate1, typedArr.Value(2))
}

func TestTimestampWithOffsetRunEndEncodedSliced(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for _, runEnds := range []arrow.DataType{
		arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
	} {
		t.Run(runEnds.String(), func(t *testing.T) {
			builder, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, ree(runEnds))
			require.NoError(t, err)

			// Offsets [0,0,-510,-510,-510,660,0] give run-ends [2,5,6,7], so a
			// slice starting at index 3 begins inside a later run: the case where
			// an offset-unaware physical index decodes the wrong run.
			values := []time.Time{testDate0, testDate0, testDate1, testDate1, testDate1, testDate2, epoch}
			builder.AppendValues(values, nil)
			arr := builder.NewArray().(*extensions.TimestampWithOffsetArray)
			defer arr.Release()

			want := arr.Values()

			for start := 0; start < arr.Len(); start++ {
				for end := start; end <= arr.Len(); end++ {
					sliced := array.NewSlice(arr, int64(start), int64(end)).(*extensions.TimestampWithOffsetArray)
					got := sliced.Values()
					require.Equalf(t, end-start, len(got), "slice [%d:%d]", start, end)
					for k := 0; k < end-start; k++ {
						require.Truef(t, want[start+k].Equal(got[k]), "slice [%d:%d] row %d instant: want %s got %s", start, end, k, want[start+k], got[k])
						_, wantOff := want[start+k].Zone()
						_, gotOff := got[k].Zone()
						require.Equalf(t, wantOff, gotOff, "slice [%d:%d] row %d offset", start, end, k)
					}
					sliced.Release()
				}
			}
		})
	}
}

func TestTimestampWithOffsetSubHourNegativeZone(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	// A negative offset smaller than one hour must keep its sign in the zone
	// name (regression: -30 minutes formatted as "UTC+00:30" instead of "UTC-00:30").
	b, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, arrow.PrimitiveTypes.Int16)
	require.NoError(t, err)
	b.Append(testDate0.In(time.FixedZone("UTC-00:30", -30*60)))
	arr := b.NewArray().(*extensions.TimestampWithOffsetArray)
	defer arr.Release()

	name, off := arr.Value(0).Zone()
	require.Equal(t, -30*60, off)
	require.Equal(t, "UTC-00:30", name)
}

func TestTimestampWithOffsetExtensionRecordBuilder(t *testing.T) {
	for name, offsetType := range allAllowedOffsetTypes {
		t.Run(name, func(t *testing.T) {
			dataType, _ := extensions.NewTimestampWithOffsetTypeCustomOffset(testTimeUnit, offsetType)
			schema := arrow.NewSchema([]arrow.Field{
				{
					Name:     "timestamp_with_offset",
					Nullable: true,
					Type:     dataType,
				},
			}, nil)
			builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
			defer builder.Release()

			fieldBuilder := builder.Field(0).(*extensions.TimestampWithOffsetBuilder)

			// append a simple time.Time
			fieldBuilder.Append(testDate0)

			// append the epoch
			fieldBuilder.Append(epoch)

			// append a null and 2 time.Time all at once
			values := []time.Time{
				time.Unix(0, 0).In(time.UTC),
				testDate1,
				testDate2,
			}
			valids := []bool{false, true, true}
			fieldBuilder.AppendValues(values, valids)

			// append a value from RFC3339 string
			fieldBuilder.AppendValueFromString(testDate0.Format(time.RFC3339))

			// append value formatted in a different string layout
			fieldBuilder.Layout = time.RFC3339Nano
			fieldBuilder.AppendValueFromString(testDate1.Format(time.RFC3339Nano))

			record := builder.NewRecordBatch()

			// Record batch should JSON-encode values containing per-row timezone info
			json, err := record.MarshalJSON()
			require.NoError(t, err)
			expect := `[{"timestamp_with_offset":"2025-01-01T00:00:00Z"}
,{"timestamp_with_offset":"1970-01-01T00:00:00Z"}
,{"timestamp_with_offset":null}
,{"timestamp_with_offset":"2024-12-31T15:30:00-08:30"}
,{"timestamp_with_offset":"2025-01-01T11:00:00+11:00"}
,{"timestamp_with_offset":"2025-01-01T00:00:00Z"}
,{"timestamp_with_offset":"2024-12-31T15:30:00-08:30"}
]`
			require.Equal(t, expect, string(json))

			// Record batch roundtrip to JSON should work
			roundtripped, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, bytes.NewReader(json))
			require.NoError(t, err)
			defer roundtripped.Release()
			require.Equal(t, schema, roundtripped.Schema())
			// FIXME: ideally array.RecordEqual would succeed after roundtripping.
			// It currently doesn't because it compares the inner non-nullable struct
			// child validity bitmaps, which differ between builder output and JSON
			// reader output. That inner-nullability parity is decoupled from this
			// type (tracked in apache/arrow-go#918), so for now avoid RecordEqual and
			// assert only what this type guarantees: per-row instant, offset, validity.
			origArr := record.Column(0).(*extensions.TimestampWithOffsetArray)
			gotArr := roundtripped.Column(0).(*extensions.TimestampWithOffsetArray)
			require.Equal(t, origArr.Len(), gotArr.Len())
			for i := 0; i < origArr.Len(); i++ {
				require.Equalf(t, origArr.IsNull(i), gotArr.IsNull(i), "validity mismatch at row %d", i)
				if origArr.IsValid(i) {
					want, got := origArr.Value(i), gotArr.Value(i)
					require.Truef(t, want.Equal(got), "instant mismatch at row %d: %s vs %s", i, want, got)
					_, wantOff := want.Zone()
					_, gotOff := got.Zone()
					require.Equalf(t, wantOff, gotOff, "offset mismatch at row %d", i)
				}
			}
		})
	}
}

func TestTimestampWithOffsetExtensionRecordBuilderRollsBackState(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	dataType, err := extensions.NewTimestampWithOffsetTypeCustomOffset(testTimeUnit, ree(arrow.PrimitiveTypes.Int16))
	require.NoError(t, err)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "timestamp_with_offset", Type: dataType},
		{Name: "other", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	builder := array.NewRecordBuilder(mem, schema)
	defer builder.Release()

	require.NoError(t, builder.UnmarshalJSON([]byte(`{"timestamp_with_offset":"2025-01-01T00:00:00+01:00","other":1}`)))
	require.Error(t, builder.UnmarshalJSON([]byte(`{"timestamp_with_offset":"2025-01-01T00:00:00+01:00","other":"invalid"}`)))
	require.NoError(t, builder.UnmarshalJSON([]byte(`{"timestamp_with_offset":"2025-01-01T00:00:00+01:00","other":2}`)))

	rec := builder.NewRecordBatch()
	defer rec.Release()

	values := rec.Column(0).(*extensions.TimestampWithOffsetArray)
	require.Equal(t, 2, values.Len())
	_, offset := values.Value(0).Zone()
	require.Equal(t, 60*60, offset)
	_, offset = values.Value(1).Zone()
	require.Equal(t, 60*60, offset)
	offsets := values.Storage().(*array.Struct).Field(1).(*array.RunEndEncoded)
	require.Equal(t, 1, offsets.RunEndsArr().Len())
}

func TestTimestampWithOffsetTypeBatchIPCRoundTrip(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	for name, offsetType := range allAllowedOffsetTypes {
		t.Run(name, func(t *testing.T) {
			builder, _ := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, offsetType)
			defer builder.Release()
			builder.Append(testDate0)
			builder.AppendNull()
			builder.Append(testDate1)
			builder.Append(testDate2)
			builder.Append(epoch)
			arr := builder.NewArray()
			defer arr.Release()

			typ, _ := extensions.NewTimestampWithOffsetTypeCustomOffset(testTimeUnit, offsetType)

			batch := array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "timestamp_with_offset", Type: typ, Nullable: true}}, nil), []arrow.Array{arr}, -1)
			defer batch.Release()

			var written arrow.RecordBatch
			{
				var buf bytes.Buffer
				wr := ipc.NewWriter(&buf, ipc.WithSchema(batch.Schema()))
				require.NoError(t, wr.Write(batch))
				require.NoError(t, wr.Close())

				rdr, err := ipc.NewReader(&buf)
				require.NoError(t, err)
				written, err = rdr.Read()
				require.NoError(t, err)
				written.Retain()
				defer written.Release()
				rdr.Release()
			}

			assert.Truef(t, batch.Schema().Equal(written.Schema()), "expected: %s\n\ngot: %s",
				batch.Schema(), written.Schema())
			if _, ok := offsetType.(*arrow.RunEndEncodedType); ok {
				writtenType := written.Schema().Field(0).Type.(*extensions.TimestampWithOffsetType)
				assert.False(t, writtenType.OffsetType().(*arrow.RunEndEncodedType).ValueNullable)
			}

			assert.Truef(t, array.RecordEqual(batch, written), "expected: %s\n\ngot: %s",
				batch, written)
		})
	}
}

func TestTimestampWithOffsetBuilderUnmarshalJSON(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for name, offsetType := range allAllowedOffsetTypes {
		t.Run(name, func(t *testing.T) {
			b, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, offsetType)
			require.NoError(t, err)
			defer b.Release()

			data := []byte(`["2025-01-01T00:00:00+01:00",null,"2024-12-31T15:30:00-08:30"]`)
			require.NoError(t, b.UnmarshalJSON(data))
			arr := b.NewArray().(*extensions.TimestampWithOffsetArray)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))
			require.Equal(t, 3, arr.Len())
			assert.True(t, arr.IsValid(0))
			assert.True(t, arr.IsNull(1))
			assert.True(t, arr.IsValid(2))

			want0 := time.Date(2024, 12, 31, 23, 0, 0, 0, time.UTC)
			_, off0 := arr.Value(0).Zone()
			assert.Equal(t, 60*60, off0)
			assert.Truef(t, want0.Equal(arr.Value(0)), "want %s, got %s", want0, arr.Value(0))

			want2 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			_, off2 := arr.Value(2).Zone()
			assert.Equal(t, -8*60*60-30*60, off2)
			assert.Truef(t, want2.Equal(arr.Value(2)), "want %s, got %s", want2, arr.Value(2))
		})
	}
}

func TestTimestampWithOffsetBuilderUnmarshalJSONObject(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for name, offsetType := range allAllowedOffsetTypes {
		t.Run(name, func(t *testing.T) {
			b, err := extensions.NewTimestampWithOffsetBuilder(mem, arrow.Second, offsetType)
			require.NoError(t, err)
			defer b.Release()

			// Strings and storage objects can be mixed, also within an offset run.
			require.NoError(t, b.UnmarshalJSON([]byte(`[
				"1970-01-01T01:00:01+01:00",
				{"timestamp": 2, "offset_minutes": 60},
				{"offset_minutes": 60, "timestamp": 3},
				"1970-01-01T01:00:04+01:00",
				null,
				{"timestamp": 5, "offset_minutes": -90}
			]`)))
			arr := b.NewArray().(*extensions.TimestampWithOffsetArray)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))
			require.Equal(t, 6, arr.Len())
			require.True(t, arr.IsNull(4))
			for i, want := range map[int][2]int64{0: {1, 60}, 1: {2, 60}, 2: {3, 60}, 3: {4, 60}, 5: {5, -90}} {
				_, offset := arr.Value(i).Zone()
				assert.Equal(t, want, [2]int64{arr.Value(i).Unix(), int64(offset / 60)}, i)
			}

			for _, input := range []string{`[{"timestamp": 1}]`, `[{"offset_minutes": 1}]`, `[true]`, `["bad"]`, `true`} {
				require.Error(t, b.UnmarshalJSON([]byte(input)), input)
				require.Zero(t, b.Len(), input)
			}
		})
	}
}

func TestTimestampWithOffsetValueOffsets(t *testing.T) {
	offsets := []int{0, 1, -1, 30, -30, 60, -300, 330, 345, -480, 840, -720, 1440, -1440, 1441, -1441, 32767, -32768}
	units := []arrow.TimeUnit{arrow.Second, arrow.Millisecond, arrow.Microsecond, arrow.Nanosecond}
	base := time.Date(2025, 3, 15, 12, 34, 56, 123456789, time.UTC)
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	for _, unit := range units {
		t.Run(unit.String(), func(t *testing.T) {
			b, err := extensions.NewTimestampWithOffsetBuilder(mem, unit, arrow.PrimitiveTypes.Int16)
			require.NoError(t, err)
			defer b.Release()

			var rawOffsets []int
			for _, off := range offsets {
				loc := time.FixedZone("source", off*60)
				b.Append(base.In(loc))
				rawOffsets = append(rawOffsets, off)
				// A second row with the same offset exercises cached zones too.
				b.Append(base.In(loc))
				rawOffsets = append(rawOffsets, off)
			}
			arr := b.NewArray().(*extensions.TimestampWithOffsetArray)
			defer arr.Release()
			require.NoError(t, array.ValidateFull(arr))

			stamps := arr.Storage().(*array.Struct).Field(0).(*array.Timestamp)
			values := arr.Values()
			require.Len(t, values, len(rawOffsets))
			for i, off := range rawOffsets {
				sign := "+"
				abs := off
				if abs < 0 {
					sign, abs = "-", -abs
				}
				loc := time.FixedZone(fmt.Sprintf("UTC%s%02d:%02d", sign, abs/60, abs%60), off*60)
				want := stamps.Value(i).ToTime(unit).In(loc)
				got := arr.Value(i)
				require.Equal(t, want.String(), got.String(), i)
				require.True(t, want.Equal(got), i)
				require.Equal(t, want, values[i], i)
				require.Equal(t, want.String(), arr.ValueStr(i), i)
			}
		})
	}
}

func TestTimestampWithOffsetValueReusesCachedZoneInRange(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer mem.AssertSize(t, 0)

	// +05:30 is a half-hour offset inside the cached range (±24 h) and avoids
	// whole-hour zone caching, so repeated reads can share a location only if
	// the array reuses the cached zone itself.
	loc := time.FixedZone("UTC+05:30", 330*60)
	base := time.Date(2025, 3, 15, 12, 34, 56, 0, time.UTC)

	b, err := extensions.NewTimestampWithOffsetBuilder(mem, testTimeUnit, arrow.PrimitiveTypes.Int16)
	require.NoError(t, err)
	defer b.Release()
	b.Append(base.In(loc))
	b.Append(base.In(loc))

	arr := b.NewArray().(*extensions.TimestampWithOffsetArray)
	defer arr.Release()

	first, second := arr.Value(0), arr.Value(1)
	_, offset := first.Zone()
	require.Equal(t, 330*60, offset)
	require.Same(t, first.Location(), second.Location())
}

func TestTimestampWithOffsetTypeMarshalJSON(t *testing.T) {
	got, err := json.Marshal(extensions.NewTimestampWithOffsetType(arrow.Microsecond))
	require.NoError(t, err)
	assert.JSONEq(t, `{"name": "arrow.timestamp_with_offset", "metadata": ""}`, string(got))
}
