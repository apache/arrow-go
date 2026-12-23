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

//go:build !asan

package variant_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewMetadataZeroAllocs(t *testing.T) {
	raw := twoFieldObject(t).Metadata().Bytes()

	allocs := testing.AllocsPerRun(100, func() {
		m, merr := variant.NewMetadata(raw)
		if merr != nil || m.DictionarySize() != 2 {
			t.Fatalf("unexpected result: size=%d err=%v", m.DictionarySize(), merr)
		}
	})
	assert.Zero(t, allocs)
}

func TestGetByPathZeroAllocs(t *testing.T) {
	v := buildVar(t, map[string]any{
		"a": []any{map[string]any{"b": int64(1)}, map[string]any{"b": int64(42)}},
	})
	path := variant.VariantPath{}.Field("a").Index(1).Field("b")
	leaf, found, err := v.GetByPath(path)
	require.NoError(t, err)
	require.True(t, found)
	assert.EqualValues(t, 42, leaf.Value())

	allocs := testing.AllocsPerRun(100, func() {
		got, ok, gerr := v.GetByPath(path)
		if gerr != nil || !ok || len(got.Bytes()) == 0 {
			t.Fatalf("unexpected GetByPath result: ok=%v err=%v", ok, gerr)
		}
	})
	assert.Zero(t, allocs)
}

func TestValueEqualZeroAllocs(t *testing.T) {
	value := map[string]any{
		"a": []any{int64(1), "x", map[string]any{"b": 1.5, "c": nil}},
		"d": "a string too long for the short string encoding......................",
	}
	a := buildVar(t, value)
	// another dictionary, so Equal walks the whole value
	b := buildVariant(t, func(b *variant.Builder) error {
		b.AddKey("unused")
		return b.Append(value)
	})
	require.True(t, a.Equal(b))

	allocs := testing.AllocsPerRun(100, func() {
		if !a.Equal(b) {
			t.Fatal("values should be equal")
		}
	})
	assert.Zero(t, allocs)
}
