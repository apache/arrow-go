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

//go:build go1.18

package compute_test

import (
	"context"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
	"github.com/stretchr/testify/require"
)

func TestSignFloatingSpecialValues(t *testing.T) {
	ctx := context.Background()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	t.Run("float32", func(t *testing.T) {
		in := exec.ArrayFromSlice(mem, []float32{
			float32(math.NaN()), float32(math.Inf(1)), float32(math.Inf(-1)), 0, float32(math.Copysign(0, -1)),
		})
		defer in.Release()
		want := exec.ArrayFromSlice(mem, []float32{
			float32(math.NaN()), 1, -1, 0, 0,
		})
		checkSignDatum(t, ctx, in, want)
	})

	t.Run("float64", func(t *testing.T) {
		in := exec.ArrayFromSlice(mem, []float64{
			math.NaN(), math.Inf(1), math.Inf(-1), 0, math.Copysign(0, -1),
		})
		defer in.Release()
		want := exec.ArrayFromSlice(mem, []float64{
			math.NaN(), 1, -1, 0, 0,
		})
		checkSignDatum(t, ctx, in, want)
	})
}

func checkSignDatum(t *testing.T, ctx context.Context, in, want arrow.Array) {
	t.Helper()
	defer want.Release()
	got, err := compute.Sign(ctx, &compute.ArrayDatum{Value: in.Data()})
	require.NoError(t, err)
	defer got.Release()
	assertDatumsEqual(t, &compute.ArrayDatum{Value: want.Data()}, got,
		[]array.EqualOption{array.WithNaNsEqual(true)},
		[]scalar.EqualOption{scalar.WithNaNsEqual(true)})
}
