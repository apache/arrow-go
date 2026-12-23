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

package encoding

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/stretchr/testify/require"
)

// pforGoldenColumns are the columns of the PFOR pages in parquet-testing's
// data/pfor directory. Each has a .values file of little-endian int32 values,
// a .i64.values file of the same column widened to int64, and one page per
// encoder configuration.
var pforGoldenColumns = []string{
	"sorted_smooth", "sorted_spikes", "random_walk", "sawtooth", "timestamps_jitter",
	"constant", "constant_step", "descending", "random_full", "cluster_low_outliers",
}

func pforGoldenDir(t testing.TB) string {
	t.Helper()
	dir := os.Getenv("PARQUET_TEST_DATA")
	if dir == "" {
		dir = "../../../parquet-testing/data"
		t.Log("PARQUET_TEST_DATA not set, using ../../../parquet-testing/data")
	}
	dir = filepath.Join(dir, "pfor")
	require.DirExists(t, dir)
	return dir
}

func pforReadGoldenValues[T pforInt](t *testing.T, path string) []T {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	width := pforByteWidth[T]()
	out := make([]T, len(b)/width)
	for i := range out {
		out[i] = pforReadInt[T](b[width*i:])
	}
	return out
}

func pforEncodePage[T pforInt](t *testing.T, values []T) []byte {
	t.Helper()
	return pforEncodePageWith(t, values, func(*pforEncoder[T]) {})
}

func pforEncodePageWith[T pforInt](t *testing.T, values []T, configure func(*pforEncoder[T])) []byte {
	t.Helper()
	enc := newPFOREncoder[T](format.Encoding_PFOR, nil, nil)
	defer enc.Release()
	configure(enc)
	enc.Put(values)
	buf, err := enc.FlushValues()
	require.NoError(t, err)
	defer buf.Release()
	return slices.Clone(buf.Bytes())
}

func pforDecodePage[T pforInt](t *testing.T, page []byte, n int) []T {
	t.Helper()
	dec := newPFORDecoder[T](format.Encoding_PFOR, nil)
	require.NoError(t, dec.SetData(n, page))
	out := make([]T, n)
	got, err := dec.Decode(out)
	require.NoError(t, err)
	require.Equal(t, n, got)
	return out
}

// pforCheckGoldenPage decodes the page at path to values and encodes values back
// to the same bytes.
func pforCheckGoldenPage[T pforInt](t *testing.T, path string, values []T, encode func([]T) []byte) {
	t.Helper()
	page, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, values, pforDecodePage[T](t, page, len(values)), "decode %s", filepath.Base(path))
	require.Equal(t, page, encode(values), "encode %s", filepath.Base(path))
}

type pforGoldenFamily[T pforInt] struct {
	suffix    string
	configure func(*pforEncoder[T])
}

func pforGoldenFamilies[T pforInt](t *testing.T) []pforGoldenFamily[T] {
	return []pforGoldenFamily[T]{
		{"raw", func(e *pforEncoder[T]) { require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaDisabled)) }},
		{"auto", func(*pforEncoder[T]) {}},
		{"seq", func(e *pforEncoder[T]) { e.plan.forceDelta = true }},
	}
}

// Packing mode 1 has INT32 pages only.
func pforFastLanesGoldenFamilies(t *testing.T) []pforGoldenFamily[int32] {
	return []pforGoldenFamily[int32]{
		{"fl", func(e *pforEncoder[int32]) {
			e.plan.forceDelta = true
			require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaFastLanes))
		}},
		{"flauto", func(e *pforEncoder[int32]) {
			require.NoError(t, e.SetDeltaMode(parquet.PFORDeltaFastLanes))
		}},
	}
}

func TestPFORGoldenPagesRoundTripByteForByte(t *testing.T) {
	dir := pforGoldenDir(t)
	for _, name := range pforGoldenColumns {
		t.Run(name, func(t *testing.T) {
			v32 := pforReadGoldenValues[int32](t, filepath.Join(dir, name+".values"))
			v64 := pforReadGoldenValues[int64](t, filepath.Join(dir, name+".i64.values"))
			for _, f := range append(pforGoldenFamilies[int32](t), pforFastLanesGoldenFamilies(t)...) {
				pforCheckGoldenPage(t, filepath.Join(dir, name+"."+f.suffix+".page"), v32,
					func(v []int32) []byte { return pforEncodePageWith(t, v, f.configure) })
			}
			for _, f := range pforGoldenFamilies[int64](t) {
				pforCheckGoldenPage(t, filepath.Join(dir, name+".i64."+f.suffix+".page"), v64,
					func(v []int64) []byte { return pforEncodePageWith(t, v, f.configure) })
			}
		})
	}
}

// The .plain pages come from a writer that frames every vector at its minimum
// and has no delta mode. The encoder searches for the frame, so it does not
// write them, but a reader has to decode them.
func TestPFORMinimumFramePagesDecode(t *testing.T) {
	dir := pforGoldenDir(t)
	for _, name := range pforGoldenColumns {
		t.Run(name, func(t *testing.T) {
			v32 := pforReadGoldenValues[int32](t, filepath.Join(dir, name+".values"))
			v64 := pforReadGoldenValues[int64](t, filepath.Join(dir, name+".i64.values"))
			page, err := os.ReadFile(filepath.Join(dir, name+".plain.page"))
			require.NoError(t, err)
			require.Equal(t, v32, pforDecodePage[int32](t, page, len(v32)))
			page, err = os.ReadFile(filepath.Join(dir, name+".i64.plain.page"))
			require.NoError(t, err)
			require.Equal(t, v64, pforDecodePage[int64](t, page, len(v64)))
		})
	}
}
