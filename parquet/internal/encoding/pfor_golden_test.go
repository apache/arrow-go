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
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"slices"
	"testing"

	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/stretchr/testify/require"
)

// The columns below are the ones the Arrow C++ PFOR tests write golden pages
// from. Each is 2,348 values, two full vectors and a 300-value tail, drawn from
// a xorshift32 generator so that every implementation can rebuild them. The
// INT64 column of each is v * 1000003 + 2^40.
const pforGoldenLen = 2348

type pforGoldenColumn struct {
	name string
	gen  func(i uint32, r func() uint32) uint32
}

func pforGoldenColumns() []pforGoldenColumn {
	var x uint32
	return []pforGoldenColumn{
		{"sorted_smooth", func(i uint32, r func() uint32) uint32 {
			if i == 0 {
				x = 1000
			}
			x += r() % 7
			return x
		}},
		{"sorted_spikes", func(i uint32, r func() uint32) uint32 {
			if i == 0 {
				x = 1048576
			}
			x += r()%5 - 2
			if i%509 == 0 {
				return x + 5000000
			}
			return x
		}},
		{"random_walk", func(i uint32, r func() uint32) uint32 {
			if i == 0 {
				x = 0
			}
			x += r()%2001 - 1000
			return x
		}},
		{"sawtooth", func(i uint32, _ func() uint32) uint32 { return (i * 37) % 1000 }},
		{"timestamps_jitter", func(i uint32, r func() uint32) uint32 { return 1600000000 + i*1000 + r()%50 }},
		{"constant", func(uint32, func() uint32) uint32 { return 42 }},
		{"constant_step", func(i uint32, _ func() uint32) uint32 { return 7 * i }},
		{"descending", func(i uint32, _ func() uint32) uint32 { return 100000 - 3*i }},
		{"random_full", func(_ uint32, r func() uint32) uint32 { return r() }},
		{"cluster_low_outliers", func(i uint32, r func() uint32) uint32 {
			if i%97 == 0 {
				return i
			}
			return 1000000 + r()%16
		}},
	}
}

func (c pforGoldenColumn) values() ([]int32, []int64) {
	s := uint32(2463534242)
	r := func() uint32 {
		s ^= s << 13
		s ^= s >> 17
		s ^= s << 5
		return s
	}
	v32 := make([]int32, pforGoldenLen)
	v64 := make([]int64, pforGoldenLen)
	for i := range v32 {
		v32[i] = int32(c.gen(uint32(i), r))
		v64[i] = int64(v32[i])*1000003 + 1<<40
	}
	return v32, v64
}

// SHA-256 of the C++ golden pages, int32 then int64, keyed by column. They pin
// the encoder to the bytes the other implementations write. Set PFOR_GOLDEN_DIR
// to a directory of those pages to also decode them directly.
var pforGoldenPlainSHA256 = map[string][2]string{
	"sorted_smooth":        {"0877a96319bd24bcff6a75c0629155dcf0817ceb3ae0e62162bd0c8e9c494df0", "c2bf79525f834ab3e43efe3c2a0f9c7c74912ffd0b28319e0781ad73e6f5ea0b"},
	"sorted_spikes":        {"883a2f12e667061d66faf26e5f280e70698cb14493ffc93f3f2d9491888b9978", "fe3272e41907180da269e528981b30639fd6476a5dc53829b647fa8b68e2d463"},
	"random_walk":          {"439e03fb425250e8ac9062466487640eec78022b8970f93815ba300da0cfa5c8", "3c5a99fd908a0586a40a09368160586662d3e118f4b2508bc6c3f752aa7bd49c"},
	"sawtooth":             {"d14156d43ebc3baf70e4b211ad715965b2364f678d6cd958b7c81870a0da9d5d", "87f37e6ff40122c1a88ae709cba317831a4734a1e24d5adf5b7874319871bb02"},
	"timestamps_jitter":    {"534774ab0b6351100ee122072d2941f41ddbdbdff2220eeb3adac3f62e372f87", "2f5b3e1e50533583c303fe508146250737dcaddfc09ada657efe9f566f2febd1"},
	"constant":             {"b129729c2689acdf8c25c37841b6c0e55a1780eefd8d364f1e9835fcb140299e", "b3227f207e54e947c57a323c9b86515c6ce093a0e4a3d59203aa3ad5002ff731"},
	"constant_step":        {"2d31ed222c3e900289eb444f6e47173a0f7873c7e1b8e6a591e0ef485bcfe61e", "7c5d7ad2fd3caca54b16e08362e3b279c83c2562f191b993291d2306a91ade42"},
	"descending":           {"48da7f57d7bec4add65adff0ff1b677965b75d86d12dfbf05eeb77a07f59db74", "848247c41403336d24f64a55c8bbbf2032e8f9b035af64d8d22135ab767152a1"},
	"random_full":          {"6d8c7759e6e3c29e2490fc7b1d085db2d00c9f1d613671b9dbe61f6c974409f4", "504e25ad97747dc16a02249f9e9e244af59ad3c6305033842a705e449b5a9b70"},
	"cluster_low_outliers": {"6ef62426283f78b69de9a5f00624b8d906a5ab71e8773f0ba65c95ca2996ecf5", "b95f4b1cde1b857543ffc3c7d97fb95ba4a49cad193d74ea2df854d7afb26f6e"},
}

func pforEncodePage[T pforInt](t *testing.T, values []T) []byte {
	t.Helper()
	enc := newPFOREncoder[T](format.Encoding_PFOR, nil, nil)
	defer enc.Release()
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

func pforSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestPFORGoldenPagesPlain(t *testing.T) {
	dir := os.Getenv("PFOR_GOLDEN_DIR")
	for _, c := range pforGoldenColumns() {
		t.Run(c.name, func(t *testing.T) {
			v32, v64 := c.values()
			want := pforGoldenPlainSHA256[c.name]
			p32, p64 := pforEncodePage(t, v32), pforEncodePage(t, v64)
			require.Equal(t, want[0], pforSHA256(p32), "int32 page")
			require.Equal(t, want[1], pforSHA256(p64), "int64 page")
			require.Equal(t, v32, pforDecodePage[int32](t, p32, len(v32)))
			require.Equal(t, v64, pforDecodePage[int64](t, p64, len(v64)))

			if dir == "" {
				return
			}
			for _, f := range []struct {
				suffix string
				check  func(page []byte)
			}{
				{".plain.page", func(page []byte) { require.Equal(t, v32, pforDecodePage[int32](t, page, len(v32))) }},
				{".i64.plain.page", func(page []byte) { require.Equal(t, v64, pforDecodePage[int64](t, page, len(v64))) }},
			} {
				page, err := os.ReadFile(filepath.Join(dir, c.name+f.suffix))
				require.NoError(t, err)
				f.check(page)
			}
		})
	}
}
