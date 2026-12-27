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

//go:build !race && !asan && !msan

package encoding

import (
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	pqutils "github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/stretchr/testify/require"
)

func TestFLBABytesDecoderZeroAllocs(t *testing.T) {
	const (
		width     = 16
		batchSize = 256
		runs      = 20
		totalVals = (runs + 2) * batchSize
	)
	col := makeFLBATestColumn(width)
	denseVals := makeFLBATestValues(totalVals, width, 0x66)
	validBits, nullCount := makeNullBitmap(batchSize, 50, 3)
	spacedVals := denseVals[:(runs+2)*(batchSize-nullCount)]
	out := make([]byte, batchSize*width)

	modes := []struct {
		name   string
		vals   []parquet.FixedLenByteArray
		decode func(FixedLenByteArrayBytesDecoder) (int, error)
	}{
		{"Dense", denseVals, func(dec FixedLenByteArrayBytesDecoder) (int, error) { return dec.DecodeBytes(out, batchSize) }},
		{"Spaced", spacedVals, func(dec FixedLenByteArrayBytesDecoder) (int, error) {
			return dec.DecodeSpacedBytes(out, batchSize, nullCount, validBits, 3)
		}},
	}

	for _, setup := range flbaAllSetups {
		if setup.streaming {
			continue
		}
		for _, mode := range modes {
			t.Run(setup.name+"/"+mode.name, func(t *testing.T) {
				if setup.useDict {
					var probeIn [4]byte
					var probeOut [32]uint32
					if pqutils.Unpack32Vectorized(probeIn[:], probeOut[:], 1) == 0 {
						t.Skip("vectorized unpack32 unavailable; scalar unpack32Default allocates per 32-element group")
					}
				}
				dec, data := setup.open(t, col, mode.vals)
				n, err := dec.DecodeBytes(make([]byte, len(mode.vals)*width), len(mode.vals))
				require.NoError(t, err)
				require.Equal(t, len(mode.vals), n)

				require.NoError(t, dec.SetData(len(mode.vals), data))
				n, err = mode.decode(dec)
				require.NoError(t, err)
				require.Equal(t, batchSize, n)

				allocs := testing.AllocsPerRun(runs, func() {
					n, err := mode.decode(dec)
					if err != nil || n != batchSize {
						t.Fatalf("%s = (%d, %v), want (%d, nil)", mode.name, n, err, batchSize)
					}
				})
				require.Zero(t, allocs)
			})
		}
	}
}
