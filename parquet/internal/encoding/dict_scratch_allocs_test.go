//go:build !race && !asan && !msan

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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/internal/utils"
	"github.com/apache/arrow-go/v18/parquet/schema"
)

func TestDictByteArrayDecoderScratchReuseNoAllocs(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	const (
		runs     = 20
		count    = 2048
		bitWidth = 4
	)
	dictValues := make([]string, 1<<bitWidth)
	for i := range dictValues {
		dictValues[i] = "value-entry-0000"
	}
	dictBuf := buildPlainByteArrayDict(dictValues)
	idxBuf := encodeDictIndexData(t, count, bitWidth)

	col := schema.NewColumn(schema.NewByteArrayNode("v", parquet.Repetitions.Required, -1), 0, 0)
	dictDec := NewDecoder(parquet.Types.ByteArray, parquet.Encodings.Plain, col, mem)
	if err := dictDec.SetData(len(dictValues), dictBuf); err != nil {
		t.Fatal(err)
	}
	dec := NewDictDecoder(parquet.Types.ByteArray, col, mem).(*DictByteArrayDecoder)
	dec.SetDict(dictDec)

	bldr := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
	defer bldr.Release()
	totalVals := (runs + 3) * count
	bldr.Reserve(totalVals)
	bldr.ReserveData(totalVals * len(dictValues[0]))

	if err := dec.SetData(count, idxBuf); err != nil {
		t.Fatal(err)
	}
	if n, err := dec.DecodeToBinaryBuilder(bldr, count); err != nil || n != count {
		t.Fatalf("warmup DecodeToBinaryBuilder = (%d, %v), want (%d, nil)", n, err, count)
	}
	var probeIn [4]byte
	var probeOut [32]uint32
	if utils.Unpack32Vectorized(probeIn[:], probeOut[:], 1) == 0 {
		t.Skip("vectorized unpack32 unavailable; scalar unpack32Default allocates per 32-element group")
	}

	allocs := testing.AllocsPerRun(runs, func() {
		if err := dec.SetData(count, idxBuf); err != nil {
			t.Fatal(err)
		}
		n, err := dec.DecodeToBinaryBuilder(bldr, count)
		if err != nil || n != count {
			t.Fatalf("DecodeToBinaryBuilder = (%d, %v), want (%d, nil)", n, err, count)
		}
	})
	if allocs != 0 {
		t.Fatalf("DecodeToBinaryBuilder allocated %.1f times/run after warmup, want 0", allocs)
	}
}
