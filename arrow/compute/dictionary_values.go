// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//go:build go1.18

package compute

import (
	"context"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// dictionaryArrayDatum returns the dictionary array held by an array datum,
// or ok=false when d is not a plain (non-chunked) dictionary array.
func dictionaryArrayDatum(d Datum) (*array.Dictionary, bool) {
	ad, ok := d.(*ArrayDatum)
	if !ok || ad.Value == nil || ad.Value.DataType().ID() != arrow.DICTIONARY {
		return nil, false
	}
	return array.NewDictionaryData(ad.Value), true
}

// isBinaryLikeDictionaryArray reports whether d is a dictionary array whose
// values are non-view byte-oriented (or fixed-size binary), where avoiding a
// per-row decode is worthwhile. View-typed values stay on the validated
// dictionary-to-view cast path.
func isBinaryLikeDictionaryArray(d Datum, allowFSB bool) bool {
	ad, ok := d.(*ArrayDatum)
	if !ok || ad.Value == nil {
		return false
	}
	dictType, ok := ad.Value.DataType().(*arrow.DictionaryType)
	if !ok {
		return false
	}
	switch dictType.ValueType.ID() {
	case arrow.BINARY, arrow.STRING, arrow.LARGE_BINARY, arrow.LARGE_STRING:
		return true
	case arrow.FIXED_SIZE_BINARY:
		return allowFSB
	}
	return false
}

// liftDictionaryArray runs fn with the dictionary's value array replacing the
// dictionary argument and gathers the small result back through the original
// indices. It returns ok=false on any error or inapplicable shape so callers
// fall back to the normal row-wise path, preserving results and errors.
func liftDictionaryArray(ctx context.Context, fn Function, opt FunctionOptions, args []Datum, dictArg int) (Datum, bool) {
	dict, ok := dictionaryArrayDatum(args[dictArg])
	if !ok {
		return nil, false
	}
	defer dict.Release()

	// Preserve the normal chunked-output shape when the row count would be
	// split by the executor; lifting runs on the compact value count instead.
	if chunks := GetExecCtx(ctx).ChunkSize; chunks < int64(dict.Len()) {
		return nil, false
	}
	values := dict.Dictionary()
	if values == nil || values.Len() >= dict.Len() {
		return nil, false
	}
	lifted := make([]Datum, len(args))
	copy(lifted, args)
	lifted[dictArg] = NewDatumWithoutOwning(values)

	res, err := execInternal(ctx, fn, opt, -1, lifted...)
	if err != nil {
		if res != nil {
			res.Release()
		}
		return nil, false
	}
	defer res.Release()

	resDatum, ok := res.(*ArrayDatum)
	if !ok || resDatum.Value == nil || resDatum.Value.Len() != values.Len() {
		return nil, false
	}
	resArr := resDatum.MakeArray()
	defer resArr.Release()

	gathered, err := TakeArray(ctx, resArr, dict.Indices())
	if err != nil {
		return nil, false
	}
	defer gathered.Release()
	return NewDatum(gathered), true
}
