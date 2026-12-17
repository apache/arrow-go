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

package compute

import (
	"context"
	"fmt"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute/exec"
	"github.com/apache/arrow-go/v18/arrow/compute/internal/kernels"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/arrow/scalar"
)

var (
	castTable map[arrow.Type]*castFunction
	castInit  sync.Once

	castDoc = FunctionDoc{
		Summary:         "cast values to another data type",
		Description:     "Behavior when values wouldn't fit in the target type\ncan be controlled through CastOptions.",
		ArgNames:        []string{"input"},
		OptionsType:     "CastOptions",
		OptionsRequired: true,
	}
	castMetaFunc = NewMetaFunction("cast", Unary(), castDoc,
		func(ctx context.Context, fo FunctionOptions, d ...Datum) (Datum, error) {
			castOpts := fo.(*CastOptions)
			if castOpts == nil || castOpts.ToType == nil {
				return nil, fmt.Errorf("%w: cast requires that options be passed with a ToType", arrow.ErrInvalid)
			}

			inType := d[0].(ArrayLikeDatum).Type()
			if arrow.TypeEqual(inType, castOpts.ToType) {
				return NewDatum(d[0]), nil
			}

			if out, err := tryFastPathCast(ctx, d[0], inType, castOpts); err != nil || out != nil {
				return out, err
			}
			fn, err := getCastFunction(castOpts.ToType)
			if err != nil {
				return nil, fmt.Errorf("%w from %s", err, inType)
			}

			return fn.Execute(ctx, fo, d...)
		})
)

func RegisterScalarCast(reg FunctionRegistry) {
	reg.AddFunction(castMetaFunc, false)
}

func tryFastPathCast(ctx context.Context, d Datum, inType arrow.DataType, castOpts *CastOptions) (Datum, error) {
	inID := inType.ID()
	outID := castOpts.ToType.ID()

	switch {
	case (inID == arrow.BINARY_VIEW && outID == arrow.STRING_VIEW) ||
		(inID == arrow.STRING_VIEW && outID == arrow.BINARY_VIEW):
		validateUTF8 := kernels.ShouldValidateUTF8(inType, castOpts.ToType.(arrow.BinaryDataType), castOpts.AllowInvalidUtf8)
		chunkSize := GetExecCtx(ctx).ChunkSize
		return mapArrayDataDatumPerInput(ctx, d, castOpts.ToType, true, func(in arrow.ArrayData) (func(arrow.ArrayData) (arrow.ArrayData, error), func(), error) {
			inNulls := array.UnknownNullCount
			if !validateUTF8 || (chunkSize > 0 && int64(in.Len()) > chunkSize) {
				var err error
				if _, _, _, inNulls, err = kernels.ValidateViewMetadata(in); err != nil {
					return nil, nil, err
				}
			}
			return func(data arrow.ArrayData) (arrow.ArrayData, error) {
				nulls := array.UnknownNullCount
				if data == in {
					nulls = inNulls
				}
				if validateUTF8 {
					var err error
					if nulls, err = kernels.ValidateUTF8ViewData(data); err != nil {
						return nil, err
					}
				}
				return rewrapArrayDataType(data, castOpts.ToType, nulls), nil
			}, nil, nil
		})

	case (inID == arrow.BINARY_VIEW || inID == arrow.STRING_VIEW) &&
		(outID == arrow.BINARY || outID == arrow.STRING ||
			outID == arrow.LARGE_BINARY || outID == arrow.LARGE_STRING):
		validateUTF8 := kernels.ShouldValidateUTF8(inType, castOpts.ToType.(arrow.BinaryDataType), castOpts.AllowInvalidUtf8)
		chunkSize := GetExecCtx(ctx).ChunkSize
		mem := exec.GetAllocator(ctx)
		return mapArrayDataDatumPerInput(ctx, d, castOpts.ToType, true, func(in arrow.ArrayData) (func(arrow.ArrayData) (arrow.ArrayData, error), func(), error) {
			if chunkSize > 0 && int64(in.Len()) > chunkSize {
				if _, _, _, _, err := kernels.ValidateViewMetadata(in); err != nil {
					return nil, nil, err
				}
			}
			if outID == arrow.BINARY || outID == arrow.STRING {
				return func(data arrow.ArrayData) (arrow.ArrayData, error) {
					return kernels.CastViewToBinaryData[int32](mem, data, castOpts.ToType, validateUTF8)
				}, nil, nil
			}
			return func(data arrow.ArrayData) (arrow.ArrayData, error) {
				return kernels.CastViewToBinaryData[int64](mem, data, castOpts.ToType, validateUTF8)
			}, nil, nil
		})

	case (inID == arrow.BINARY || inID == arrow.STRING ||
		inID == arrow.LARGE_BINARY || inID == arrow.LARGE_STRING ||
		inID == arrow.FIXED_SIZE_BINARY) &&
		(outID == arrow.BINARY_VIEW || outID == arrow.STRING_VIEW):
		mem := exec.GetAllocator(ctx)
		return mapArrayDataDatumPerInput(ctx, d, castOpts.ToType, true, func(in arrow.ArrayData) (func(arrow.ArrayData) (arrow.ArrayData, error), func(), error) {
			if err := validateArrayDataHeader(in); err != nil {
				return nil, nil, err
			}
			return func(data arrow.ArrayData) (arrow.ArrayData, error) {
				var span exec.ArraySpan
				span.SetMembers(data)
				return kernels.CastBinaryToViewData(mem, &span, castOpts.ToType, castOpts.AllowInvalidUtf8)
			}, nil, nil
		})

	case inID == arrow.DICTIONARY && (outID == arrow.BINARY_VIEW || outID == arrow.STRING_VIEW):
		dictType := inType.(*arrow.DictionaryType)
		if isViewCastableDictValues(dictType.ValueType.ID()) {
			mem := exec.GetAllocator(ctx)
			toType := castOpts.ToType.(arrow.BinaryDataType)
			return mapArrayDataDatumPerInput(ctx, d, castOpts.ToType, true, func(in arrow.ArrayData) (func(arrow.ArrayData) (arrow.ArrayData, error), func(), error) {
				if err := validateArrayDataHeader(in); err != nil {
					return nil, nil, err
				}
				prep := &preparedDictView{
					mem:              mem,
					toType:           toType,
					allowInvalidUtf8: castOpts.AllowInvalidUtf8,
					inputLen:         in.Len(),
				}
				return prep.unpackChunk, prep.release, nil
			})
		}

	case inID == arrow.TIMESTAMP && outID == arrow.TIMESTAMP:
		inTS := inType.(*arrow.TimestampType)
		outTS := castOpts.ToType.(*arrow.TimestampType)
		if inTS.Unit == outTS.Unit {
			splitChunks := !GetExecCtx(ctx).PreallocContiguous
			return mapArrayDataDatum(ctx, d, castOpts.ToType, splitChunks, func(data arrow.ArrayData) (arrow.ArrayData, error) {
				return rewrapArrayDataType(data, castOpts.ToType, array.UnknownNullCount), nil
			})
		}
	}

	return nil, nil
}

func rewrapArrayDataType(d arrow.ArrayData, toType arrow.DataType, resolvedNulls int) arrow.ArrayData {
	bufs := append([]*memory.Buffer(nil), d.Buffers()...)
	if toType.ID() == arrow.BINARY_VIEW || toType.ID() == arrow.STRING_VIEW {
		// Trim trailing nil variadic buffers without renumbering earlier ones;
		// consumers such as array.Concatenate expect variadic buffers to be non-nil.
		for len(bufs) > 2 && bufs[len(bufs)-1] == nil {
			bufs = bufs[:len(bufs)-1]
		}
	}
	nulls := resolvedNulls
	if nulls == array.UnknownNullCount {
		nulls = d.NullN()
	}
	if nulls == array.UnknownNullCount {
		if d.Len() == 0 || len(bufs) == 0 || bufs[0] == nil || bufs[0].Len() == 0 {
			nulls = 0
		} else {
			nulls = d.Len() - bitutil.CountSetBits(bufs[0].Bytes(), d.Offset(), d.Len())
		}
	}
	return array.NewData(toType, d.Len(), bufs, nil, nulls, d.Offset())
}

func validateNonViewBufferCount(data arrow.ArrayData) error {
	var want int
	switch data.DataType().ID() {
	case arrow.BINARY, arrow.STRING, arrow.LARGE_BINARY, arrow.LARGE_STRING:
		want = 3
	case arrow.FIXED_SIZE_BINARY, arrow.DICTIONARY:
		want = 2
	default:
		return nil
	}
	if len(data.Buffers()) != want {
		return fmt.Errorf("%w: expected %d buffers for %s, got %d",
			arrow.ErrInvalid, want, data.DataType(), len(data.Buffers()))
	}
	return nil
}

func validateArrayDataHeader(data arrow.ArrayData) error {
	if err := validateNonViewBufferCount(data); err != nil {
		return err
	}
	var rawValidity []byte
	if len(data.Buffers()) > 0 && data.Buffers()[0] != nil {
		rawValidity = data.Buffers()[0].Bytes()
	}
	_, _, err := kernels.ValidateValidityBitmap(rawValidity, data.Offset(), data.Len(), data.NullN())
	return err
}

func mapArrayDataDatum(ctx context.Context, d Datum, toType arrow.DataType, splitChunks bool, fn func(arrow.ArrayData) (arrow.ArrayData, error)) (Datum, error) {
	return mapArrayDataDatumPerInput(ctx, d, toType, splitChunks, func(arrow.ArrayData) (func(arrow.ArrayData) (arrow.ArrayData, error), func(), error) {
		return fn, nil, nil
	})
}

func mapArrayDataDatumPerInput(ctx context.Context, d Datum, toType arrow.DataType, splitChunks bool, makeFn func(arrow.ArrayData) (func(arrow.ArrayData) (arrow.ArrayData, error), func(), error)) (Datum, error) {
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	var chunkSize int64
	if splitChunks {
		chunkSize = GetExecCtx(ctx).ChunkSize
	}

	switch v := d.(type) {
	case *ArrayDatum:
		if chunkSize <= 0 || int64(v.Value.Len()) <= chunkSize {
			fn, cleanup, err := makeFn(v.Value)
			if err != nil {
				return nil, err
			}
			if cleanup != nil {
				defer cleanup()
			}
			outData, err := fn(v.Value)
			if err != nil {
				return nil, err
			}
			if ctx.Err() != nil {
				outData.Release()
				return nil, context.Cause(ctx)
			}
			return &ArrayDatum{Value: outData}, nil
		}
		return mapArrayDataChunksPerInput(ctx, []arrow.ArrayData{v.Value}, chunkSize, toType, makeFn)

	case *ChunkedDatum:
		chunks := v.Value.Chunks()
		inputs := make([]arrow.ArrayData, len(chunks))
		for i, c := range chunks {
			inputs[i] = c.Data()
		}
		return mapArrayDataChunksPerInput(ctx, inputs, chunkSize, toType, makeFn)
	}
	return nil, nil
}

func mapArrayDataChunksPerInput(ctx context.Context, inputs []arrow.ArrayData, chunkSize int64, toType arrow.DataType, makeFn func(arrow.ArrayData) (func(arrow.ArrayData) (arrow.ArrayData, error), func(), error)) (Datum, error) {
	newChunks := make([]arrow.Array, 0, len(inputs))
	defer func() {
		for _, nc := range newChunks {
			nc.Release()
		}
	}()

	mapOneInput := func(in arrow.ArrayData) error {
		fn, cleanup, err := makeFn(in)
		if err != nil {
			return err
		}
		if cleanup != nil {
			defer cleanup()
		}
		appendMapped := func(slice arrow.ArrayData) error {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			outData, err := fn(slice)
			if err != nil {
				return err
			}
			newChunks = append(newChunks, array.MakeFromData(outData))
			outData.Release()
			return nil
		}

		n := int64(in.Len())
		if chunkSize <= 0 || n <= chunkSize {
			return appendMapped(in)
		}
		for pos := int64(0); pos < n; {
			step := min(chunkSize, n-pos)
			slice := array.NewSliceData(in, pos, pos+step)
			err := appendMapped(slice)
			slice.Release()
			if err != nil {
				return err
			}
			pos += step
		}
		return nil
	}

	for _, in := range inputs {
		if err := mapOneInput(in); err != nil {
			return nil, err
		}
	}

	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return &ChunkedDatum{Value: arrow.NewChunked(toType, newChunks)}, nil
}

// coalesceMultiBufferViewDatum returns a new Datum whose view arrays each
// have a single overflow data buffer, or nil if the input does not need
// coalescing. Both ArrayDatum and ChunkedDatum view inputs are handled,
// including dictionaries whose values are multi-buffer view arrays (the
// recursive check matches what exec.ArraySpan.SetMembers traverses).
// Dictionary scalars are also coalesced before their values are decoded.
// Other datums are never coalesced. Callers are responsible for
// releasing the returned datum when it is non-nil.
func coalesceMultiBufferViewDatum(ctx context.Context, d Datum) (Datum, error) {
	switch v := d.(type) {
	case *ScalarDatum:
		dict, ok := v.Value.(*scalar.Dictionary)
		if !ok || dict.Value.Dict == nil || !needsViewCoalesce(dict.Value.Dict.Data()) {
			return nil, nil
		}
		data, err := coalesceArrayData(exec.GetAllocator(ctx), dict.Value.Dict.Data())
		if err != nil {
			return nil, err
		}
		values := array.MakeFromData(data)
		data.Release()
		defer values.Release()
		coalesced := scalar.NewDictScalar(dict.Value.Index, values)
		coalesced.Type = dict.DataType()
		return &ScalarDatum{Value: coalesced}, nil

	case *ArrayDatum:
		if !needsViewCoalesce(v.Value) {
			return nil, nil
		}
		mem := exec.GetAllocator(ctx)
		newData, err := coalesceArrayData(mem, v.Value)
		if err != nil {
			return nil, err
		}
		return &ArrayDatum{Value: newData}, nil

	case *ChunkedDatum:
		chunks := v.Value.Chunks()
		needAny := false
		for _, c := range chunks {
			if needsViewCoalesce(c.Data()) {
				needAny = true
				break
			}
		}
		if !needAny {
			return nil, nil
		}
		mem := exec.GetAllocator(ctx)
		newChunks := make([]arrow.Array, len(chunks))
		for i, c := range chunks {
			if !needsViewCoalesce(c.Data()) {
				c.Retain()
				newChunks[i] = c
				continue
			}
			newData, err := coalesceArrayData(mem, c.Data())
			if err != nil {
				for j := 0; j < i; j++ {
					newChunks[j].Release()
				}
				return nil, err
			}
			newChunks[i] = array.MakeFromData(newData)
			newData.Release()
		}
		chunked := arrow.NewChunked(v.Value.DataType(), newChunks)
		for _, nc := range newChunks {
			nc.Release()
		}
		return &ChunkedDatum{Value: chunked}, nil
	}
	return nil, nil
}

// needsViewCoalesce reports whether data carries a view array whose
// payload spans more than the single overflow data buffer exec.ArraySpan
// can carry. The check recurses into dictionary values and ordinary
// child arrays because exec.ArraySpan.SetMembers recursively spans both;
// extension inputs reuse their storage layout in place, so they are
// treated as their StorageType for this traversal.
func needsViewCoalesce(data arrow.ArrayData) bool {
	dt := data.DataType()
	if ext, ok := dt.(arrow.ExtensionType); ok {
		dt = ext.StorageType()
	}
	switch dt.ID() {
	case arrow.BINARY_VIEW, arrow.STRING_VIEW:
		return len(data.Buffers()) > 3
	case arrow.DICTIONARY:
		return needsViewCoalesce(data.Dictionary())
	}
	for _, c := range data.Children() {
		if needsViewCoalesce(c) {
			return true
		}
	}
	return false
}

// coalesceArrayData rebuilds data so that every view descendant lives in
// a single overflow buffer. View arrays are rebuilt via
// rebuildViewSingleBuffer; dictionaries keep their index buffers and
// recursively rebuild their values; nested types (list, struct, etc.)
// keep their own buffers and recursively rebuild each child. Extension
// inputs are rebuilt at their storage layer and then re-wrapped so the
// original extension datatype survives. Shares already-compliant
// children by retaining them rather than copying.
func coalesceArrayData(mem memory.Allocator, data arrow.ArrayData) (arrow.ArrayData, error) {
	if ext, ok := data.DataType().(arrow.ExtensionType); ok {
		storageData, err := reshapeArrayDataType(data, ext.StorageType())
		if err != nil {
			return nil, err
		}
		defer storageData.Release()
		newStorage, err := coalesceArrayData(mem, storageData)
		if err != nil {
			return nil, err
		}
		defer newStorage.Release()
		return reshapeArrayDataType(newStorage, data.DataType())
	}

	switch data.DataType().ID() {
	case arrow.BINARY_VIEW, arrow.STRING_VIEW:
		return rebuildViewSingleBuffer(mem, data)
	case arrow.DICTIONARY:
		newValues, err := coalesceArrayData(mem, data.Dictionary())
		if err != nil {
			return nil, err
		}
		defer newValues.Release()
		newDict, ok := newValues.(*array.Data)
		if !ok {
			return nil, fmt.Errorf("%w: unexpected dictionary values data type %T", arrow.ErrInvalid, newValues)
		}
		return array.NewDataWithDictionary(data.DataType(), data.Len(),
			data.Buffers(), data.NullN(), data.Offset(), newDict), nil
	}

	children := data.Children()
	if len(children) == 0 {
		return nil, fmt.Errorf("%w: coalesceArrayData: no view descendants in %s", arrow.ErrInvalid, data.DataType())
	}
	newChildren := make([]arrow.ArrayData, len(children))
	for i, c := range children {
		if !needsViewCoalesce(c) {
			c.Retain()
			newChildren[i] = c
			continue
		}
		nc, err := coalesceArrayData(mem, c)
		if err != nil {
			for j := 0; j < i; j++ {
				newChildren[j].Release()
			}
			return nil, err
		}
		newChildren[i] = nc
	}
	result := array.NewData(data.DataType(), data.Len(), data.Buffers(),
		newChildren, data.NullN(), data.Offset())
	for _, nc := range newChildren {
		nc.Release()
	}
	return result, nil
}

// reshapeArrayDataType returns a new ArrayData that shares src's buffers,
// children, nulls, offset, and dictionary but reports the given datatype.
// Used by the extension unwrap/rewrap path in coalesceArrayData so the
// Dictionary() member survives both directions (extension<->storage)
// when the extension's storage type is a dictionary.
func reshapeArrayDataType(src arrow.ArrayData, dt arrow.DataType) (arrow.ArrayData, error) {
	if dict := src.Dictionary(); dict != nil {
		d, ok := dict.(*array.Data)
		if !ok {
			return nil, fmt.Errorf("%w: unexpected dictionary data type %T", arrow.ErrInvalid, dict)
		}
		return array.NewDataWithDictionary(dt, src.Len(), src.Buffers(),
			src.NullN(), src.Offset(), d), nil
	}
	return array.NewData(dt, src.Len(), src.Buffers(),
		src.Children(), src.NullN(), src.Offset()), nil
}

// rebuildViewSingleBuffer rebuilds a BinaryView/StringView ArrayData so that
// all non-inline payload lives in a single contiguous overflow buffer. The
// caller owns the returned ArrayData.
func rebuildViewSingleBuffer(mem memory.Allocator, data arrow.ArrayData) (arrow.ArrayData, error) {
	arr := array.MakeFromData(data)
	defer arr.Release()

	var (
		getLen  func(int) int
		getInto func(i int, dst func([]byte))
	)
	switch a := arr.(type) {
	case *array.BinaryView:
		getLen = a.ValueLen
		getInto = func(i int, dst func([]byte)) { dst(a.Value(i)) }
	case *array.StringView:
		getLen = a.ValueLen
		getInto = func(i int, dst func([]byte)) {
			s := a.Value(i)
			dst([]byte(s))
		}
	default:
		return nil, fmt.Errorf("%w: unexpected view array type %T", arrow.ErrInvalid, arr)
	}
	total, err := kernels.SumOutOfLineBytes(arr.Len(), arr.IsNull, getLen)
	if err != nil {
		return nil, err
	}

	bldr := array.NewBuilder(mem, arr.DataType())
	defer bldr.Release()
	bldr.Reserve(arr.Len())

	switch b := bldr.(type) {
	case *array.BinaryViewBuilder:
		if total > 0 {
			b.ReserveData(int(total))
		}
	case *array.StringViewBuilder:
		if total > 0 {
			b.ReserveData(int(total))
		}
	default:
		return nil, fmt.Errorf("%w: unexpected view builder type %T", arrow.ErrInvalid, bldr)
	}

	appendBytes := func([]byte) {}
	switch b := bldr.(type) {
	case *array.BinaryViewBuilder:
		appendBytes = b.Append
	case *array.StringViewBuilder:
		appendBytes = b.BinaryViewBuilder.Append
	}

	for i := 0; i < arr.Len(); i++ {
		if arr.IsNull(i) {
			bldr.AppendNull()
			continue
		}
		getInto(i, appendBytes)
	}

	newArr := bldr.NewArray()
	defer newArr.Release()
	result := newArr.Data()
	result.Retain()
	return result, nil
}

type castFunction struct {
	ScalarFunction

	inIDs []arrow.Type
	out   arrow.Type
}

func newCastFunction(name string, outType arrow.Type) *castFunction {
	return &castFunction{
		ScalarFunction: *NewScalarFunction(name, Unary(), EmptyFuncDoc),
		out:            outType,
		inIDs:          make([]arrow.Type, 0, 1),
	}
}

func (cf *castFunction) AddTypeCast(in arrow.Type, kernel exec.ScalarKernel) error {
	kernel.Init = exec.OptionsInit[kernels.CastState]
	if err := cf.AddKernel(kernel); err != nil {
		return err
	}
	cf.inIDs = append(cf.inIDs, in)
	return nil
}

func (cf *castFunction) AddNewTypeCast(inID arrow.Type, inTypes []exec.InputType, out exec.OutputType,
	ex exec.ArrayKernelExec, nullHandle exec.NullHandling, memAlloc exec.MemAlloc) error {

	kn := exec.NewScalarKernel(inTypes, out, ex, nil)
	kn.NullHandling = nullHandle
	kn.MemAlloc = memAlloc
	return cf.AddTypeCast(inID, kn)
}

func (cf *castFunction) DispatchExact(vals ...arrow.DataType) (exec.Kernel, error) {
	if err := cf.checkArity(len(vals)); err != nil {
		return nil, err
	}

	candidates := make([]*exec.ScalarKernel, 0, 1)
	for i := range cf.kernels {
		if cf.kernels[i].Signature.MatchesInputs(vals) {
			candidates = append(candidates, &cf.kernels[i])
		}
	}

	if len(candidates) == 0 {
		return nil, fmt.Errorf("%w: unsupported cast from %s to %s using function %s",
			arrow.ErrNotImplemented, vals[0], cf.out, cf.name)
	}

	if len(candidates) == 1 {
		// one match!
		return candidates[0], nil
	}

	// in this situation we may have both an EXACT type and
	// a SAME_TYPE_ID match. So we will see if there is an exact
	// match among the candidates and if not, we just return the
	// first one
	for _, k := range candidates {
		arg0 := k.Signature.InputTypes[0]
		if arg0.Kind == exec.InputExact {
			// found one!
			return k, nil
		}
	}

	// just return some kernel that matches since we didn't find an exact
	return candidates[0], nil
}

func unpackDictionary(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		dictArr  = batch.Values[0].Array.MakeArray().(*array.Dictionary)
		opts     = ctx.State.(kernels.CastState)
		dictType = dictArr.DataType().(*arrow.DictionaryType)
		toType   = opts.ToType
	)
	defer dictArr.Release()

	if !arrow.TypeEqual(toType, dictType) && !CanCast(dictType, toType) {
		return fmt.Errorf("%w: cast type %s incompatible with dictionary type %s",
			arrow.ErrInvalid, toType, dictType)
	}

	dictValID := dictType.ValueType.ID()
	if (toType.ID() == arrow.BINARY_VIEW || toType.ID() == arrow.STRING_VIEW) &&
		isViewCastableDictValues(dictValID) {
		unpacked, err := unpackBinaryLikeDictionaryToViewData(exec.GetAllocator(ctx.Ctx), dictArr.Data(),
			toType.(arrow.BinaryDataType), opts.AllowInvalidUtf8)
		if err != nil {
			return err
		}
		defer unpacked.Release()
		out.TakeOwnership(unpacked)
		return nil
	}

	var (
		unpacked arrow.Array
		err      error
	)
	switch dictValID {
	case arrow.STRING_VIEW, arrow.BINARY_VIEW:
		// array_take has no view kernel, so unpack view-typed dictionaries
		// directly into a view array instead of going through TakeArray.
		unpackedData, uerr := unpackBinaryLikeDictionaryToViewData(exec.GetAllocator(ctx.Ctx), dictArr.Data(),
			dictType.ValueType.(arrow.BinaryDataType), true)
		if uerr != nil {
			return uerr
		}
		unpacked = array.MakeFromData(unpackedData)
		unpackedData.Release()
	default:
		unpacked, err = TakeArray(ctx.Ctx, dictArr.Dictionary(), dictArr.Indices())
	}
	if err != nil {
		return err
	}
	defer unpacked.Release()

	if !arrow.TypeEqual(dictType, toType) {
		unpacked, err = CastArray(ctx.Ctx, unpacked, &opts)
		if err != nil {
			return err
		}
		defer unpacked.Release()
	}

	out.TakeOwnership(unpacked.Data())
	return nil
}

func CastFromExtension(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	opts := ctx.State.(kernels.CastState)

	arr := batch.Values[0].Array.MakeArray().(array.ExtensionArray)
	defer arr.Release()

	castOpts := CastOptions(opts)
	result, err := CastArray(ctx.Ctx, arr.Storage(), &castOpts)
	if err != nil {
		return err
	}
	defer result.Release()

	out.TakeOwnership(result.Data())
	return nil
}

func CastList[SrcOffsetT, DestOffsetT int32 | int64](ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		opts       = ctx.State.(kernels.CastState)
		childType  = out.Type.(arrow.NestedType).Fields()[0].Type
		input      = &batch.Values[0].Array
		offsets    = exec.GetSpanOffsets[SrcOffsetT](input, 1)
		isDowncast = kernels.SizeOf[SrcOffsetT]() > kernels.SizeOf[DestOffsetT]()
	)

	out.Buffers[0] = input.Buffers[0]
	out.Buffers[1] = input.Buffers[1]

	if input.Offset != 0 && len(input.Buffers[0].Buf) > 0 {
		out.Buffers[0].WrapBuffer(ctx.AllocateBitmap(input.Len))
		bitutil.CopyBitmap(input.Buffers[0].Buf, int(input.Offset), int(input.Len),
			out.Buffers[0].Buf, 0)
	}

	// Handle list offsets
	// Several cases possible:
	//	- The source offset is non-zero, in which case we slice the
	//	  underlying values and shift the list offsets (regardless of
	//	  their respective types)
	//	- the source offset is zero but the source and destination types
	//	  have different list offset types, in which case we cast the offsets
	//  - otherwise we simply keep the original offsets
	if isDowncast {
		if offsets[input.Len] > SrcOffsetT(kernels.MaxOf[DestOffsetT]()) {
			return fmt.Errorf("%w: array of type %s too large to convert to %s",
				arrow.ErrInvalid, input.Type, out.Type)
		}
	}

	values := input.Children[0].MakeArray()
	defer values.Release()

	if input.Offset != 0 {
		out.Buffers[1].WrapBuffer(
			ctx.Allocate(out.Type.(arrow.OffsetsDataType).
				OffsetTypeTraits().BytesRequired(int(input.Len) + 1)))

		shiftedOffsets := exec.GetSpanOffsets[DestOffsetT](out, 1)
		for i := 0; i < int(input.Len)+1; i++ {
			shiftedOffsets[i] = DestOffsetT(offsets[i] - offsets[0])
		}

		values = array.NewSlice(values, int64(offsets[0]), int64(offsets[input.Len]))
		defer values.Release()
	} else if kernels.SizeOf[SrcOffsetT]() != kernels.SizeOf[DestOffsetT]() {
		out.Buffers[1].WrapBuffer(ctx.Allocate(out.Type.(arrow.OffsetsDataType).
			OffsetTypeTraits().BytesRequired(int(input.Len) + 1)))

		kernels.DoStaticCast(exec.GetSpanOffsets[SrcOffsetT](input, 1),
			exec.GetSpanOffsets[DestOffsetT](out, 1))
	}

	// handle values
	opts.ToType = childType

	castedValues, err := CastArray(ctx.Ctx, values, &opts)
	if err != nil {
		return err
	}
	defer castedValues.Release()

	out.Children = make([]exec.ArraySpan, 1)
	out.Children[0].SetMembers(castedValues.Data())
	for i, b := range out.Children[0].Buffers {
		if b.Owner != nil && b.Owner != values.Data().Buffers()[i] {
			b.Owner.Retain()
			b.SelfAlloc = true
		}
	}
	return nil
}

func CastStruct(ctx *exec.KernelCtx, batch *exec.ExecSpan, out *exec.ExecResult) error {
	var (
		opts          = ctx.State.(kernels.CastState)
		inType        = batch.Values[0].Array.Type.(*arrow.StructType)
		outType       = out.Type.(*arrow.StructType)
		inFieldCount  = inType.NumFields()
		outFieldCount = outType.NumFields()
	)

	fieldsToSelect := make([]int, outFieldCount)
	for i := range fieldsToSelect {
		fieldsToSelect[i] = -1
	}

	outFieldIndex := 0
	for inFieldIndex := 0; inFieldIndex < inFieldCount && outFieldIndex < outFieldCount; inFieldIndex++ {
		inField := inType.Field(inFieldIndex)
		outField := outType.Field(outFieldIndex)
		if inField.Name == outField.Name {
			fieldsToSelect[outFieldIndex] = inFieldIndex
			outFieldIndex++
		}
	}

	if outFieldIndex < outFieldCount {
		return fmt.Errorf("%w: struct fields don't match or are in the wrong order: Input: %s Output: %s",
			arrow.ErrType, inType, outType)
	}

	input := &batch.Values[0].Array
	if len(input.Buffers[0].Buf) > 0 {
		out.Buffers[0].WrapBuffer(ctx.AllocateBitmap(input.Len))
		bitutil.CopyBitmap(input.Buffers[0].Buf, int(input.Offset), int(input.Len),
			out.Buffers[0].Buf, 0)
	}

	out.ResizeChildren(outFieldCount)
	for outFieldIndex, idx := range fieldsToSelect {
		values := input.Children[idx].MakeArray()
		defer values.Release()
		values = array.NewSlice(values, input.Offset, input.Offset+input.Len)
		defer values.Release()

		inField, outField := inType.Field(idx), outType.Field(outFieldIndex)
		if inField.Nullable && !outField.Nullable && values.NullN() > 0 {
			return fmt.Errorf("%w: field '%s' of type %s has nulls. Can't cast to non-nullable field '%s' of type %s",
				arrow.ErrInvalid, inField.Name, inField.Type, outField.Name, outField.Type)
		}

		opts.ToType = outField.Type
		castedValues, err := CastArray(ctx.Ctx, values, &opts)
		if err != nil {
			return err
		}
		defer castedValues.Release()

		out.Children[outFieldIndex].TakeOwnership(castedValues.Data())
	}
	return nil
}

func addListCast[SrcOffsetT, DestOffsetT int32 | int64](fn *castFunction, inType arrow.Type) error {
	kernel := exec.NewScalarKernel([]exec.InputType{exec.NewIDInput(inType)},
		kernels.OutputTargetType, CastList[SrcOffsetT, DestOffsetT], nil)
	kernel.NullHandling = exec.NullComputedNoPrealloc
	kernel.MemAlloc = exec.MemNoPrealloc
	return fn.AddTypeCast(inType, kernel)
}

func addStructToStructCast(fn *castFunction) error {
	kernel := exec.NewScalarKernel([]exec.InputType{exec.NewIDInput(arrow.STRUCT)},
		kernels.OutputTargetType, CastStruct, nil)
	kernel.NullHandling = exec.NullComputedNoPrealloc
	return fn.AddTypeCast(arrow.STRUCT, kernel)
}

func addDictionaryUnpackCast(fn *castFunction, outType exec.OutputType) {
	if err := fn.AddNewTypeCast(arrow.DICTIONARY, []exec.InputType{exec.NewIDInput(arrow.DICTIONARY)},
		outType, unpackDictionary, exec.NullComputedNoPrealloc, exec.MemNoPrealloc); err != nil {
		panic(err)
	}
}

func addCastFuncs(fn []*castFunction) {
	for _, f := range fn {
		f.AddNewTypeCast(arrow.EXTENSION, []exec.InputType{exec.NewIDInput(arrow.EXTENSION)},
			f.kernels[0].Signature.OutType, CastFromExtension,
			exec.NullComputedNoPrealloc, exec.MemNoPrealloc)
		castTable[f.out] = f
	}
}

func initCastTable() {
	castTable = make(map[arrow.Type]*castFunction)
	addCastFuncs(getBooleanCasts())
	addCastFuncs(getNumericCasts())
	addCastFuncs(getBinaryLikeCasts())
	addCastFuncs(getTemporalCasts())
	addCastFuncs(getNestedCasts())

	nullToExt := newCastFunction("cast_extension", arrow.EXTENSION)
	nullToExt.AddNewTypeCast(arrow.NULL, []exec.InputType{exec.NewExactInput(arrow.Null)},
		kernels.OutputTargetType, kernels.CastFromNull, exec.NullComputedNoPrealloc, exec.MemNoPrealloc)
	castTable[arrow.EXTENSION] = nullToExt
}

func getCastFunction(to arrow.DataType) (*castFunction, error) {
	castInit.Do(initCastTable)

	fn, ok := castTable[to.ID()]
	if ok {
		return fn, nil
	}

	return nil, fmt.Errorf("%w: unsupported cast to %s", arrow.ErrNotImplemented, to)
}

func getNestedCasts() []*castFunction {
	out := make([]*castFunction, 0)

	addKernels := func(fn *castFunction, kernels []exec.ScalarKernel) {
		for _, k := range kernels {
			if err := fn.AddTypeCast(k.Signature.InputTypes[0].MatchID(), k); err != nil {
				panic(err)
			}
		}
	}

	castLists := newCastFunction("cast_list", arrow.LIST)
	addKernels(castLists, kernels.GetCommonCastKernels(arrow.LIST, kernels.OutputTargetType))
	if err := addListCast[int32, int32](castLists, arrow.LIST); err != nil {
		panic(err)
	}
	if err := addListCast[int64, int32](castLists, arrow.LARGE_LIST); err != nil {
		panic(err)
	}
	out = append(out, castLists)

	castLargeLists := newCastFunction("cast_large_list", arrow.LARGE_LIST)
	addKernels(castLargeLists, kernels.GetCommonCastKernels(arrow.LARGE_LIST, kernels.OutputTargetType))
	if err := addListCast[int32, int64](castLargeLists, arrow.LIST); err != nil {
		panic(err)
	}
	if err := addListCast[int64, int64](castLargeLists, arrow.LARGE_LIST); err != nil {
		panic(err)
	}
	out = append(out, castLargeLists)

	castFsl := newCastFunction("cast_fixed_size_list", arrow.FIXED_SIZE_LIST)
	addKernels(castFsl, kernels.GetCommonCastKernels(arrow.FIXED_SIZE_LIST, kernels.OutputTargetType))
	out = append(out, castFsl)

	castStruct := newCastFunction("cast_struct", arrow.STRUCT)
	addKernels(castStruct, kernels.GetCommonCastKernels(arrow.STRUCT, kernels.OutputTargetType))
	if err := addStructToStructCast(castStruct); err != nil {
		panic(err)
	}
	out = append(out, castStruct)

	return out
}

func getBooleanCasts() []*castFunction {
	fn := newCastFunction("cast_boolean", arrow.BOOL)
	kns := kernels.GetBooleanCastKernels()

	for _, k := range kns {
		if err := fn.AddTypeCast(k.Signature.InputTypes[0].Type.ID(), k); err != nil {
			panic(err)
		}
	}

	addDictionaryUnpackCast(fn, kns[0].Signature.OutType)

	return []*castFunction{fn}
}

func getTemporalCasts() []*castFunction {
	output := make([]*castFunction, 0)
	addFn := func(name string, id arrow.Type, kernels []exec.ScalarKernel) {
		fn := newCastFunction(name, id)
		for _, k := range kernels {
			if err := fn.AddTypeCast(k.Signature.InputTypes[0].MatchID(), k); err != nil {
				panic(err)
			}
		}
		addDictionaryUnpackCast(fn, kernels[0].Signature.OutType)
		output = append(output, fn)
	}

	addFn("cast_timestamp", arrow.TIMESTAMP, kernels.GetTimestampCastKernels())
	addFn("cast_date32", arrow.DATE32, kernels.GetDate32CastKernels())
	addFn("cast_date64", arrow.DATE64, kernels.GetDate64CastKernels())
	addFn("cast_time32", arrow.TIME32, kernels.GetTime32CastKernels())
	addFn("cast_time64", arrow.TIME64, kernels.GetTime64CastKernels())
	addFn("cast_duration", arrow.DURATION, kernels.GetDurationCastKernels())
	addFn("cast_month_day_nano_interval", arrow.INTERVAL_MONTH_DAY_NANO, kernels.GetIntervalCastKernels())
	return output
}

func getNumericCasts() []*castFunction {
	out := make([]*castFunction, 0)

	getFn := func(name string, ty arrow.Type, kns []exec.ScalarKernel) *castFunction {
		fn := newCastFunction(name, ty)
		for _, k := range kns {
			if err := fn.AddTypeCast(k.Signature.InputTypes[0].MatchID(), k); err != nil {
				panic(err)
			}
		}

		addDictionaryUnpackCast(fn, kns[0].Signature.OutType)

		return fn
	}

	out = append(out, getFn("cast_int8", arrow.INT8, kernels.GetCastToInteger[int8](arrow.PrimitiveTypes.Int8)))
	out = append(out, getFn("cast_int16", arrow.INT16, kernels.GetCastToInteger[int16](arrow.PrimitiveTypes.Int16)))

	castInt32 := getFn("cast_int32", arrow.INT32, kernels.GetCastToInteger[int32](arrow.PrimitiveTypes.Int32))
	castInt32.AddTypeCast(arrow.DATE32,
		kernels.GetZeroCastKernel(arrow.DATE32,
			exec.NewExactInput(arrow.FixedWidthTypes.Date32),
			exec.NewOutputType(arrow.PrimitiveTypes.Int32)))
	castInt32.AddTypeCast(arrow.TIME32,
		kernels.GetZeroCastKernel(arrow.TIME32,
			exec.NewIDInput(arrow.TIME32), exec.NewOutputType(arrow.PrimitiveTypes.Int32)))
	out = append(out, castInt32)

	castInt64 := getFn("cast_int64", arrow.INT64, kernels.GetCastToInteger[int64](arrow.PrimitiveTypes.Int64))
	castInt64.AddTypeCast(arrow.DATE64,
		kernels.GetZeroCastKernel(arrow.DATE64,
			exec.NewIDInput(arrow.DATE64),
			exec.NewOutputType(arrow.PrimitiveTypes.Int64)))
	castInt64.AddTypeCast(arrow.TIME64,
		kernels.GetZeroCastKernel(arrow.TIME64,
			exec.NewIDInput(arrow.TIME64),
			exec.NewOutputType(arrow.PrimitiveTypes.Int64)))
	castInt64.AddTypeCast(arrow.DURATION,
		kernels.GetZeroCastKernel(arrow.DURATION,
			exec.NewIDInput(arrow.DURATION),
			exec.NewOutputType(arrow.PrimitiveTypes.Int64)))
	castInt64.AddTypeCast(arrow.TIMESTAMP,
		kernels.GetZeroCastKernel(arrow.TIMESTAMP,
			exec.NewIDInput(arrow.TIMESTAMP),
			exec.NewOutputType(arrow.PrimitiveTypes.Int64)))
	out = append(out, castInt64)

	out = append(out, getFn("cast_uint8", arrow.UINT8, kernels.GetCastToInteger[uint8](arrow.PrimitiveTypes.Uint8)))
	out = append(out, getFn("cast_uint16", arrow.UINT16, kernels.GetCastToInteger[uint16](arrow.PrimitiveTypes.Uint16)))
	out = append(out, getFn("cast_uint32", arrow.UINT32, kernels.GetCastToInteger[uint32](arrow.PrimitiveTypes.Uint32)))
	out = append(out, getFn("cast_uint64", arrow.UINT64, kernels.GetCastToInteger[uint64](arrow.PrimitiveTypes.Uint64)))

	out = append(out, getFn("cast_half_float", arrow.FLOAT16, kernels.GetCommonCastKernels(arrow.FLOAT16, exec.NewOutputType(arrow.FixedWidthTypes.Float16))))
	out = append(out, getFn("cast_float", arrow.FLOAT32, kernels.GetCastToFloating[float32](arrow.PrimitiveTypes.Float32)))
	out = append(out, getFn("cast_double", arrow.FLOAT64, kernels.GetCastToFloating[float64](arrow.PrimitiveTypes.Float64)))

	// cast to decimal128
	out = append(out, getFn("cast_decimal", arrow.DECIMAL128, kernels.GetCastToDecimal128()))
	// cast to decimal256
	out = append(out, getFn("cast_decimal256", arrow.DECIMAL256, kernels.GetCastToDecimal256()))
	return out
}

func getBinaryLikeCasts() []*castFunction {
	out := make([]*castFunction, 0)

	addFn := func(name string, ty arrow.Type, kns []exec.ScalarKernel) {
		fn := newCastFunction(name, ty)
		for _, k := range kns {
			if err := fn.AddTypeCast(k.Signature.InputTypes[0].MatchID(), k); err != nil {
				panic(err)
			}
		}

		addDictionaryUnpackCast(fn, kns[0].Signature.OutType)

		out = append(out, fn)
	}

	addFn("cast_binary", arrow.BINARY, kernels.GetToBinaryKernels(arrow.BinaryTypes.Binary))
	addFn("cast_large_binary", arrow.LARGE_BINARY, kernels.GetToBinaryKernels(arrow.BinaryTypes.LargeBinary))
	addFn("cast_string", arrow.STRING, kernels.GetToBinaryKernels(arrow.BinaryTypes.String))
	addFn("cast_large_string", arrow.LARGE_STRING, kernels.GetToBinaryKernels(arrow.BinaryTypes.LargeString))
	addFn("cast_binary_view", arrow.BINARY_VIEW, kernels.GetToBinaryKernels(arrow.BinaryTypes.BinaryView))
	addFn("cast_string_view", arrow.STRING_VIEW, kernels.GetToBinaryKernels(arrow.BinaryTypes.StringView))
	addFn("cast_fixed_sized_binary", arrow.FIXED_SIZE_BINARY, kernels.GetFsbCastKernels())
	return out
}

// CastDatum is a convenience function for casting a Datum to another type.
// It is equivalent to calling CallFunction(ctx, "cast", opts, Datum) and
// should work for Scalar, Array or ChunkedArray Datums.
//
// Zero-copy casts (such as same-type casts, BinaryView <-> StringView,
// binary/string/dictionary-to-view casts, and same-unit Timestamp timezone
// casts) may return arrays sharing underlying data and variadic buffers with
// the input. Callers must not mutate returned buffers, and casting a sliced
// input or dictionary may retain unreferenced payload in the underlying
// allocation (which IPC writers may also serialize).
func CastDatum(ctx context.Context, val Datum, opts *CastOptions) (Datum, error) {
	return CallFunction(ctx, "cast", opts, val)
}

// CastArray is a convenience function for casting an Array to another type.
// It is equivalent to constructing a Datum for the array and using
// CallFunction(ctx, "cast", ...).
//
// Zero-copy casts (including binary/string/dictionary-to-view casts) may
// return an array sharing underlying data and variadic buffers with val;
// callers must not mutate returned buffers, and casting a sliced input or
// dictionary may retain unreferenced payload in the underlying allocation
// (which IPC writers may also serialize).
func CastArray(ctx context.Context, val arrow.Array, opts *CastOptions) (arrow.Array, error) {
	d := NewDatum(val)
	defer d.Release()

	out, err := CastDatum(ctx, d, opts)
	if err != nil {
		return nil, err
	}

	defer out.Release()
	return out.(*ArrayDatum).MakeArray(), nil
}

// CastToType is a convenience function equivalent to calling
// CastArray(ctx, val, compute.SafeCastOptions(toType))
func CastToType(ctx context.Context, val arrow.Array, toType arrow.DataType) (arrow.Array, error) {
	return CastArray(ctx, val, SafeCastOptions(toType))
}

// CanCast returns true if there is an implementation for casting an array
// or scalar value from the specified DataType to the other data type.
func CanCast(from, to arrow.DataType) bool {
	fn, err := getCastFunction(to)
	if err != nil {
		return false
	}

	for _, id := range fn.inIDs {
		if from.ID() == id {
			return true
		}
	}
	return false
}
