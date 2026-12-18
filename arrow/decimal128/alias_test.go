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

package decimal128

import (
	_ "embed"
	"go/ast"
	"go/parser"
	"go/token"
	"math/big"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//go:embed alias.go
var aliasSource []byte

func TestAliasTypeIdentityAndForwarders(t *testing.T) {
	assert.Equal(t, reflect.TypeOf(decimal.Decimal128{}), reflect.TypeOf(Num{}))
	assert.Equal(t, decimal.MaxPrecision[decimal.Decimal128](), MaxPrecision)
	assert.Equal(t, decimal.MaxScale[decimal.Decimal128](), MaxScale)
	assert.Equal(t, GetMaxValue(MaxPrecision), MaxDecimal128)
	assert.Equal(t, decimal.NewDecimal128(5421010862427522170, 687399551400673279), MaxDecimal128)
	assert.Equal(t, strings.Repeat("9", 38), MaxDecimal128.ToString(0))
	assert.Equal(t, decimal.Decimal128MaxValue(10), GetMaxValue(10))
	assert.Equal(t, decimal.NewDecimal128(1, 2), New(1, 2))
	assert.Equal(t, decimal.Decimal128FromU64(42), FromU64(42))
	assert.Equal(t, decimal.Decimal128FromI64(-42), FromI64(-42))
	assert.Equal(t, decimal.Decimal128FromBigInt(big.NewInt(-123)), FromBigInt(big.NewInt(-123)))
	assert.Equal(t, decimal.Decimal128Max(FromI64(1), FromI64(2)), Max(FromI64(1), FromI64(2)))
	assert.Equal(t, decimal.Decimal128Min(FromI64(1), FromI64(2)), Min(FromI64(1), FromI64(2)))
	assert.Equal(t, decimal.Decimal128ScaleMultiplier(5), GetScaleMultiplier(5))
	assert.Equal(t, decimal.Decimal128HalfScaleMultiplier(5), GetHalfScaleMultiplier(5))

	gotStr, err := FromString("12.34", 10, 2)
	require.NoError(t, err)
	wantStr, err := decimal.Decimal128FromString("12.34", 10, 2)
	require.NoError(t, err)
	assert.Equal(t, wantStr, gotStr)

	gotF32, err := FromFloat32(12.5, 10, 2)
	require.NoError(t, err)
	wantF32, err := decimal.Decimal128FromFloat32(12.5, 10, 2)
	require.NoError(t, err)
	assert.Equal(t, wantF32, gotF32)

	gotF64, err := FromFloat64(12.5, 10, 2)
	require.NoError(t, err)
	wantF64, err := decimal.Decimal128FromFloat(12.5, 10, 2)
	require.NoError(t, err)
	assert.Equal(t, wantF64, gotF64)
}

// TestInlineStubCoversAllNumMethods fails when the inlining stub at the bottom of
// alias.go stops matching the method set of Num, which silently rebreaks
// https://github.com/golang/go/issues/82474 for importers of this package.
func TestInlineStubCoversAllNumMethods(t *testing.T) {
	typ := reflect.TypeOf(Num{})
	want := make([]string, 0, typ.NumMethod())
	for i := range typ.NumMethod() {
		want = append(want, typ.Method(i).Name)
	}
	sort.Strings(want)

	got := inlinedMethods(t)
	sort.Strings(got)

	assert.Equal(t, want, got, "alias.go inlining stub must call every method of Num")
}

func inlinedMethods(t *testing.T) []string {
	t.Helper()

	f, err := parser.ParseFile(token.NewFileSet(), "alias.go", aliasSource, 0)
	require.NoError(t, err)

	var stub *ast.FuncLit
	for _, decl := range f.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, v := range vs.Values {
				lit, ok := v.(*ast.FuncLit)
				if !ok {
					continue
				}
				require.Nil(t, stub, "alias.go has more than one inlining stub")
				stub = lit
			}
		}
	}
	require.NotNil(t, stub, "alias.go inlining stub not found")
	require.Len(t, stub.Type.Params.List, 1)
	require.Len(t, stub.Type.Params.List[0].Names, 1)
	param := stub.Type.Params.List[0].Names[0].Name

	var methods []string
	ast.Inspect(stub.Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if id, ok := sel.X.(*ast.Ident); ok && id.Name == param {
			methods = append(methods, sel.Sel.Name)
		}
		return true
	})
	return methods
}
