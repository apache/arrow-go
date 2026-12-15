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

package schema

import (
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/stretchr/testify/require"
)

func TestFiniteVectorSchema(t *testing.T) {
	logical, err := NewFiniteVectorLogicalType(3)
	require.NoError(t, err)
	_, err = NewFiniteVectorLogicalType(0)
	require.Error(t, err)

	element, err := NewPrimitiveNodeLogical("element", parquet.Repetitions.Required,
		nil, parquet.Types.Float, -1, -1)
	require.NoError(t, err)
	list, err := NewGroupNode("list", parquet.Repetitions.Repeated, FieldList{element}, -1)
	require.NoError(t, err)

	for _, annotation := range []LogicalType{logical, &logical} {
		_, err = NewGroupNodeLogical("v", parquet.Repetitions.Repeated, FieldList{list}, annotation, -1)
		require.Error(t, err)
		require.Nil(t, list.Parent(), "a rejected group must not become the child's parent")
	}
	_, err = NewGroupNodeLogical("v", parquet.Repetitions.Optional, FieldList{list}, (*FiniteVectorLogicalType)(nil), -1)
	require.Error(t, err)

	pointerVector, err := NewGroupNodeLogical("v", parquet.Repetitions.Optional, FieldList{list}, &logical, -1)
	require.NoError(t, err)
	require.Equal(t, logical, pointerVector.LogicalType())

	inputElement := NewFloat32Node("value", parquet.Repetitions.Required, 10)
	vector, err := FiniteVectorOf("v", inputElement, parquet.Repetitions.Optional, 3, 11)
	require.NoError(t, err)
	require.EqualValues(t, 11, vector.FieldID())
	require.EqualValues(t, 10, inputElement.FieldID())
	require.Equal(t, "element", inputElement.Name())
	require.Same(t, inputElement, vector.Field(0).(*GroupNode).Field(0))

	root, err := NewGroupNode("schema", parquet.Repetitions.Required, FieldList{vector}, -1)
	require.NoError(t, err)

	encoded := ToThrift(root)
	require.Equal(t, int32(3), encoded[1].LogicalType.FINITE_VECTOR.NumElements)
	require.Equal(t, ConvertedTypes.List, ConvertedType(encoded[1].GetConvertedType()))
	decoded, err := FromParquet(encoded)
	require.NoError(t, err)
	require.True(t, root.Equals(decoded))

	encoded[1].LogicalType.FINITE_VECTOR.NumElements = 0
	_, err = FromParquet(encoded)
	require.ErrorContains(t, err, "must have a positive size")
}

func TestFiniteVectorOfRejectsInvalidArguments(t *testing.T) {
	required, optional, repeated := parquet.Repetitions.Required, parquet.Repetitions.Optional, parquet.Repetitions.Repeated
	element := NewFloat32Node("value", required, -1)

	_, err := FiniteVectorOf("v", element, optional, 0, -1)
	require.ErrorContains(t, err, "positive number of elements")
	_, err = FiniteVectorOf("v", element, repeated, 3, -1)
	require.ErrorContains(t, err, "required or optional")
	require.Equal(t, "value", element.Name())
	require.Nil(t, element.Parent())

	optionalElement := NewFloat32Node("value", optional, -1)
	_, err = FiniteVectorOf("v", optionalElement, optional, 3, -1)
	require.ErrorContains(t, err, "supported required primitive")
	require.Equal(t, "value", optionalElement.Name())
	require.Nil(t, optionalElement.Parent())

	_, err = FiniteVectorOf("v", (*PrimitiveNode)(nil), optional, 3, -1)
	require.ErrorContains(t, err, "supported required primitive")
}

func TestFiniteVectorRejectsInvalidStructure(t *testing.T) {
	logical, err := NewFiniteVectorLogicalType(3)
	require.NoError(t, err)
	primitive := func(name string, repetition parquet.Repetition, physical parquet.Type) Node {
		return Must(NewPrimitiveNodeLogical(name, repetition, nil, physical, -1, -1))
	}
	list := func(name string, repetition parquet.Repetition, children ...Node) Node {
		return Must(NewGroupNode(name, repetition, children, -1))
	}
	required, optional, repeated := parquet.Repetitions.Required, parquet.Repetitions.Optional, parquet.Repetitions.Repeated
	newElement := func() Node { return primitive("element", required, parquet.Types.Float) }
	annotatedList := Must(NewGroupNodeLogical("list", repeated, FieldList{newElement()}, ListLogicalType{}, -1))
	for _, tc := range []struct {
		name     string
		children FieldList
		message  string
	}{
		{"no child", nil, "with one child"},
		{"two level list", FieldList{primitive("element", repeated, parquet.Types.Float)}, "repeated group named list"},
		{"wrong list name", FieldList{list("items", repeated, newElement())}, "repeated group named list"},
		{"non-repeated list", FieldList{list("list", required, newElement())}, "repeated group named list"},
		{"annotated list", FieldList{annotatedList}, "repeated group named list"},
		{"empty list group", FieldList{list("list", repeated)}, "repeated group named list"},
		{"wrong element name", FieldList{list("list", repeated, primitive("item", required, parquet.Types.Float))}, "supported required primitive named element"},
		{"optional element", FieldList{list("list", repeated, primitive("element", optional, parquet.Types.Float))}, "supported required primitive named element"},
		{"group element", FieldList{list("list", repeated, list("element", required))}, "supported required primitive named element"},
		{"unsupported type", FieldList{list("list", repeated, primitive("element", required, parquet.Types.ByteArray))}, "supported required primitive named element"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewGroupNodeLogical("v", required, tc.children, logical, -1)
			require.ErrorContains(t, err, tc.message)
		})
	}

	t.Run("primitive vector node", func(t *testing.T) {
		_, err := NewPrimitiveNodeLogical("v", required, logical, parquet.Types.Float, -1, -1)
		require.ErrorContains(t, err, "cannot be applied to a non-group node")
	})
}
