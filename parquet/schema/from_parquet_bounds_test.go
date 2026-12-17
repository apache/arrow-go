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

package schema_test

import (
	"math"
	"testing"

	format "github.com/apache/arrow-go/v18/parquet/internal/gen-go/parquet"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/apache/thrift/lib/go/thrift"
	"github.com/stretchr/testify/assert"
)

func groupElem(name string, children int32) *format.SchemaElement {
	return &format.SchemaElement{
		Name:           name,
		NumChildren:    thrift.Int32Ptr(children),
		RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED),
	}
}

func leafElem(name string) *format.SchemaElement {
	return &format.SchemaElement{
		Name:           name,
		Type:           format.TypePtr(format.Type_INT32),
		RepetitionType: format.FieldRepetitionTypePtr(format.FieldRepetitionType_REQUIRED),
	}
}

func TestFromParquetRejectsChildCountsPastElements(t *testing.T) {
	t.Run("root claims more children than follow", func(t *testing.T) {
		_, err := schema.FromParquet([]*format.SchemaElement{groupElem("root", math.MaxInt32), leafElem("a")})
		assert.ErrorContains(t, err, "claims 2147483647 children but only 1 elements follow")
	})

	t.Run("negative child count", func(t *testing.T) {
		_, err := schema.FromParquet([]*format.SchemaElement{groupElem("root", 1), groupElem("g", -1), leafElem("a")})
		assert.ErrorContains(t, err, "claims -1 children")
	})

	t.Run("nested groups each claiming every later element", func(t *testing.T) {
		const groups, leaves = 50, 1000
		elems := make([]*format.SchemaElement, 0, groups+leaves)
		for i := range groups {
			elems = append(elems, groupElem("g", int32(groups+leaves-i-1)))
		}
		for range leaves {
			elems = append(elems, leafElem("a"))
		}
		_, err := schema.FromParquet(elems)
		assert.ErrorContains(t, err, "not enough elements")
	})
}

func TestFromParquetNestingDepth(t *testing.T) {
	chain := func(groups int) []*format.SchemaElement {
		elems := make([]*format.SchemaElement, 0, groups+1)
		for range groups {
			elems = append(elems, groupElem("g", 1))
		}
		return append(elems, leafElem("a"))
	}

	// The root plus 1024 levels of nested groups is accepted.
	_, err := schema.FromParquet(chain(1025))
	assert.NoError(t, err)

	// One level more is refused before recursing further, so chains deep
	// enough to exhaust the goroutine stack never get there.
	_, err = schema.FromParquet(chain(1026))
	assert.ErrorContains(t, err, "nesting exceeds maximum depth 1024")
}
