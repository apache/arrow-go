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

// Package avro reads Avro OCF files and presents the extracted data as records
package avro

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/decimal"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/internal/utils"
	hambaAvro "github.com/hamba/avro/v2"
	avro "github.com/twmb/avro"
)

// builtinAvroTypes is the set of Type field values that mean "this SchemaNode
// is the inline definition of an Avro type." Anything else in node.Type is
// treated as a named-type reference to a previously-seen record/enum/fixed.
var builtinAvroTypes = map[string]struct{}{
	"null": {}, "boolean": {}, "int": {}, "long": {},
	"float": {}, "double": {}, "bytes": {}, "string": {},
	"record": {}, "enum": {}, "array": {}, "map": {},
	"fixed": {}, "union": {},
}

type schemaNode struct {
	name       string
	parent     *schemaNode
	narrow     bool
	node       avro.SchemaNode
	union      bool
	nullable   bool
	childrens  []*schemaNode
	arrowField arrow.Field
	// namedCache holds record/enum/fixed definitions keyed by full name
	// (namespace.name, or the bare name when no namespace is present).
	namedCache map[string]avro.SchemaNode
	// bareToFull maps a short name to its sole full name, and ambiguousBare
	// flags short names defined under more than one namespace so that a bare
	// reference to them can be rejected instead of silently picking one.
	bareToFull    map[string]string
	ambiguousBare map[string]struct{}
	index         int32
}

func newSchemaNode() *schemaNode {
	return &schemaNode{
		index:         -1,
		namedCache:    map[string]avro.SchemaNode{},
		bareToFull:    map[string]string{},
		ambiguousBare: map[string]struct{}{},
	}
}

func (node *schemaNode) schemaPath() string {
	var path string
	n := node
	for n.parent != nil {
		path = "." + n.name + path
		n = n.parent
	}
	return path
}

func (node *schemaNode) newChild(n string, s avro.SchemaNode) *schemaNode {
	child := &schemaNode{
		narrow:        node.narrow,
		name:          n,
		parent:        node,
		node:          s,
		namedCache:    node.namedCache,
		bareToFull:    node.bareToFull,
		ambiguousBare: node.ambiguousBare,
		index:         int32(len(node.childrens)),
	}
	node.childrens = append(node.childrens, child)
	return child
}
func (node *schemaNode) children() []*schemaNode { return node.childrens }

// rememberNamed adds a record/enum/fixed SchemaNode to the named-type cache
// keyed by its full name (namespace.name, or the bare name when no namespace
// is present), so a later {"type": "ns.Address"} reference resolves back to the
// original definition. It also records the short name so an unqualified
// {"type": "Address"} reference can resolve when unambiguous; if the same short
// name is defined under more than one namespace it is flagged as ambiguous and
// resolveRef will reject bare references to it.
func (node *schemaNode) rememberNamed(s avro.SchemaNode) {
	if s.Name == "" {
		return
	}
	full := s.Name
	if s.Namespace != "" {
		full = s.Namespace + "." + s.Name
	}
	node.namedCache[full] = s
	// A dotted name such as "x.A" is a full name, and its short name is "A".
	short := s.Name[strings.LastIndexByte(s.Name, '.')+1:]
	if existing, ok := node.bareToFull[short]; ok && existing != full {
		node.ambiguousBare[short] = struct{}{}
	} else {
		node.bareToFull[short] = full
	}
}

// resolveRef replaces s with its inline definition if s.Type is a named-type
// reference rather than a builtin Avro type. atField, when non-empty, names
// the field this reference appears in and is included in the panic so the
// user can locate the offending entry. A bare reference whose short name is
// defined under multiple namespaces is rejected rather than resolved to an
// arbitrary definition.
func (node *schemaNode) resolveRef(s avro.SchemaNode, atField string) avro.SchemaNode {
	if _, ok := builtinAvroTypes[s.Type]; ok {
		return s
	}
	loc := node.schemaPath()
	if atField != "" {
		loc += "." + atField
	}
	// An exact full-name match always wins.
	if def, ok := node.namedCache[s.Type]; ok {
		return def
	}
	// Otherwise treat s.Type as a short name, resolving it only when it is
	// unambiguous across namespaces.
	if full, ok := node.bareToFull[s.Type]; ok {
		if _, ambiguous := node.ambiguousBare[s.Type]; ambiguous {
			panic(fmt.Errorf("ambiguous named type %q referenced at %s: defined in multiple namespaces; use a fully-qualified name", s.Type, loc))
		}
		return node.namedCache[full]
	}
	panic(fmt.Errorf("unknown named type %q referenced at %s", s.Type, loc))
}

// ArrowSchemaFromAvroJSON parses an Avro schema given as JSON text and returns
// the equivalent Arrow schema.
func ArrowSchemaFromAvroJSON(schemaJSON string) (*arrow.Schema, error) {
	return readSchema(schemaJSON, false)
}

func readSchema(schemaJSON string, narrow bool) (*arrow.Schema, error) {
	schema, err := avro.Parse(schemaJSON)
	if err != nil {
		return nil, err
	}
	return arrowSchemaFromAvroInternal(schema, narrow)
}

// ArrowSchemaFromAvro returns a new Arrow schema from a parsed Avro schema.
//
// Deprecated: Use [ArrowSchemaFromAvroJSON] instead — it does not couple
// callers to a particular Avro library through its signature.
func ArrowSchemaFromAvro(schema hambaAvro.Schema) (*arrow.Schema, error) {
	js, err := json.Marshal(schema)
	if err != nil {
		return nil, fmt.Errorf("%w: could not serialize hamba avro schema: %w", arrow.ErrInvalid, err)
	}
	return ArrowSchemaFromAvroJSON(string(js))
}

func arrowSchemaFromAvroInternal(schema *avro.Schema, narrow bool) (s *arrow.Schema, err error) {
	defer func() {
		if r := recover(); r != nil {
			s = nil
			err = utils.FormatRecoveredError("invalid avro schema", r)
		}
	}()
	root := schema.Root()
	// OCF requires the top-level schema to be a record; reject anything else up
	// front instead of producing a degenerate or empty Arrow schema. (The parser
	// already guarantees a record has a non-empty name.)
	if root.Type != "record" {
		panic(fmt.Errorf("avro schema root must be a record, got type %q", root.Type))
	}
	n := newSchemaNode()
	n.narrow = narrow
	n.node = *root
	c := n.newChild(root.Name, *root)
	arrowSchemafromAvro(c)
	var fields []arrow.Field
	for _, g := range c.children() {
		fields = append(fields, g.arrowField)
	}
	s = arrow.NewSchema(fields, nil)
	return s, nil
}

func arrowSchemafromAvro(n *schemaNode) {
	n.node = n.resolveRef(n.node, "")
	if n.node.Name != "" {
		n.rememberNamed(n.node)
	}
	switch st := n.node.Type; st {
	case "record":
		iterateFields(n)
	case "enum":
		symbols := make(map[string]string)
		for index, symbol := range n.node.Symbols {
			k := strconv.FormatInt(int64(index), 10)
			symbols[k] = symbol
		}
		dt := arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint64, ValueType: arrow.BinaryTypes.String, Ordered: false}
		sl := int64(len(symbols))
		switch {
		case sl <= math.MaxUint8:
			dt.IndexType = arrow.PrimitiveTypes.Uint8
		case sl > math.MaxUint8 && sl <= math.MaxUint16:
			dt.IndexType = arrow.PrimitiveTypes.Uint16
		case sl > math.MaxUint16 && sl <= math.MaxUint32:
			dt.IndexType = arrow.PrimitiveTypes.Uint32
		}
		n.arrowField = buildArrowField(n, &dt, arrow.MetadataFrom(symbols))
	case "array":
		if n.node.Items == nil {
			panic(fmt.Errorf("avro array schema at %s has no 'items'", n.schemaPath()))
		}
		items := *n.node.Items
		c := n.newChild(n.name, items)
		if isLogicalSchemaType(items) {
			avroLogicalToArrowField(c)
		} else {
			arrowSchemafromAvro(c)
		}
		var typ *arrow.ListType
		switch c.arrowField.Nullable {
		case true:
			typ = arrow.ListOfField(c.arrowField)
		case false:
			typ = arrow.ListOfNonNullable(c.arrowField.Type)
		}
		n.arrowField = buildArrowField(n, typ, c.arrowField.Metadata)
	case "map":
		if n.node.Values == nil {
			panic(fmt.Errorf("avro map schema at %s has no 'values'", n.schemaPath()))
		}
		values := *n.node.Values
		c := n.newChild(n.name, values)
		arrowSchemafromAvro(c)
		n.arrowField = buildArrowField(n, arrow.MapOf(arrow.BinaryTypes.String, c.arrowField.Type), c.arrowField.Metadata)
	case "union":
		branch, ok := nullableBranch(n.node)
		if !ok {
			panic(fmt.Errorf("unsupported avro union at %s: only ['null', T] unions with exactly one non-null branch are supported", n.schemaPath()))
		}
		n.node = branch
		n.union = true
		n.nullable = true
		arrowSchemafromAvro(n)
	// Avro "fixed" field type = Arrow FixedSize Primitive BinaryType
	case "fixed":
		if isLogicalSchemaType(n.node) {
			avroLogicalToArrowField(n)
		} else {
			n.arrowField = buildArrowField(n, &arrow.FixedSizeBinaryType{ByteWidth: n.node.Size}, arrow.Metadata{})
		}
	case "string", "bytes", "int", "long":
		if isLogicalSchemaType(n.node) {
			avroLogicalToArrowField(n)
		} else {
			n.arrowField = buildArrowField(n, avroPrimitiveToArrowType(string(st)), arrow.Metadata{})
		}
	case "float", "double", "boolean":
		n.arrowField = buildArrowField(n, avroPrimitiveToArrowType(string(st)), arrow.Metadata{})
	case "null":
		n.nullable = true
		n.arrowField = buildArrowField(n, arrow.Null, arrow.Metadata{})
	default:
		panic(fmt.Errorf("unhandled avro type %q at %s", st, n.schemaPath()))
	}
}

// liftFieldLogical returns the type of the record field f with a field-level
// logicalType moved onto it, as twmb/avro does before it decodes the field. The
// logical type moves onto the type, or onto the first non-null branch of a
// union, and a logical type already on that type wins. Where the logical type
// in effect is decimal, the field's precision and scale fill in the ones the
// type does not have. isLogicalSchemaType then ignores a logical type that does
// not fit, as twmb/avro does.
func liftFieldLogical(f avro.SchemaField) avro.SchemaNode {
	t := f.Type
	logical, _ := f.Props["logicalType"].(string)
	if logical == "" {
		return t
	}
	target := &t
	if t.Type == "union" {
		t.Branches = slices.Clone(t.Branches)
		target = nil
		for i := range t.Branches {
			if t.Branches[i].Type != "null" {
				target = &t.Branches[i]
				break
			}
		}
		if target == nil {
			return t
		}
	}
	if target.LogicalType == "" {
		target.LogicalType = logical
	}
	if target.LogicalType == "decimal" {
		if p, ok := f.Props["precision"].(int64); ok && target.Precision == 0 {
			target.Precision = int(p)
		}
		if s, ok := f.Props["scale"].(int64); ok && target.Scale == 0 {
			target.Scale = int(s)
		}
	}
	return t
}

// iterate record Fields
func iterateFields(n *schemaNode) {
	// An Arrow schema cannot represent a record that contains itself, so reject
	// a record that is also one of its enclosing records. The top schemaNode has
	// no parent and repeats the root record, so the walk stops before it.
	for p := n.parent; p != nil && p.parent != nil; p = p.parent {
		if p.node.Type == "record" && p.node.Name == n.node.Name && p.node.Namespace == n.node.Namespace {
			name, _ := isNamedSchema(n.node)
			panic(fmt.Errorf("recursive avro record %q at %s: arrow schemas cannot represent recursive types", name, n.schemaPath()))
		}
	}
	for _, f := range n.node.Fields {
		ft := n.resolveRef(liftFieldLogical(f), f.Name)
		switch ft.Type {
		// Avro "array" field type
		case "array":
			if ft.Items == nil {
				panic(fmt.Errorf("avro array field %s.%s has no 'items'", n.schemaPath(), f.Name))
			}
			items := *ft.Items
			c := n.newChild(f.Name, items)
			if isLogicalSchemaType(items) {
				avroLogicalToArrowField(c)
			} else {
				arrowSchemafromAvro(c)
			}
			switch c.arrowField.Nullable {
			case true:
				c.arrowField = arrow.Field{Name: c.name, Type: arrow.ListOfField(c.arrowField), Metadata: c.arrowField.Metadata}
			case false:
				c.arrowField = arrow.Field{Name: c.name, Type: arrow.ListOfNonNullable(c.arrowField.Type), Metadata: c.arrowField.Metadata}
			}
		// Avro "enum" field type = Arrow dictionary type
		case "enum":
			n.rememberNamed(ft)
			c := n.newChild(f.Name, ft)
			symbols := make(map[string]string)
			for index, symbol := range ft.Symbols {
				k := strconv.FormatInt(int64(index), 10)
				symbols[k] = symbol
			}
			var dt = arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Uint64, ValueType: arrow.BinaryTypes.String, Ordered: false}
			sl := len(symbols)
			switch {
			case sl <= math.MaxUint8:
				dt.IndexType = arrow.PrimitiveTypes.Uint8
			case sl > math.MaxUint8 && sl <= math.MaxUint16:
				dt.IndexType = arrow.PrimitiveTypes.Uint16
			case sl > math.MaxUint16 && sl <= math.MaxInt:
				dt.IndexType = arrow.PrimitiveTypes.Uint32
			}
			c.arrowField = buildArrowField(c, &dt, arrow.MetadataFrom(symbols))
		// Avro "fixed" field type = Arrow FixedSize Primitive BinaryType
		case "fixed":
			n.rememberNamed(ft)
			c := n.newChild(f.Name, ft)
			if isLogicalSchemaType(ft) {
				avroLogicalToArrowField(c)
			} else {
				arrowSchemafromAvro(c)
			}
		case "record":
			n.rememberNamed(ft)
			c := n.newChild(f.Name, ft)
			iterateFields(c)
		// Avro "map" field type - KVP with value of one type - keys are strings
		case "map":
			if ft.Values == nil {
				panic(fmt.Errorf("avro map field %s.%s has no 'values'", n.schemaPath(), f.Name))
			}
			values := *ft.Values
			c := n.newChild(f.Name, values)
			arrowSchemafromAvro(c)
			c.arrowField = buildArrowField(c, arrow.MapOf(arrow.BinaryTypes.String, c.arrowField.Type), c.arrowField.Metadata)
		case "union":
			branch, ok := nullableBranch(ft)
			if !ok {
				panic(fmt.Errorf("unsupported avro union at %s.%s: only ['null', T] unions with exactly one non-null branch are supported", n.schemaPath(), f.Name))
			}
			c := n.newChild(f.Name, branch)
			c.union = true
			c.nullable = true
			arrowSchemafromAvro(c)
		default:
			c := n.newChild(f.Name, ft)
			if isLogicalSchemaType(ft) {
				avroLogicalToArrowField(c)
			} else {
				arrowSchemafromAvro(c)
			}
		}
	}
	var fields []arrow.Field
	for _, child := range n.children() {
		fields = append(fields, child.arrowField)
	}

	namedSchema, ok := isNamedSchema(n.node)

	var md arrow.Metadata
	if ok && namedSchema != n.name+"_data" && n.union {
		md = arrow.NewMetadata([]string{"typeName"}, []string{namedSchema})
	}
	n.arrowField = buildArrowField(n, arrow.StructOf(fields...), md)
}

// nullableBranch returns the non-null branch of a two-element ["null", T]
// union, plus true if the union is in that nullable shape. If the union has
// more than two branches or no null branch, ok is false.
//
// Heterogeneous non-nullable unions (e.g. ["null", "int", "string"] or
// ["int", "string"]) are not supported and callers panic on them rather
// than silently picking one arm.
func nullableBranch(s avro.SchemaNode) (avro.SchemaNode, bool) {
	if s.Type != "union" || len(s.Branches) < 2 {
		return avro.SchemaNode{}, false
	}
	var nonNull *avro.SchemaNode
	for _, b := range s.Branches {
		if b.Type == "null" {
			continue
		}
		if nonNull != nil {
			return avro.SchemaNode{}, false
		}
		nonNull = &b
	}
	if nonNull == nil {
		return avro.SchemaNode{}, false
	}
	return *nonNull, true
}

// isLogicalSchemaType reports whether s has a logical type that applies to its
// underlying type. The Avro spec has a reader ignore an unknown logical type,
// and one on an underlying type or size that the logical type does not allow.
// twmb/avro then decodes the underlying type, so we convert that type instead.
func isLogicalSchemaType(s avro.SchemaNode) bool {
	switch s.LogicalType {
	case "decimal":
		return s.Type == "bytes" || s.Type == "fixed"
	case "big-decimal":
		return s.Type == "bytes"
	case "uuid":
		return s.Type == "string" || s.Type == "fixed" && s.Size == 16
	case "date", "time-millis":
		return s.Type == "int"
	case "time-micros", "timestamp-millis", "timestamp-micros", "timestamp-nanos",
		"local-timestamp-millis", "local-timestamp-micros", "local-timestamp-nanos":
		return s.Type == "long"
	case "duration":
		return s.Type == "fixed" && s.Size == 12
	}
	return false
}

func isNamedSchema(s avro.SchemaNode) (string, bool) {
	if s.Name == "" {
		return "", false
	}
	if s.Namespace != "" {
		return s.Namespace + "." + s.Name, true
	}
	return s.Name, true
}

func buildArrowField(n *schemaNode, t arrow.DataType, m arrow.Metadata) arrow.Field {
	return arrow.Field{
		Name:     n.name,
		Type:     t,
		Metadata: m,
		Nullable: n.nullable,
	}
}

// Avro primitive type.
//
// NOTE: Arrow Binary type is used as a catchall to avoid potential data loss.
func avroPrimitiveToArrowType(avroFieldType string) arrow.DataType {
	switch avroFieldType {
	// int: 32-bit signed integer
	case "int":
		return arrow.PrimitiveTypes.Int32
	// long: 64-bit signed integer
	case "long":
		return arrow.PrimitiveTypes.Int64
	// float: single precision (32-bit) IEEE 754 floating-point number
	case "float":
		return arrow.PrimitiveTypes.Float32
	// double: double precision (64-bit) IEEE 754 floating-point number
	case "double":
		return arrow.PrimitiveTypes.Float64
	// bytes: sequence of 8-bit unsigned bytes
	case "bytes":
		return arrow.BinaryTypes.Binary
	// boolean: a binary value
	case "boolean":
		return arrow.FixedWidthTypes.Boolean
	// string: unicode character sequence
	case "string":
		return arrow.BinaryTypes.String
	}
	return nil
}

func avroLogicalToArrowField(n *schemaNode) {
	var dt arrow.DataType
	// Avro logical types
	switch n.node.LogicalType {
	// The decimal logical type represents an arbitrary-precision signed decimal number of the form unscaled × 10-scale.
	// A decimal logical type annotates Avro bytes or fixed types. The byte array must contain the two’s-complement
	// representation of the unscaled integer value in big-endian byte order. The scale is fixed, and is specified
	// using an attribute.
	//
	// The following attributes are supported:
	// scale, a JSON integer representing the scale (optional). If not specified the scale is 0.
	// precision, a JSON integer representing the (maximum) precision of decimals stored in this type (required).
	case "decimal":
		precision, scale := int32(n.node.Precision), int32(n.node.Scale)
		var err error
		if n.narrow {
			dt, err = arrow.NarrowestDecimalType(precision, scale)
		} else {
			id := arrow.DECIMAL128
			if n.node.Precision > decimal.MaxPrecision[decimal.Decimal128]() {
				id = arrow.DECIMAL256
			}
			dt, err = arrow.NewDecimalType(id, precision, scale)
		}
		if err != nil {
			panic(err)
		}

	// The uuid logical type represents a random generated universally unique identifier (UUID).
	// A uuid logical type annotates an Avro string. The string has to conform with RFC-4122
	case "uuid":
		dt = extensions.NewUUIDType()

	// The date logical type represents a date within the calendar, with no reference to a particular
	// time zone or time of day.
	// A date logical type annotates an Avro int, where the int stores the number of days from the unix epoch,
	// 1 January 1970 (ISO calendar).
	case "date":
		dt = arrow.FixedWidthTypes.Date32

	// The time-millis logical type represents a time of day, with no reference to a particular calendar,
	// time zone or date, with a precision of one millisecond.
	// A time-millis logical type annotates an Avro int, where the int stores the number of milliseconds
	// after midnight, 00:00:00.000.
	case "time-millis":
		dt = arrow.FixedWidthTypes.Time32ms

	// The time-micros logical type represents a time of day, with no reference to a particular calendar,
	// time zone or date, with a precision of one microsecond.
	// A time-micros logical type annotates an Avro long, where the long stores the number of microseconds
	// after midnight, 00:00:00.000000.
	case "time-micros":
		dt = arrow.FixedWidthTypes.Time64us

	// The timestamp-millis logical type represents an instant on the global timeline, independent of a
	// particular time zone or calendar, with a precision of one millisecond. Please note that time zone
	// information gets lost in this process. Upon reading a value back, we can only reconstruct the instant,
	// but not the original representation. In practice, such timestamps are typically displayed to users in
	// their local time zones, therefore they may be displayed differently depending on the execution environment.
	// A timestamp-millis logical type annotates an Avro long, where the long stores the number of milliseconds
	// from the unix epoch, 1 January 1970 00:00:00.000 UTC.
	case "timestamp-millis":
		dt = arrow.FixedWidthTypes.Timestamp_ms

	// The timestamp-micros logical type represents an instant on the global timeline, independent of a
	// particular time zone or calendar, with a precision of one microsecond. Please note that time zone
	// information gets lost in this process. Upon reading a value back, we can only reconstruct the instant,
	// but not the original representation. In practice, such timestamps are typically displayed to users
	// in their local time zones, therefore they may be displayed differently depending on the execution environment.
	// A timestamp-micros logical type annotates an Avro long, where the long stores the number of microseconds
	// from the unix epoch, 1 January 1970 00:00:00.000000 UTC.
	case "timestamp-micros":
		dt = arrow.FixedWidthTypes.Timestamp_us

	// The timestamp-nanos logical type represents an instant on the global timeline with nanosecond
	// precision. twmb/avro decodes it to time.Time (UTC).
	case "timestamp-nanos":
		dt = arrow.FixedWidthTypes.Timestamp_ns

	// The local-timestamp-millis/micros/nanos logical types represent a timestamp in a local timezone.
	// Arrow models that as a TimestampType with no time zone set.
	case "local-timestamp-millis":
		dt = &arrow.TimestampType{Unit: arrow.Millisecond}
	case "local-timestamp-micros":
		dt = &arrow.TimestampType{Unit: arrow.Microsecond}
	case "local-timestamp-nanos":
		dt = &arrow.TimestampType{Unit: arrow.Nanosecond}

	// The duration logical type represents an amount of time defined by a number of months, days and milliseconds.
	// This is not equivalent to a number of milliseconds, because, depending on the moment in time from which the
	// duration is measured, the number of days in the month and number of milliseconds in a day may differ. Other
	// standard periods such as years, quarters, hours and minutes can be expressed through these basic periods.

	// A duration logical type annotates Avro fixed type of size 12, which stores three little-endian unsigned integers
	// that represent durations at different granularities of time. The first stores a number in months, the second
	// stores a number in days, and the third stores a number in milliseconds.
	case "duration":
		dt = arrow.FixedWidthTypes.MonthDayNanoInterval

	// The big-decimal logical type annotates Avro bytes, and each value carries
	// its own scale, which no Arrow decimal type has. We read each value as its
	// exact decimal text.
	case "big-decimal":
		dt = arrow.BinaryTypes.String
	}
	n.arrowField = buildArrowField(n, dt, arrow.Metadata{})
}
