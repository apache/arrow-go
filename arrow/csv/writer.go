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

package csv

import (
	"bufio"
	"encoding/csv"
	"io"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// Writer wraps encoding/csv.Writer and writes arrow.RecordBatch based on a schema.
type Writer struct {
	boolFormatter       func(bool) string
	header              bool
	nullValue           string
	stringReplacer      func(string) string
	customTypeConverter func(typ arrow.DataType, col arrow.Array) (result []string, handled bool)
	once                sync.Once
	schema              *arrow.Schema
	buf                 *bufio.Writer
	w                   *csv.Writer
}

// NewWriter returns a writer that writes arrow.RecordBatches to the CSV file
// with the given schema.
//
// NewWriter panics if the given schema contains fields that have types that are not
// primitive types.
// For BinaryType the writer will use base64 encoding with padding as per base64.StdEncoding.
func NewWriter(w io.Writer, schema *arrow.Schema, opts ...Option) *Writer {
	buf := bufio.NewWriter(w)
	ww := &Writer{
		boolFormatter:       strconv.FormatBool,                 // override by passing WithBoolWriter() as an option
		nullValue:           "NULL",                             // override by passing WithNullWriter() as an option
		stringReplacer:      func(x string) string { return x }, // override by passing WithStringsReplacer() as an option
		customTypeConverter: nil,                                // override by passing WithCustomTypeConverter() as an option
		schema:              schema,
		buf:                 buf,
		w:                   csv.NewWriter(buf),
	}
	for _, opt := range opts {
		opt(ww)
	}

	return ww
}

func (w *Writer) Schema() *arrow.Schema { return w.schema }

// Write writes a single Record as one row to the CSV file
func (w *Writer) Write(record arrow.RecordBatch) error {
	if !record.Schema().Equal(w.schema) {
		return ErrMismatchFields
	}

	var err error
	if w.header {
		w.once.Do(func() {
			err = w.writeHeader()
		})
		if err != nil {
			return err
		}
	}

	chunkSize := int64(1024)
	if w.customTypeConverter != nil {
		// Custom converters receive complete columns, not chunks of a column.
		chunkSize = max(record.NumRows(), 1)
	}

	columns := make([][]string, record.NumCols())
	row := make([]string, record.NumCols())
	// Process empty records too, retaining conversion validation and callbacks.
	for start := int64(0); ; {
		end := start + min(chunkSize, record.NumRows()-start)
		for j, col := range record.Columns() {
			rows, err := func() ([]string, error) {
				if w.customTypeConverter == nil && (start != 0 || end < int64(col.Len())) {
					col = array.NewSlice(col, start, end)
					defer col.Release()
				}
				return w.transformColToStringArr(w.schema.Field(j).Type, col, w.stringReplacer, columns[j])
			}()
			if err != nil {
				return err
			}
			columns[j] = rows
		}

		for i := 0; i < int(end-start); i++ {
			for j := range columns {
				row[j] = columns[j][i]
			}
			if err := w.writeRow(row); err != nil {
				return err
			}
		}
		if end == record.NumRows() {
			break
		}
		start = end
	}

	w.w.Flush()
	return w.w.Error()
}

// Flush writes any buffered data to the underlying csv Writer.
// If an error occurred during the Flush, return it
func (w *Writer) Flush() error {
	w.w.Flush()
	return w.w.Error()
}

// Error reports any error that has occurred during a previous Write or Flush.
func (w *Writer) Error() error {
	return w.w.Error()
}

func (w *Writer) writeHeader() error {
	headers := make([]string, len(w.schema.Fields()))
	for i := range headers {
		headers[i] = w.schema.Field(i).Name
	}
	return w.writeRow(headers)
}

func (w *Writer) writeRow(row []string) error {
	if len(row) == 1 && row[0] == "" {
		// Let encoding/csv reject an invalid delimiter before emitting any bytes.
		if c := w.w.Comma; !utf8.ValidRune(c) || strings.ContainsRune("\x00\"\r\n\uFFFD", c) {
			return w.w.Write(row)
		}
		// A lone empty field would be a blank line, which the reader skips.
		// Add quotes to the shared buffer and let encoding/csv write the line ending.
		if _, err := w.buf.WriteString(`""`); err != nil {
			return err
		}
	}
	return w.w.Write(row)
}
