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

package variant

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

const maxJSONNestingDepth = 10000

// TODO(go1.27): evaluate replacing this parser with encoding/json/jsontext.Decoder
// once the minimum Go version is 1.27.
type jsonParser struct {
	data    []byte
	pos     int
	depth   int
	b       Builder
	fields  []FieldEntry
	offsets []int
	scratch []byte
}

func parseJSON(data []byte, allowDuplicateKeys bool) (Value, error) {
	p := jsonParser{data: data}
	p.b.SetAllowDuplicates(allowDuplicateKeys)

	if err := p.parseValue(); err != nil {
		return Value{}, fmt.Errorf("failed to parse JSON: %w", err)
	}
	p.skipWhitespace()
	if p.pos != len(p.data) {
		return Value{}, fmt.Errorf("failed to parse JSON: unexpected trailing character %q at offset %d", p.data[p.pos], p.pos)
	}

	return p.b.Build()
}

func (p *jsonParser) skipWhitespace() {
	for p.pos < len(p.data) {
		switch p.data[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *jsonParser) parseValue() error {
	p.skipWhitespace()
	if p.pos >= len(p.data) {
		return errors.New("unexpected end of JSON input")
	}

	switch p.data[p.pos] {
	case '{':
		return p.parseObject()
	case '[':
		return p.parseArray()
	case '"':
		raw, _, err := p.parseStringBytes()
		if err != nil {
			return err
		}
		return p.b.AppendString(unsafe.String(unsafe.SliceData(raw), len(raw)))
	case 't':
		if p.pos+4 <= len(p.data) && string(p.data[p.pos:p.pos+4]) == "true" {
			p.pos += 4
			return p.b.AppendBool(true)
		}
		return fmt.Errorf("invalid literal at offset %d", p.pos)
	case 'f':
		if p.pos+5 <= len(p.data) && string(p.data[p.pos:p.pos+5]) == "false" {
			p.pos += 5
			return p.b.AppendBool(false)
		}
		return fmt.Errorf("invalid literal at offset %d", p.pos)
	case 'n':
		if p.pos+4 <= len(p.data) && string(p.data[p.pos:p.pos+4]) == "null" {
			p.pos += 4
			return p.b.AppendNull()
		}
		return fmt.Errorf("invalid literal at offset %d", p.pos)
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return p.parseNumber()
	default:
		return fmt.Errorf("invalid character %q looking for beginning of value at offset %d", p.data[p.pos], p.pos)
	}
}

func (p *jsonParser) parseObject() error {
	p.depth++
	if p.depth > maxJSONNestingDepth {
		return errors.New("exceeded max JSON nesting depth")
	}

	p.pos++
	start := p.b.Offset()
	fieldBase := len(p.fields)

	p.skipWhitespace()
	if p.pos >= len(p.data) {
		return errors.New("unexpected end of JSON input")
	}
	if p.data[p.pos] == '}' {
		p.pos++
		p.depth--
		return p.b.FinishObject(start, nil)
	}

	for {
		if p.pos >= len(p.data) {
			return errors.New("unexpected end of JSON input")
		}
		if p.data[p.pos] != '"' {
			return fmt.Errorf("expected string key in JSON object, got %q at offset %d", p.data[p.pos], p.pos)
		}

		rawKey, zeroCopy, err := p.parseStringBytes()
		if err != nil {
			return err
		}

		p.skipWhitespace()
		if p.pos >= len(p.data) {
			return errors.New("unexpected end of JSON input")
		}
		if p.data[p.pos] != ':' {
			return fmt.Errorf("expected ':' after object key, got %q at offset %d", p.data[p.pos], p.pos)
		}
		p.pos++

		keyStr, id := p.b.addKeyBytes(rawKey, zeroCopy)
		p.fields = append(p.fields, FieldEntry{
			Key:    keyStr,
			ID:     id,
			Offset: p.b.Offset() - start,
		})

		if err := p.parseValue(); err != nil {
			return err
		}

		p.skipWhitespace()
		if p.pos >= len(p.data) {
			return errors.New("unexpected end of JSON input")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
			p.skipWhitespace()
		case '}':
			p.pos++
			err := p.b.FinishObject(start, p.fields[fieldBase:])
			p.fields = p.fields[:fieldBase]
			p.depth--
			return err
		default:
			return fmt.Errorf("expected ',' or '}' after object value, got %q at offset %d", p.data[p.pos], p.pos)
		}
	}
}

func (p *jsonParser) parseArray() error {
	p.depth++
	if p.depth > maxJSONNestingDepth {
		return errors.New("exceeded max JSON nesting depth")
	}

	p.pos++
	start := p.b.Offset()
	offsetBase := len(p.offsets)

	p.skipWhitespace()
	if p.pos >= len(p.data) {
		return errors.New("unexpected end of JSON input")
	}
	if p.data[p.pos] == ']' {
		p.pos++
		p.depth--
		return p.b.FinishArray(start, nil)
	}

	for {
		p.offsets = append(p.offsets, p.b.NextElement(start))
		if err := p.parseValue(); err != nil {
			return err
		}

		p.skipWhitespace()
		if p.pos >= len(p.data) {
			return errors.New("unexpected end of JSON input")
		}
		switch p.data[p.pos] {
		case ',':
			p.pos++
		case ']':
			p.pos++
			err := p.b.FinishArray(start, p.offsets[offsetBase:])
			p.offsets = p.offsets[:offsetBase]
			p.depth--
			return err
		default:
			return fmt.Errorf("expected ',' or ']' after array element, got %q at offset %d", p.data[p.pos], p.pos)
		}
	}
}

func (p *jsonParser) parseStringBytes() ([]byte, bool, error) {
	p.pos++
	start := p.pos
	for p.pos < len(p.data) {
		c := p.data[p.pos]
		if c == '"' {
			raw := p.data[start:p.pos]
			p.pos++
			return raw, true, nil
		}
		if c == '\\' {
			return p.parseStringSlow(start)
		}
		if c < 0x20 {
			return nil, false, fmt.Errorf("invalid control character 0x%02x in string at offset %d", c, p.pos)
		}
		if c < utf8.RuneSelf {
			p.pos++
			continue
		}
		r, size := utf8.DecodeRune(p.data[p.pos:])
		if r == utf8.RuneError && size == 1 {
			return p.parseStringSlow(start)
		}
		p.pos += size
	}
	return nil, false, errors.New("unterminated JSON string")
}

func (p *jsonParser) parseStringSlow(start int) ([]byte, bool, error) {
	p.scratch = append(p.scratch[:0], p.data[start:p.pos]...)
	for p.pos < len(p.data) {
		c := p.data[p.pos]
		if c == '"' {
			p.pos++
			return p.scratch, false, nil
		}
		if c < 0x20 {
			return nil, false, fmt.Errorf("invalid control character 0x%02x in string at offset %d", c, p.pos)
		}
		if c == '\\' {
			p.pos++
			if p.pos >= len(p.data) {
				return nil, false, errors.New("unterminated escape sequence in JSON string")
			}
			esc := p.data[p.pos]
			p.pos++
			switch esc {
			case '"', '\\', '/':
				p.scratch = append(p.scratch, esc)
			case 'b':
				p.scratch = append(p.scratch, '\b')
			case 'f':
				p.scratch = append(p.scratch, '\f')
			case 'n':
				p.scratch = append(p.scratch, '\n')
			case 'r':
				p.scratch = append(p.scratch, '\r')
			case 't':
				p.scratch = append(p.scratch, '\t')
			case 'u':
				r1, err := p.parseHex4()
				if err != nil {
					return nil, false, err
				}
				if utf16.IsSurrogate(r1) {
					if r1 <= 0xDBFF && p.pos+6 <= len(p.data) && p.data[p.pos] == '\\' && p.data[p.pos+1] == 'u' {
						savedPos := p.pos
						p.pos += 2
						r2, err := p.parseHex4()
						if err == nil && r2 >= 0xDC00 && r2 <= 0xDFFF {
							p.scratch = utf8.AppendRune(p.scratch, utf16.DecodeRune(r1, r2))
							continue
						}
						p.pos = savedPos
					}
					p.scratch = utf8.AppendRune(p.scratch, utf8.RuneError)
					continue
				}
				p.scratch = utf8.AppendRune(p.scratch, r1)
			default:
				return nil, false, fmt.Errorf("invalid escape character %q at offset %d", esc, p.pos-1)
			}
			continue
		}
		if c < utf8.RuneSelf {
			p.scratch = append(p.scratch, c)
			p.pos++
			continue
		}
		r, size := utf8.DecodeRune(p.data[p.pos:])
		if r == utf8.RuneError && size == 1 {
			p.scratch = utf8.AppendRune(p.scratch, utf8.RuneError)
			p.pos++
			continue
		}
		p.scratch = append(p.scratch, p.data[p.pos:p.pos+size]...)
		p.pos += size
	}
	return nil, false, errors.New("unterminated JSON string")
}

func (p *jsonParser) parseHex4() (rune, error) {
	if p.pos+4 > len(p.data) {
		return 0, errors.New("truncated \\uXXXX escape in JSON string")
	}
	var dst [2]byte
	if _, err := hex.Decode(dst[:], p.data[p.pos:p.pos+4]); err != nil {
		return 0, fmt.Errorf("invalid \\uXXXX escape at offset %d: %w", p.pos, err)
	}
	p.pos += 4
	return rune(dst[0])<<8 | rune(dst[1]), nil
}

func (p *jsonParser) parseNumber() error {
	start := p.pos
	neg := false
	if p.data[p.pos] == '-' {
		neg = true
		p.pos++
		if p.pos >= len(p.data) {
			return fmt.Errorf("unexpected end of JSON number at offset %d", start)
		}
	}

	intStart := p.pos
	switch c := p.data[p.pos]; {
	case c == '0':
		p.pos++
		if p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			return fmt.Errorf("leading zero in JSON number at offset %d", start)
		}
	case c >= '1' && c <= '9':
		p.pos++
		for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			p.pos++
		}
	default:
		return fmt.Errorf("invalid character %q in JSON number at offset %d", c, p.pos)
	}
	intEnd := p.pos

	hasDot := false
	fracStart, fracEnd := 0, 0
	if p.pos < len(p.data) && p.data[p.pos] == '.' {
		hasDot = true
		p.pos++
		fracStart = p.pos
		for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			p.pos++
		}
		fracEnd = p.pos
		if fracEnd == fracStart {
			return fmt.Errorf("missing fractional digits in JSON number at offset %d", start)
		}
	}

	hasExp := false
	if p.pos < len(p.data) && (p.data[p.pos] == 'e' || p.data[p.pos] == 'E') {
		hasExp = true
		p.pos++
		if p.pos < len(p.data) && (p.data[p.pos] == '+' || p.data[p.pos] == '-') {
			p.pos++
		}
		expStart := p.pos
		for p.pos < len(p.data) && p.data[p.pos] >= '0' && p.data[p.pos] <= '9' {
			p.pos++
		}
		if p.pos == expStart {
			return fmt.Errorf("missing exponent digits in JSON number at offset %d", start)
		}
	}

	raw := p.data[start:p.pos]
	rawStr := unsafe.String(unsafe.SliceData(raw), len(raw))
	if !hasExp {
		scale := fracEnd - fracStart
		prec := scale
		if !hasDot || intEnd-intStart > 1 || p.data[intStart] != '0' {
			prec += intEnd - intStart
		}
		if prec >= 1 && prec <= 18 {
			var n int64
			for i := intStart; i < intEnd; i++ {
				n = n*10 + int64(p.data[i]-'0')
			}
			for i := fracStart; i < fracEnd; i++ {
				n = n*10 + int64(p.data[i]-'0')
			}
			if neg {
				n = -n
			}
			if !hasDot {
				return p.b.AppendInt(n)
			}
			return p.b.AppendDecimal16(uint8(scale), decimal128.FromI64(n))
		}
		if !hasDot {
			if n, err := strconv.ParseInt(rawStr, 10, 64); err == nil {
				return p.b.AppendInt(n)
			}
		}
	}

	if p.b.tryParseDecimal(rawStr) {
		return nil
	}

	fnum, err := strconv.ParseFloat(rawStr, 64)
	if err != nil {
		// Re-parse an owned copy so the returned *strconv.NumError does not alias raw.
		_, err = strconv.ParseFloat(string(raw), 64)
		return fmt.Errorf("failed to parse JSON number: %w", err)
	}
	return p.b.AppendFloat64(fnum)
}
