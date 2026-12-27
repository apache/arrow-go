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

package variant_test

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/internal/json"
	"github.com/apache/arrow-go/v18/parquet/variant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func assertParseJSONParity(t *testing.T, input string, allowDuplicateKeys bool) {
	t.Helper()

	dec := json.NewDecoder(strings.NewReader(input))
	dec.UseNumber()
	want, wantErr := variant.Unmarshal(dec, allowDuplicateKeys)
	gotStr, errStr := variant.ParseJSON(input, allowDuplicateKeys)
	gotBytes, errBytes := variant.ParseJSONBytes([]byte(input), allowDuplicateKeys)

	if wantErr != nil {
		assert.ErrorContains(t, errStr, "failed to parse JSON")
		assert.ErrorContains(t, errBytes, "failed to parse JSON")
		return
	}

	require.NoError(t, errStr)
	require.NoError(t, errBytes)

	assert.Equal(t, want.Type(), gotStr.Type())
	assert.Equal(t, want.Bytes(), gotStr.Bytes())
	assert.Equal(t, want.Metadata().Bytes(), gotStr.Metadata().Bytes())

	assert.Equal(t, want.Type(), gotBytes.Type())
	assert.Equal(t, want.Bytes(), gotBytes.Bytes())
	assert.Equal(t, want.Metadata().Bytes(), gotBytes.Metadata().Bytes())
}

func TestParseJSONParityWithUnmarshal(t *testing.T) {
	str63 := strings.Repeat("a", 63)
	str64 := strings.Repeat("b", 64)

	cases := []struct {
		name  string
		input string
	}{
		// Primitives and whitespace
		{"null", `null`},
		{"true", `true`},
		{"false", `false`},
		{"whitespace_wrapped", " \t\r\n { \n \"k\" \t : \r\n [ 1 , true , null ] } \t\n "},
		{"empty_object", `{}`},
		{"empty_array", `[]`},
		{"empty_key_object", `{"":1}`},
		{"empty_key_repeated", `[{"":1},{"":2}]`},
		{"nested_containers", `{"a":[1,{"b":[true,false,null,{}]},[]],"c":{"d":"e"}}`},

		// Integer boundaries
		{"zero", `0`},
		{"neg_zero", `-0`},
		{"int8_min", `-128`},
		{"int8_max", `127`},
		{"int16_min", `-32768`},
		{"int16_max", `32767`},
		{"int32_min", `-2147483648`},
		{"int32_max", `2147483647`},
		{"int64_18_digits_pos", `999999999999999999`},
		{"int64_18_digits_neg", `-999999999999999999`},
		{"int64_max", `9223372036854775807`},
		{"int64_min", `-9223372036854775808`},
		{"int64_max_plus_1", `9223372036854775808`},
		{"int64_min_minus_1", `-9223372036854775809`},

		// Decimals and floats
		{"zero_point_zero", `0.0`},
		{"neg_zero_point_zero", `-0.0`},
		{"zero_point_three_zeros", `0.000`},
		{"zero_point_18_zeros", `0.000000000000000000`},
		{"zero_point_19_zeros", `0.0000000000000000000`},
		{"one_point_17_zeros", `1.00000000000000000`},
		{"one_point_18_zeros", `1.000000000000000000`},
		{"decimal_18_frac_digits", `0.123456789012345678`},
		{"decimal_19_frac_digits", `0.1234567890123456789`},
		{"decimal_18_sig_digits", `12345678901234567.8`},
		{"decimal_neg_18_sig_digits", `-99999999999999999.9`},
		{"decimal_19_sig_digits", `123456789012345678.9`},
		{"decimal_simple", `123.456789`},
		{"sci_zero", `0e0`},
		{"sci_neg_zero", `-0e0`},
		{"sci_one_e0", `1e0`},
		{"sci_upper_neg_exp", `1E-2`},
		{"sci_underflow", `1e-500`},
		{"decimal_sci_neg_exp", `12345e-2`},
		{"decimal_sci_small", `1e-5`},
		{"float_sci_pos_exp", `1e+20`},
		{"decimal_38_digits_max", `99999999999999999999999999999999999999`},
		{"decimal_38_digits_neg", `-99999999999999999999999999999999999999`},
		{"decimal_scale_38_min", `0.00000000000000000000000000000000000001`},
		{"decimal_scale_38_max", `0.99999999999999999999999999999999999999`},
		{"float_10_pow_38", `100000000000000000000000000000000000000`},
		{"float_one_with_38_frac_zeros", `1.00000000000000000000000000000000000000`},
		{"float_overflow", `1e1000`},

		// Strings: lengths, escapes, surrogates, UTF-8
		{"string_empty", `""`},
		{"string_del_char", "\"\x7f\""},
		{"string_63_bytes", `"` + str63 + `"`},
		{"string_64_bytes", `"` + str64 + `"`},
		{"string_all_escapes", `"\"\\\/\b\f\n\r\t"`},
		{"string_unicode_nul_and_ls", `"\u0000\u2028\u002f\u002F"`},
		{"string_surrogate_pair", `"\uD83D\uDE00"`},
		{"string_surrogate_pair_lowercase", `"\ud83d\ude00"`},
		{"string_surrogate_pair_min", `"\uD800\uDC00"`},
		{"string_surrogate_pair_max", `"\uDBFF\uDFFF"`},
		{"string_reversed_surrogates", `"\uDC00\uD800"`},
		{"string_lone_high_surrogate", `"\uD800"`},
		{"string_lone_low_surrogate", `"\uDC00"`},
		{"string_high_surrogate_then_ascii", `"\uD800x"`},
		{"string_high_surrogate_then_non_low", `"\uD800\u0041"`},
		{"string_high_surrogate_then_pair", `"\uD800\uD83D\uDE00"`},
		{"string_valid_multibyte_utf8", `"hello 🐢 café 日本語"`},
		{"string_valid_fffd_utf8", "\"valid \uFFFD replacement\""},
		{"string_invalid_utf8_bytes", "\"a\xffb\xfe\x80c\""},
		{"string_invalid_utf8_after_escape", `"prefix\n` + "\xff" + `suffix"`},
		{"key_with_escapes_and_utf8", `{"\u0061\n\"":"v1","🐢":"v2","k` + "\xff" + `":"v3"}`},

		// Repeated keys across objects
		{"array_of_objects_repeated_keys", `[{"a":1,"b":"x"},{"b":"y","a":2},{"a":3,"c":true}]`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertParseJSONParity(t, tc.input, false)
		})
	}
}

func TestParseJSONDuplicateKeysParity(t *testing.T) {
	inputs := []struct {
		name  string
		input string
	}{
		{"literal_duplicate", `{"a":1,"b":2,"a":3}`},
		{"empty_key_duplicate", `{"":1,"":2}`},
		{"escaped_duplicate", `{"a":1,"\u0061":2}`},
		{"escaped_first_then_literal", `{"\u0061":1,"a":2}`},
		{"nested_duplicate", `{"outer":{"k":1,"k":2},"other":3}`},
	}

	for _, allowDup := range []bool{false, true} {
		for _, tc := range inputs {
			name := tc.name
			if allowDup {
				name += "/allow"
			} else {
				name += "/disallow"
			}
			t.Run(name, func(t *testing.T) {
				assertParseJSONParity(t, tc.input, allowDup)
			})
		}
	}
}

func TestParseJSONMalformedInputs(t *testing.T) {
	malformed := []struct {
		name  string
		input string
	}{
		// Empty / whitespace
		{"empty", ``},
		{"whitespace_only", "   \t\r\n  "},
		{"non_json_ws_ff", "\f"},
		{"non_json_ws_vt", "\v"},
		{"non_json_ws_ff_num", "\f1"},
		{"non_json_ws_vt_num", "\v1"},

		// Bad literals and trailing tokens
		{"literal_tru", `tru`},
		{"literal_truefalse", `truefalse`},
		{"literal_fals", `fals`},
		{"literal_nul", `nul`},
		{"literal_nullx", `nullx`},
		{"trailing_number", `123 456`},
		{"trailing_container", `{} []`},

		// Bad numbers
		{"num_minus_only", `-`},
		{"num_leading_zero", `01`},
		{"num_double_zero", `00`},
		{"num_neg_leading_zero", `-01`},
		{"num_neg_double_zero", `-00`},
		{"num_trailing_dot", `1.`},
		{"num_leading_dot", `.5`},
		{"num_neg_leading_dot", `-.5`},
		{"num_double_dot", `1.2.3`},
		{"num_double_exp", `1e2e3`},
		{"num_leading_plus", `+1`},
		{"num_missing_exp", `1e`},
		{"num_missing_exp_plus", `1e+`},
		{"num_missing_exp_minus", `1e-`},
		{"num_trailing_alpha", `123abc`},
		{"num_overflow", `1e1000`},

		// Bad strings
		{"str_unterminated", `"abc`},
		{"str_unterminated_escape", `"abc\`},
		{"str_raw_newline", "\"a\nb\""},
		{"str_raw_nul", "\"a\x00b\""},
		{"str_raw_control_1f", "\"a\x1fb\""},
		{"str_raw_control_after_escape", "\"\\n\x01\""},
		{"str_bad_escape", `"\x"`},
		{"str_short_unicode", `"\u12"`},
		{"str_bad_hex", `"\u123g"`},
		{"str_short_second_surrogate", `"\uD800\u12"`},
		{"str_bad_second_surrogate_hex", `"\uD800\u123g"`},

		// Bad containers
		{"obj_unclosed", `{`},
		{"obj_extra_close", `}`},
		{"obj_leading_comma", `{,"a":1}`},
		{"arr_unclosed", `[`},
		{"arr_extra_close", `]`},
		{"arr_leading_comma", `[,1]`},
		{"arr_double_comma", `[1,,2]`},
		{"arr_trailing_comma", `[1,]`},
		{"obj_trailing_comma", `{"a":1,}`},
		{"obj_missing_colon", `{"a" 1}`},
		{"obj_non_string_key", `{1:2}`},
		{"arr_missing_comma", `[1 2]`},
		{"obj_missing_comma", `{"a":1 "b":2}`},
		{"obj_eof_after_colon", `{"a":`},
		{"arr_eof_after_comma", `[1,`},
	}

	for _, tc := range malformed {
		t.Run(tc.name, func(t *testing.T) {
			_, errStr := variant.ParseJSON(tc.input, false)
			assert.ErrorContains(t, errStr, "failed to parse JSON")

			_, errBytes := variant.ParseJSONBytes([]byte(tc.input), false)
			assert.ErrorContains(t, errBytes, "failed to parse JSON")
		})
	}
}

func TestParseJSONBytesNoAliasing(t *testing.T) {
	t.Run("value_and_metadata", func(t *testing.T) {
		input := `[{"plain_key":"plain_val","esc\nkey":"esc\tval","":"empty"},{"plain_key":"second","esc\nkey":"third","extra":42}]`
		buf := []byte(input)

		val, err := variant.ParseJSONBytes(buf, false)
		require.NoError(t, err)

		wantBytes := bytes.Clone(val.Bytes())
		wantMetaBytes := bytes.Clone(val.Metadata().Bytes())
		wantStr := val.String()
		dictSize := val.Metadata().DictionarySize()
		wantKeys := make([]string, dictSize)
		for i := range dictSize {
			k, err := val.Metadata().KeyAt(uint32(i))
			require.NoError(t, err)
			wantKeys[i] = k
		}

		for i := range buf {
			buf[i] = 'X'
		}

		assert.Equal(t, wantBytes, val.Bytes())
		assert.Equal(t, wantMetaBytes, val.Metadata().Bytes())
		assert.Equal(t, wantStr, val.String())
		for i, k := range wantKeys {
			got, err := val.Metadata().KeyAt(uint32(i))
			require.NoError(t, err)
			assert.Equal(t, k, got)

			ids := val.Metadata().IdFor(k)
			require.Len(t, ids, 1)
			assert.Equal(t, uint32(i), ids[0])
		}
	})

	t.Run("parse_float_error", func(t *testing.T) {
		buf := []byte("1e1000")
		_, err := variant.ParseJSONBytes(buf, false)
		require.Error(t, err)

		for i := range buf {
			buf[i] = 'X'
		}

		var numErr *strconv.NumError
		require.ErrorAs(t, err, &numErr)
		assert.Equal(t, "1e1000", numErr.Num)
		assert.ErrorContains(t, err, "1e1000")
	})
}

func TestParseJSONNestingDepthLimit(t *testing.T) {
	const limit = 10000

	exactArray := strings.Repeat("[", limit) + strings.Repeat("]", limit)
	_, err := variant.ParseJSON(exactArray, false)
	require.NoError(t, err)

	overArray := strings.Repeat("[", limit+1) + strings.Repeat("]", limit+1)
	_, err = variant.ParseJSON(overArray, false)
	assert.ErrorContains(t, err, "failed to parse JSON")
	_, err = variant.ParseJSONBytes([]byte(overArray), false)
	assert.ErrorContains(t, err, "failed to parse JSON")

	overObj := strings.Repeat(`{"a":`, limit+1) + "1" + strings.Repeat("}", limit+1)
	_, err = variant.ParseJSON(overObj, false)
	assert.ErrorContains(t, err, "failed to parse JSON")

	// Sibling containers beyond the nesting limit must succeed (verifies depth decrement).
	siblingEmptyObjs := "[" + strings.TrimSuffix(strings.Repeat("{},", limit+5), ",") + "]"
	_, err = variant.ParseJSON(siblingEmptyObjs, false)
	require.NoError(t, err)

	siblingNonEmptyObjs := "[" + strings.TrimSuffix(strings.Repeat(`{"a":1},`, limit+5), ",") + "]"
	_, err = variant.ParseJSON(siblingNonEmptyObjs, false)
	require.NoError(t, err)

	siblingEmptyArrs := "[" + strings.TrimSuffix(strings.Repeat("[],", limit+5), ",") + "]"
	_, err = variant.ParseJSON(siblingEmptyArrs, false)
	require.NoError(t, err)

	siblingNonEmptyArrs := "[" + strings.TrimSuffix(strings.Repeat("[1],", limit+5), ",") + "]"
	_, err = variant.ParseJSON(siblingNonEmptyArrs, false)
	require.NoError(t, err)
}

var benchJSONCases = []struct {
	name string
	data string
}{
	{
		name: "small_flat",
		data: `{"id":12345,"name":"alice","active":true,"score":98.5,"role":null}`,
	},
	{
		name: "nested_object",
		data: `{
			"created_at": "2026-06-15T10:15:30.123456Z",
			"order_id": "ord_01J9XK2M8P4Q7R5S6T8V9W0Y1Z",
			"priority": 3,
			"status": "shipped.carrier.transit",
			"customer": {"id": "usr_48291", "email": "alice@example.com", "country": "US", "verified": true},
			"account": {"id": "acc_991", "name": "northwind-retail", "tier": "standard"},
			"items": [
				{"kind": "book", "id": "sku_01", "name": "handbook-0", "warehouse": "us-east-1", "in_stock": true},
				{"kind": "book", "id": "sku_02", "name": "handbook-1", "warehouse": "us-east-1", "in_stock": true},
				{"kind": "cable", "id": "sku_03", "name": "adapter-0", "warehouse": "us-west-2", "in_stock": false},
				{"kind": "drive", "id": "sku_99", "name": "ssd-2tb-v2", "warehouse": "us-east-1", "in_stock": true}
			],
			"tags": ["express", "gift", "fragile", "insured"]
		}`,
	},
	{
		name: "numeric_array",
		data: `[0,1,-1,42,-128,127,32767,-32768,2147483647,9223372036854775807,123.456,-0.000125,99999.99,1e+20,12345e-2,3.141592653589793]`,
	},
	{
		name: "escaped_strings",
		data: `{"msg":"line1\nline2\t\"quoted\"\\path\/end","emoji":"hi \uD83D\uDE00 there","ctrl":"\u0000\b\f\r","key\n1":"val\t1","key\"2":"val\\2"}`,
	},
}

func BenchmarkParseJSON(b *testing.B) {
	for _, tc := range benchJSONCases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.data)))
			for range b.N {
				v, err := variant.ParseJSON(tc.data, false)
				if err != nil {
					b.Fatal(err)
				}
				_ = v
			}
		})
	}
}

func BenchmarkParseJSONBytes(b *testing.B) {
	for _, tc := range benchJSONCases {
		raw := []byte(tc.data)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			for range b.N {
				v, err := variant.ParseJSONBytes(raw, false)
				if err != nil {
					b.Fatal(err)
				}
				_ = v
			}
		})
	}
}

func BenchmarkParseJSONUnmarshalBaseline(b *testing.B) {
	for _, tc := range benchJSONCases {
		raw := []byte(tc.data)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(raw)))
			for range b.N {
				dec := json.NewDecoder(bytes.NewReader(raw))
				dec.UseNumber()
				v, err := variant.Unmarshal(dec, false)
				if err != nil {
					b.Fatal(err)
				}
				_ = v
			}
		})
	}
}
