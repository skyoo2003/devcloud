// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newExpressionTable returns a provider with table "T", keyed by the string "pk".
func newExpressionTable(t *testing.T) *DynamoDBProvider {
	t.Helper()
	p := newTestDynamoDBProvider(t)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	call(t, p, "CreateTable", `{"TableName":"T","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}`)
	return p
}

// call sends a request that must succeed and returns its response.
func call(t *testing.T, p *DynamoDBProvider, op, body string) map[string]any {
	t.Helper()
	resp := doRequest(t, p, op, body)
	require.Equal(t, 200, resp.StatusCode, "%s %s: %s", op, body, resp.Body)
	return decode(t, resp.Body)
}

// refuse sends a request that must fail and returns its error type and message.
func refuse(t *testing.T, p *DynamoDBProvider, op, body string) (string, string) {
	t.Helper()
	resp := doRequest(t, p, op, body)
	require.Equal(t, 400, resp.StatusCode, "%s %s: %s", op, body, resp.Body)
	out := decode(t, resp.Body)
	return out["__type"].(string), out["message"].(string)
}

func decode(t *testing.T, body []byte) map[string]any {
	t.Helper()
	var out map[string]any
	require.NoError(t, json.Unmarshal(body, &out))
	return out
}

// putA stores item "a" with attrs, the inside of a JSON object.
func putA(t *testing.T, p *DynamoDBProvider, attrs string) {
	t.Helper()
	call(t, p, "PutItem", `{"TableName":"T","Item":{"pk":{"S":"a"},`+attrs+`}}`)
}

// itemA returns item "a" without its key, as JSON.
func itemA(t *testing.T, p *DynamoDBProvider) string {
	t.Helper()
	item := call(t, p, "GetItem", `{"TableName":"T","Key":{"pk":{"S":"a"}}}`)["Item"].(map[string]any)
	delete(item, "pk")
	return toJSON(t, item)
}

func toJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// updateA is the body of an UpdateItem on item "a". more holds further fields.
func updateA(expr string, more ...string) string {
	return fmt.Sprintf(`{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":%q%s}`, expr, strings.Join(append([]string{""}, more...), ","))
}

func values(v string) string { return `"ExpressionAttributeValues":{` + v + `}` }
func names(v string) string  { return `"ExpressionAttributeNames":{` + v + `}` }

func TestUpdateExpression(t *testing.T) {
	p := newExpressionTable(t)
	const doc = `"m":{"M":{"a":{"N":"1"},"b":{"L":[{"S":"x"},{"S":"y"},{"S":"z"}]}}}`
	for _, tc := range []struct{ name, start, expr, params, want string }{
		{"nested attribute", doc, "SET m.a = :v", values(`":v":{"N":"5"}`), `{"m":{"M":{"a":{"N":"5"},"b":{"L":[{"S":"x"},{"S":"y"},{"S":"z"}]}}}}`},
		{"a placeholder for each step", doc, "SET #m.#b[1] = :v REMOVE #m.a", names(`"#m":"m","#b":"b"`) + "," + values(`":v":{"N":"5"}`), `{"m":{"M":{"b":{"L":[{"S":"x"},{"N":"5"},{"S":"z"}]}}}}`},
		{"a dot in a real name", `"m.a":{"N":"1"},"m":{"M":{"a":{"N":"2"}}}`, "SET #d = #d + :v", names(`"#d":"m.a"`) + "," + values(`":v":{"N":"5"}`), `{"m":{"M":{"a":{"N":"2"}}},"m.a":{"N":"6"}}`},
		{"remove a real name with a dot", `"m.a":{"N":"1"},"m":{"M":{"a":{"N":"2"}}}`, "REMOVE #d", names(`"#d":"m.a"`), `{"m":{"M":{"a":{"N":"2"}}}}`},
		{"remove the last nested attribute", `"m":{"M":{"a":{"N":"1"}}}`, "REMOVE m.a", "", `{"m":{"M":{}}}`},
		{"remove several list elements", doc, "REMOVE m.b[0], m.b[2], m.b[9]", "", `{"m":{"M":{"a":{"N":"1"},"b":{"L":[{"S":"y"}]}}}}`},
		{"remove what is not there", `"c":{"N":"1"}`, "REMOVE d", "", `{"c":{"N":"1"}}`},
		{"indexes past the end append in order", `"l":{"L":[{"N":"0"}]}`, "SET l[9] = :b, l[5] = :a", values(`":a":{"N":"1"},":b":{"N":"2"}`), `{"l":{"L":[{"N":"0"},{"N":"1"},{"N":"2"}]}}`},
		{"every action reads the old item", `"a":{"N":"1"},"b":{"N":"2"},"c":{"N":"3"}`, "REMOVE a SET b = a, c = b", "", `{"b":{"N":"1"},"c":{"N":"2"}}`},
		{"a copy is independent", `"m":{"M":{"a":{"N":"1"}}}`, "SET c = m, m.a = :v", values(`":v":{"N":"2"}`), `{"c":{"M":{"a":{"N":"1"}}},"m":{"M":{"a":{"N":"2"}}}}`},
		{"if_not_exists on a missing attribute", `"x":{"N":"1"}`, "SET c = if_not_exists(c, :v)", values(`":v":{"N":"5"}`), `{"c":{"N":"5"},"x":{"N":"1"}}`},
		{"if_not_exists keeps a value", `"c":{"N":"1"}`, "SET c = if_not_exists(c, :v)", values(`":v":{"N":"5"}`), `{"c":{"N":"1"}}`},
		{"counter", `"x":{"N":"1"}`, "SET c = if_not_exists(c, :zero) + :one", values(`":zero":{"N":"0"},":one":{"N":"1"}`), `{"c":{"N":"1"},"x":{"N":"1"}}`},
		{"nested functions", `"x":{"N":"1"}`, "SET l = list_append(if_not_exists(l, :empty), :v)", values(`":empty":{"L":[]},":v":{"L":[{"S":"y"}]}`), `{"l":{"L":[{"S":"y"}]},"x":{"N":"1"}}`},
		{"list_append to the front", `"l":{"L":[{"S":"x"}]}`, "SET l = list_append(:v, l)", values(`":v":{"L":[{"S":"y"}]}`), `{"l":{"L":[{"S":"y"},{"S":"x"}]}}`},
		{"subtract from a value", `"n":{"N":"3"}`, "SET n = :v - n", values(`":v":{"N":"10"}`), `{"n":{"N":"7"}}`},
		{"keywords in any case", `"n":{"N":"3"},"o":{"N":"1"}`, "set n = :v remove o", values(`":v":{"N":"4"}`), `{"n":{"N":"4"}}`},

		{"add to a number", `"n":{"N":"3"}`, "ADD n :v", values(`":v":{"N":"-5"}`), `{"n":{"N":"-2"}}`},
		{"add to nothing", doc, "ADD m.c :v, n :v", values(`":v":{"N":"5"}`), `{"m":{"M":{"a":{"N":"1"},"b":{"L":[{"S":"x"},{"S":"y"},{"S":"z"}]},"c":{"N":"5"}}},"n":{"N":"5"}}`},
		{"add to sets", `"s":{"SS":["a"]},"n":{"NS":["1"]},"b":{"BS":["AQ=="]}`, "ADD s :s, n :n, b :b", values(`":s":{"SS":["a","b"]},":n":{"NS":["1.0","2"]},":b":{"BS":["AQ==","Ag=="]}`), `{"b":{"BS":["AQ==","Ag=="]},"n":{"NS":["1","2"]},"s":{"SS":["a","b"]}}`},
		{"delete from sets", `"s":{"SS":["a","b"]},"n":{"NS":["1","2"]},"b":{"BS":["AQ==","Ag=="]}`, "DELETE s :s, n :n, b :b", values(`":s":{"SS":["a","x"]},":n":{"NS":["1.0"]},":b":{"BS":["AQ=="]}`), `{"b":{"BS":["Ag=="]},"n":{"NS":["2"]},"s":{"SS":["b"]}}`},
		{"a set is never left empty", `"s":{"SS":["a"]},"n":{"N":"1"}`, "DELETE s :s, gone :s", values(`":s":{"SS":["a"]}`), `{"n":{"N":"1"}}`},

		{"38 digits", `"n":{"N":"12345678901234567890"}`, "SET n = n + :v", values(`":v":{"N":"1"}`), `{"n":{"N":"12345678901234567891"}}`},
		{"decimals are exact", `"n":{"N":"0.1"}`, "ADD n :v", values(`":v":{"N":"0.2"}`), `{"n":{"N":"0.3"}}`},
		{"exponents", `"n":{"N":"1E3"}`, "SET n = n - :v", values(`":v":{"N":"1e-2"}`), `{"n":{"N":"999.99"}}`},
		{"smallest number", `"n":{"N":"0"}`, "SET n = n + :v", values(`":v":{"N":"1E-130"}`), `{"n":{"N":"0.` + strings.Repeat("0", 129) + `1"}}`},
		{"largest number", `"n":{"N":"0"}`, "SET n = n - :v", values(`":v":{"N":"9.9999999999999999999999999999999999999E+125"}`), `{"n":{"N":"-` + strings.Repeat("9", 38) + strings.Repeat("0", 88) + `"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			putA(t, p, tc.start)
			more := []string{}
			if tc.params != "" {
				more = append(more, tc.params)
			}
			call(t, p, "UpdateItem", updateA(tc.expr, more...))
			assert.JSONEq(t, tc.want, itemA(t, p))
		})
	}
}

func TestUpdateExpressionErrors(t *testing.T) {
	p := newExpressionTable(t)
	const five, text = `":v":{"N":"5"}`, `":v":{"S":"x"}`
	for _, tc := range []struct{ expr, params, message string }{
		{"SET gone.a = :v", values(five), "The document path provided in the update expression is invalid for update"},
		{"SET n.a = :v", values(five), "The document path provided in the update expression is invalid for update"},
		{"SET m[0] = :v", values(five), "The document path provided in the update expression is invalid for update"},
		{"REMOVE gone.a", "", "The document path provided in the update expression is invalid for update"},
		{"SET z = gone", "", "The provided expression refers to an attribute that does not exist in the item"},
		{"SET z = gone + :v", values(five), "The provided expression refers to an attribute that does not exist in the item"},
		{"SET s = s + :v", values(five), "An operand in the update expression has an incorrect data type"},
		{"SET n = list_append(n, :v)", values(`":v":{"L":[]}`), "An operand in the update expression has an incorrect data type"},
		{"ADD s :v", values(five), "An operand in the update expression has an incorrect data type"},
		{"DELETE n :v", values(`":v":{"NS":["1"]}`), "An operand in the update expression has an incorrect data type"},
		{"SET n = n + :v", values(text), "Incorrect operand type for operator or function"},
		{"SET z = list_append(:v, :v)", values(text), "Incorrect operand type for operator or function"},
		{"ADD n :v", values(text), "Incorrect operand type for operator or function"},
		{"DELETE n :v", values(five), "Incorrect operand type for operator or function"},
		{"SET m = :v, m.a = :v", values(five), "Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [m], path two: [m, a]"},
		{"SET m.a = :v REMOVE m.a", values(five), "Two document paths overlap with each other"},
		{"SET m.a = :v, m[0] = :v", values(five), "Two document paths conflict with each other"},
		{"SET #a = :v", values(five), "An expression attribute name used in the document path is not defined; attribute name: #a"},
		{"SET z = :w", values(five), "An expression attribute value used in expression is not defined; attribute value: :w"},
		{"SET z = :v", values(five + `,":w":{"N":"1"}`), "Value provided in ExpressionAttributeValues unused in expressions: keys: {:w}"},
		{"REMOVE z", names(`"#a":"a"`), "Value provided in ExpressionAttributeNames unused in expressions: keys: {#a}"},
		{"SET z = :v SET y = :v", values(five), `The "SET" section can only be used once in an update expression`},
		{"SET z = nope(:v)", values(five), "Invalid function name; function: nope"},
		{"SET z = size(s)", "", "The function is not allowed in this expression; function: size"},
		{"SET z = :v,", values(five), "Syntax error"},
		{"SET l[-1] = :v", values(five), "Syntax error"},
		{"SET z = :v + :v + :v", values(five), "Syntax error"},
		{"SET pk = :v", values(text), "Cannot update attribute pk. This attribute is part of the key"},
		{"ADD n :v", values(`":v":{"N":"1E126"}`), "Number overflow"},
		{"ADD n :v", values(`":v":{"N":"1E-131"}`), "Number underflow"},
		{"ADD n :v", values(`":v":{"N":"1234567890123456789012345678901234567890"}`), "more than 38 significant digits"},
		{"ADD n :v", values(`":v":{"N":"1E-100"}`), "more than 38 significant digits"},
		{"ADD n :v", values(`":v":{"N":"five"}`), "cannot be converted to a numeric value"},
		{"DELETE z :v", values(`":v":{"SS":[]}`), "may not be empty"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			putA(t, p, `"m":{"M":{"a":{"N":"1"}}},"n":{"N":"1"},"s":{"S":"x"},"l":{"L":[{"N":"1"}]}`)
			before := itemA(t, p)
			more := []string{}
			if tc.params != "" {
				more = append(more, tc.params)
			}
			typ, message := refuse(t, p, "UpdateItem", updateA(tc.expr, more...))
			assert.Equal(t, "ValidationException", typ)
			assert.Contains(t, message, tc.message)
			assert.JSONEq(t, before, itemA(t, p))
		})
	}
}

// A missing item has no attributes to remove or read, not even its key.
func TestUpdateOfMissingItem(t *testing.T) {
	p := newExpressionTable(t)
	call(t, p, "UpdateItem", updateA("REMOVE m.a SET v = if_not_exists(pk, :v)", values(`":v":{"N":"5"}`)))
	assert.JSONEq(t, `{"v":{"N":"5"}}`, itemA(t, p))
}

func TestFilterExpression(t *testing.T) {
	const item = `"m":{"M":{"a":{"N":"1"},"l":{"L":[{"S":"x"},{"N":"2"}]}}},"s":{"S":"hello"},"n":{"N":"12345678901234567890"},
		"b":{"B":"AQID"},"t":{"BOOL":true},"z":{"NULL":true},"ss":{"SS":["a","b"]},"ns":{"NS":["1","2"]},"d.t":{"S":"x"}`
	p := newExpressionTable(t)
	putA(t, p, item)
	for _, tc := range []struct {
		expr, params string
		want         float64
	}{
		{"attribute_type(pk, :v)", values(`":v":{"S":"S"}`), 1},
		{"attribute_type(m.l, :v)", values(`":v":{"S":"L"}`), 1},
		{"attribute_type(z, :v)", values(`":v":{"S":"NULL"}`), 1},
		{"attribute_type(s, :v)", values(`":v":{"S":"N"}`), 0},
		{"attribute_exists(m.a) AND attribute_exists(m.l[1]) AND attribute_exists(z)", "", 1},
		{"attribute_exists(m.b) OR attribute_exists(m.l[2]) OR attribute_exists(m[0]) OR attribute_exists(d.t)", "", 0},
		{"attribute_not_exists(m.b)", "", 1},
		{"attribute_exists(#d)", names(`"#d":"d.t"`), 1},
		{"contains(m.l, :v)", values(`":v":{"N":"2.0"}`), 1},
		{"contains(m.l, :v)", values(`":v":{"S":"2"}`), 0},
		{"contains(ss, :v)", values(`":v":{"S":"b"}`), 1},
		{"contains(ns, :v)", values(`":v":{"N":"2.0"}`), 1},
		{"contains(s, :v)", values(`":v":{"S":"ell"}`), 1},
		{"contains(:v, s)", values(`":v":{"L":[{"S":"hello"}]}`), 1},
		{"begins_with(s, :v)", values(`":v":{"S":"he"}`), 1},
		{"begins_with(b, :v)", values(`":v":{"B":"AQI="}`), 1},
		{"begins_with(m.a, :v)", values(`":v":{"S":"1"}`), 0},
		{"size(s) = :v AND size(b) < :v AND size(m.l) IN (:two) AND size(ss) = :two", values(`":v":{"N":"5"},":two":{"N":"2"}`), 1},
		{"size(n) >= :v", values(`":v":{"N":"0"}`), 0},
		{"n = :v", values(`":v":{"N":"12345678901234567891"}`), 0},
		{"n < :v AND n > :w", values(`":v":{"N":"12345678901234567891"},":w":{"N":"12345678901234567889"}`), 1},
		{"m.a BETWEEN :v AND :w", values(`":v":{"N":"1"},":w":{"N":"2"}`), 1},
		{"s IN (:v, pk)", values(`":v":{"S":"x"}`), 0},
		{"t = :v AND NOT t <> :v", values(`":v":{"BOOL":true}`), 1},
		{"m.l = :v", values(`":v":{"L":[{"S":"x"},{"N":"2"}]}`), 1},
		{"ss = :v", values(`":v":{"SS":["b","a"]}`), 1},
		{"s < :v OR s > :v", values(`":v":{"N":"1"}`), 0},
		{"gone <> :v AND NOT gone = :v", values(`":v":{"N":"1"}`), 1},
		{"attribute_exists(s) OR attribute_exists(gone) AND attribute_exists(gone)", "", 1},
		{"(attribute_exists(s) OR attribute_exists(gone)) and attribute_exists(gone)", "", 0},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			body := fmt.Sprintf(`{"TableName":"T","FilterExpression":%q`, tc.expr)
			if tc.params != "" {
				body += "," + tc.params
			}
			assert.Equal(t, tc.want, call(t, p, "Scan", body+"}")["Count"])
		})
	}
}

func TestConditionExpressionErrors(t *testing.T) {
	p := newExpressionTable(t)
	for _, tc := range []struct{ expr, params, message string }{
		{"attribute_type(s, :v)", values(`":v":{"S":"String"}`), "Invalid attribute type name found; type: String"},
		{"Attribute_Exists(s)", "", "Invalid function name; function: Attribute_Exists"},
		{"contains(s, s)", "", "The first operand must be distinct from the remaining operands"},
		{"begins_with(s, :v)", values(`":v":{"N":"1"}`), "Incorrect operand type for operator or function"},
		{"s < :v", values(`":v":{"BOOL":true}`), "Incorrect operand type for operator or function"},
		{"s BETWEEN :v AND :w", values(`":v":{"N":"2"},":w":{"N":"1"}`), "The BETWEEN operator requires upper bound"},
		{"s = :v s", values(`":v":{"N":"2"}`), "Syntax error"},
		{"(s = :v", values(`":v":{"N":"2"}`), "Syntax error"},
		{"s = 'x'", "", "Syntax error"},
		{"s", "", "Syntax error"},
		{"s = :gone", "", "An expression attribute value used in expression is not defined; attribute value: :gone"},
		{"#gone = s", "", "An expression attribute name used in the document path is not defined; attribute name: #gone"},
		{"attribute_exists(pk) OR s = :v", values(`":v":{"S":"x"},":w":{"S":"x"}`), "unused in expressions: keys: {:w}"},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			body := fmt.Sprintf(`{"TableName":"T","Item":{"pk":{"S":"a"}},"ConditionExpression":%q`, tc.expr)
			if tc.params != "" {
				body += "," + tc.params
			}
			typ, message := refuse(t, p, "PutItem", body+"}")
			assert.Equal(t, "ValidationException", typ)
			assert.Contains(t, message, tc.message)
			assert.Equal(t, 0.0, call(t, p, "Scan", `{"TableName":"T"}`)["Count"])
		})
	}
}

func TestProjectionExpression(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"m":{"M":{"a":{"N":"1"},"b":{"N":"2"}}},"l":{"L":[{"S":"x"},{"M":{"k":{"S":"y"},"j":{"S":"n"}}},{"S":"z"}]},"m.a":{"S":"dot"}`)
	const select3 = `"ProjectionExpression":"l[2], m.#a, l[1].k, m.gone, gone","ExpressionAttributeNames":{"#a":"a"}`
	const want = `{"l":{"L":[{"M":{"k":{"S":"y"}}},{"S":"z"}]},"m":{"M":{"a":{"N":"1"}}}}`

	assert.JSONEq(t, want, toJSON(t, call(t, p, "GetItem", `{"TableName":"T","Key":{"pk":{"S":"a"}},`+select3+`}`)["Item"]))
	assert.JSONEq(t, `[`+want+`]`, toJSON(t, call(t, p, "Scan", `{"TableName":"T",`+select3+`}`)["Items"]))
	assert.JSONEq(t, `[`+want+`]`, toJSON(t, call(t, p, "Query", `{"TableName":"T","KeyConditionExpression":"(pk = :k)","ExpressionAttributeValues":{":k":{"S":"a"}},`+select3+`}`)["Items"]))
	assert.JSONEq(t, `{"T":[`+want+`]}`, toJSON(t, call(t, p, "BatchGetItem", `{"RequestItems":{"T":{"Keys":[{"pk":{"S":"a"}}],`+select3+`}}}`)["Responses"]))
	assert.JSONEq(t, `[{"Item":`+want+`}]`, toJSON(t, call(t, p, "TransactGetItems", `{"TransactItems":[{"Get":{"TableName":"T","Key":{"pk":{"S":"a"}},`+select3+`}}]}`)["Responses"]))
	assert.JSONEq(t, `{"m.a":{"S":"dot"}}`, toJSON(t, call(t, p, "GetItem", `{"TableName":"T","Key":{"pk":{"S":"a"}},"ProjectionExpression":"#d","ExpressionAttributeNames":{"#d":"m.a"}}`)["Item"]))

	_, message := refuse(t, p, "GetItem", `{"TableName":"T","Key":{"pk":{"S":"a"}},"ProjectionExpression":"m, m.a"}`)
	assert.Contains(t, message, "Invalid ProjectionExpression: Two document paths overlap with each other")
	_, message = refuse(t, p, "GetItem", `{"TableName":"T","Key":{"pk":{"S":"gone"}},"ProjectionExpression":"#d"}`)
	assert.Contains(t, message, "attribute name: #d")
}

func TestKeyConditionWithDottedName(t *testing.T) {
	p := newTestDynamoDBProvider(t)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	call(t, p, "CreateTable", `{"TableName":"D","KeySchema":[{"AttributeName":"p.k","KeyType":"HASH"},{"AttributeName":"n","KeyType":"RANGE"}],
		"AttributeDefinitions":[{"AttributeName":"p.k","AttributeType":"S"},{"AttributeName":"n","AttributeType":"N"}]}`)
	for _, n := range []string{"12345678901234567891", "9", "12345678901234567890"} {
		call(t, p, "PutItem", `{"TableName":"D","Item":{"p.k":{"S":"a"},"n":{"N":"`+n+`"}}}`)
	}
	query := func(expr string) string {
		return `{"TableName":"D","KeyConditionExpression":"` + expr + `","ProjectionExpression":"n","ExpressionAttributeNames":{"#p":"p.k"},"ExpressionAttributeValues":{":k":{"S":"a"},":n":{"N":"9"}}}`
	}
	got := call(t, p, "Query", query("#p = :k AND n > :n"))
	assert.JSONEq(t, `[{"n":{"N":"12345678901234567890"}},{"n":{"N":"12345678901234567891"}}]`, toJSON(t, got["Items"]))
	_, message := refuse(t, p, "Query", query("#p.x = :k AND n > :n"))
	assert.Contains(t, message, "Invalid KeyConditionExpression")
}

func TestEmptyDocumentsKeepTheirType(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"m":{"M":{}},"l":{"L":[]},"b":{"B":""}`)
	assert.JSONEq(t, `{"m":{"M":{}},"l":{"L":[]},"b":{"B":""}}`, itemA(t, p))
}

func TestReturnValues(t *testing.T) {
	const old = `{"pk":{"S":"a"},"m":{"M":{"a":{"N":"1"},"b":{"N":"2"}}},"gone":{"S":"x"}}`
	const changed = `{"pk":{"S":"a"},"m":{"M":{"a":{"N":"5"},"b":{"N":"2"}}},"new":{"N":"5"}}`
	for value, want := range map[string]string{
		"":            `null`,
		"NONE":        `null`,
		"ALL_OLD":     old,
		"ALL_NEW":     changed,
		"UPDATED_OLD": `{"m":{"M":{"a":{"N":"1"}}},"gone":{"S":"x"}}`,
		"UPDATED_NEW": `{"m":{"M":{"a":{"N":"5"}}},"new":{"N":"5"}}`,
	} {
		t.Run("UpdateItem "+value, func(t *testing.T) {
			p := newExpressionTable(t)
			call(t, p, "PutItem", `{"TableName":"T","Item":`+old+`}`)
			got := call(t, p, "UpdateItem", updateA("SET m.a = :v, #n = :v REMOVE gone", names(`"#n":"new"`), values(`":v":{"N":"5"}`), `"ReturnValues":"`+value+`"`))
			assert.JSONEq(t, want, toJSON(t, got["Attributes"]))
		})
	}
	t.Run("nothing to return", func(t *testing.T) {
		p := newExpressionTable(t)
		for _, value := range []string{"ALL_OLD", "UPDATED_OLD"} {
			got := call(t, p, "UpdateItem", updateA("SET "+value+" = :v", values(`":v":{"N":"5"}`), `"ReturnValues":"`+value+`"`))
			assert.NotContains(t, got, "Attributes")
			call(t, p, "DeleteItem", `{"TableName":"T","Key":{"pk":{"S":"a"}}}`)
		}
	})
	t.Run("PutItem and DeleteItem", func(t *testing.T) {
		p := newExpressionTable(t)
		put := func(v, returnValues string) string {
			return `{"TableName":"T","Item":{"pk":{"S":"a"},"v":{"S":"` + v + `"}},"ReturnValues":"` + returnValues + `"}`
		}
		remove := `{"TableName":"T","Key":{"pk":{"S":"a"}},"ReturnValues":"ALL_OLD"}`
		assert.NotContains(t, call(t, p, "PutItem", put("1", "ALL_OLD")), "Attributes")
		assert.JSONEq(t, `{"pk":{"S":"a"},"v":{"S":"1"}}`, toJSON(t, call(t, p, "PutItem", put("2", "ALL_OLD"))["Attributes"]))
		assert.NotContains(t, call(t, p, "PutItem", put("3", "NONE")), "Attributes")
		typ, _ := refuse(t, p, "PutItem", put("4", "ALL_NEW"))
		assert.Equal(t, "ValidationException", typ)
		assert.JSONEq(t, `{"pk":{"S":"a"},"v":{"S":"3"}}`, toJSON(t, call(t, p, "DeleteItem", remove)["Attributes"]))
		assert.NotContains(t, call(t, p, "DeleteItem", remove), "Attributes")
	})
}

func TestReturnValuesOnConditionCheckFailure(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"v":{"N":"1"}`)
	const item, fails = `{"pk":{"S":"a"},"v":{"N":"1"}}`, `"ConditionExpression":"attribute_not_exists(pk)","ReturnValuesOnConditionCheckFailure":"ALL_OLD"`
	for op, body := range map[string]string{
		"PutItem":    `{"TableName":"T","Item":{"pk":{"S":"a"}},` + fails + `}`,
		"DeleteItem": `{"TableName":"T","Key":{"pk":{"S":"a"}},` + fails + `}`,
		"UpdateItem": updateA("REMOVE v", fails),
	} {
		got := decode(t, doRequest(t, p, op, body).Body)
		assert.Equal(t, "ConditionalCheckFailedException", got["__type"])
		assert.JSONEq(t, item, toJSON(t, got["Item"]), op)
	}
	got := decode(t, doRequest(t, p, "TransactWriteItems", `{"TransactItems":[
		{"Put":{"TableName":"T","Item":{"pk":{"S":"b"}}}},
		{"ConditionCheck":{"TableName":"T","Key":{"pk":{"S":"a"}},`+fails+`}}]}`).Body)
	assert.Equal(t, "TransactionCanceledException", got["__type"])
	assert.JSONEq(t, `[{"Code":"None"},{"Code":"ConditionalCheckFailed","Message":"The conditional request failed","Item":`+item+`}]`, toJSON(t, got["CancellationReasons"]))
	assert.Equal(t, 1.0, call(t, p, "Scan", `{"TableName":"T"}`)["Count"])
}

func TestTransactionsAndPartiQLShareUpdates(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"m":{"M":{"a":{"N":"12345678901234567890"}}},"l":{"L":[{"S":"x"}]},"m.a":{"S":"dot"}`)
	call(t, p, "TransactWriteItems", `{"TransactItems":[{"Update":{"TableName":"T","Key":{"pk":{"S":"a"}},
		"UpdateExpression":"SET m.a = m.a + :one, l = list_append(l, :l)","ConditionExpression":"attribute_exists(m.a) AND contains(l, :x)",
		"ExpressionAttributeValues":{":one":{"N":"1"},":l":{"L":[{"S":"y"}]},":x":{"S":"x"}}}}]}`)
	assert.JSONEq(t, `{"m":{"M":{"a":{"N":"12345678901234567891"}}},"l":{"L":[{"S":"x"},{"S":"y"}]},"m.a":{"S":"dot"}}`, itemA(t, p))

	statement := func(s, params string) string {
		return fmt.Sprintf(`{"Statement":%q,"Parameters":[%s]}`, s, params)
	}
	call(t, p, "ExecuteStatement", statement(`UPDATE "T" SET m.a = m.a + 1 SET l = list_append(l, ['it''s', 2, true]) SET n = ? REMOVE "m.a" WHERE pk = ?`, `{"M":{}},{"S":"a"}`))
	assert.JSONEq(t, `{"m":{"M":{"a":{"N":"12345678901234567892"}}},"l":{"L":[{"S":"x"},{"S":"y"},{"S":"it's"},{"N":"2"},{"BOOL":true}]},"n":{"M":{}}}`, itemA(t, p))

	before := itemA(t, p)
	for _, body := range []string{
		statement(`UPDATE "T" SET gone.a = 1 WHERE pk = 'a'`, ""),
		statement(`UPDATE "T" SET n = ? WHERE pk = 'a'`, ""),
		statement(`UPDATE "T" SET pk = 'b' WHERE pk = 'a'`, ""),
	} {
		typ, _ := refuse(t, p, "ExecuteStatement", body)
		assert.Equal(t, "ValidationException", typ)
	}
	assert.JSONEq(t, before, itemA(t, p))
}
