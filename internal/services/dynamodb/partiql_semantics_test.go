// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func partiQL(statement string) string { return fmt.Sprintf(`{"Statement":%q}`, statement) }

// newOrdersTable has the composite key c, o and holds three items.
func newOrdersTable(t *testing.T) *DynamoDBProvider {
	p := newExpressionTable(t)
	call(t, p, "CreateTable", `{"TableName":"Orders","KeySchema":[{"AttributeName":"c","KeyType":"HASH"},{"AttributeName":"o","KeyType":"RANGE"}],
		"AttributeDefinitions":[{"AttributeName":"c","AttributeType":"S"},{"AttributeName":"o","AttributeType":"N"}]}`)
	for _, s := range []string{
		`INSERT INTO "Orders" VALUE {'c': 'BRAND', 'o': 1, 'total': 5}`,
		`INSERT INTO "Orders" VALUE {'c': 'BRAND', 'o': 2, 'total': 7}`,
		`INSERT INTO "Orders" VALUE {'c': 'other', 'o': 1, 'total': 5}`,
	} {
		call(t, p, "ExecuteStatement", partiQL(s))
	}
	return p
}

func TestPartiQLWriteKeepsItemsItShouldNotTouch(t *testing.T) {
	for statement, want := range map[string]string{
		`INSERT INTO "T" VALUE {'pk': 'a', 'v': 2}`:            "DuplicateItemException",
		`DELETE FROM "T" WHERE pk = 'a' AND v = 9`:             "ConditionalCheckFailedException",
		`DELETE FROM "T" WHERE pk = 'a' AND v > 9`:             "ConditionalCheckFailedException",
		`UPDATE "T" SET v = 2 WHERE pk = 'a' AND v = 9`:        "ConditionalCheckFailedException",
		`UPDATE "T" SET v = 2 WHERE pk = 'missing'`:            "ConditionalCheckFailedException",
		`DELETE FROM "T" WHERE pk = 'a' OR v = 9`:              "ValidationException",
		`DELETE FROM "T" WHERE NOT pk = 'a'`:                   "ValidationException",
		`DELETE FROM "T" WHERE pk = 'a' AND v IS MISSING`:      "ConditionalCheckFailedException",
		`DELETE FROM "T" WHERE pk = 'a' AND v IS INT4`:         "ValidationException",
		`DELETE FROM "T" WHERE pk = ? AND v = ?`:               "ValidationException",
		`DELETE FROM "T" WHERE v = 1`:                          "ValidationException",
		`UPDATE "T" SET v = 2 WHERE v = 1`:                     "ValidationException",
		`DELETE FROM "T" WHERE pk = 'a' AND v = 1 RETURNING *`: "ValidationException",
		`DELETE FROM "Missing" WHERE pk = 'a'`:                 "ResourceNotFoundException",
	} {
		t.Run(statement, func(t *testing.T) {
			p := newExpressionTable(t)
			putA(t, p, `"v":{"N":"1"}`)
			typ, _ := refuse(t, p, "ExecuteStatement", partiQL(statement))
			assert.Equal(t, want, typ)

			batch := call(t, p, "BatchExecuteStatement", `{"Statements":[`+partiQL(statement)+`]}`)
			code := map[string]string{
				"DuplicateItemException":          "DuplicateItem",
				"ConditionalCheckFailedException": "ConditionalCheckFailed",
				"ValidationException":             "ValidationError",
				"ResourceNotFoundException":       "ResourceNotFound",
			}[want]
			assert.Equal(t, code, batch["Responses"].([]any)[0].(map[string]any)["Error"].(map[string]any)["Code"])

			resp := doRequest(t, p, "ExecuteTransaction", `{"TransactStatements":[{"Statement":"INSERT INTO T VALUE {'pk':'b'}"},`+partiQL(statement)+`]}`)
			cancelled := decode(t, resp.Body)
			assert.Equal(t, "TransactionCanceledException", cancelled["__type"])
			reasons := cancelled["CancellationReasons"].([]any)
			assert.Equal(t, "None", reasons[0].(map[string]any)["Code"])
			assert.Equal(t, code, reasons[1].(map[string]any)["Code"])

			items := call(t, p, "Scan", `{"TableName":"T"}`)["Items"]
			assert.JSONEq(t, `[{"pk":{"S":"a"},"v":{"N":"1"}}]`, toJSON(t, items))
		})
	}
}

func TestPartiQLWriteAppliesWhenTheConditionHolds(t *testing.T) {
	p := newExpressionTable(t)
	call(t, p, "ExecuteStatement", partiQL(`INSERT INTO "T" VALUE {'pk': 'a', 'v': 1, 'ok': true, 'm': {'l': ['x', null]}}`))
	call(t, p, "ExecuteStatement", partiQL(`UPDATE "T" SET v = 2 WHERE pk = 'a' AND v = 1`))
	assert.JSONEq(t, `{"v":{"N":"2"},"ok":{"BOOL":true},"m":{"M":{"l":{"L":[{"S":"x"},{"NULL":true}]}}}}`, itemA(t, p))

	resp := doRequest(t, p, "ExecuteStatement", `{"Statement":"DELETE FROM T WHERE pk = ? AND v = ?","Parameters":[{"S":"a"},{"N":"1"}],"ReturnValuesOnConditionCheckFailure":"ALL_OLD"}`)
	require.Equal(t, 400, resp.StatusCode)
	assert.Equal(t, map[string]any{"N": "2"}, decode(t, resp.Body)["Item"].(map[string]any)["v"])

	call(t, p, "ExecuteStatement", partiQL(`DELETE FROM "T" WHERE pk = 'a' AND v = 2`))
	assert.Empty(t, call(t, p, "Scan", `{"TableName":"T"}`)["Items"])
	call(t, p, "ExecuteStatement", partiQL(`DELETE FROM "T" WHERE pk = 'a' AND v = 2`)) // nothing to delete is a success
}

func TestPartiQLSelect(t *testing.T) {
	p := newOrdersTable(t)
	for where, want := range map[string]int{
		``:                                 3,
		` WHERE c = 'BRAND'`:               2,
		` WHERE c = 'BRAND' AND o = 2`:     1,
		` WHERE c = 'BRAND' AND o > 0`:     2,
		` WHERE c = 'BRAND' AND total = 7`: 1,
		` WHERE total = 5`:                 2,
		` WHERE total = 5 AND o = 1`:       2,
		` WHERE c = 'BRAND' OR o = 1`:      3,
		` WHERE begins_with(c, 'BR') AND o BETWEEN 2 AND 9`: 1,
		` WHERE NOT c = 'BRAND'`:                            1,
		` WHERE c = 'nobody'`:                               0,
	} {
		assert.Len(t, call(t, p, "ExecuteStatement", partiQL(`SELECT * FROM "Orders"`+where))["Items"], want, where)
	}
	for _, rest := range []string{` WHERE c = 'BRAND' ORDER BY o`, ` ORDER BY o`, ` WHERE c`} {
		typ, _ := refuse(t, p, "ExecuteStatement", partiQL(`SELECT * FROM "Orders"`+rest))
		assert.Equal(t, "ValidationException", typ, rest)
	}
}

// A batch or transaction returns one item for each statement, so it must not
// pick one of many.
func TestPartiQLSelectInABatchNeedsTheWholeKey(t *testing.T) {
	p := newOrdersTable(t)
	batch := func(statement string) map[string]any {
		return call(t, p, "BatchExecuteStatement", `{"Statements":[`+partiQL(statement)+`]}`)["Responses"].([]any)[0].(map[string]any)
	}
	assert.Equal(t, "ValidationError", batch(`SELECT * FROM "Orders" WHERE c = 'BRAND'`)["Error"].(map[string]any)["Code"])
	assert.Equal(t, map[string]any{"N": "7"}, batch(`SELECT * FROM "Orders" WHERE c = 'BRAND' AND o = 2`)["Item"].(map[string]any)["total"])
	typ, _ := refuse(t, p, "ExecuteTransaction", `{"TransactStatements":[`+partiQL(`SELECT * FROM "Orders" WHERE c = 'BRAND'`)+`]}`)
	assert.Equal(t, "TransactionCanceledException", typ)
}

func TestPartiQLIsOperator(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"v":{"N":"1"},"nothing":{"NULL":true},"m":{"M":{"flag":{"BOOL":true}}}`)
	for where, found := range map[string]bool{
		`v IS NUMERIC`:          true,
		`v IS STRING`:           false,
		`v IS NOT STRING`:       true,
		`v IS NOT MISSING`:      true,
		`v IS NOT NULL`:         true,
		`m.flag IS BOOL`:        true,
		`m IS STRUCT`:           true,
		`nothing IS NULL`:       true,
		`nothing IS MISSING`:    false,
		`gone IS MISSING`:       true,
		`gone IS NOT MISSING`:   false,
		`NOT m.gone IS MISSING`: false,
	} {
		items := call(t, p, "ExecuteStatement", partiQL(`SELECT * FROM "T" WHERE `+where))["Items"]
		assert.Equal(t, found, len(items.([]any)) == 1, where)
	}
}

func TestPartiQLIgnoresSurplusParameters(t *testing.T) {
	p := newExpressionTable(t)
	call(t, p, "ExecuteStatement", `{"Statement":"INSERT INTO T VALUE {'pk': ?}","Parameters":[{"S":"a"},{"S":"b"}]}`)
	assert.JSONEq(t, `[{"pk":{"S":"a"}}]`, toJSON(t, call(t, p, "Scan", `{"TableName":"T"}`)["Items"]))
}
