// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newItemsTable(t *testing.T) *DynamoDBProvider {
	p := newTestDynamoDBProvider(t)
	t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
	resp := doRequest(t, p, "CreateTable", `{"TableName":"T","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}`)
	require.Equal(t, 200, resp.StatusCode)
	return p
}

func getItem(t *testing.T, p *DynamoDBProvider, pk string) string {
	return string(doRequest(t, p, "GetItem", fmt.Sprintf(`{"TableName":"T","Key":{"pk":{"S":%q}}}`, pk)).Body)
}

func TestConcurrentAddKeepsEveryIncrement(t *testing.T) {
	p := newItemsTable(t)
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			resp := doRequest(t, p, "UpdateItem", `{"TableName":"T","Key":{"pk":{"S":"n"}},"UpdateExpression":"ADD v :one","ExpressionAttributeValues":{":one":{"N":"1"}}}`)
			assert.Equal(t, 200, resp.StatusCode, string(resp.Body))
		})
	}
	wg.Wait()
	assert.JSONEq(t, `{"Item":{"pk":{"S":"n"},"v":{"N":"50"}}}`, getItem(t, p, "n"))
}

func TestConcurrentCreateIfAbsentHasOneWinner(t *testing.T) {
	p := newItemsTable(t)
	var wins atomic.Int32
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			if doRequest(t, p, "PutItem", `{"TableName":"T","Item":{"pk":{"S":"lock"}},"ConditionExpression":"attribute_not_exists(pk)"}`).StatusCode == 200 {
				wins.Add(1)
			}
		})
	}
	wg.Wait()
	assert.EqualValues(t, 1, wins.Load())
}

func TestFailedTransactionWritesNothing(t *testing.T) {
	cases := map[string]struct{ op, body, errType string }{
		"TransactWriteItems into a missing table": {"TransactWriteItems",
			`{"TransactItems":[{"Put":{"TableName":"T","Item":{"pk":{"S":"a"}}}},{"Put":{"TableName":"Missing","Item":{"pk":{"S":"a"}}}}]}`, "ResourceNotFoundException"},
		"TransactWriteItems with an item that has no key": {"TransactWriteItems",
			`{"TransactItems":[{"Put":{"TableName":"T","Item":{"pk":{"S":"a"}}}},{"Put":{"TableName":"T","Item":{"v":{"S":"x"}}}}]}`, "ValidationException"},
		"TransactWriteItems Update whose condition is false": {"TransactWriteItems",
			`{"TransactItems":[{"Put":{"TableName":"T","Item":{"pk":{"S":"a"}}}},{"Update":{"TableName":"T","Key":{"pk":{"S":"b"}},"UpdateExpression":"SET v = :x","ConditionExpression":"v = :x","ExpressionAttributeValues":{":x":{"N":"1"}}}}]}`, "TransactionCanceledException"},
		"ExecuteTransaction into a missing table": {"ExecuteTransaction",
			`{"TransactStatements":[{"Statement":"UPDATE T SET w='y' WHERE pk='a'"},{"Statement":"UPDATE Missing SET w='y' WHERE pk='a'"}]}`, "TransactionCanceledException"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			p := newItemsTable(t)
			resp := doRequest(t, p, c.op, c.body)
			assert.Equal(t, 400, resp.StatusCode)
			assert.Contains(t, string(resp.Body), c.errType)
			assert.JSONEq(t, `{}`, getItem(t, p, "a"))
			assert.JSONEq(t, `{}`, getItem(t, p, "b"))
		})
	}
}

// DynamoDB evaluates a condition on a missing item as if it had no attributes.
func TestConditionOnMissingItem(t *testing.T) {
	cases := map[string]struct{ op, body string }{
		"UpdateItem": {"UpdateItem", `{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET v = :x","ExpressionAttributeValues":{":x":{"N":"1"}},"ConditionExpression":"COND"}`},
		"DeleteItem": {"DeleteItem", `{"TableName":"T","Key":{"pk":{"S":"a"}},"ConditionExpression":"COND"}`},
		"TransactWriteItems Update": {"TransactWriteItems",
			`{"TransactItems":[{"Update":{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"SET v = :x","ExpressionAttributeValues":{":x":{"N":"1"}},"ConditionExpression":"COND"}}]}`},
		"TransactWriteItems Delete": {"TransactWriteItems",
			`{"TransactItems":[{"Delete":{"TableName":"T","Key":{"pk":{"S":"a"}},"ConditionExpression":"COND"}}]}`},
		"TransactWriteItems ConditionCheck": {"TransactWriteItems",
			`{"TransactItems":[{"ConditionCheck":{"TableName":"T","Key":{"pk":{"S":"a"}},"ConditionExpression":"COND"}}]}`},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			p := newItemsTable(t)
			exists := doRequest(t, p, c.op, strings.Replace(c.body, "COND", "attribute_exists(pk)", 1))
			assert.Equal(t, 400, exists.StatusCode, "attribute_exists on a missing item")
			assert.JSONEq(t, `{}`, getItem(t, p, "a"))
			absent := doRequest(t, p, c.op, strings.Replace(c.body, "COND", "attribute_not_exists(pk)", 1))
			assert.Equal(t, 200, absent.StatusCode, "attribute_not_exists on a missing item: %s", absent.Body)
		})
	}
}
