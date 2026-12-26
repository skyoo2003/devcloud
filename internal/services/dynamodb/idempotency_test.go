// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

const addOneOnce = `{"ClientRequestToken":"t1","TransactItems":[{"Update":{"TableName":"T","Key":{"pk":{"S":"a"}},"UpdateExpression":"ADD v :one","ExpressionAttributeValues":{":one":{"N":"1"}}}}]}`

func TestSameTokenAppliesOnce(t *testing.T) {
	dir := t.TempDir()
	open := func() *DynamoDBProvider {
		p := &DynamoDBProvider{}
		require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
		return p
	}
	p := open()
	call(t, p, "CreateTable", `{"TableName":"T","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}`)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { assert.Equal(t, 200, doRequest(t, p, "TransactWriteItems", addOneOnce).StatusCode) })
	}
	wg.Wait()
	assert.JSONEq(t, `{"v":{"N":"1"}}`, itemA(t, p))

	// The token outlives a restart.
	require.NoError(t, p.Shutdown(t.Context()))
	p = open()
	defer func() { _ = p.Shutdown(t.Context()) }()
	call(t, p, "TransactWriteItems", addOneOnce)
	assert.JSONEq(t, `{"v":{"N":"1"}}`, itemA(t, p))

	typ, _ := refuse(t, p, "TransactWriteItems", `{"ClientRequestToken":"t1","TransactItems":[{"Delete":{"TableName":"T","Key":{"pk":{"S":"a"}}}}]}`)
	assert.Equal(t, "IdempotentParameterMismatchException", typ)
	assert.JSONEq(t, `{"v":{"N":"1"}}`, itemA(t, p))

	// It is a new request 10 minutes later.
	_, err := p.store.db.DB().Exec(`UPDATE ddb_request_tokens SET created_at = created_at - ?`, tokenLifetime.Milliseconds())
	require.NoError(t, err)
	call(t, p, "TransactWriteItems", addOneOnce)
	assert.JSONEq(t, `{"v":{"N":"2"}}`, itemA(t, p))
}

func TestCancelledTransactionDoesNotUseUpItsToken(t *testing.T) {
	p := newExpressionTable(t)
	body := `{"ClientRequestToken":"t1","TransactItems":[{"Put":{"TableName":"T","Item":{"pk":{"S":"b"}}}},{"ConditionCheck":{"TableName":"T","Key":{"pk":{"S":"a"}},"ConditionExpression":"attribute_exists(pk)"}}]}`
	refuse(t, p, "TransactWriteItems", body)
	putA(t, p, `"v":{"N":"1"}`)
	call(t, p, "TransactWriteItems", body)
	assert.Len(t, call(t, p, "Scan", `{"TableName":"T"}`)["Items"], 2)
}

func TestExecuteTransactionToken(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"v":{"N":"1"}`)
	add := `{"ClientRequestToken":"t1","TransactStatements":[{"Statement":"UPDATE T SET v = v + 1 WHERE pk = 'a'"}]}`
	first := call(t, p, "ExecuteTransaction", add)
	assert.Equal(t, first, call(t, p, "ExecuteTransaction", add))
	assert.JSONEq(t, `{"v":{"N":"2"}}`, itemA(t, p))

	// A repeated read is a new read.
	read := `{"ClientRequestToken":"t2","TransactStatements":[{"Statement":"SELECT * FROM T WHERE pk = 'a'"}]}`
	call(t, p, "ExecuteTransaction", read)
	putA(t, p, `"v":{"N":"9"}`)
	assert.Contains(t, toJSON(t, call(t, p, "ExecuteTransaction", read)), `"9"`)
}
