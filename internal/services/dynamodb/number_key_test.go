// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
)

func TestNumberKeyHasOneSpelling(t *testing.T) {
	p := newTestDynamoDBProvider(t)
	defer func() { _ = p.Shutdown(t.Context()) }()
	call(t, p, "CreateTable", `{"TableName":"N","KeySchema":[{"AttributeName":"h","KeyType":"HASH"},{"AttributeName":"r","KeyType":"RANGE"}],
		"AttributeDefinitions":[{"AttributeName":"h","AttributeType":"N"},{"AttributeName":"r","AttributeType":"N"}],
		"LocalSecondaryIndexes":[{"IndexName":"i","KeySchema":[{"AttributeName":"r","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}`)
	call(t, p, "PutItem", `{"TableName":"N","Item":{"h":{"N":"1.0"},"r":{"N":"1e2"},"v":{"S":"old"}}}`)
	call(t, p, "PutItem", `{"TableName":"N","Item":{"h":{"N":"1"},"r":{"N":"100"},"v":{"S":"new"}}}`)
	typ, _ := refuse(t, p, "PutItem", `{"TableName":"N","Item":{"h":{"N":"01"},"r":{"N":"100.0"}},"ConditionExpression":"attribute_not_exists(h)"}`)
	assert.Equal(t, "ConditionalCheckFailedException", typ)
	assert.Contains(t, toJSON(t, call(t, p, "GetItem", `{"TableName":"N","Key":{"h":{"N":"+1.00"},"r":{"N":"1E+2"}}}`)), "new")
	assert.Equal(t, 1.0, call(t, p, "Query", `{"TableName":"N","KeyConditionExpression":"h = :h AND r = :r","ExpressionAttributeValues":{":h":{"N":"1.0"},":r":{"N":"100.0"}}}`)["Count"])
	assert.Equal(t, 1.0, call(t, p, "Query", `{"TableName":"N","IndexName":"i","KeyConditionExpression":"r = :r","ExpressionAttributeValues":{":r":{"N":"100.0"}}}`)["Count"])
	call(t, p, "DeleteItem", `{"TableName":"N","Key":{"h":{"N":"1.0"},"r":{"N":"1e2"}}}`)
	assert.Equal(t, 0.0, call(t, p, "Scan", `{"TableName":"N"}`)["Count"])
}

// v1.8.0 stored number keys as they were spelled.
func TestUpgradeKeepsEverySpellingOfANumberKey(t *testing.T) {
	dir := t.TempDir()
	db, err := sqlite.Open(filepath.Join(dir, "dynamodb.db"), migrations[:4])
	require.NoError(t, err)
	exec := func(query string, args ...any) {
		_, err := db.DB().Exec(query, args...)
		require.NoError(t, err)
	}
	exec(`INSERT INTO ddb_tables VALUES ('N', '{"Name":"N","PartitionKey":{"Name":"pk","Type":"N"},"GlobalSecondaryIndexes":[{"IndexName":"i","KeySchema":[{"Name":"g","Type":"N","KeyType":"HASH"}]}]}'),
		('S', '{"Name":"S","PartitionKey":{"Name":"pk","Type":"S"}}')`)
	exec(`INSERT INTO ddb_items VALUES ('S', '1.0', '', '{"pk":{"S":"1.0"}}')`)
	for _, n := range []string{"1", "1.0", "1.00", "7.0", "8.0", "8.00", "x"} { // 1 has its canonical spelling, 7 and 8 do not
		data := fmt.Sprintf(`{"pk":{"N":%q},"g":{"N":"5.0"},"v":{"S":%q}}`, n, n)
		exec(`INSERT INTO ddb_items VALUES ('N', ?, '', ?)`, n, data)
		exec(`INSERT INTO ddb_gsi (table_name, index_name, gsi_pk, item_pk, data) VALUES ('N', 'i', '5.0', ?, ?)`, n, data)
	}
	require.NoError(t, db.Close())

	p := &DynamoDBProvider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
	defer func() { _ = p.Shutdown(t.Context()) }()
	key := func(n string) string { return fmt.Sprintf(`"TableName":"N","Key":{"pk":{"N":%q}}`, n) }
	get := func(n string) string {
		item, _ := call(t, p, "GetItem", `{`+key(n)+`}`)["Item"].(map[string]any)
		if item == nil {
			return ""
		}
		return item["v"].(map[string]any)["S"].(string)
	}
	for asked, want := range map[string]string{
		"1": "1", "1.0": "1.0", "1.00": "1.00", "1.000": "1",
		"7": "7.0", "7.0": "7.0",
		"8": "8.0", "8.0": "8.0", "8.00": "8.00",
		"x": "x",
	} {
		assert.Equal(t, want, get(asked), asked)
	}
	assert.Contains(t, toJSON(t, call(t, p, "GetItem", `{"TableName":"S","Key":{"pk":{"S":"1.0"}}}`)), "1.0")
	assert.Equal(t, 7.0, call(t, p, "Query", `{"TableName":"N","IndexName":"i","KeyConditionExpression":"g = :g","ExpressionAttributeValues":{":g":{"N":"5"}}}`)["Count"])

	// Every item is on one page of a paged scan.
	var seen []string
	for start := ""; len(seen) < 20; {
		page := call(t, p, "Scan", `{"TableName":"N","Limit":1`+start+`}`)
		for _, item := range page["Items"].([]any) {
			seen = append(seen, item.(map[string]any)["v"].(map[string]any)["S"].(string))
		}
		last, more := page["LastEvaluatedKey"]
		if !more {
			break
		}
		start = `,"ExclusiveStartKey":` + toJSON(t, last)
	}
	assert.Equal(t, "1 1.0 1.00 7.0 8.0 8.00 x", strings.Join(seen, " "))

	// A write under the old spelling changes only that item, and a restored table
	// has them all.
	call(t, p, "RestoreTableToPointInTime", `{"SourceTableName":"N","TargetTableName":"Copy"}`)
	assert.Equal(t, 7.0, call(t, p, "Scan", `{"TableName":"Copy"}`)["Count"])
	call(t, p, "DeleteItem", `{`+key("1.0")+`}`)
	assert.Equal(t, 6.0, call(t, p, "Scan", `{"TableName":"N"}`)["Count"])
	assert.Equal(t, "1", get("1.0"), "the spelling is free now")
}
