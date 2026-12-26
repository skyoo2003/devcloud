// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRestoreFromBackupUsesThatBackup(t *testing.T) {
	p := newExpressionTable(t)
	call(t, p, "CreateTable", `{"TableName":"Other","KeySchema":[{"AttributeName":"x","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"x","AttributeType":"S"}]}`)
	call(t, p, "CreateTable", `{"TableName":"Src","BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
		"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
		"StreamSpecification":{"StreamEnabled":true,"StreamViewType":"KEYS_ONLY"},
		"GlobalSecondaryIndexes":[{"IndexName":"i","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}`)
	call(t, p, "PutItem", `{"TableName":"Src","Item":{"pk":{"S":"a"},"g":{"S":"1"}}}`)

	made := call(t, p, "CreateBackup", `{"TableName":"Src","BackupName":"nightly"}`)["BackupDetails"].(map[string]any)
	assert.Equal(t, "AVAILABLE", made["BackupStatus"])
	arn := made["BackupArn"].(string)

	// Nothing that happens to the table later changes the backup.
	call(t, p, "PutItem", `{"TableName":"Src","Item":{"pk":{"S":"later"}}}`)
	call(t, p, "DeleteTable", `{"TableName":"Src"}`)

	source := call(t, p, "DescribeBackup", `{"BackupArn":"`+arn+`"}`)["BackupDescription"].(map[string]any)["SourceTableDetails"].(map[string]any)
	assert.Equal(t, "Src", source["TableName"])
	assert.Equal(t, 1.0, source["ItemCount"])

	table := call(t, p, "RestoreTableFromBackup", `{"TargetTableName":"Dst","BackupArn":"`+arn+`"}`)["TableDescription"].(map[string]any)
	assert.Equal(t, "Dst", table["TableName"])
	assert.NotContains(t, table, "LatestStreamArn")
	assert.Equal(t, arn, table["RestoreSummary"].(map[string]any)["SourceBackupArn"])
	want := `[{"pk":{"S":"a"},"g":{"S":"1"}}]`
	assert.JSONEq(t, want, toJSON(t, call(t, p, "Scan", `{"TableName":"Dst"}`)["Items"]))
	assert.JSONEq(t, want, toJSON(t, call(t, p, "Query", `{"TableName":"Dst","IndexName":"i","KeyConditionExpression":"g = :g","ExpressionAttributeValues":{":g":{"S":"1"}}}`)["Items"]))

	bare := call(t, p, "RestoreTableFromBackup", `{"TargetTableName":"Bare","BackupArn":"`+arn+`","GlobalSecondaryIndexOverride":[]}`)["TableDescription"].(map[string]any)
	assert.NotContains(t, bare, "GlobalSecondaryIndexes")

	typ, _ := refuse(t, p, "RestoreTableFromBackup", `{"TargetTableName":"Dst","BackupArn":"`+arn+`"}`)
	assert.Equal(t, "TableAlreadyExistsException", typ)

	call(t, p, "DeleteBackup", `{"BackupArn":"`+arn+`"}`)
	for _, op := range []string{"RestoreTableFromBackup", "DescribeBackup", "DeleteBackup"} {
		typ, _ := refuse(t, p, op, `{"TargetTableName":"New","BackupArn":"`+arn+`"}`)
		assert.Equal(t, "BackupNotFoundException", typ, op)
	}
	typ, _ = refuse(t, p, "CreateBackup", `{"TableName":"Missing","BackupName":"nightly"}`)
	assert.Equal(t, "TableNotFoundException", typ)
}

func TestListBackups(t *testing.T) {
	p := newExpressionTable(t)
	for i := range 3 {
		call(t, p, "CreateBackup", fmt.Sprintf(`{"TableName":"T","BackupName":"b%d"}`, i))
	}
	list := func(body string) (names []string, last any) {
		out := call(t, p, "ListBackups", body)
		for _, s := range out["BackupSummaries"].([]any) {
			names = append(names, s.(map[string]any)["BackupName"].(string))
		}
		return names, out["LastEvaluatedBackupArn"]
	}
	names, last := list(`{"TableName":"T","Limit":2}`)
	assert.Equal(t, []string{"b0", "b1"}, names)
	names, last = list(fmt.Sprintf(`{"ExclusiveStartBackupArn":%q}`, last))
	assert.Equal(t, []string{"b2"}, names)
	assert.Nil(t, last)
	for _, none := range []string{`{"TableName":"Other"}`, `{"BackupType":"SYSTEM"}`, `{"TimeRangeUpperBound":1}`} {
		names, _ = list(none)
		assert.Empty(t, names, none)
	}
}

func TestRestoreToPointInTime(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"v":{"N":"1"}`)
	table := call(t, p, "RestoreTableToPointInTime", `{"SourceTableName":"T","TargetTableName":"Dst","UseLatestRestorableTime":true}`)["TableDescription"].(map[string]any)
	assert.Equal(t, "Dst", table["TableName"])
	assert.Len(t, call(t, p, "Scan", `{"TableName":"Dst"}`)["Items"], 1)
	for body, want := range map[string]string{
		`{"SourceTableName":"T","TargetTableName":"Dst"}`:                           "TableAlreadyExistsException",
		`{"SourceTableName":"Missing","TargetTableName":"New"}`:                     "TableNotFoundException",
		`{"SourceTableName":"T","TargetTableName":"New","RestoreDateTime":1700000}`: "InvalidRestoreTimeException",
	} {
		typ, _ := refuse(t, p, "RestoreTableToPointInTime", body)
		assert.Equal(t, want, typ, body)
	}
}

func TestExportAndImportAreRefused(t *testing.T) {
	p := newExpressionTable(t)
	for _, op := range []string{"ExportTableToPointInTime", "ImportTable"} {
		_, message := refuse(t, p, op, `{"TableCreationParameters":{"TableName":"Imported"}}`)
		assert.Contains(t, message, "does not support")
	}
	assert.Equal(t, []any{"T"}, call(t, p, "ListTables", `{}`)["TableNames"])
}

func TestUpdateTableIndexes(t *testing.T) {
	p := newExpressionTable(t)
	putA(t, p, `"g":{"N":"1.0"},"v":{"S":"x"}`)
	call(t, p, "PutItem", `{"TableName":"T","Item":{"pk":{"S":"wrong type"},"g":{"S":"1"}}}`)
	call(t, p, "PutItem", `{"TableName":"T","Item":{"pk":{"S":"no key"}}}`)
	update := func(updates string) string {
		return `{"TableName":"T","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"N"}],` + updates + `}`
	}
	create := func(name, key string) string {
		return `{"Create":{"IndexName":"` + name + `","KeySchema":[{"AttributeName":"` + key + `","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}`
	}
	gsi := func(list ...string) string {
		out := `"GlobalSecondaryIndexUpdates":[`
		for i, u := range list {
			if i > 0 {
				out += ","
			}
			out += u
		}
		return update(out + "]")
	}
	query := `{"TableName":"T","IndexName":"i","KeyConditionExpression":"g = :g","ExpressionAttributeValues":{":g":{"N":"1"}}}`

	table := call(t, p, "UpdateTable", gsi(create("i", "g")))["TableDescription"].(map[string]any)
	assert.Equal(t, "ACTIVE", table["GlobalSecondaryIndexes"].([]any)[0].(map[string]any)["IndexStatus"])
	assert.Equal(t, 1.0, call(t, p, "Query", query)["Count"], "existing items are indexed")
	call(t, p, "PutItem", `{"TableName":"T","Item":{"pk":{"S":"new"},"g":{"N":"1"}}}`)
	assert.Equal(t, 2.0, call(t, p, "Query", query)["Count"])

	for body, want := range map[string]string{
		gsi(create("i", "g")):                      "ValidationException",
		gsi(create("j", "undefined")):              "ValidationException",
		gsi(create("j", "g"), create("k", "g")):    "LimitExceededException",
		gsi(`{"Delete":{"IndexName":"j"}}`):        "ResourceNotFoundException",
		gsi(`{"Update":{"IndexName":"j"}}`):        "ResourceNotFoundException",
		gsi(`{}`):                                  "ValidationException",
		update(`"ReplicaUpdates":[{"Create":{}}]`): "ValidationException",
	} {
		typ, _ := refuse(t, p, "UpdateTable", body)
		assert.Equal(t, want, typ, body)
	}

	table = call(t, p, "UpdateTable", gsi(`{"Update":{"IndexName":"i","ProvisionedThroughput":{"ReadCapacityUnits":7,"WriteCapacityUnits":8}}}`))["TableDescription"].(map[string]any)
	assert.Equal(t, map[string]any{"ReadCapacityUnits": 7.0, "WriteCapacityUnits": 8.0}, table["GlobalSecondaryIndexes"].([]any)[0].(map[string]any)["ProvisionedThroughput"])
	table = call(t, p, "UpdateTable", gsi(`{"Delete":{"IndexName":"i"}}`))["TableDescription"].(map[string]any)
	assert.NotContains(t, table, "GlobalSecondaryIndexes")
	refuse(t, p, "Query", query)
	var rows int
	require.NoError(t, p.store.db.DB().QueryRow(`SELECT COUNT(*) FROM ddb_gsi`).Scan(&rows))
	assert.Zero(t, rows)
}
