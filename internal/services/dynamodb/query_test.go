// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type readPage struct {
	Items            []Item
	Count            int
	ScannedCount     int
	LastEvaluatedKey Item
}

// newReadingsProvider has two partitions, a numeric sort key, two keys that are
// the same number, and an index on which several items share a key.
func newReadingsProvider(t *testing.T) *DynamoDBProvider {
	t.Helper()
	p := newTestDynamoDBProvider(t)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	resp := doRequest(t, p, "CreateTable", `{
		"TableName": "Readings",
		"KeySchema": [{"AttributeName": "sensor", "KeyType": "HASH"}, {"AttributeName": "seq", "KeyType": "RANGE"}],
		"AttributeDefinitions": [
			{"AttributeName": "sensor", "AttributeType": "S"}, {"AttributeName": "seq", "AttributeType": "N"},
			{"AttributeName": "level", "AttributeType": "S"}, {"AttributeName": "day", "AttributeType": "S"}],
		"GlobalSecondaryIndexes": [
			{"IndexName": "ByLevel", "Projection": {"ProjectionType": "ALL"}, "KeySchema": [
				{"AttributeName": "level", "KeyType": "HASH"}, {"AttributeName": "day", "KeyType": "RANGE"}]},
			{"IndexName": "ByLevelOnly", "Projection": {"ProjectionType": "ALL"}, "KeySchema": [
				{"AttributeName": "level", "KeyType": "HASH"}]}]
	}`)
	require.Equal(t, 200, resp.StatusCode, "%s", resp.Body)
	for i, seq := range []string{"100", "2", "10", "9", "1", "1.0"} {
		for _, sensor := range []string{"a", "b"} {
			resp := doRequest(t, p, "PutItem", fmt.Sprintf(`{"TableName": "Readings", "Item": {
				"sensor": {"S": "%s"}, "seq": {"N": "%s"}, "level": {"S": "high"}, "day": {"S": "day-%d"}}}`, sensor, seq, i%2))
			require.Equal(t, 200, resp.StatusCode, "%s", resp.Body)
		}
	}
	return p
}

func read(t *testing.T, p *DynamoDBProvider, op string, params map[string]any) readPage {
	t.Helper()
	body, err := json.Marshal(params)
	require.NoError(t, err)
	resp := doRequest(t, p, op, string(body))
	require.Equal(t, 200, resp.StatusCode, "%s", resp.Body)
	var page readPage
	require.NoError(t, json.Unmarshal(resp.Body, &page))
	assert.Len(t, page.Items, page.Count)
	return page
}

func seqs(items []Item) []string {
	out := []string{}
	for _, it := range items {
		out = append(out, *it["seq"].N)
	}
	return out
}

func queryOf(condition string, values map[string]any, extra ...any) map[string]any {
	params := map[string]any{"TableName": "Readings", "KeyConditionExpression": condition, "ExpressionAttributeValues": values}
	for i := 0; i < len(extra); i += 2 {
		params[extra[i].(string)] = extra[i+1]
	}
	return params
}

func str(v string) any { return map[string]string{"S": v} }
func num(v string) any { return map[string]string{"N": v} }

// Following LastEvaluatedKey must return exactly what one unlimited read
// returns, in the same order, for every page size.
func TestReadPagesCoverEveryItemOnce(t *testing.T) {
	p := newReadingsProvider(t)
	a := map[string]any{":v": str("a")}
	high := map[string]any{":v": str("high")}
	for name, tc := range map[string]struct {
		op     string
		params map[string]any
		want   int
	}{
		"scan":                   {"Scan", map[string]any{"TableName": "Readings"}, 12},
		"query":                  {"Query", queryOf("sensor = :v", a), 6},
		"query descending":       {"Query", queryOf("sensor = :v", a, "ScanIndexForward", false), 6},
		"index":                  {"Query", queryOf("level = :v", high, "IndexName", "ByLevel"), 12},
		"index descending":       {"Query", queryOf("level = :v", high, "IndexName", "ByLevel", "ScanIndexForward", false), 12},
		"index without sort key": {"Query", queryOf("level = :v", high, "IndexName", "ByLevelOnly"), 12},
	} {
		t.Run(name, func(t *testing.T) {
			whole := read(t, p, tc.op, tc.params)
			require.Len(t, whole.Items, tc.want)
			assert.Empty(t, whole.LastEvaluatedKey)

			for limit := 1; limit <= tc.want+1; limit++ {
				params := map[string]any{"Limit": limit}
				for k, v := range tc.params {
					params[k] = v
				}
				var got []Item
				for range tc.want + 2 {
					page := read(t, p, tc.op, params)
					assert.LessOrEqual(t, page.Count, limit)
					got = append(got, page.Items...)
					if len(page.LastEvaluatedKey) == 0 {
						break
					}
					params["ExclusiveStartKey"] = page.LastEvaluatedKey
				}
				assert.Equal(t, whole.Items, got, "Limit %d", limit)
			}
		})
	}
}

func TestQuery_SortKeyConditions(t *testing.T) {
	p := newReadingsProvider(t)
	for condition, want := range map[string][]string{
		"sensor = :a AND seq = :two":                    {"2"},
		"sensor = :a AND seq < :ten":                    {"1", "1.0", "2", "9"},
		"sensor = :a AND seq <= :ten":                   {"1", "1.0", "2", "9", "10"},
		"sensor = :a AND seq > :ten":                    {"100"},
		"sensor=:a and seq>=:ten":                       {"10", "100"},
		"(sensor = :a) AND (seq BETWEEN :two AND :ten)": {"2", "9", "10"},
		"seq > :ten AND sensor = :a":                    {"100"},
	} {
		values := map[string]any{":a": str("a"), ":two": num("2"), ":ten": num("10")}
		maps.DeleteFunc(values, func(name string, _ any) bool { return !strings.Contains(condition, name) }) // an unused value is an error
		page := read(t, p, "Query", queryOf(condition, values))
		assert.Equal(t, want, seqs(page.Items), condition)
	}

	newest := read(t, p, "Query", queryOf("sensor = :a", map[string]any{":a": str("a")}, "Limit", 1, "ScanIndexForward", false))
	assert.Equal(t, []string{"100"}, seqs(newest.Items))

	byDay := read(t, p, "Query", queryOf("#l = :l AND begins_with(#d, :d)", map[string]any{":l": str("high"), ":d": str("day-1")},
		"IndexName", "ByLevel", "ExpressionAttributeNames", map[string]string{"#l": "level", "#d": "day"}))
	assert.Len(t, byDay.Items, 6)
}

// Limit counts the items read, not the ones the filter keeps, and the key must
// survive a projection that drops it.
func TestQuery_LimitAppliesBeforeFilterAndProjection(t *testing.T) {
	p := newReadingsProvider(t)
	page := read(t, p, "Query", queryOf("sensor = :a", map[string]any{":a": str("a"), ":big": num("50")},
		"Limit", 4, "FilterExpression", "seq > :big", "ProjectionExpression", "day"))
	assert.Equal(t, 0, page.Count)
	assert.Equal(t, 4, page.ScannedCount)
	assert.Equal(t, Item{"sensor": {S: strPtr("a")}, "seq": {N: strPtr("9")}}, page.LastEvaluatedKey)
}

func TestRead_RejectsInvalidRequests(t *testing.T) {
	p := newReadingsProvider(t)
	values := map[string]any{":a": str("a"), ":n": num("1")}
	for name, tc := range map[string]struct {
		op     string
		params map[string]any
	}{
		"limit zero":              {"Scan", map[string]any{"TableName": "Readings", "Limit": 0}},
		"incomplete start key":    {"Scan", map[string]any{"TableName": "Readings", "ExclusiveStartKey": map[string]any{"sensor": str("a")}}},
		"start key without index": {"Query", queryOf("level = :a", values, "IndexName", "ByLevel", "ExclusiveStartKey", map[string]any{"sensor": str("a"), "seq": num("1")})},
		"unknown index":           {"Query", queryOf("sensor = :a", values, "IndexName", "Nope")},
		"no condition":            {"Query", queryOf("", values)},
		"no partition key":        {"Query", queryOf("seq = :n", values)},
		"partition key range":     {"Query", queryOf("sensor > :a", values)},
		"not a key":               {"Query", queryOf("sensor = :a AND day = :a", values)},
		"not equal":               {"Query", queryOf("sensor = :a AND seq <> :n", values)},
		"OR":                      {"Query", queryOf("sensor = :a OR seq = :n", values)},
		"undefined value":         {"Query", queryOf("sensor = :missing", values)},
		"unfinished":              {"Query", queryOf("sensor = :a AND", values)},
	} {
		body, err := json.Marshal(tc.params)
		require.NoError(t, err)
		resp := doRequest(t, p, tc.op, string(body))
		assert.Equal(t, 400, resp.StatusCode, "%s: %s", name, resp.Body)
		assert.Contains(t, string(resp.Body), "ValidationException", name)
	}
}
