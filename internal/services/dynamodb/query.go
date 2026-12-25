// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

// readRequest is the body of a Query or a Scan.
type readRequest struct {
	TableName                 string                     `json:"TableName"`
	IndexName                 string                     `json:"IndexName"`
	KeyConditionExpression    string                     `json:"KeyConditionExpression"`
	FilterExpression          string                     `json:"FilterExpression"`
	ProjectionExpression      string                     `json:"ProjectionExpression"`
	ExpressionAttributeNames  map[string]string          `json:"ExpressionAttributeNames"`
	ExpressionAttributeValues map[string]*AttributeValue `json:"ExpressionAttributeValues"`
	ExclusiveStartKey         Item                       `json:"ExclusiveStartKey"`
	Limit                     *int                       `json:"Limit"`
	ScanIndexForward          *bool                      `json:"ScanIndexForward"`
}

// parseReadRequest also resolves the table. A non-nil response is the error to
// return to the caller.
func (p *DynamoDBProvider) parseReadRequest(body []byte) (req readRequest, table *TableInfo, limit int, failed *plugin.Response) {
	if err := json.Unmarshal(body, &req); err != nil {
		return req, nil, 0, jsonError("SerializationException", "invalid JSON body", http.StatusBadRequest)
	}
	if req.Limit != nil {
		if limit = *req.Limit; limit < 1 {
			return req, nil, 0, jsonError("ValidationException", "Limit must be greater than or equal to 1", http.StatusBadRequest)
		}
	}
	table, err := p.store.GetTable(req.TableName)
	if err != nil {
		return req, nil, 0, tableNotFoundError(req.TableName)
	}
	return req, table, limit, nil
}

func (p *DynamoDBProvider) handleQuery(body []byte) (*plugin.Response, error) {
	req, table, limit, failed := p.parseReadRequest(body)
	if failed != nil {
		return failed, nil
	}

	hash, sortKey := &table.PartitionKey, table.SortKey
	keyNames := tableKeyNames(table)
	if req.IndexName != "" {
		idx := findIndex(table, req.IndexName)
		if idx == nil {
			return jsonError("ValidationException", "The table does not have the specified index: "+req.IndexName, http.StatusBadRequest), nil
		}
		hash, sortKey = indexKey(*idx, "HASH"), indexKey(*idx, "RANGE")
		for _, k := range idx.KeySchema {
			keyNames = append(keyNames, k.Name)
		}
	}
	x := newExprParams(req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	pk, bounds := x.keyCondition(req.KeyConditionExpression, hash, sortKey)
	filter := x.condition("FilterExpression", req.FilterExpression)
	paths := x.projection(req.ProjectionExpression)
	if err := x.finish(); err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}

	items, err := p.store.Query(ItemQuery{
		Table:        req.TableName,
		Index:        req.IndexName,
		PartitionKey: pk,
		SortKey:      bounds,
		StartAfter:   req.ExclusiveStartKey,
		Limit:        limit,
		Descending:   req.ScanIndexForward != nil && !*req.ScanIndexForward,
	})
	return pageResponse(req.TableName, items, err, limit, keyNames, filter, paths)
}

func (p *DynamoDBProvider) handleScan(body []byte) (*plugin.Response, error) {
	req, table, limit, failed := p.parseReadRequest(body)
	if failed != nil {
		return failed, nil
	}
	x := newExprParams(req.ExpressionAttributeNames, req.ExpressionAttributeValues)
	filter := x.condition("FilterExpression", req.FilterExpression)
	paths := x.projection(req.ProjectionExpression)
	if err := x.finish(); err != nil {
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	}
	items, err := p.store.Scan(req.TableName, req.ExclusiveStartKey, limit)
	return pageResponse(req.TableName, items, err, limit, tableKeyNames(table), filter, paths)
}

// pageResponse turns one page of items, as read, into a Query or Scan response.
func pageResponse(tableName string, read []Item, err error, limit int, keyNames []string, filter condition, paths []docPath) (*plugin.Response, error) {
	switch {
	case errors.Is(err, ErrTableNotFound):
		return tableNotFoundError(tableName), nil
	case errors.Is(err, errBadStartKey):
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	case err != nil:
		return nil, err
	}

	// Limit counts items before the filter, so a page can be short or empty and
	// still have a successor.
	items := []Item{}
	for _, item := range read {
		if filter.holds(item) {
			items = append(items, project(item, paths))
		}
	}
	out := map[string]any{
		"Items":        items,
		"Count":        len(items),
		"ScannedCount": len(read),
	}
	// Like DynamoDB, a page that stops at Limit carries a key even when it
	// happens to end on the last item.
	if limit > 0 && len(read) == limit {
		last := Item{}
		for _, name := range keyNames {
			last[name] = read[limit-1][name]
		}
		out["LastEvaluatedKey"] = last
	}
	return jsonResponse(http.StatusOK, out)
}

func tableKeyNames(table *TableInfo) []string {
	names := []string{table.PartitionKey.Name}
	if table.SortKey != nil {
		names = append(names, table.SortKey.Name)
	}
	return names
}
