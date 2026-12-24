// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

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
	pk, bounds, err := parseKeyCondition(req, hash, sortKey)
	if err != nil {
		return jsonError("ValidationException", "Invalid KeyConditionExpression: "+err.Error(), http.StatusBadRequest), nil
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
	return pageResponse(req, items, err, limit, keyNames)
}

func (p *DynamoDBProvider) handleScan(body []byte) (*plugin.Response, error) {
	req, table, limit, failed := p.parseReadRequest(body)
	if failed != nil {
		return failed, nil
	}
	items, err := p.store.Scan(req.TableName, req.ExclusiveStartKey, limit)
	return pageResponse(req, items, err, limit, tableKeyNames(table))
}

// pageResponse turns one page of items, as read, into a Query or Scan response.
func pageResponse(req readRequest, read []Item, err error, limit int, keyNames []string) (*plugin.Response, error) {
	switch {
	case errors.Is(err, ErrTableNotFound):
		return tableNotFoundError(req.TableName), nil
	case errors.Is(err, errBadStartKey):
		return jsonError("ValidationException", err.Error(), http.StatusBadRequest), nil
	case err != nil:
		return nil, err
	}

	// Limit counts items before the filter, so a page can be short or empty and
	// still have a successor.
	items := []Item{}
	for _, item := range read {
		if EvaluateFilterExpression(req.FilterExpression, req.ExpressionAttributeNames, req.ExpressionAttributeValues, item) {
			items = append(items, ApplyProjectionExpression(req.ProjectionExpression, req.ExpressionAttributeNames, item))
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

// parseKeyCondition reads a KeyConditionExpression: equality on the hash key,
// and optionally one condition on the sort key.
func parseKeyCondition(req readRequest, hash, sortKey *KeyDef) (pk string, bounds []sortBound, err error) {
	// Only AND joins conditions here, so parentheses and commas carry no meaning.
	var tokens []token
	for _, tok := range newTokenizer(req.KeyConditionExpression).tokenizeAll() {
		if tok.kind != tokLParen && tok.kind != tokRParen && tok.kind != tokComma {
			tokens = append(tokens, tok)
		}
	}
	next := func() token {
		tok := tokens[0]
		if tok.kind != tokEOF {
			tokens = tokens[1:]
		}
		return tok
	}
	isWord := func(tok token, word string) bool {
		return tok.kind == tokIdent && strings.EqualFold(tok.val, word)
	}
	value := func() (string, error) {
		tok := next()
		if tok.kind != tokValue {
			return "", fmt.Errorf("expected a value, got %q", tok.val)
		}
		v, err := attributeStringValue(req.ExpressionAttributeValues[tok.val])
		if err != nil {
			return "", fmt.Errorf("%s: %w", tok.val, err)
		}
		return v, nil
	}

	hasPK := false
	for {
		var name string
		var parsed []sortBound
		first := next()
		if isWord(first, "begins_with") {
			name = resolveExprName(next().val, req.ExpressionAttributeNames)
			prefix, err := value()
			if err != nil {
				return "", nil, err
			}
			parsed = beginsWith(prefix)
		} else {
			name = resolveExprName(first.val, req.ExpressionAttributeNames)
			op := next()
			low, err := value()
			if err != nil {
				return "", nil, err
			}
			switch {
			case isWord(op, "BETWEEN"):
				if !isWord(next(), "AND") {
					return "", nil, errors.New("BETWEEN needs AND")
				}
				high, err := value()
				if err != nil {
					return "", nil, err
				}
				parsed = []sortBound{{">=", low}, {"<=", high}}
			case op.kind == tokOp && op.val != "<>":
				parsed = []sortBound{{op.val, low}}
			default:
				return "", nil, fmt.Errorf("operator %q is not supported", op.val)
			}
		}

		switch {
		case name == hash.Name && !hasPK && len(parsed) == 1 && parsed[0].op == "=":
			pk, hasPK = parsed[0].value, true
		case sortKey != nil && name == sortKey.Name && bounds == nil:
			bounds = parsed
		default:
			return "", nil, errors.New("only equality on the partition key and one condition on the sort key are supported")
		}

		end := next()
		if end.kind == tokEOF {
			break
		}
		if !isWord(end, "AND") {
			return "", nil, fmt.Errorf("unexpected %q", end.val)
		}
	}
	if !hasPK {
		return "", nil, fmt.Errorf("no equality on the partition key %q", hash.Name)
	}
	return pk, bounds, nil
}
