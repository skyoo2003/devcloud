// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

type executeStatementRequest struct {
	Statement  string            `json:"Statement"`
	Parameters []*AttributeValue `json:"Parameters,omitempty"`

	ReturnValuesOnConditionCheckFailure string `json:"ReturnValuesOnConditionCheckFailure"`
}

type batchExecuteStatementRequest struct {
	Statements []executeStatementRequest `json:"Statements"`
}

type executeTransactionRequest struct {
	TransactStatements []executeStatementRequest `json:"TransactStatements"`
}

var errDuplicateItem = errors.New("Duplicate primary key exists in table") //nolint:staticcheck // DynamoDB's words

func (p *DynamoDBProvider) handleExecuteStatement(body []byte) (*plugin.Response, error) {
	var req executeStatementRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}

	items, failed := p.executePartiQL(req, false)
	if failed != nil {
		out := map[string]any{
			"__type":  strings.TrimSuffix(failed.Code, "Error") + "Exception",
			"message": failed.Message,
		}
		if failed.Item != nil {
			out["Item"] = failed.Item
		}
		return jsonResponse(http.StatusBadRequest, out)
	}
	return jsonResponse(http.StatusOK, map[string]any{"Items": append([]Item{}, items...)})
}

func (p *DynamoDBProvider) handleBatchExecuteStatement(body []byte) (*plugin.Response, error) {
	var req batchExecuteStatementRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}

	var responses []map[string]any
	for _, stmt := range req.Statements {
		items, failed := p.executePartiQL(stmt, true)
		if failed != nil {
			responses = append(responses, map[string]any{"Error": failed})
			continue
		}
		responses = append(responses, singleItem(items))
	}
	return jsonResponse(http.StatusOK, map[string]any{"Responses": responses})
}

func (p *DynamoDBProvider) handleExecuteTransaction(body []byte) (*plugin.Response, error) {
	var req executeTransactionRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return jsonError("SerializationException", "failed to parse request", http.StatusBadRequest), nil
	}

	var responses []map[string]any
	for i, stmt := range req.TransactStatements {
		items, failed := p.executePartiQL(stmt, true)
		if failed != nil {
			reasons := make([]cancellationReason, len(req.TransactStatements))
			for j := range reasons {
				reasons[j].Code = "None"
			}
			reasons[i] = *failed
			return transactionCancelled(reasons)
		}
		responses = append(responses, singleItem(items))
	}
	return jsonResponse(http.StatusOK, map[string]any{"Responses": responses})
}

func singleItem(items []Item) map[string]any {
	var item Item
	if len(items) > 0 {
		item = items[0]
	}
	return map[string]any{"Item": item}
}

// The groups are the verb, the table and the clauses after it.
var partiQLStatement = regexp.MustCompile(`(?is)^(?:(SELECT)\s+.+?\s+FROM|(INSERT)\s+INTO|(UPDATE)|(DELETE)\s+FROM)\s+(\S+)\s*(.*)$`)

// executePartiQL runs one statement. single is set where the response has room
// for one item, so a SELECT must give the whole key.
func (p *DynamoDBProvider) executePartiQL(req executeStatementRequest, single bool) ([]Item, *cancellationReason) {
	items, prior, err := p.runPartiQL(req, single)
	if err == nil {
		return items, nil
	}
	failed := &cancellationReason{Code: "ValidationError", Message: err.Error()}
	switch {
	case errors.Is(err, ErrTableNotFound):
		failed.Code = "ResourceNotFound"
	case errors.Is(err, errDuplicateItem):
		failed.Code = "DuplicateItem"
	case errors.Is(err, errConditionFailed):
		failed.Code = "ConditionalCheckFailed"
		if req.ReturnValuesOnConditionCheckFailure == "ALL_OLD" {
			failed.Item = attributes(prior)
		}
	}
	return nil, failed
}

// runPartiQL also returns the item that a write found, if any.
func (p *DynamoDBProvider) runPartiQL(req executeStatementRequest, single bool) (items []Item, prior *Item, err error) {
	m := partiQLStatement.FindStringSubmatch(strings.TrimSpace(req.Statement))
	if m == nil {
		return nil, nil, fmt.Errorf("unsupported statement: %s", req.Statement)
	}
	verb, name := strings.ToUpper(m[1]+m[2]+m[3]+m[4]), strings.Trim(m[5], "\"'`")
	table, err := p.store.GetTable(name)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %s", err, name)
	}

	var (
		inserted Item
		upd      *update
		where    condition
		key      = Item{}
	)
	err = parsePartiQL(verb+" statement", m[6], req.Parameters, func(x *exprParser) {
		if verb == "INSERT" {
			if !x.acceptWord("VALUE") {
				x.unexpected()
			}
			if inserted = x.constant().M; inserted == nil {
				x.fail("VALUE must be a tuple")
			}
			return
		}
		if verb == "UPDATE" {
			upd = x.parseUpdate()
			x.updating = false
		}
		if !x.acceptWord("WHERE") {
			x.unexpected()
		}
		where = x.parseOr()
		for _, e := range x.equalities {
			if slices.Contains(tableKeyNames(table), e.name) {
				key[e.name] = e.value
			}
		}
	})
	if err != nil {
		return nil, nil, err
	}
	hasWholeKey := len(key) == len(tableKeyNames(table))

	switch verb {
	case "INSERT":
		absent := func(old Item) bool { return old == nil }
		_, item, err := p.write(name, inserted, absent, replaceWith(inserted))
		if errors.Is(err, errConditionFailed) {
			err = errDuplicateItem
		}
		return []Item{item}, nil, err
	case "SELECT":
		if single && !hasWholeKey {
			return nil, nil, errors.New("Select statements within BatchExecuteStatement and ExecuteTransaction must specify the primary key in the where clause") //nolint:staticcheck // shown to clients
		}
		items, err = p.selectItems(table, key, where)
		return items, nil, err
	}

	if !hasWholeKey {
		return nil, nil, errors.New("Where clause does not contain a mandatory equality on all key attributes") //nolint:staticcheck // shown to clients
	}
	if verb == "DELETE" {
		// Deleting an item that does not exist succeeds, whatever else is asked.
		absentOrMatching := func(old Item) bool { return old == nil || where(old) }
		prior, _, err = p.write(name, key, absentOrMatching, replaceWith(nil))
		return nil, prior, err
	}
	prior, item, err := p.write(name, key, where, p.updater(name, key, upd))
	return []Item{item}, prior, err
}

// selectItems reads the partition that key names, or the whole table, and keeps
// what where holds for.
func (p *DynamoDBProvider) selectItems(table *TableInfo, key Item, where condition) ([]Item, error) {
	var read []Item
	var err error
	if hash := key[table.PartitionKey.Name]; hash != nil {
		q := ItemQuery{Table: table.Name}
		if q.PartitionKey, err = attributeStringValue(hash); err != nil {
			return nil, err
		}
		read, err = p.store.Query(q)
	} else {
		read, err = p.store.Scan(table.Name, nil, 0)
	}
	return slices.DeleteFunc(read, func(item Item) bool { return !where.holds(item) }), err
}

// parsePartiQL runs read over the clauses of a statement, with params for each ?.
func parsePartiQL(kind, src string, params []*AttributeValue, read func(*exprParser)) error {
	for _, v := range params {
		if err := validateValue(v); err != nil {
			return err
		}
	}
	x := newExprParams(nil, nil)
	x.parse(kind, src, func(p *exprParser) {
		p.partiql, p.arguments, p.tokens = true, params, tokenize(src, partiQLTokens)
		read(p) // DynamoDB ignores surplus parameters
	})
	return x.err
}

// isTypes maps the type names of the IS operator to attribute types.
var isTypes = map[string]string{
	"MISSING": "", "NULL": "NULL", "BOOL": "BOOL", "BOOLEAN": "BOOL", "BLOB": "B",
	"STRING": "S", "NUMERIC": "N", "STRUCT": "M", "TUPLE": "M", "LIST": "L",
}

// isType reads what follows IS: an optional NOT and a type name.
func (p *exprParser) isType(left operand) condition {
	negated := p.acceptWord("NOT")
	typ, ok := isTypes[strings.ToUpper(p.peek().val)]
	if !ok || p.peek().kind != tokIdent {
		p.unexpected()
	}
	p.pos++
	return func(item Item) bool {
		v := left.value(item)
		return (typ == "" && v == nil || v != nil && typeOf(v) == typ) != negated
	}
}

func (p *exprParser) atConstant() bool {
	return p.partiql && (p.atWord("TRUE") || p.atWord("FALSE") || p.atWord("NULL"))
}

// constant reads a PartiQL value: a parameter, string, number, boolean, null, list
// or tuple.
func (p *exprParser) constant() *AttributeValue {
	sign := ""
	if p.accept("-") {
		sign = "-"
	}
	if p.peek().kind == tokNumber {
		n := sign + p.next().val
		if _, err := canonicalNumber(n); err != nil {
			p.fail("%s", err)
		}
		return &AttributeValue{N: &n}
	}
	yes, no := true, false
	switch {
	case sign != "":
	case p.peek().kind == tokString || p.peek().kind == tokQuoted: // a tuple written as JSON has "text"
		s := p.next().val
		return &AttributeValue{S: &s}
	case p.peek().kind == tokPosition:
		if len(p.arguments) == 0 {
			p.fail("Number of parameters in request and statement don't match.")
		}
		p.pos++
		v := p.arguments[0]
		p.arguments = p.arguments[1:]
		return v
	case p.acceptWord("TRUE"):
		return &AttributeValue{BOOL: &yes}
	case p.acceptWord("FALSE"):
		return &AttributeValue{BOOL: &no}
	case p.acceptWord("NULL"):
		return &AttributeValue{NULL: &yes}
	case p.accept("["):
		list := []*AttributeValue{}
		for !p.accept("]") {
			if len(list) > 0 {
				p.expect(",")
			}
			list = append(list, p.constant())
		}
		return &AttributeValue{L: list}
	case p.accept("{"):
		tuple := Item{}
		for !p.accept("}") {
			if len(tuple) > 0 {
				p.expect(",")
			}
			if kind := p.peek().kind; kind != tokString && kind != tokQuoted {
				p.unexpected()
			}
			name := p.next().val
			p.expect(":")
			tuple[name] = p.constant()
		}
		return &AttributeValue{M: tuple}
	}
	p.unexpected()
	return nil
}
