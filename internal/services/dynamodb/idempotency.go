// SPDX-License-Identifier: Apache-2.0

package dynamodb

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

// tokenLifetime is how long DynamoDB remembers a ClientRequestToken.
const tokenLifetime = 10 * time.Minute

type transactionHandler func(*DynamoDBProvider, []byte) (*plugin.Response, error)

// once makes a transaction handler answer a repeated ClientRequestToken without
// doing the work again. The token is stored in the transaction of the writes: a
// crash or restart can never keep one without the other. It must run inside
// allOrNothing.
func once(op string, handle transactionHandler) transactionHandler {
	return func(p *DynamoDBProvider, body []byte) (*plugin.Response, error) {
		token, request := requestIdentity(body)
		if token == "" {
			return handle(p, body)
		}
		seen, response, err := p.store.requestToken(op, token)
		switch {
		case err != nil:
			return nil, err
		case seen == request:
			return &plugin.Response{StatusCode: http.StatusOK, ContentType: "application/x-amz-json-1.0", Body: response}, nil
		case seen != "":
			return jsonError("IdempotentParameterMismatchException", "A request with the same client token but different parameters was already made", http.StatusBadRequest), nil
		}
		resp, err := handle(p, body)
		if err != nil || resp.StatusCode != http.StatusOK {
			return resp, err
		}
		return resp, p.store.putRequestToken(op, token, request, resp.Body)
	}
}

// requestIdentity returns the ClientRequestToken of a request and a hash of
// everything else in it. The token is empty if the request must simply run: it
// has none, cannot be parsed, or only reads.
func requestIdentity(body []byte) (token, hash string) {
	var req map[string]any
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	if decoder.Decode(&req) != nil {
		return "", ""
	}
	token, _ = req["ClientRequestToken"].(string)
	delete(req, "ClientRequestToken")
	if statements, ok := req["TransactStatements"].([]any); ok {
		writes := false
		for _, s := range statements {
			statement, _ := s.(map[string]any)
			text, _ := statement["Statement"].(string)
			verb := strings.Fields(text + " ?")[0]
			writes = writes || !strings.EqualFold(verb, "SELECT")
		}
		if !writes {
			return "", ""
		}
	}
	canonical, _ := json.Marshal(req) // sorts the keys
	sum := sha256.Sum256(canonical)
	return token, hex.EncodeToString(sum[:])
}

// requestToken returns what putRequestToken stored for a token that is still
// valid, or an empty request.
func (s *DynamoStore) requestToken(op, token string) (request string, response []byte, err error) {
	err = s.inTx(func(tx *sql.Tx) error {
		if _, err := tx.Exec(`DELETE FROM ddb_request_tokens WHERE created_at <= ?`, time.Now().Add(-tokenLifetime).UnixMilli()); err != nil {
			return err
		}
		return tx.QueryRow(`SELECT request, response FROM ddb_request_tokens WHERE operation = ? AND token = ?`, op, token).Scan(&request, &response)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, nil
	}
	return request, response, err
}

func (s *DynamoStore) putRequestToken(op, token, request string, response []byte) error {
	return s.inTx(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO ddb_request_tokens (operation, token, request, response, created_at) VALUES (?, ?, ?, ?, ?)`,
			op, token, request, response, time.Now().UnixMilli())
		return err
	})
}
