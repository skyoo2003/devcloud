// SPDX-License-Identifier: Apache-2.0

package lambda

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	batchQueueARN  = "arn:aws:sqs:eu-west-1:000000000000:source"
	batchStreamARN = "arn:aws:dynamodb:us-east-1:000000000000:table/t/stream/1"
)

func createMapping(t *testing.T, p *LambdaProvider, body map[string]any) *EventSourceMapping {
	t.Helper()
	resp := handleLambda(t, p, "POST", "/2015-03-31/event-source-mappings", body)
	require.Equal(t, 201, resp.StatusCode, string(resp.Body))
	m, err := p.store.GetEventSourceMapping(jsonBody(t, resp)["UUID"].(string))
	require.NoError(t, err)
	return m
}

func TestFunctionResponseTypesAreStored(t *testing.T) {
	p := newTestLambdaProvider(t)
	const path = "/2015-03-31/event-source-mappings"
	report := []any{"ReportBatchItemFailures"}
	created := jsonBody(t, handleLambda(t, p, "POST", path, map[string]any{"FunctionName": "f", "EventSourceArn": batchQueueARN, "FunctionResponseTypes": report}))
	require.Equal(t, report, created["FunctionResponseTypes"])
	one := path + "/" + created["UUID"].(string)
	require.Equal(t, report, jsonBody(t, handleLambda(t, p, "PUT", one, map[string]any{"BatchSize": 5}))["FunctionResponseTypes"])
	require.Equal(t, report, jsonBody(t, handleLambda(t, p, "GET", one, nil))["FunctionResponseTypes"])
	require.Equal(t, []any{}, jsonBody(t, handleLambda(t, p, "PUT", one, map[string]any{"FunctionResponseTypes": []any{}}))["FunctionResponseTypes"])
	require.Equal(t, report, jsonBody(t, handleLambda(t, p, "PUT", one, map[string]any{"FunctionResponseTypes": report}))["FunctionResponseTypes"])

	unknown := map[string]any{"FunctionName": "f", "EventSourceArn": batchQueueARN, "FunctionResponseTypes": []any{"Other"}}
	require.Equal(t, 400, handleLambda(t, p, "POST", path, unknown).StatusCode)
	require.Equal(t, 400, handleLambda(t, p, "PUT", one, unknown).StatusCode)
	require.Len(t, jsonBody(t, handleLambda(t, p, "GET", path, nil))["EventSourceMappings"], 1)
}

func TestSQSBatchItemFailures(t *testing.T) {
	const report = "ReportBatchItemFailures"
	for name, tc := range map[string]struct {
		types         []string
		response      string
		functionError bool
		deleted       []string
	}{
		"one failure":            {types: []string{report}, response: `{"batchItemFailures":[{"itemIdentifier":"id2"}]}`, deleted: []string{"r1", "r3"}},
		"not turned on":          {response: `{"batchItemFailures":[{"itemIdentifier":"id2"}]}`, deleted: []string{"r1", "r2", "r3"}},
		"empty list":             {types: []string{report}, response: `{"batchItemFailures":[]}`, deleted: []string{"r1", "r2", "r3"}},
		"null list":              {types: []string{report}, response: `{"batchItemFailures":null}`, deleted: []string{"r1", "r2", "r3"}},
		"null response":          {types: []string{report}, response: `null`, deleted: []string{"r1", "r2", "r3"}},
		"empty response":         {types: []string{report}, response: ``, deleted: []string{"r1", "r2", "r3"}},
		"empty object":           {types: []string{report}, response: `{}`, deleted: []string{"r1", "r2", "r3"}},
		"invalid JSON":           {types: []string{report}, response: `{"batchItem`},
		"list of the wrong type": {types: []string{report}, response: `{"batchItemFailures":"id2"}`},
		"empty identifier":       {types: []string{report}, response: `{"batchItemFailures":[{"itemIdentifier":""}]}`},
		"null identifier":        {types: []string{report}, response: `{"batchItemFailures":[{"itemIdentifier":null}]}`},
		"bad key name":           {types: []string{report}, response: `{"batchItemFailures":[{"id":"id2"}]}`},
		"unknown identifier":     {types: []string{report}, response: `{"batchItemFailures":[{"itemIdentifier":"id2"},{"itemIdentifier":"id9"}]}`},
		"function error":         {types: []string{report}, response: `{"batchItemFailures":[]}`, functionError: true},
	} {
		t.Run(name, func(t *testing.T) {
			var deleted []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/" {
					if tc.functionError {
						w.Header().Set("X-Amz-Function-Error", "Unhandled")
					}
					_, _ = w.Write([]byte(tc.response))
					return
				}
				switch r.Header.Get("X-Amz-Target") {
				case "AmazonSQS.GetQueueUrl":
					_, _ = w.Write([]byte(`{"QueueUrl":"http://localhost/000000000000/source"}`))
				case "AmazonSQS.ReceiveMessage":
					_, _ = w.Write([]byte(`{"Messages":[{"MessageId":"id1","ReceiptHandle":"r1"},{"MessageId":"id2","ReceiptHandle":"r2"},{"MessageId":"id3","ReceiptHandle":"r3"}]}`))
				case "AmazonSQS.DeleteMessage":
					var body map[string]string
					_ = json.NewDecoder(r.Body).Decode(&body)
					deleted = append(deleted, body["ReceiptHandle"])
				}
			}))
			defer srv.Close()
			p := newTestLambdaProvider(t)
			m := createMapping(t, p, map[string]any{"FunctionName": "f", "EventSourceArn": batchQueueARN, "FunctionResponseTypes": tc.types})
			NewEventSourcePoller(p.store, serverPort(t, srv)).pollSQS(context.Background(), *m)
			require.Equal(t, tc.deleted, deleted)
		})
	}
}

func TestSQSEventRecordFields(t *testing.T) {
	var receive, event map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			_ = json.NewDecoder(r.Body).Decode(&event)
			return
		}
		switch r.Header.Get("X-Amz-Target") {
		case "AmazonSQS.GetQueueUrl":
			_, _ = w.Write([]byte(`{"QueueUrl":"http://localhost/000000000000/source"}`))
		case "AmazonSQS.ReceiveMessage":
			_ = json.NewDecoder(r.Body).Decode(&receive)
			_, _ = w.Write([]byte(`{"Messages":[{"MessageId":"id1","ReceiptHandle":"r1","Body":"b","MD5OfBody":"md5",
				"Attributes":{"SentTimestamp":"1"},
				"MessageAttributes":{"s":{"DataType":"String","StringValue":"v"},"b":{"DataType":"Binary","BinaryValue":"AAE="}}},
				{"MessageId":"id2","ReceiptHandle":"r2","Body":"b"}]}`))
		}
	}))
	defer srv.Close()
	NewEventSourcePoller(newTestLambdaStore(t), serverPort(t, srv)).pollSQS(context.Background(), EventSourceMapping{FunctionName: "f", EventSourceARN: batchQueueARN})

	require.Equal(t, []any{"All"}, receive["AttributeNames"])
	require.Equal(t, []any{"All"}, receive["MessageAttributeNames"])
	records := event["Records"].([]any)
	require.Equal(t, map[string]any{
		"messageId": "id1", "receiptHandle": "r1", "body": "b", "md5OfBody": "md5",
		"attributes": map[string]any{"SentTimestamp": "1"},
		"messageAttributes": map[string]any{
			"s": map[string]any{"dataType": "String", "stringValue": "v", "stringListValues": []any{}, "binaryListValues": []any{}},
			"b": map[string]any{"dataType": "Binary", "binaryValue": "AAE=", "stringListValues": []any{}, "binaryListValues": []any{}},
		},
		"eventSource": "aws:sqs", "eventSourceARN": batchQueueARN, "awsRegion": "eu-west-1",
	}, records[0])
	require.Equal(t, map[string]any{}, records[1].(map[string]any)["messageAttributes"])
	require.Equal(t, map[string]any{}, records[1].(map[string]any)["attributes"])
}

func TestStreamBatchItemFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		off        bool
		response   string
		checkpoint string   // after the first invocation
		retried    []string // sequence numbers in the second invocation
	}{
		"from the lowest failure": {response: `{"batchItemFailures":[{"itemIdentifier":"3"},{"itemIdentifier":"2"}]}`, checkpoint: "1", retried: []string{"2", "3"}},
		"first record":            {response: `{"batchItemFailures":[{"itemIdentifier":"1"}]}`, retried: []string{"1", "2", "3"}},
		"malformed":               {response: `{"batchItemFailures":[{"itemIdentifier":""}]}`, retried: []string{"1", "2", "3"}},
		"success":                 {response: `{"batchItemFailures":[]}`, checkpoint: "3"},
		"not turned on":           {off: true, response: `{"batchItemFailures":[{"itemIdentifier":"2"}]}`, checkpoint: "3"},
	} {
		t.Run(name, func(t *testing.T) {
			var invocations [][]string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/invocations") {
					var event struct {
						Records []struct {
							Dynamodb struct{ SequenceNumber string }
						}
					}
					_ = json.NewDecoder(r.Body).Decode(&event)
					var numbers []string
					for _, record := range event.Records {
						numbers = append(numbers, record.Dynamodb.SequenceNumber)
					}
					invocations = append(invocations, numbers)
					if len(invocations) == 1 {
						_, _ = w.Write([]byte(tc.response))
					}
					return
				}
				switch r.Header.Get("X-Amz-Target") {
				case "DynamoDBStreams_20120810.GetShardIterator":
					_, _ = w.Write([]byte(`{"ShardIterator":"first"}`))
				case "DynamoDBStreams_20120810.GetRecords":
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					if body["ShardIterator"] == "first" {
						_, _ = w.Write([]byte(`{"Records":[{"dynamodb":{"SequenceNumber":"1"}},{"dynamodb":{"SequenceNumber":"2"}},{"dynamodb":{"SequenceNumber":"3"}}],"NextShardIterator":"next"}`))
					} else {
						_, _ = w.Write([]byte(`{"Records":[],"NextShardIterator":"next"}`))
					}
				}
			}))
			defer srv.Close()
			p := newTestLambdaProvider(t)
			body := map[string]any{"FunctionName": "f", "EventSourceArn": batchStreamARN}
			if !tc.off {
				body["FunctionResponseTypes"] = []string{"ReportBatchItemFailures"}
			}
			m := createMapping(t, p, body)
			poller := NewEventSourcePoller(p.store, serverPort(t, srv))
			sequence := func() string {
				c, err := p.store.GetStreamCheckpoint(m.UUID, "shard")
				require.NoError(t, err)
				if c == nil {
					return ""
				}
				return c.SequenceNumber
			}

			poller.pollStreamShard(context.Background(), *m, "shard")
			require.Equal(t, tc.checkpoint, sequence())
			poller.pollStreamShard(context.Background(), *m, "shard")
			require.Equal(t, "3", sequence())
			if tc.retried == nil {
				require.Len(t, invocations, 1)
			} else {
				require.Equal(t, tc.retried, invocations[1])
			}
		})
	}
}
