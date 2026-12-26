// SPDX-License-Identifier: Apache-2.0

package sqs

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net/url"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type received struct {
	Body, ReceiptHandle, MessageId string
	Attributes                     map[string]string
}

// queueClient sends JSON requests to one queue. Tests run it under synctest, so
// waits cost nothing and a receive that spins instead of waiting never ends.
type queueClient struct {
	t   *testing.T
	p   *SQSProvider
	url string
}

func createQueue(t *testing.T, p *SQSProvider, name string, attrs map[string]string) queueClient {
	t.Helper()
	require.Equal(t, 200, handleJSON(t, p, "CreateQueue", map[string]any{"QueueName": name, "Attributes": attrs}).StatusCode)
	return queueClient{t, p, p.store.QueueURL(defaultAccountID, name)}
}

func fifoQueue(t *testing.T, attrs map[string]string) queueClient {
	all := map[string]string{"FifoQueue": "true", "ContentBasedDeduplication": "true"}
	for k, v := range attrs {
		all[k] = v
	}
	return createQueue(t, newTestSQSProvider(t), "q.fifo", all)
}

func (c queueClient) call(op string, params map[string]any) (int, map[string]any) {
	c.t.Helper()
	params["QueueUrl"] = c.url
	resp := handleJSON(c.t, c.p, op, params)
	return resp.StatusCode, jsonBody(c.t, resp)
}

func (c queueClient) ok(op string, params map[string]any) {
	c.t.Helper()
	status, body := c.call(op, params)
	require.Equal(c.t, 200, status, "%s: %v", op, body)
}

func (c queueClient) send(group string, bodies ...string) {
	c.t.Helper()
	for _, body := range bodies {
		c.ok("SendMessage", map[string]any{"MessageBody": body, "MessageGroupId": group})
	}
}

func (c queueClient) receive(params map[string]any) []received {
	c.t.Helper()
	params["QueueUrl"] = c.url
	params["MessageSystemAttributeNames"] = []string{"All"}
	if params["MaxNumberOfMessages"] == nil {
		params["MaxNumberOfMessages"] = 10
	}
	resp := handleJSON(c.t, c.p, "ReceiveMessage", params)
	require.Equal(c.t, 200, resp.StatusCode)
	var out struct{ Messages []received }
	require.NoError(c.t, json.Unmarshal(resp.Body, &out))
	return out.Messages
}

func bodies(msgs []received) []string {
	out := []string{}
	for _, m := range msgs {
		out = append(out, m.Body)
	}
	return out
}

func TestFIFO_GroupWaitsForItsMessageInFlight(t *testing.T) {
	for name, tc := range map[string]struct {
		release func(queueClient, received)
		after   time.Duration
		want    []string
	}{
		"visibility timeout ran out": {func(queueClient, received) {}, 30 * time.Second, []string{"a1", "a2"}},
		"visibility set to 0": {func(c queueClient, m received) {
			c.ok("ChangeMessageVisibility", map[string]any{"ReceiptHandle": m.ReceiptHandle, "VisibilityTimeout": 0})
		}, 3 * time.Second, []string{"a1", "a2"}},
		"deleted": {func(c queueClient, m received) {
			c.ok("DeleteMessage", map[string]any{"ReceiptHandle": m.ReceiptHandle})
		}, 3 * time.Second, []string{"a2"}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := fifoQueue(t, nil)
				c.send("a", "a1", "a2")
				c.send("b", "b1")
				first := c.receive(map[string]any{"MaxNumberOfMessages": 1})
				require.Equal(t, []string{"a1"}, bodies(first))
				assert.Equal(t, []string{"b1"}, bodies(c.receive(map[string]any{"VisibilityTimeout": 600})), "only the other group is free")
				assert.Empty(t, c.receive(map[string]any{}))

				start := time.Now()
				time.AfterFunc(3*time.Second, func() { tc.release(c, first[0]) })
				time.Sleep(time.Second)
				var got []received
				for len(got) == 0 && time.Since(start) < time.Minute {
					got = c.receive(map[string]any{"WaitTimeSeconds": 20})
				}
				assert.Equal(t, tc.want, bodies(got))
				assert.Equal(t, tc.after, time.Since(start))
			})
		})
	}
}

func TestFIFO_BatchFromOneGroupIsReleasedInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := fifoQueue(t, nil)
		c.send("a", "1", "2", "3")
		batch := c.receive(map[string]any{"MaxNumberOfMessages": 2})
		require.Equal(t, []string{"1", "2"}, bodies(batch))

		c.ok("ChangeMessageVisibility", map[string]any{"ReceiptHandle": batch[0].ReceiptHandle, "VisibilityTimeout": 0})
		again := c.receive(map[string]any{})
		require.Equal(t, []string{"1"}, bodies(again), "3 may not overtake 2, which is still in flight")

		c.ok("DeleteMessage", map[string]any{"ReceiptHandle": again[0].ReceiptHandle})
		assert.Empty(t, c.receive(map[string]any{}))
		c.ok("DeleteMessage", map[string]any{"ReceiptHandle": batch[1].ReceiptHandle})
		assert.Equal(t, []string{"3"}, bodies(c.receive(map[string]any{})))
	})
}

func TestStandardQueue_GroupDoesNotBlock(t *testing.T) {
	c := createQueue(t, newTestSQSProvider(t), "q", nil)
	c.send("tenant", "1", "2")
	require.Len(t, c.receive(map[string]any{"MaxNumberOfMessages": 1}), 1)
	assert.Len(t, c.receive(map[string]any{}), 1)
}

func TestFIFO_DeadLetterMoveKeepsGroupsAndOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := fifoQueue(t, nil)
		dlq := createQueue(t, c.p, "dlq.fifo", map[string]string{"FifoQueue": "true"})
		dlqArn := "arn:aws:sqs:us-east-1:" + defaultAccountID + ":dlq.fifo"
		c.ok("SetQueueAttributes", map[string]any{"Attributes": map[string]string{
			"RedrivePolicy": `{"maxReceiveCount":1,"deadLetterTargetArn":"` + dlqArn + `"}`}})
		c.send("a", "a1", "a2")
		c.send("b", "b1")
		sent := time.Now()
		firstTry := c.receive(map[string]any{"MaxNumberOfMessages": 2, "VisibilityTimeout": 5})
		require.Equal(t, []string{"a1", "a2"}, bodies(firstTry))
		c.send("a", "a3")
		time.Sleep(5 * time.Second)

		// a1 and a2 are dead now, which frees a3.
		assert.Equal(t, []string{"b1", "a3"}, bodies(c.receive(map[string]any{})))

		head := dlq.receive(map[string]any{"MaxNumberOfMessages": 1})
		require.Equal(t, []string{"a1"}, bodies(head))
		assert.Equal(t, map[string]string{
			"SenderId":                         head[0].Attributes["SenderId"],
			"MessageGroupId":                   "a",
			"MessageDeduplicationId":           firstTry[0].MessageId,
			"SequenceNumber":                   "00000000000000000001",
			"ApproximateReceiveCount":          "2",
			"SentTimestamp":                    fmt.Sprint(sent.Add(5 * time.Second).UnixMilli()),
			"ApproximateFirstReceiveTimestamp": fmt.Sprint(sent.UnixMilli()),
		}, head[0].Attributes)
		assert.Empty(t, dlq.receive(map[string]any{}), "a2 waits for a1 in the dead-letter queue too")

		move := func() {
			require.Equal(t, 200, handleJSON(t, c.p, "StartMessageMoveTask", map[string]any{"SourceArn": dlqArn}).StatusCode)
		}
		move()
		dlq.ok("ChangeMessageVisibility", map[string]any{"ReceiptHandle": head[0].ReceiptHandle, "VisibilityTimeout": 0})
		assert.Equal(t, []string{"a1", "a2"}, bodies(dlq.receive(map[string]any{"VisibilityTimeout": 0})), "a2 was not moved ahead of a1")
		move()
		time.Sleep(30 * time.Second) // b1 and a3 pass maxReceiveCount
		back := c.receive(map[string]any{})
		require.Equal(t, []string{"a1", "a2"}, bodies(back))
		assert.Equal(t, "1", back[0].Attributes["ApproximateReceiveCount"], "a redriven message is a new message")
	})
}

func TestSendMessage_RejectsWhatTheQueueTypeDoesNotAllow(t *testing.T) {
	const invalid, missing = "InvalidParameterValue", "MissingParameter"
	for _, tc := range []struct {
		name, queue, code string
		params            map[string]string
	}{
		{"no group", "content.fifo", missing, map[string]string{"MessageDeduplicationId": "d"}},
		{"no deduplication ID", "plain.fifo", invalid, map[string]string{"MessageGroupId": "g"}},
		{"delay on FIFO", "content.fifo", invalid, map[string]string{"MessageGroupId": "g", "DelaySeconds": "1"}},
		{"delay too long", "standard", invalid, map[string]string{"DelaySeconds": "901"}},
		{"negative delay", "standard", invalid, map[string]string{"DelaySeconds": "-1"}},
		{"content-based deduplication", "content.fifo", "", map[string]string{"MessageGroupId": "g", "DelaySeconds": "0"}},
		{"content-based deduplication set later", "later.fifo", "", map[string]string{"MessageGroupId": "g"}},
		{"own deduplication ID", "plain.fifo", "", map[string]string{"MessageGroupId": "g", "MessageDeduplicationId": "d"}},
		{"longest delay", "standard", "", map[string]string{"DelaySeconds": "900"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, protocol := range []string{"json", "query", "batch"} {
				p := newTestSQSProvider(t)
				createQueue(t, p, "standard", nil)
				createQueue(t, p, "plain.fifo", map[string]string{"FifoQueue": "true"})
				createQueue(t, p, "content.fifo", map[string]string{"FifoQueue": "true", "ContentBasedDeduplication": "true"})
				createQueue(t, p, "later.fifo", map[string]string{"FifoQueue": "true"}).ok("SetQueueAttributes",
					map[string]any{"Attributes": map[string]string{"ContentBasedDeduplication": "true"}})
				c := queueClient{t, p, p.store.QueueURL(defaultAccountID, tc.queue)}

				entry := map[string]any{"MessageBody": "m"}
				form := url.Values{"Action": {"SendMessage"}, "QueueUrl": {c.url}, "MessageBody": {"m"}}
				for k, v := range tc.params {
					entry[k] = v
					form.Set(k, v)
				}
				if v, ok := tc.params["DelaySeconds"]; ok {
					entry["DelaySeconds"], _ = strconv.Atoi(v)
				}

				var status int
				var code any
				wantCode, wantMessages := tc.code, 1
				switch protocol {
				case "json":
					var body map[string]any
					status, body = c.call("SendMessage", entry)
					code = body["__type"]
				case "query":
					resp := handleForm(t, p, form.Encode())
					var out sqsErrorResponse
					_ = xml.Unmarshal(resp.Body, &out)
					status, code = resp.StatusCode, out.Error.Code
				case "batch":
					// One bad entry fails the request, so nothing is sent.
					entry["Id"] = "2"
					good := map[string]any{"Id": "1", "MessageBody": "good", "MessageGroupId": "h", "MessageDeduplicationId": "good"}
					var body map[string]any
					status, body = c.call("SendMessageBatch", map[string]any{"Entries": []any{good, entry}})
					code = body["__type"]
					wantMessages = 2
					if tc.code != "" {
						wantCode = invalid
					}
				}

				attrs, err := p.store.GetQueueAttributes(tc.queue, defaultAccountID, []string{"All"})
				require.NoError(t, err)
				stored, _ := strconv.Atoi(attrs["ApproximateNumberOfMessages"])
				delayed, _ := strconv.Atoi(attrs["ApproximateNumberOfMessagesDelayed"])
				if tc.code == "" {
					assert.Equal(t, 200, status, protocol)
					assert.Equal(t, wantMessages, stored+delayed, protocol)
				} else {
					assert.Equal(t, 400, status, protocol)
					if protocol != "query" {
						wantCode = errorShapes[wantCode]
					}
					assert.Equal(t, wantCode, code, protocol)
					assert.Zero(t, stored+delayed, protocol)
				}
			}
		})
	}
}

func TestDelay_HidesAMessageUntilItEnds(t *testing.T) {
	send := func(params map[string]any) func(queueClient) {
		return func(c queueClient) {
			params["MessageBody"] = "m"
			c.ok("SendMessage", params)
		}
	}
	queueDelay := func(seconds string) map[string]any {
		return map[string]any{"Attributes": map[string]string{"DelaySeconds": seconds}}
	}
	for _, tc := range []struct {
		name, queue, queueDelay string
		send                    func(queueClient)
		want                    time.Duration
	}{
		{"message", "q", "0", send(map[string]any{"DelaySeconds": 4}), 4 * time.Second},
		{"queue", "q", "5", send(map[string]any{}), 5 * time.Second},
		{"message overrides queue", "q", "5", send(map[string]any{"DelaySeconds": 0}), 0},
		{"FIFO queue", "q.fifo", "5", send(map[string]any{"MessageGroupId": "g"}), 5 * time.Second},
		{"batch entry", "q", "0", func(c queueClient) {
			c.ok("SendMessageBatch", map[string]any{"Entries": []any{map[string]any{"Id": "1", "MessageBody": "m", "DelaySeconds": 4}}})
		}, 4 * time.Second},
		{"standard queue changed after the send", "q", "5", func(c queueClient) {
			send(map[string]any{})(c)
			c.ok("SetQueueAttributes", queueDelay("2"))
		}, 5 * time.Second},
		{"FIFO queue changed after the send", "q.fifo", "5", func(c queueClient) {
			send(map[string]any{"MessageGroupId": "g"})(c)
			c.ok("SetQueueAttributes", queueDelay("2"))
		}, 2 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				attrs := map[string]string{"DelaySeconds": tc.queueDelay}
				if tc.queue == "q.fifo" {
					attrs["FifoQueue"], attrs["ContentBasedDeduplication"] = "true", "true"
				}
				c := createQueue(t, newTestSQSProvider(t), tc.queue, attrs)
				start := time.Now()
				tc.send(c)
				counts, err := c.p.store.GetQueueAttributes(tc.queue, defaultAccountID, []string{"All"})
				require.NoError(t, err)
				if tc.want > 0 {
					assert.Equal(t, []string{"0", "1", "0"}, []string{counts["ApproximateNumberOfMessages"],
						counts["ApproximateNumberOfMessagesDelayed"], counts["ApproximateNumberOfMessagesNotVisible"]})
				}
				got := c.receive(map[string]any{"WaitTimeSeconds": 20})
				assert.Len(t, got, 1)
				assert.Equal(t, tc.want, time.Since(start))
			})
		})
	}
}

func TestReceiveMessage_UsesTheQueuesVisibilityTimeout(t *testing.T) {
	for _, protocol := range []string{"json", "query"} {
		t.Run(protocol, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := createQueue(t, newTestSQSProvider(t), "q", map[string]string{"VisibilityTimeout": "3"})
				c.send("", "m")
				if protocol == "json" {
					require.Len(t, c.receive(map[string]any{}), 1)
				} else {
					resp := handleForm(t, c.p, url.Values{"Action": {"ReceiveMessage"}, "QueueUrl": {c.url}}.Encode())
					require.Contains(t, string(resp.Body), "<Body>m</Body>")
				}
				start := time.Now()
				require.Len(t, c.receive(map[string]any{"WaitTimeSeconds": 20}), 1)
				assert.Equal(t, 3*time.Second, time.Since(start))
			})
		})
	}
}

func TestReceiveMessage_SystemAttributes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := fifoQueue(t, map[string]string{"VisibilityTimeout": "0"})
		sent := time.Now()
		c.send("g", "m")
		time.Sleep(2 * time.Second)
		firstReceived := time.Now()
		require.Len(t, c.receive(map[string]any{}), 1)
		time.Sleep(time.Second)

		count := 1
		ask := func(protocol, param string, names ...string) map[string]string {
			count++
			got := map[string]string{}
			if protocol == "json" {
				_, body := c.call("ReceiveMessage", map[string]any{param: names})
				attrs, _ := body["Messages"].([]any)[0].(map[string]any)["Attributes"].(map[string]any)
				for k, v := range attrs {
					got[k] = v.(string)
				}
				return got
			}
			form := url.Values{"Action": {"ReceiveMessage"}, "QueueUrl": {c.url}}
			for i, name := range names {
				form.Set(fmt.Sprintf("%s.%d", param, i+1), name)
			}
			var out struct {
				Attributes []xmlAttribute `xml:"ReceiveMessageResult>Message>Attribute"`
			}
			require.NoError(t, xml.Unmarshal(handleForm(t, c.p, form.Encode()).Body, &out))
			for _, a := range out.Attributes {
				got[a.Name] = a.Value
			}
			return got
		}
		for _, tc := range []struct{ protocol, param string }{
			{"json", "AttributeNames"}, {"json", "MessageSystemAttributeNames"},
			{"query", "AttributeName"}, {"query", "MessageSystemAttributeName"},
		} {
			all := ask(tc.protocol, tc.param, "All")
			assert.NotEmpty(t, all["SenderId"])
			delete(all, "SenderId")
			assert.Equal(t, map[string]string{
				"ApproximateReceiveCount":          fmt.Sprint(count),
				"SentTimestamp":                    fmt.Sprint(sent.UnixMilli()),
				"ApproximateFirstReceiveTimestamp": fmt.Sprint(firstReceived.UnixMilli()),
				"MessageGroupId":                   "g",
				"MessageDeduplicationId":           sha256Hex("m"),
				"SequenceNumber":                   "00000000000000000001",
			}, all, "%s %s", tc.protocol, tc.param)
			assert.Equal(t, map[string]string{"ApproximateReceiveCount": fmt.Sprint(count + 1), "MessageGroupId": "g"},
				ask(tc.protocol, tc.param, "ApproximateReceiveCount", "MessageGroupId"), "%s %s", tc.protocol, tc.param)
		}
		assert.Empty(t, ask("json", "MessageAttributeNames", "All"))

		std := createQueue(t, c.p, "standard", nil)
		std.send("", "m")
		attrs := std.receive(map[string]any{})[0].Attributes
		assert.Equal(t, "1", attrs["ApproximateReceiveCount"])
		for _, fifoOnly := range []string{"MessageGroupId", "MessageDeduplicationId", "SequenceNumber"} {
			assert.NotContains(t, attrs, fifoOnly)
		}
	})
}
