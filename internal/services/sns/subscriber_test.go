// SPDX-License-Identifier: Apache-2.0
package sns

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/require"
)

const deliveryQueueARN = "arn:aws:sqs:us-east-1:000000000000:phase1-sns-arn"

func newTopic(t *testing.T, p *Provider, name string, attrs map[string]string) string {
	t.Helper()
	fields := attributeFields(attrs)
	fields["Name"] = name
	r := snsCall(t, p, "CreateTopic", fields)
	require.Equal(t, 200, r.StatusCode, string(r.Body))
	return snsText(t, r, "TopicArn")
}

func subscribeWith(t *testing.T, p *Provider, topic, protocol, endpoint string, attrs map[string]string) *plugin.Response {
	t.Helper()
	fields := attributeFields(attrs)
	fields["TopicArn"], fields["Protocol"], fields["Endpoint"] = topic, protocol, endpoint
	return snsCall(t, p, "Subscribe", fields)
}

func mustSubscribe(t *testing.T, p *Provider, topic, protocol, endpoint string, attrs map[string]string) string {
	t.Helper()
	r := subscribeWith(t, p, topic, protocol, endpoint, attrs)
	require.Equal(t, 200, r.StatusCode, string(r.Body))
	return snsText(t, r, "SubscriptionArn")
}

// messageAttributes takes name, type, value triples.
func messageAttributes(fields map[string]string, triples ...string) map[string]string {
	for i := 0; i < len(triples); i += 3 {
		prefix := "MessageAttributes.entry." + strconv.Itoa(i/3+1) + "."
		fields[prefix+"Name"] = triples[i]
		fields[prefix+"Value.DataType"] = triples[i+1]
		key := "Value.StringValue"
		if triples[i+1] == "Binary" {
			key = "Value.BinaryValue"
		}
		fields[prefix+key] = triples[i+2]
	}
	return fields
}

func publishOK(t *testing.T, p *Provider, topic string, fields map[string]string) *plugin.Response {
	t.Helper()
	fields["TopicArn"] = topic
	r := snsCall(t, p, "Publish", fields)
	require.Equal(t, 200, r.StatusCode, string(r.Body))
	return r
}

func TestFilterPolicyMatching(t *testing.T) {
	svc := deliverySQS(t)
	queue := deliveryQueue(t, svc)
	p := newTestProvider(t)
	attr := func(triples ...string) []string { return triples }
	interests := func(v string) []string { return attr("customer_interests", "String", v) }
	many := func(v string) []string { return attr("customer_interests", "String.Array", v) }
	price := func(v string) []string { return attr("price", "Number", v) }
	for _, tc := range []struct {
		name, policy string
		attrs        []string
		body         string // set: FilterPolicyScope is MessageBody
		want         bool
	}{
		{name: "exact", policy: `{"customer_interests":["rugby","tennis"]}`, attrs: interests("tennis"), want: true},
		{name: "exact miss", policy: `{"customer_interests":["rugby","tennis"]}`, attrs: interests("baseball")},
		{name: "exact is case sensitive", policy: `{"customer_interests":["rugby"]}`, attrs: interests("Rugby")},
		{name: "array element", policy: `{"customer_interests":["rugby"]}`, attrs: many(`["tennis","rugby"]`), want: true},
		{name: "array miss", policy: `{"customer_interests":["rugby"]}`, attrs: many(`["baseball"]`)},
		{name: "array keyword", policy: `{"customer_interests":[true,null]}`, attrs: many(`[1,null]`), want: true},
		{name: "array number", policy: `{"customer_interests":[{"numeric":[">",4]}]}`, attrs: many(`[1,5]`), want: true},
		{name: "absent attribute", policy: `{"customer_interests":["rugby"]}`, attrs: price("1")},
		{name: "no attributes", policy: `{"customer_interests":["rugby"]}`},
		{name: "all keys must match", policy: `{"customer_interests":["rugby"],"price":[1]}`, attrs: append(interests("rugby"), price("2")...)},
		{name: "all keys match", policy: `{"customer_interests":["rugby"],"price":[1]}`, attrs: append(interests("rugby"), price("1.0")...), want: true},
		{name: "binary is ignored", policy: `{"b":[{"exists":true}]}`, attrs: attr("b", "Binary", "AAEC")},
		{name: "anything-but", policy: `{"customer_interests":[{"anything-but":["rugby","tennis"]}]}`, attrs: interests("baseball"), want: true},
		{name: "anything-but listed", policy: `{"customer_interests":[{"anything-but":["rugby","tennis"]}]}`, attrs: interests("rugby")},
		{name: "anything-but scalar", policy: `{"customer_interests":[{"anything-but":"rugby"}]}`, attrs: interests("rugby")},
		{name: "anything-but array with another value", policy: `{"customer_interests":[{"anything-but":["rugby","tennis"]}]}`, attrs: many(`["rugby","baseball"]`), want: true},
		{name: "anything-but array", policy: `{"customer_interests":[{"anything-but":["rugby","tennis"]}]}`, attrs: many(`["rugby"]`)},
		{name: "anything-but absent", policy: `{"customer_interests":[{"anything-but":["rugby"]}]}`, attrs: price("1")},
		{name: "anything-but absent or missing", policy: `{"customer_interests":[{"anything-but":["rugby"]},{"exists":false}]}`, attrs: price("1"), want: true},
		{name: "anything-but number", policy: `{"price":[{"anything-but":[100,500]}]}`, attrs: price("100.1"), want: true},
		{name: "anything-but number listed", policy: `{"price":[{"anything-but":[100,500]}]}`, attrs: price("1e2")},
		{name: "anything-but prefix", policy: `{"customer_interests":[{"anything-but":{"prefix":"order-"}}]}`, attrs: interests("order_number"), want: true},
		{name: "anything-but prefix hit", policy: `{"customer_interests":[{"anything-but":{"prefix":"order-"}}]}`, attrs: interests("order-cancelled")},
		{name: "anything-but suffix hit", policy: `{"customer_interests":[{"anything-but":{"suffix":"ball"}}]}`, attrs: many(`["baseball","basketball"]`)},
		{name: "anything-but wildcard hit", policy: `{"customer_interests":[{"anything-but":{"wildcard":"*ball"}}]}`, attrs: interests("baseball")},
		{name: "prefix", policy: `{"customer_interests":[{"prefix":"bas"}]}`, attrs: interests("baseball"), want: true},
		{name: "prefix miss", policy: `{"customer_interests":[{"prefix":"bas"}]}`, attrs: interests("rugby")},
		{name: "suffix", policy: `{"customer_interests":[{"suffix":"ball"}]}`, attrs: interests("baseball"), want: true},
		{name: "suffix miss", policy: `{"customer_interests":[{"suffix":"ball"}]}`, attrs: interests("rugby")},
		{name: "wildcard", policy: `{"customer_interests":[{"wildcard":"b*b*l"}]}`, attrs: interests("baseball"), want: true},
		{name: "wildcard is literal elsewhere", policy: `{"customer_interests":[{"wildcard":"b.*"}]}`, attrs: interests("baseball")},
		{name: "equals-ignore-case", policy: `{"customer_interests":[{"equals-ignore-case":"tennis"}]}`, attrs: interests("TeNNis"), want: true},
		{name: "equals-ignore-case miss", policy: `{"customer_interests":[{"equals-ignore-case":"tennis"}]}`, attrs: interests("tennis!")},
		{name: "cidr last address", policy: `{"source_ip":[{"cidr":"10.0.0.0/24"}]}`, attrs: attr("source_ip", "String", "10.0.0.255"), want: true},
		{name: "cidr miss", policy: `{"source_ip":[{"cidr":"10.0.0.0/24"}]}`, attrs: attr("source_ip", "String", "10.1.1.0")},
		{name: "cidr not an address", policy: `{"source_ip":[{"cidr":"10.0.0.0/24"}]}`, attrs: attr("source_ip", "String", "home")},
		{name: "numeric equal", policy: `{"price":[{"numeric":["=",301.5]}]}`, attrs: price("3.015e2"), want: true},
		{name: "numeric range top", policy: `{"price":[{"numeric":[">",0,"<=",150]}]}`, attrs: price("150"), want: true},
		{name: "numeric range bottom", policy: `{"price":[{"numeric":[">",0,"<=",150]}]}`, attrs: price("0")},
		{name: "numeric below", policy: `{"price":[{"numeric":["<",0]}]}`, attrs: price("-1"), want: true},
		{name: "numeric on a string", policy: `{"price":[{"numeric":["=",1]}]}`, attrs: attr("price", "String", "1")},
		{name: "exists", policy: `{"price":[{"exists":true}]}`, attrs: price("1"), want: true},
		{name: "exists miss", policy: `{"price":[{"exists":true}]}`, attrs: interests("rugby")},
		{name: "not exists", policy: `{"price":[{"exists":false}]}`, attrs: interests("rugby"), want: true},
		{name: "not exists but present", policy: `{"price":[{"exists":false}]}`, attrs: price("1")},
		{name: "not exists needs an attribute", policy: `{"price":[{"exists":false}]}`},
		{name: "or first", policy: `{"source":["cw"],"$or":[{"metric":["CPU"]},{"ns":["EC2"]}]}`, attrs: attr("source", "String", "cw", "metric", "String", "CPU"), want: true},
		{name: "or second", policy: `{"source":["cw"],"$or":[{"metric":["CPU"]},{"ns":["EC2"]}]}`, attrs: attr("source", "String", "cw", "ns", "String", "EC2"), want: true},
		{name: "or neither", policy: `{"source":["cw"],"$or":[{"metric":["CPU"]},{"ns":["EC2"]}]}`, attrs: attr("source", "String", "cw", "ns", "String", "RDS")},
		{name: "or without the common key", policy: `{"source":["cw"],"$or":[{"metric":["CPU"]},{"ns":["EC2"]}]}`, attrs: attr("ns", "String", "EC2")},
		{name: "empty policy", policy: `{}`, want: true},

		{name: "body", policy: `{"store":["a"]}`, body: `{"store":"a"}`, want: true},
		{name: "body ignores attributes", policy: `{"store":["a"]}`, attrs: attr("store", "String", "a"), body: `{"store":"b"}`},
		{name: "body array", policy: `{"business":["retail"]}`, body: `{"business":["wholesale","retail"]}`, want: true},
		{name: "body boolean", policy: `{"encrypted":[false]}`, body: `{"encrypted":false}`, want: true},
		{name: "body nested", policy: `{"o":{"n":[{"numeric":[">=",2]}]}}`, body: `{"o":{"n":2}}`, want: true},
		{name: "body nested miss", policy: `{"o":{"n":[{"numeric":[">=",2]}]}}`, body: `{"o":{"n":1}}`},
		{name: "body objects in an array", policy: `{"o":{"n":[2],"m":["x"]}}`, body: `{"o":[{"n":1,"m":"x"},{"n":2,"m":"x"}]}`, want: true},
		{name: "body nested or", policy: `{"d":{"$or":[{"a":["x"]},{"b":["y"]}]}}`, body: `{"d":{"b":"y"}}`, want: true},
		{name: "body null does not exist", policy: `{"a":[{"exists":true}]}`, body: `{"a":null}`},
		{name: "body missing parent", policy: `{"a":{"b":[{"exists":false}]}}`, body: `{"c":1}`, want: true},
		{name: "body is not an object", policy: `{"a":[{"exists":false}]}`, body: `plain text`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attrs := map[string]string{"FilterPolicy": tc.policy, "RawMessageDelivery": "true"}
			message := "hello"
			if tc.body != "" {
				attrs["FilterPolicyScope"], message = "MessageBody", tc.body
			}
			topic := newTopic(t, p, "filter", nil)
			mustSubscribe(t, p, topic, "sqs", queue, attrs)
			publishOK(t, p, topic, messageAttributes(map[string]string{"Message": message}, tc.attrs...))
			got := receivedBodies(t, svc, queue)
			if tc.want {
				require.Equal(t, []string{message}, got)
			} else {
				require.Empty(t, got)
			}
			require.Equal(t, 200, snsCall(t, p, "DeleteTopic", map[string]string{"TopicArn": topic}).StatusCode)
		})
	}
}

func TestInvalidSubscriptionAttributesAreRejected(t *testing.T) {
	p := newTestProvider(t)
	topic := newTopic(t, p, "invalid", nil)
	valid := mustSubscribe(t, p, topic, "sqs", deliveryQueueARN, nil)
	manyValues := `["` + strings.Repeat(`a","`, 150) + `a"]`
	for _, tc := range []struct{ policy, scope string }{
		{policy: `not json`}, {policy: `[]`}, {policy: `null`}, {policy: `{} {}`},
		{policy: `{"a":"x"}`}, {policy: `{"a":[]}`}, {policy: `{"a":[["x"]]}`},
		{policy: `{"a":[{"unknown":"x"}]}`}, {policy: `{"a":[{}]}`}, {policy: `{"a":[{"prefix":"x","suffix":"y"}]}`},
		{policy: `{"a":[{"prefix":1}]}`}, {policy: `{"a":[{"suffix":["x"]}]}`}, {policy: `{"a":[{"equals-ignore-case":null}]}`},
		{policy: `{"a":[{"exists":"true"}]}`}, {policy: `{"a":[{"cidr":"10.0.0.0"}]}`}, {policy: `{"a":[{"wildcard":"*a*b*c*"}]}`},
		{policy: `{"a":[{"anything-but":[]}]}`}, {policy: `{"a":[{"anything-but":[true]}]}`}, {policy: `{"a":[{"anything-but":{"numeric":["=",1]}}]}`},
		{policy: `{"a":[{"numeric":[]}]}`}, {policy: `{"a":[{"numeric":["=","1"]}]}`}, {policy: `{"a":[{"numeric":["!=",1]}]}`}, {policy: `{"a":[{"numeric":["<",1,">",0]}]}`},
		{policy: `{"a":[{"numeric":[">",5,"<",1]}]}`}, {policy: `{"a":[{"numeric":["=",1000000001]}]}`},
		{policy: `{"$or":[{"numeric":123},{"prefix":"abc"}]}`},
		{policy: `{"a":[1],"b":[1],"c":[1],"d":[1],"e":[1],"f":[1]}`},
		{policy: `{"a":` + manyValues + `}`},
		{policy: `{"a":{"b":["x"]}}`}, {policy: `{"a":{"b":["x"]}}`, scope: "MessageAttributes"},
		{policy: `{"a":{}}`, scope: "MessageBody"}, {policy: `{"a":["x"]}`, scope: "Body"},
	} {
		t.Run(tc.policy[:min(len(tc.policy), 60)]+tc.scope, func(t *testing.T) {
			attrs := map[string]string{"FilterPolicy": tc.policy}
			if tc.scope != "" {
				attrs["FilterPolicyScope"] = tc.scope
			}
			r := subscribeWith(t, p, topic, "sqs", deliveryQueueARN, attrs)
			require.Equal(t, 400, r.StatusCode, string(r.Body))
			require.Equal(t, "InvalidParameter", snsText(t, r, "Code"))
			if tc.scope == "" {
				r = snsCall(t, p, "SetSubscriptionAttributes", map[string]string{"SubscriptionArn": valid, "AttributeName": "FilterPolicy", "AttributeValue": tc.policy})
				require.Equal(t, 400, r.StatusCode, string(r.Body))
				require.Equal(t, "InvalidParameter", snsText(t, r, "Code"))
			}
		})
	}
	require.Equal(t, 400, subscribeWith(t, p, topic, "sqs", deliveryQueueARN, map[string]string{"RawMessageDelivery": "maybe"}).StatusCode)
	require.Len(t, strings.Split(string(handle(t, p, "Action=ListSubscriptions").Body), "<member>"), 2, "a rejected Subscribe must not create a subscription")
	require.NotContains(t, snsAttrs(t, snsCall(t, p, "GetSubscriptionAttributes", map[string]string{"SubscriptionArn": valid})), "FilterPolicy")
}

func TestSetSubscriptionAttributesChangesFilter(t *testing.T) {
	svc := deliverySQS(t)
	queue := deliveryQueue(t, svc)
	p := newTestProvider(t)
	topic := newTopic(t, p, "set", nil)
	sub := mustSubscribe(t, p, topic, "sqs", queue, map[string]string{"RawMessageDelivery": "true"})
	set := func(name, value string) int {
		return snsCall(t, p, "SetSubscriptionAttributes", map[string]string{"SubscriptionArn": sub, "AttributeName": name, "AttributeValue": value}).StatusCode
	}
	require.Equal(t, 200, set("FilterPolicyScope", "MessageBody"))
	require.Equal(t, 200, set("FilterPolicy", `{"a":{"b":["x"]}}`))
	require.Equal(t, 400, set("FilterPolicyScope", "MessageAttributes"), "the stored policy is nested")
	publishOK(t, p, topic, map[string]string{"Message": `{"a":{"b":"y"}}`})
	require.Empty(t, receivedBodies(t, svc, queue))
	require.Equal(t, 200, set("FilterPolicy", `{}`))
	require.NotContains(t, snsAttrs(t, snsCall(t, p, "GetSubscriptionAttributes", map[string]string{"SubscriptionArn": sub})), "FilterPolicy")
	publishOK(t, p, topic, map[string]string{"Message": "unfiltered"})
	require.Equal(t, []string{"unfiltered"}, receivedBodies(t, svc, queue))
}

// v1.6.0 stored any string as a filter policy and never read it.
func TestSubscriptionsStoredWithoutValidationStillWork(t *testing.T) {
	svc := deliverySQS(t)
	queue := deliveryQueue(t, svc)
	dir := t.TempDir()
	p := &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
	topic := newTopic(t, p, "stored", nil)
	_, err := p.store.store.DB().Exec(`INSERT INTO subscriptions (arn,topic_arn,protocol,endpoint,account_id,confirmed,attributes) VALUES
		('bad',?,'sqs',?,'000000000000',0,'{"FilterPolicy":"not json","RawMessageDelivery":"true"}'),
		('good',?,'sqs',?,'000000000000',0,'{"FilterPolicy":"{\"kind\":[\"yes\"]}","RawMessageDelivery":"true"}')`, topic, queue, topic, queue)
	require.NoError(t, err)
	require.NoError(t, p.Shutdown(context.Background()))

	p = &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
	defer func() { require.NoError(t, p.Shutdown(context.Background())) }()
	publishOK(t, p, topic, map[string]string{"Message": "m"})
	require.Equal(t, []string{"m"}, receivedBodies(t, svc, queue), "an unusable stored policy does not filter")
	require.Empty(t, receivedBodies(t, svc, queue), "a usable stored policy does")
	for _, sub := range []string{"bad", "good"} {
		require.Equal(t, 200, snsCall(t, p, "SetSubscriptionAttributes", map[string]string{"SubscriptionArn": sub, "AttributeName": "FilterPolicy", "AttributeValue": `{"kind":["no"]}`}).StatusCode)
	}
}

func TestSQSEnvelope(t *testing.T) {
	svc := deliverySQS(t)
	queue := deliveryQueue(t, svc)
	p := newTestProvider(t)
	topic := newTopic(t, p, "envelope", nil)
	sub := mustSubscribe(t, p, topic, "sqs", deliveryQueueARN, nil)

	before := time.Now().Add(-time.Second)
	r := publishOK(t, p, topic, messageAttributes(map[string]string{"Message": deliveryMessage, "Subject": "a <b> & c"},
		"list", "String.Array", `["x"]`, "blob", "Binary", "AAEC", "n", "Number", "1.5"))
	bodies := receivedBodies(t, svc, queue)
	require.Len(t, bodies, 1)
	var got map[string]any
	require.NoError(t, json.Unmarshal([]byte(bodies[0]), &got))
	stamp, err := time.Parse("2006-01-02T15:04:05.000Z", got["Timestamp"].(string))
	require.NoError(t, err)
	require.WithinRange(t, stamp, before, time.Now().Add(time.Second))
	require.Contains(t, got["UnsubscribeURL"], "Action=Unsubscribe&SubscriptionArn="+sub)
	require.Contains(t, got["SigningCertURL"], ".invalid/", "nothing may resolve or trust this host")
	require.Contains(t, got["Signature"], "UNSIGNED")
	for _, k := range []string{"Timestamp", "UnsubscribeURL", "SigningCertURL", "Signature"} {
		delete(got, k)
	}
	require.Equal(t, map[string]any{
		"Type": "Notification", "MessageId": snsText(t, r, "MessageId"), "TopicArn": topic,
		"Subject": "a <b> & c", "Message": deliveryMessage, "SignatureVersion": "1",
		"MessageAttributes": map[string]any{
			"list": map[string]any{"Type": "String.Array", "Value": `["x"]`},
			"blob": map[string]any{"Type": "Binary", "Value": "AAEC"},
			"n":    map[string]any{"Type": "Number", "Value": "1.5"},
		},
	}, got)

	publishOK(t, p, topic, map[string]string{"Message": "plain"})
	got = map[string]any{}
	require.NoError(t, json.Unmarshal([]byte(receivedBodies(t, svc, queue)[0]), &got))
	require.NotContains(t, got, "Subject")
	require.NotContains(t, got, "MessageAttributes")
	require.NotContains(t, got, "SequenceNumber")
}

// receiveJSON uses the JSON protocol, which returns binary and system attributes.
func receiveJSON(t *testing.T, svc plugin.ServicePlugin, queue string) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"QueueUrl":"`+queue+`","MessageAttributeNames":["All"],"MessageSystemAttributeNames":["All"]}`))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonSQS.ReceiveMessage")
	r, err := svc.HandleRequest(context.Background(), "ReceiveMessage", req)
	require.NoError(t, err)
	require.Equal(t, 200, r.StatusCode, string(r.Body))
	return string(r.Body)
}

func TestSQSMessageAttributesOnlyWithRawDelivery(t *testing.T) {
	svc := deliverySQS(t)
	queue := deliveryQueue(t, svc)
	p := newTestProvider(t)
	for raw, want := range map[string]bool{"true": true, "false": false} {
		topic := newTopic(t, p, "raw-"+raw, nil)
		mustSubscribe(t, p, topic, "sqs", queue, map[string]string{"RawMessageDelivery": raw})
		publishOK(t, p, topic, messageAttributes(map[string]string{"Message": "m"}, "tag", "String", "v", "blob", "Binary", "AAEC"))
		body := receiveJSON(t, svc, queue)
		require.Contains(t, body, `"Body":`)
		require.Equal(t, want, strings.Contains(body, `"StringValue":"v"`), body)
		require.Equal(t, want, strings.Contains(body, `"BinaryValue":"AAEC"`), body)
	}
}

func TestFIFOTopicIdentifiers(t *testing.T) {
	svc := deliverySQS(t)
	fifo := snsText(t, sqsQuery(t, svc, url.Values{"Action": {"CreateQueue"}, "QueueName": {"ids.fifo"}, "Attribute.1.Name": {"FifoQueue"}, "Attribute.1.Value": {"true"}}), "QueueUrl")
	standard := deliveryQueue(t, svc)
	p := newTestProvider(t)
	topic := newTopic(t, p, "ids.fifo", map[string]string{"FifoTopic": "true"})
	mustSubscribe(t, p, topic, "sqs", fifo, nil)
	mustSubscribe(t, p, topic, "sqs", standard, nil)
	r := publishOK(t, p, topic, map[string]string{"Message": "m", "MessageGroupId": "group-a", "MessageDeduplicationId": "dedup-a"})
	body := receiveJSON(t, svc, fifo)
	require.Contains(t, body, "group-a")
	require.Contains(t, body, "dedup-a")
	require.Contains(t, body, snsText(t, r, "SequenceNumber"), "the envelope carries the topic's sequence number")
	body = receiveJSON(t, svc, standard)
	require.Contains(t, body, "Notification")
	require.NotContains(t, body, "group-a", "FIFO topics do not pass the group to standard queues")
	require.NotContains(t, body, "dedup-a")

	r = subscribeWith(t, p, topic, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:f", nil)
	require.Equal(t, 400, r.StatusCode)
	require.Equal(t, "InvalidParameter", snsText(t, r, "Code"))
}

type lambdaCall struct {
	path, invocation string
	event            map[string]any
}

// lambdaTarget stands in for the server's own Lambda endpoint.
func lambdaTarget(t *testing.T, status int) (*Provider, chan lambdaCall) {
	t.Helper()
	calls := make(chan lambdaCall, 8)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := lambdaCall{path: r.URL.Path, invocation: r.Header.Get("X-Amz-Invocation-Type")}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &c.event)
		w.WriteHeader(status)
		calls <- c
	}))
	t.Cleanup(s.Close)
	u, err := url.Parse(s.URL)
	require.NoError(t, err)
	port, err := strconv.Atoi(u.Port())
	require.NoError(t, err)
	p := &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: t.TempDir(), Options: map[string]any{"server_port": port}}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p, calls
}

func nextCall(t *testing.T, calls chan lambdaCall) lambdaCall {
	t.Helper()
	select {
	case c := <-calls:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("the function was not invoked")
		return lambdaCall{}
	}
}

func TestLambdaSubscription(t *testing.T) {
	p, calls := lambdaTarget(t, http.StatusAccepted)
	topic := newTopic(t, p, "lambda", nil)
	sub := mustSubscribe(t, p, topic, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:fn:live", map[string]string{"FilterPolicy": `{"kind":["yes"]}`})
	publishOK(t, p, topic, messageAttributes(map[string]string{"Message": "filtered"}, "kind", "String", "no"))
	r := publishOK(t, p, topic, messageAttributes(map[string]string{"Message": "hello", "Subject": "s"},
		"kind", "String", "yes", "list", "String.Array", `["x"]`, "n", "Number", "1", "blob", "Binary", base64.StdEncoding.EncodeToString([]byte{0, 1, 2})))
	c := nextCall(t, calls)
	require.Equal(t, "/2015-03-31/functions/fn:live/invocations", c.path)
	require.Equal(t, "Event", c.invocation)
	records := c.event["Records"].([]any)
	require.Len(t, records, 1)
	record := records[0].(map[string]any)
	message := record["Sns"].(map[string]any)
	delete(record, "Sns")
	require.Equal(t, map[string]any{"EventVersion": "1.0", "EventSource": "aws:sns", "EventSubscriptionArn": sub}, record)
	require.NotEmpty(t, message["Timestamp"])
	require.Contains(t, message["Signature"], "UNSIGNED")
	require.Contains(t, message["SigningCertUrl"], ".invalid/")
	require.Contains(t, message["UnsubscribeUrl"], sub)
	for _, k := range []string{"Timestamp", "Signature", "SigningCertUrl", "UnsubscribeUrl"} {
		delete(message, k)
	}
	require.Equal(t, map[string]any{
		"Type": "Notification", "MessageId": snsText(t, r, "MessageId"), "TopicArn": topic, "Subject": "s", "Message": "hello", "SignatureVersion": "1",
		"MessageAttributes": map[string]any{
			"kind": map[string]any{"Type": "String", "Value": "yes"},
			"list": map[string]any{"Type": "String", "Value": `["x"]`},
			"n":    map[string]any{"Type": "String", "Value": "1"},
			"blob": map[string]any{"Type": "Binary", "Value": "AAEC"},
		},
	}, message)
	require.NoError(t, p.Shutdown(context.Background()))
	require.Empty(t, calls, "the filtered message must not invoke the function")
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}
func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func TestLambdaFailureIsLogged(t *testing.T) {
	logs := &lockedBuffer{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	defer slog.SetDefault(old)
	p, calls := lambdaTarget(t, http.StatusNotFound)
	topic := newTopic(t, p, "lambda-fails", nil)
	sub := mustSubscribe(t, p, topic, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:absent", nil)
	publishOK(t, p, topic, map[string]string{"Message": "hello"})
	nextCall(t, calls)
	require.Eventually(t, func() bool {
		return strings.Contains(logs.String(), sub) && strings.Contains(logs.String(), "404")
	}, 5*time.Second, 10*time.Millisecond)
}

func TestMessageStructurePerProtocol(t *testing.T) {
	svc := deliverySQS(t)
	queue := deliveryQueue(t, svc)
	p, calls := lambdaTarget(t, http.StatusAccepted)
	topic := newTopic(t, p, "structure", nil)
	mustSubscribe(t, p, topic, "sqs", queue, nil)
	mustSubscribe(t, p, topic, "lambda", "arn:aws:lambda:us-east-1:000000000000:function:fn", nil)
	for _, tc := range []struct{ message, sqs, lambda string }{
		{`{"default":"d","sqs":"for sqs","lambda":"for lambda"}`, "for sqs", "for lambda"},
		{`{"default":"d","sqs":"for sqs","email":7}`, "for sqs", "d"},
		{`{"default":"d","sqs":7}`, "d", "d"},
	} {
		publishOK(t, p, topic, messageAttributes(map[string]string{"Message": tc.message, "MessageStructure": "json"}, "tag", "String", "v"))
		var got map[string]any
		require.NoError(t, json.Unmarshal([]byte(receivedBodies(t, svc, queue)[0]), &got))
		require.Equal(t, tc.sqs, got["Message"])
		require.NotContains(t, got, "MessageAttributes", "attributes are sent only when the structure is String")
		record := nextCall(t, calls).event["Records"].([]any)[0].(map[string]any)
		require.Equal(t, tc.lambda, record["Sns"].(map[string]any)["Message"])
	}
	for _, message := range []string{`{"sqs":"only"}`, `{"default":7}`, `[]`} {
		require.Equal(t, 400, snsCall(t, p, "Publish", map[string]string{"TopicArn": topic, "Message": message, "MessageStructure": "json"}).StatusCode)
	}
}
