// SPDX-License-Identifier: Apache-2.0
package eventbridge

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/shared"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
	"github.com/stretchr/testify/require"
)

const patternEvent = `{
	"version":"0","id":"e1","detail-type":"Order","source":"app","account":"000000000000",
	"time":"2026-01-02T03:04:05Z","region":"us-east-1","resources":["arn:a","arn:b"],
	"detail":{
		"n":1,"f":300.0,"price":15.5,"big":9007199254740993,"s":"Hello.PNG","one":"1","yes":true,"nil":null,"empty":"","none":[],
		"ip":"10.0.0.7","ip6":"2001:db8::1","path":"dir/a*b.png","tags":["x","y"],
		"nested":{"state":"running"},"dotted.key":"d",
		"people":[{"first":"Anna","last":"Smith"},{"first":"Peter","last":"Jones"}]
	}}`

func callJSON(t *testing.T, p *Provider, op string, params map[string]any) (int, map[string]any) {
	t.Helper()
	body, err := json.Marshal(params)
	require.NoError(t, err)
	response := call(t, p, op, string(body))
	return response.StatusCode, parseJSON(t, response)
}

func TestEventPatternMatching(t *testing.T) {
	p := newTestProvider(t)
	for _, test := range []struct {
		pattern string
		want    bool
	}{
		{`{"source":["app"],"detail-type":["Order"],"detail":{"n":[1]}}`, true},
		{`{"source":["app"],"detail":{"n":[2]}}`, false},
		{`{"source":["other","app"]}`, true},
		{`{"missing":["x"]}`, false},
		{`{"resources":["arn:b","arn:c"]}`, true},
		{`{"resources":["arn:c"]}`, false},
		// Values keep their JSON type, and numbers their spelling.
		{`{"detail":{"n":["1"]}}`, false},
		{`{"detail":{"one":[1]}}`, false},
		{`{"detail":{"one":["1"]}}`, true},
		{`{"detail":{"f":[300.0]}}`, true},
		{`{"detail":{"f":[300]}}`, false},
		{`{"detail":{"yes":[true]}}`, true},
		{`{"detail":{"yes":["true"]}}`, false},
		{`{"detail":{"nil":[null]}}`, true},
		{`{"detail":{"nil":[""]}}`, false},
		{`{"detail":{"empty":[""]}}`, true},
		{`{"detail":{"empty":[null]}}`, false},
		{`{"detail":{"missing":[null]}}`, false},
		{`{"detail":{"nested":{"state":["running"]}}}`, true},
		{`{"detail":{"nested.state":["running"]}}`, true},
		{`{"detail":{"dotted":{"key":["d"]}}}`, true},
		{`{"detail":{"n":{"state":["running"]}}}`, false},
		// Two fields must come from the same element of an array of objects.
		{`{"detail":{"people":{"first":["Anna"],"last":["Smith"]}}}`, true},
		{`{"detail":{"people":{"first":["Anna"],"last":["Jones"]}}}`, false},
		{`{"detail":{"s":[{"prefix":"Hel"}]}}`, true},
		{`{"detail":{"s":[{"prefix":"hel"}]}}`, false},
		{`{"detail":{"s":[{"prefix":{"equals-ignore-case":"hel"}}]}}`, true},
		{`{"detail":{"n":[{"prefix":"1"}]}}`, false},
		{`{"detail":{"s":[{"suffix":".PNG"}]}}`, true},
		{`{"detail":{"s":[{"suffix":".png"}]}}`, false},
		{`{"detail":{"s":[{"suffix":{"equals-ignore-case":".png"}}]}}`, true},
		{`{"detail":{"s":[{"equals-ignore-case":"hello.png"}]}}`, true},
		{`{"detail":{"s":[{"equals-ignore-case":"hello"}]}}`, false},
		{`{"detail":{"s":[{"anything-but":"Hello.PNG"}]}}`, false},
		{`{"detail":{"s":[{"anything-but":["a","b"]}]}}`, true},
		{`{"detail":{"missing":[{"anything-but":"a"}]}}`, false},
		{`{"detail":{"n":[{"anything-but":[1,2]}]}}`, false},
		{`{"detail":{"n":[{"anything-but":3}]}}`, true},
		{`{"detail":{"f":[{"anything-but":300}]}}`, false},
		{`{"detail":{"one":[{"anything-but":1}]}}`, true},
		{`{"detail":{"tags":[{"anything-but":"x"}]}}`, true},
		{`{"detail":{"tags":[{"anything-but":["x","y"]}]}}`, false},
		{`{"detail":{"s":[{"anything-but":{"prefix":"Hel"}}]}}`, false},
		{`{"detail":{"s":[{"anything-but":{"prefix":["a","b"]}}]}}`, true},
		{`{"detail":{"s":[{"anything-but":{"suffix":[".PNG",".x"]}}]}}`, false},
		{`{"detail":{"s":[{"anything-but":{"equals-ignore-case":["HELLO.png"]}}]}}`, false},
		{`{"detail":{"path":[{"anything-but":{"wildcard":"dir/*"}}]}}`, false},
		{`{"detail":{"path":[{"anything-but":{"wildcard":["lib/*","bin/*"]}}]}}`, true},
		{`{"detail":{"price":[{"numeric":[">",10,"<=",15.5]}]}}`, true},
		{`{"detail":{"price":[{"numeric":[">",15.5]}]}}`, false},
		{`{"detail":{"price":[{"numeric":[">=",15.5]}]}}`, true},
		{`{"detail":{"price":[{"numeric":["<",15.5]}]}}`, false},
		{`{"detail":{"f":[{"numeric":["=",3e2]}]}}`, true},
		{`{"detail":{"one":[{"numeric":["=",1]}]}}`, false},
		{`{"detail":{"big":[{"numeric":[">",0]}]}}`, false},
		{`{"detail":{"n":[{"exists":true}]}}`, true},
		{`{"detail":{"n":[{"exists":false}]}}`, false},
		{`{"detail":{"nil":[{"exists":true}]}}`, true},
		{`{"detail":{"missing":[{"exists":false}]}}`, true},
		{`{"detail":{"missing":["x",{"exists":false}]}}`, true},
		{`{"detail":{"none":[{"exists":false}]}}`, true},
		{`{"detail":{"nested":[{"exists":false}]}}`, true},
		{`{"detail":{"nested":[{"exists":true}]}}`, false},
		{`{"detail":{"ip":[{"cidr":"10.0.0.0/24"}]}}`, true},
		{`{"detail":{"ip":[{"cidr":"10.0.1.0/24"}]}}`, false},
		{`{"detail":{"ip6":[{"cidr":"2001:db8::/32"}]}}`, true},
		{`{"detail":{"s":[{"cidr":"10.0.0.0/24"}]}}`, false},
		{`{"detail":{"path":[{"wildcard":"dir/*.png"}]}}`, true},
		{`{"detail":{"path":[{"wildcard":"dir/a\\*b.*"}]}}`, true},
		{`{"detail":{"path":[{"wildcard":"dir/\\*.png"}]}}`, false},
		{`{"detail":{"path":[{"wildcard":"ir/*"}]}}`, false},
		{`{"$or":[{"source":["other"]},{"detail":{"n":[1]}}]}`, true},
		{`{"$or":[{"source":["other"]},{"detail":{"n":[2]}}]}`, false},
		{`{"source":["other"],"$or":[{"account":["000000000000"]},{"detail":{"n":[1]}}]}`, false},
		{`{"detail":{"$or":[{"n":[2]},{"s":[{"prefix":"H"}],"$or":[{"yes":[false]},{"one":["1"]}]}]}}`, true},
	} {
		status, result := callJSON(t, p, "TestEventPattern", map[string]any{"EventPattern": test.pattern, "Event": patternEvent})
		require.Equal(t, 200, status, test.pattern)
		require.Equal(t, test.want, result["Result"], test.pattern)
	}
}

func TestInvalidEventPatternIsRejected(t *testing.T) {
	p := newTestProvider(t)
	manyBranches := `{"$or":[{"a":[1]},{"b":[1]},{"c":[1]},{"d":[1]},{"e":[1]},{"f":[1]},{"g":[1]},{"h":[1]},{"i":[1]},{"j":[1]},{"k":[1]}]`
	combinations := `{"p":` + manyBranches + `},"q":` + manyBranches + `},"r":` + manyBranches + `}}`
	for _, pattern := range []string{
		`not json`, `[]`, `null`, `{}`, `{"source":["app"]} x`,
		`{"source":"app"}`, `{"detail":{"n":1}}`, `{"source":[]}`, `{"detail":{}}`, `{"source":[["app"]]}`,
		`{"source":[{}]}`, `{"source":[{"regex":"a"}]}`, `{"source":[{"prefix":"a","suffix":"b"}]}`,
		`{"source":[{"prefix":1}]}`, `{"source":[{"prefix":{"wildcard":"a"}}]}`, `{"source":[{"equals-ignore-case":["a"]}]}`,
		`{"source":[{"exists":"true"}]}`,
		`{"source":[{"anything-but":[]}]}`, `{"source":[{"anything-but":["a",1]}]}`, `{"source":[{"anything-but":null}]}`,
		`{"source":[{"anything-but":{"numeric":["=",1]}}]}`, `{"source":[{"anything-but":{"prefix":""}}]}`, `{"source":[{"anything-but":{"prefix":1}}]}`,
		`{"source":[{"numeric":[]}]}`, `{"source":[{"numeric":["=","1"]}]}`, `{"source":[{"numeric":["!=",1]}]}`,
		`{"source":[{"numeric":["<",1,">",0]}]}`, `{"source":[{"numeric":[">",5,"<",1]}]}`, `{"source":[{"numeric":[">",9007199254740993]}]}`,
		`{"source":[{"cidr":"10.0.0.0"}]}`, `{"source":[{"cidr":"10.0.0.0/33"}]}`, `{"source":[{"cidr":"host/8"}]}`,
		`{"source":[{"wildcard":"a**b"}]}`, `{"source":[{"wildcard":"a\\b"}]}`,
		`{"$or":[{"source":["a"]}]}`, `{"$or":{"source":["a"]}}`, `{"$or":[{"source":["a"]},"b"]}`, `{"$or":[{"prefix":["a"]},{"b":["c"]}]}`,
		combinations,
	} {
		for op, params := range map[string]map[string]any{
			"PutRule":          {"Name": "invalid"},
			"TestEventPattern": {"Event": patternEvent},
			"CreateArchive":    {"ArchiveName": "invalid", "EventSourceArn": busARN("default", defaultAccountID)},
		} {
			params["EventPattern"] = pattern
			status, result := callJSON(t, p, op, params)
			require.Equal(t, 400, status, op+" "+pattern)
			require.Equal(t, "InvalidEventPatternException", result["__type"], op+" "+pattern)
		}
	}
	status, _ := callJSON(t, p, "DescribeRule", map[string]any{"Name": "invalid"})
	require.Equal(t, 400, status)

	status, _ = callJSON(t, p, "CreateArchive", map[string]any{"ArchiveName": "a", "EventSourceArn": busARN("default", defaultAccountID)})
	require.Equal(t, 200, status)
	_, result := callJSON(t, p, "UpdateArchive", map[string]any{"ArchiveName": "a", "EventPattern": `{}`})
	require.Equal(t, "InvalidEventPatternException", result["__type"])

	_, result = callJSON(t, p, "PutRule", map[string]any{"Name": "nothing"})
	require.Equal(t, "ValidationException", result["__type"])
}

// deliveries starts a stand-in for the gateway and returns what targets receive,
// keyed by the name of the queue, topic or function.
func deliveries(t *testing.T, p *Provider) chan [2]string {
	t.Helper()
	got := make(chan [2]string, 100)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Amz-Target") == "Lambda.Invoke" {
			var payload json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&payload)
			got <- [2]string{"lambda", string(payload)}
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if r.FormValue("Action") == "Publish" {
			got <- [2]string{"sns", r.FormValue("Message")}
			return
		}
		var request struct{ QueueUrl, MessageBody string }
		_ = json.NewDecoder(r.Body).Decode(&request)
		got <- [2]string{filepath.Base(request.QueueUrl), request.MessageBody}
	}))
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	p.serverPort, err = strconv.Atoi(address.Port())
	require.NoError(t, err)
	return got
}

func receive(t *testing.T, got chan [2]string, n int) map[string]string {
	t.Helper()
	messages := map[string]string{}
	for range n {
		select {
		case message := <-got:
			messages[message[0]] = message[1]
		case <-time.After(2 * time.Second):
			t.Fatalf("got %d of %d deliveries: %v", len(messages), n, messages)
		}
	}
	select {
	case message := <-got:
		t.Fatalf("unexpected delivery %v", message)
	case <-time.After(50 * time.Millisecond):
	}
	return messages
}

func TestTargetMessageGroupReachesFIFOQueue(t *testing.T) {
	p := newTestProvider(t)
	groups := make(chan any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var request map[string]any
		_ = json.NewDecoder(r.Body).Decode(&request)
		groups <- request["MessageGroupId"]
	}))
	t.Cleanup(server.Close)
	address, err := url.Parse(server.URL)
	require.NoError(t, err)
	p.serverPort, err = strconv.Atoi(address.Port())
	require.NoError(t, err)

	parameters := map[string]any{"MessageGroupId": "orders"}
	putRule(t, p, "q.fifo", `{"source":["app"]}`, map[string]any{"SqsParameters": parameters})
	_, result := callJSON(t, p, "ListTargetsByRule", map[string]any{"Rule": "q.fifo"})
	require.Equal(t, parameters, result["Targets"].([]any)[0].(map[string]any)["SqsParameters"])

	callJSON(t, p, "PutEvents", map[string]any{"Entries": []any{map[string]any{"Source": "app", "DetailType": "Order", "Detail": "{}"}}})
	select {
	case group := <-groups:
		require.Equal(t, "orders", group)
	case <-time.After(2 * time.Second):
		t.Fatal("nothing delivered")
	}
}

func putRule(t *testing.T, p *Provider, name, pattern string, target map[string]any) {
	t.Helper()
	status, result := callJSON(t, p, "PutRule", map[string]any{"Name": name, "EventPattern": pattern})
	require.Equal(t, 200, status, result)
	target["Id"] = "1"
	if target["Arn"] == nil {
		target["Arn"] = "arn:aws:sqs:us-east-1:000000000000:" + name
	}
	status, result = callJSON(t, p, "PutTargets", map[string]any{"Rule": name, "Targets": []any{target}})
	require.Equal(t, 200, status, result)
}

func TestPutEventsDeliversEnvelopeToMatchingRules(t *testing.T) {
	p := newTestProvider(t)
	got := deliveries(t, p)
	putRule(t, p, "queue", `{"detail-type":["Order"],"resources":["arn:b"],"detail":{"n":[1]}}`, map[string]any{})
	putRule(t, p, "topic", `{"source":["app"]}`, map[string]any{"Arn": "arn:aws:sns:us-east-1:000000000000:t"})
	putRule(t, p, "function", `{"account":["000000000000"],"region":["us-east-1"]}`, map[string]any{"Arn": "arn:aws:lambda:us-east-1:000000000000:function:f"})
	putRule(t, p, "other", `{"source":["app"],"detail":{"n":[2]}}`, map[string]any{})
	status, _ := callJSON(t, p, "PutRule", map[string]any{"Name": "cron", "ScheduleExpression": "rate(1 minute)"})
	require.Equal(t, 200, status)
	callJSON(t, p, "PutTargets", map[string]any{"Rule": "cron", "Targets": []any{map[string]any{"Id": "1", "Arn": "arn:aws:sqs:us-east-1:000000000000:cron"}}})

	detail := `{"n":1,"big":12345678901234567890,"text":"<a&b> 한글"}`
	_, result := callJSON(t, p, "PutEvents", map[string]any{"Entries": []any{map[string]any{
		"Source": "app", "DetailType": "Order", "Detail": detail, "Resources": []string{"arn:a", "arn:b"}, "Time": 1767323045.25,
		"EventBusName": busARN("default", defaultAccountID),
	}}})
	require.Equal(t, float64(0), result["FailedEntryCount"])
	id := result["Entries"].([]any)[0].(map[string]any)["EventId"].(string)
	want := `{"version":"0","id":"` + id + `","detail-type":"Order","source":"app","account":"000000000000",` +
		`"time":"2026-01-02T03:04:05Z","region":"us-east-1","resources":["arn:a","arn:b"],"detail":` + detail + `}`
	require.Equal(t, map[string]string{"queue": want, "sns": want, "lambda": want}, receive(t, got, 3))

	before := time.Now().UTC().Truncate(time.Second)
	callJSON(t, p, "PutEvents", map[string]any{"Entries": []any{map[string]any{"Source": "app", "DetailType": "Other", "Detail": "{}"}}})
	var event struct {
		Time      time.Time
		Resources []string
	}
	require.NoError(t, json.Unmarshal([]byte(receive(t, got, 2)["sns"]), &event))
	require.False(t, event.Time.Before(before))
	require.NotNil(t, event.Resources)
}

func TestPutEventsRejectsIncompleteEntries(t *testing.T) {
	p := newTestProvider(t)
	got := deliveries(t, p)
	putRule(t, p, "all", `{"account":["000000000000"]}`, map[string]any{})
	entry := func(source, detailType, detail any) map[string]any {
		return map[string]any{"Source": source, "DetailType": detailType, "Detail": detail}
	}
	_, result := callJSON(t, p, "PutEvents", map[string]any{"Entries": []any{
		map[string]any{"DetailType": "t", "Detail": "{}"},
		entry("app", "", "{}"),
		map[string]any{"Source": "app", "DetailType": "t"},
		entry("app", "t", "nope"),
		entry("app", "t", `[1]`),
		entry("app", "t", `{"ok":true}`),
	}})
	require.Equal(t, float64(5), result["FailedEntryCount"])
	codes := []any{}
	for _, value := range result["Entries"].([]any) {
		item := value.(map[string]any)
		codes = append(codes, item["ErrorCode"])
		require.NotEqual(t, item["ErrorCode"] == nil, item["EventId"] == nil)
	}
	require.Equal(t, []any{"InvalidArgument", "InvalidArgument", "InvalidArgument", "MalformedDetail", "MalformedDetail", nil}, codes)
	require.Contains(t, receive(t, got, 1)["all"], `"detail":{"ok":true}`)

	for _, count := range []int{0, 11} {
		entries := []any{}
		for range count {
			entries = append(entries, entry("app", "t", "{}"))
		}
		status, result := callJSON(t, p, "PutEvents", map[string]any{"Entries": entries})
		require.Equal(t, 400, status)
		require.Equal(t, "ValidationException", result["__type"])
	}
	receive(t, got, 0)
}

func TestTargetInput(t *testing.T) {
	p := newTestProvider(t)
	got := deliveries(t, p)
	transform := func(template string) map[string]any {
		return map[string]any{"InputTransformer": map[string]any{
			"InputPathsMap": map[string]string{
				"name": "$.detail.user-name", "n": "$.detail.n", "obj": "$.detail.obj", "first": "$.detail.items[0].id",
				"ids": "$.detail.items[*].id", "missing": "$.detail.nope",
			},
			"InputTemplate": template,
		}}
	}
	want := map[string]string{}
	for name, test := range map[string]struct {
		target map[string]any
		want   string
	}{
		"input":      {map[string]any{"Input": `{"x": 1}`}, `{"x": 1}`},
		"path":       {map[string]any{"InputPath": "$.detail.obj"}, `{"b":"<1>","a":2}`},
		"root":       {map[string]any{"InputPath": "$.source"}, `"app"`},
		"json":       {transform(`{"who": <name>, "n": <n>, "o": <obj>, "f": <first>, "ids": <ids>}`), `{"who": "Kim", "n": 7, "o": {"b":"<1>","a":2}, "f": "i1", "ids": ["i1","i2"]}`},
		"string":     {transform(`"user \"<name>\" has <n> of <obj>"`), `"user \"Kim\" has 7 of {b:<1>,a:2}"`},
		"lines":      {transform("\"<name>\"\n\"<n>\""), "\"Kim\"\n\"7\""},
		"text":       {transform(`<name> is in state <n>`), `Kim is in state 7`},
		"missing":    {transform(`{"m": <missing>, "s": "[<missing>]"}`), `{"m": "", "s": "[]"}`},
		"predefined": {transform(`{"rule": <aws.events.rule-name>, "arn": "<aws.events.rule-arn>"}`), `{"rule": "predefined", "arn": "arn:aws:events:us-east-1:000000000000:rule/predefined"}`},
	} {
		putRule(t, p, name, `{"source":["app"]}`, test.target)
		want[name] = test.want
	}
	putRule(t, p, "event", `{"source":["app"]}`, transform(`{"at": <aws.events.event.ingestion-time>, "full": <aws.events.event.json>, "meta": <aws.events.event>}`))
	putRule(t, p, "absent-path", `{"source":["app"]}`, map[string]any{"InputPath": "$.detail.nope"})

	callJSON(t, p, "PutEvents", map[string]any{"Entries": []any{map[string]any{"Source": "app", "DetailType": "t",
		"Detail": `{"user-name":"Kim","n":7,"obj":{"b":"<1>","a":2},"items":[{"id":"i1"},{"id":"i2"}]}`}}})
	messages := receive(t, got, len(want)+1)
	var event struct {
		At         time.Time
		Full, Meta map[string]any
	}
	require.NoError(t, json.Unmarshal([]byte(messages["event"]), &event))
	require.Equal(t, "Kim", event.Full["detail"].(map[string]any)["user-name"])
	delete(event.Full, "detail")
	require.Equal(t, event.Full, event.Meta)
	delete(messages, "event")
	require.Equal(t, want, messages)

	_, listed := callJSON(t, p, "ListTargetsByRule", map[string]any{"Rule": "input"})
	require.Equal(t, `{"x": 1}`, listed["Targets"].([]any)[0].(map[string]any)["Input"])
	_, listed = callJSON(t, p, "ListTargetsByRule", map[string]any{"Rule": "text"})
	require.Equal(t, `<name> is in state <n>`, listed["Targets"].([]any)[0].(map[string]any)["InputTransformer"].(map[string]any)["InputTemplate"])

	for _, target := range []map[string]any{
		{"Input": "{", "Arn": "a"},
		{"Input": "{}", "InputPath": "$.detail"},
		{"InputPath": "detail"},
		{"InputPath": "$..detail"},
		{"InputTransformer": map[string]any{"InputPathsMap": map[string]string{"a": "$.a"}}},
		{"InputTransformer": map[string]any{"InputPathsMap": map[string]string{"a": "nope"}, "InputTemplate": "<a>"}},
		transform(`{"a": <name>`),
	} {
		target["Id"] = "bad"
		status, result := callJSON(t, p, "PutTargets", map[string]any{"Rule": "input", "Targets": []any{target}})
		require.Equal(t, 400, status, target)
		require.Equal(t, "ValidationException", result["__type"])
	}
	_, listed = callJSON(t, p, "ListTargetsByRule", map[string]any{"Rule": "input"})
	require.Len(t, listed["Targets"], 1)
}

// The rows are what v1.6.0 wrote: PutRule stored the pattern as it re-encoded it,
// "null" for a pattern that was absent or not JSON, and did not validate it.
func TestRulesStoredByV160StillLoad(t *testing.T) {
	dir := t.TempDir()
	old, err := sqlite.Open(filepath.Join(dir, "eventbridge", "eventbridge.db"), []sqlite.Migration{migrations[0], migrations[1], shared.TagMigrations[0], migrations[2]})
	require.NoError(t, err)
	for name, row := range map[string][2]string{
		"match":    {`{"detail":{"n":[1]},"source":["app"]}`, ""},
		"differ":   {`{"detail":{"n":[2]},"source":["app"]}`, ""},
		"invalid":  {`{"source":"app"}`, ""},
		"none":     {`null`, ""},
		"schedule": {`null`, "rate(1 minute)"},
	} {
		_, err = old.DB().Exec(`INSERT INTO rules VALUES (?,'default','000000000000',?,'ENABLED',?)`, name, row[0], row[1])
		require.NoError(t, err)
		_, err = old.DB().Exec(`INSERT INTO targets VALUES (?,'default','1',?,'000000000000','')`, name, "arn:aws:sqs:us-east-1:000000000000:"+name)
		require.NoError(t, err)
	}
	_, err = old.DB().Exec(`UPDATE rules SET bus_name=? WHERE name='match'; UPDATE targets SET bus_name=? WHERE rule_name='match'`, busARN("default", defaultAccountID), busARN("default", defaultAccountID))
	require.NoError(t, err)
	_, err = old.DB().Exec(`INSERT INTO targets VALUES ('none','default','2','arn:aws:sqs:us-east-1:000000000000:unsupported-path','000000000000','$..detail')`)
	require.NoError(t, err)
	require.NoError(t, old.Close())

	p := &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
	t.Cleanup(func() { require.NoError(t, p.store.Close()) })
	got := deliveries(t, p)
	callJSON(t, p, "PutEvents", map[string]any{"Entries": []any{map[string]any{"Source": "app", "DetailType": "t", "Detail": `{"n":1}`}}})
	messages := receive(t, got, 2)
	require.Contains(t, messages, "match")
	require.Contains(t, messages, "none")
}
