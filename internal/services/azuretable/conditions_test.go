// SPDX-License-Identifier: Apache-2.0

package azuretable

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

// send calls the provider with alternating header names and values.
func send(t *testing.T, p *Provider, method, path, body string, headers ...string) *plugin.Response {
	t.Helper()
	req := httptest.NewRequest(method, "/devstoreaccount1"+path, strings.NewReader(body))
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := p.HandleRequest(t.Context(), "", req)
	require.NoError(t, err)
	return resp
}

func newTable(t *testing.T, entities ...string) *Provider {
	t.Helper()
	p := newTestProvider(t)
	t.Cleanup(func() { _ = p.Shutdown(t.Context()) })
	require.Equal(t, 201, send(t, p, "POST", "/Tables", `{"TableName":"T"}`).StatusCode)
	for _, entity := range entities {
		require.Equal(t, 201, send(t, p, "POST", "/T", entity).StatusCode, entity)
	}
	return p
}

func getEntity(t *testing.T, p *Provider, path string) Entity {
	t.Helper()
	resp := send(t, p, "GET", path, "")
	require.Equal(t, 200, resp.StatusCode, string(resp.Body))
	var e Entity
	require.NoError(t, json.Unmarshal(resp.Body, &e))
	return e
}

func TestTableProvider_IfMatch(t *testing.T) {
	p := newTable(t, `{"PartitionKey":"p","RowKey":"r","v":1}`)
	const path = "/T(PartitionKey='p',RowKey='r')"
	stale := getEntity(t, p, path)["odata.etag"].(string)
	resp := send(t, p, "PUT", path, `{"v":2}`, "If-Match", stale)
	require.Equal(t, 204, resp.StatusCode)
	current := resp.Headers["ETag"]
	assert.Equal(t, current, getEntity(t, p, path)["odata.etag"])

	for _, method := range []string{"PUT", "PATCH", "MERGE", "DELETE"} {
		resp := send(t, p, method, path, `{"v":3}`, "If-Match", stale)
		assert.Equal(t, 412, resp.StatusCode, method)
		assert.Equal(t, "UpdateConditionNotSatisfied", resp.Headers["x-ms-error-code"], method)
		assert.EqualValues(t, 2, getEntity(t, p, path)["v"], method)
		assert.Equal(t, 404, send(t, p, method, "/T(PartitionKey='p',RowKey='none')", `{"v":3}`, "If-Match", "*").StatusCode, method)
	}
	assert.Equal(t, 204, send(t, p, "PUT", path, `{"v":4}`, "If-Match", "*").StatusCode)
	assert.Equal(t, 412, send(t, p, "DELETE", path, "", "If-Match", current).StatusCode)
	assert.Equal(t, 204, send(t, p, "DELETE", path, "", "If-Match", "*").StatusCode)
}

func TestTableProvider_InsertOrReplaceAndMerge(t *testing.T) {
	p := newTable(t)
	const path = "/T(PartitionKey='p',RowKey='r')"
	for _, method := range []string{"PUT", "PATCH", "MERGE"} {
		assert.Equal(t, 204, send(t, p, method, path, `{"a":"1","a@odata.type":"Edm.Int64","b":1}`).StatusCode, method)
		assert.Equal(t, "1", getEntity(t, p, path)["a"], method)
		require.Equal(t, 204, send(t, p, "DELETE", path, "", "If-Match", "*").StatusCode)
		assert.Equal(t, 404, send(t, p, method, "/None(PartitionKey='p',RowKey='r')", `{}`).StatusCode, method)
	}
	send(t, p, "PUT", path, `{"a":"1","a@odata.type":"Edm.Int64","b":1}`)
	send(t, p, "PATCH", path, `{"a":"text","b":null,"c":true}`)
	got := getEntity(t, p, path)
	assert.Equal(t, "text", got["a"])
	assert.NotContains(t, got, "a@odata.type")
	assert.EqualValues(t, 1, got["b"], "a null property is an absent one")
	assert.Equal(t, true, got["c"])
	sdkMerge := send(t, p, "POST", path, `{"b":2}`, "X-HTTP-Method", "MERGE")
	assert.Equal(t, 204, sdkMerge.StatusCode)
	assert.Equal(t, true, getEntity(t, p, path)["c"])
	assert.EqualValues(t, 2, getEntity(t, p, path)["b"])
	send(t, p, "PUT", path, `{"d":1}`)
	assert.NotContains(t, getEntity(t, p, path), "a")
}

func TestTableProvider_KeysInTheURL(t *testing.T) {
	keys := []string{"a b", "it's", "a,b", "50%", "a/b(c)", "ключ", "a+b"}
	p := newTable(t)
	for _, key := range keys {
		body, _ := json.Marshal(Entity{"PartitionKey": key, "RowKey": key, "v": key})
		require.Equal(t, 201, send(t, p, "POST", "/T", string(body)).StatusCode)
	}
	for _, key := range keys {
		quoted := url.PathEscape(strings.ReplaceAll(key, "'", "''"))
		path := "/T(PartitionKey='" + quoted + "',RowKey='" + quoted + "')"
		assert.Equal(t, key, getEntity(t, p, path)["v"])
		assert.Equal(t, 204, send(t, p, "PUT", path, `{}`).StatusCode)
		assert.Equal(t, key, getEntity(t, p, path)["RowKey"])
	}
	assert.Equal(t, 400, send(t, p, "PUT", "/T(PartitionKey='a')", `{}`).StatusCode)
	assert.Equal(t, 400, send(t, p, "PUT", "/T('a')", `{}`).StatusCode)
	assert.Len(t, query(t, p, "/T()", ""), len(keys))
}

// query returns the row keys, or table names, that a query gives, following its
// continuation headers.
func query(t *testing.T, p *Provider, path, options string) []string {
	t.Helper()
	keys := []string{}
	for next := ""; ; {
		resp := send(t, p, "GET", path+"?"+options+next, "")
		require.Equal(t, 200, resp.StatusCode, string(resp.Body))
		var got struct {
			Value []struct{ RowKey, TableName string }
		}
		require.NoError(t, json.Unmarshal(resp.Body, &got))
		require.NotNil(t, got.Value)
		for _, v := range got.Value {
			keys = append(keys, v.RowKey+v.TableName)
		}
		next = ""
		for _, name := range []string{"NextPartitionKey", "NextRowKey", "NextTableName"} {
			if v, ok := resp.Headers["x-ms-continuation-"+name]; ok {
				next += "&" + name + "=" + url.QueryEscape(v)
			}
		}
		if next == "" {
			return keys
		}
	}
}

func TestTableProvider_Filter(t *testing.T) {
	p := newTable(t,
		`{"PartitionKey":"p","RowKey":"1","n":5,"s":"it's","b":true}`,
		`{"PartitionKey":"p","RowKey":"2","n":7.5,"big":"9007199254740993","big@odata.type":"Edm.Int64"}`,
		`{"PartitionKey":"q","RowKey":"3","n":"5","d":"2020-01-01T00:00:00Z","d@odata.type":"Edm.DateTime"}`,
		`{"PartitionKey":"q","RowKey":"4","g":"A455C695-DF98-5678-AAAA-81D3367E5A34","g@odata.type":"Edm.Guid","x":"AQI=","x@odata.type":"Edm.Binary"}`,
	)
	for filter, want := range map[string][]string{
		"":                                        {"1", "2", "3", "4"},
		"PartitionKey eq 'p'":                     {"1", "2"},
		"PartitionKey eq 'p' and RowKey gt '1'":   {"2"},
		"RowKey eq '1' or RowKey eq '4'":          {"1", "4"},
		"RowKey eq '1' or n gt 5 and n lt 6":      {"1"},
		"(RowKey eq '1' or n gt 5) and n lt 6":    {"1"},
		"not (PartitionKey eq 'p')":               {"3", "4"},
		"not PartitionKey eq 'p' and n eq '5'":    {"3"},
		"n ge 5":                                  {"1", "2"},
		"n eq 7.5":                                {"2"},
		"n ne 5":                                  {"2"},
		"s eq 'it''s'":                            {"1"},
		"b eq true":                               {"1"},
		"big eq 9007199254740993L":                {"2"},
		"big eq 9007199254740992L":                {},
		"d gt datetime'2019-12-31T00:00:00.000Z'": {"3"},
		"g eq guid'a455c695-df98-5678-aaaa-81d3367e5a34'": {"4"},
		"x eq X'0102'": {"4"},
		"Timestamp gt datetime'2020-01-01T00:00:00Z'": {"1", "2", "3", "4"},
	} {
		assert.Equal(t, want, query(t, p, "/T()", "$filter="+url.QueryEscape(filter)), filter)
		assert.Equal(t, want, query(t, p, "/T()", "$top=1&$filter="+url.QueryEscape(filter)), filter)
	}
	for _, filter := range []string{
		"startswith(RowKey,'1')", "RowKey", "RowKey eq", "RowKey eq '1", "RowKey eq '1' and", "(RowKey eq '1'", "RowKey eq '1')",
		"RowKey like '1'", "RowKey eq PartitionKey", "RowKey eq '1' RowKey eq '2'", "d eq datetime'x'", "'1' eq RowKey", "b",
	} {
		resp := send(t, p, "GET", "/T()?$filter="+url.QueryEscape(filter), "")
		assert.Equal(t, 400, resp.StatusCode, filter)
		assert.Equal(t, "InvalidInput", resp.Headers["x-ms-error-code"], filter)
	}
	for _, options := range []string{"$top=0", "$top=1001", "$top=x", "NextPartitionKey=x"} {
		assert.Equal(t, 400, send(t, p, "GET", "/T()?"+options, "").StatusCode, options)
	}
	assert.Equal(t, 404, send(t, p, "GET", "/None()", "").StatusCode)

	require.Equal(t, 201, send(t, p, "POST", "/Tables", `{"TableName":"U"}`).StatusCode)
	assert.Equal(t, []string{"T", "U"}, query(t, p, "/Tables", "$top=1"))
	assert.Equal(t, []string{"U"}, query(t, p, "/Tables", "$filter="+url.QueryEscape("TableName gt 'T'")))
}

func TestTableProvider_UnreadableEntityIsAnError(t *testing.T) {
	p := newTable(t, `{"PartitionKey":"p","RowKey":"1"}`, `{"PartitionKey":"p","RowKey":"2"}`)
	_, err := p.store.store.DB().Exec("UPDATE entities SET data = '{' WHERE row_key = '2'")
	require.NoError(t, err)
	assert.Equal(t, 500, send(t, p, "GET", "/T()", "").StatusCode)
	assert.Equal(t, 500, send(t, p, "PATCH", "/T(PartitionKey='p',RowKey='2')", `{}`).StatusCode)
}
