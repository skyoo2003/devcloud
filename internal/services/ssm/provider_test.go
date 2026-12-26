// SPDX-License-Identifier: Apache-2.0

// internal/services/ssm/provider_test.go
package ssm

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestProvider(t *testing.T) *Provider {
	t.Helper()
	p := &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: t.TempDir()}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func call(t *testing.T, p *Provider, target, body string) *plugin.Response {
	t.Helper()
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "AmazonSSM."+target)
	resp, err := p.HandleRequest(context.Background(), "", req)
	require.NoError(t, err)
	return resp
}

func parseJSON(t *testing.T, resp *plugin.Response) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(resp.Body, &m))
	return m
}

func TestSSM_PutAndGetParameter(t *testing.T) {
	p := newTestProvider(t)
	resp := call(t, p, "PutParameter", `{"Name":"/my/param","Value":"hello","Type":"String"}`)
	assert.Equal(t, 200, resp.StatusCode)

	getResp := call(t, p, "GetParameter", `{"Name":"/my/param"}`)
	assert.Equal(t, 200, getResp.StatusCode)
	m := parseJSON(t, getResp)
	param := m["Parameter"].(map[string]any)
	assert.Equal(t, "hello", param["Value"])
	assert.Equal(t, "/my/param", param["Name"])
}

func TestSSM_PutParameter_NoOverwrite(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/dup/param","Value":"v1","Type":"String"}`)
	resp := call(t, p, "PutParameter", `{"Name":"/dup/param","Value":"v2","Type":"String","Overwrite":false}`)
	assert.Equal(t, 400, resp.StatusCode)
}

func TestSSM_PutParameter_Overwrite(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/ow/param","Value":"v1","Type":"String"}`)
	resp := call(t, p, "PutParameter", `{"Name":"/ow/param","Value":"v2","Type":"String","Overwrite":true}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	assert.Equal(t, float64(2), m["Version"])
}

func TestSSM_GetParameters(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/a","Value":"1","Type":"String"}`)
	call(t, p, "PutParameter", `{"Name":"/b","Value":"2","Type":"String"}`)
	resp := call(t, p, "GetParameters", `{"Names":["/a","/b","/missing"]}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	params := m["Parameters"].([]any)
	assert.Len(t, params, 2)
	invalid := m["InvalidParameters"].([]any)
	assert.Len(t, invalid, 1)
	assert.Equal(t, "/missing", invalid[0])
}

func TestSSM_GetParametersByPath(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/app/db/host","Value":"localhost","Type":"String"}`)
	call(t, p, "PutParameter", `{"Name":"/app/db/port","Value":"5432","Type":"String"}`)
	call(t, p, "PutParameter", `{"Name":"/other/param","Value":"x","Type":"String"}`)

	resp := call(t, p, "GetParametersByPath", `{"Path":"/app/","Recursive":true}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	params := m["Parameters"].([]any)
	assert.Len(t, params, 2)
}

func TestSSM_DeleteParameter(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/del/param","Value":"bye","Type":"String"}`)
	resp := call(t, p, "DeleteParameter", `{"Name":"/del/param"}`)
	assert.Equal(t, 200, resp.StatusCode)

	getResp := call(t, p, "GetParameter", `{"Name":"/del/param"}`)
	assert.Equal(t, 400, getResp.StatusCode)
}

func TestSSM_DescribeParameters(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/desc/p1","Value":"a","Type":"String","Description":"first"}`)
	resp := call(t, p, "DescribeParameters", `{}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	params := m["Parameters"].([]any)
	assert.Len(t, params, 1)
	assert.Equal(t, "/desc/p1", params[0].(map[string]any)["Name"])
}

func TestSSM_DescribeParametersAppliesFilters(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/app/a","Value":"v","Type":"String","Tags":[{"Key":"env","Value":"dev"}]}`)
	call(t, p, "PutParameter", `{"Name":"/app/a/b","Value":"v","Type":"SecureString"}`)
	call(t, p, "PutParameter", `{"Name":"/other","Value":"v","Type":"String"}`)

	for filters, want := range map[string][]string{
		`{"ParameterFilters":[{"Key":"Name","Values":["/app/a"]}]}`:                                               {"/app/a"},
		`{"ParameterFilters":[{"Key":"Name","Option":"BeginsWith","Values":["/app"]}]}`:                           {"/app/a", "/app/a/b"},
		`{"ParameterFilters":[{"Key":"Path","Values":["/app"]}]}`:                                                 {"/app/a"},
		`{"ParameterFilters":[{"Key":"Path","Option":"Recursive","Values":["/app"]}]}`:                            {"/app/a", "/app/a/b"},
		`{"ParameterFilters":[{"Key":"tag:env","Values":["dev"]}]}`:                                               {"/app/a"},
		`{"ParameterFilters":[{"Key":"Type","Values":["String"]},{"Key":"Name","Values":["/other","/app/a/b"]}]}`: {"/other"},
		`{"Filters":[{"Key":"Type","Values":["SecureString"]}]}`:                                                  {"/app/a/b"},
		`{"ParameterFilters":[{"Key":"Name","Values":["/none"]}]}`:                                                {},
	} {
		got := []string{}
		for _, param := range parseJSON(t, call(t, p, "DescribeParameters", filters))["Parameters"].([]any) {
			got = append(got, param.(map[string]any)["Name"].(string))
		}
		assert.ElementsMatch(t, want, got, filters)
	}

	resp := call(t, p, "DescribeParameters", `{"ParameterFilters":[{"Key":"Tier","Values":["Standard"]}]}`)
	assert.Equal(t, 400, resp.StatusCode)
}

func TestSSM_AddRemoveTags(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/tagged/p","Value":"v","Type":"String"}`)

	resp := call(t, p, "AddTagsToResource", `{"ResourceType":"Parameter","ResourceId":"/tagged/p","Tags":[{"Key":"env","Value":"test"}]}`)
	assert.Equal(t, 200, resp.StatusCode)

	listResp := call(t, p, "ListTagsForResource", `{"ResourceType":"Parameter","ResourceId":"/tagged/p"}`)
	m := parseJSON(t, listResp)
	tags := m["TagList"].([]any)
	assert.Len(t, tags, 1)
	assert.Equal(t, "env", tags[0].(map[string]any)["Key"])

	resp = call(t, p, "RemoveTagsFromResource", `{"ResourceType":"Parameter","ResourceId":"/tagged/p","TagKeys":["env"]}`)
	assert.Equal(t, 200, resp.StatusCode)

	listResp2 := call(t, p, "ListTagsForResource", `{"ResourceType":"Parameter","ResourceId":"/tagged/p"}`)
	m2 := parseJSON(t, listResp2)
	tags2 := m2["TagList"].([]any)
	assert.Len(t, tags2, 0)
}

func TestSSM_GetParameterHistory(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/hist/p","Value":"v1","Type":"String"}`)
	call(t, p, "PutParameter", `{"Name":"/hist/p","Value":"v2","Type":"String","Overwrite":true}`)
	call(t, p, "PutParameter", `{"Name":"/hist/p","Value":"v3","Type":"String","Overwrite":true}`)

	resp := call(t, p, "GetParameterHistory", `{"Name":"/hist/p"}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	history := m["Parameters"].([]any)
	assert.Len(t, history, 3)
	assert.Equal(t, float64(1), history[0].(map[string]any)["Version"])
	assert.Equal(t, float64(3), history[2].(map[string]any)["Version"])
}

func TestSSM_LabelParameterVersion(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "PutParameter", `{"Name":"/lbl/p","Value":"v1","Type":"String"}`)

	resp := call(t, p, "LabelParameterVersion", `{"Name":"/lbl/p","Labels":["stable"]}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	assert.Equal(t, float64(1), m["ParameterVersion"])
}

func TestSSM_DocumentLifecycle(t *testing.T) {
	p := newTestProvider(t)
	content := `{"schemaVersion":"2.2","description":"test","mainSteps":[]}`

	// Create
	resp := call(t, p, "CreateDocument", `{"Name":"MyDoc","Content":"{\"schemaVersion\":\"2.2\"}","DocumentType":"Command"}`)
	assert.Equal(t, 200, resp.StatusCode)

	// DescribeDocument
	descResp := call(t, p, "DescribeDocument", `{"Name":"MyDoc"}`)
	assert.Equal(t, 200, descResp.StatusCode)
	m := parseJSON(t, descResp)
	doc := m["Document"].(map[string]any)
	assert.Equal(t, "MyDoc", doc["Name"])

	// GetDocument
	getResp := call(t, p, "GetDocument", `{"Name":"MyDoc"}`)
	assert.Equal(t, 200, getResp.StatusCode)
	gm := parseJSON(t, getResp)
	assert.NotEmpty(t, gm["Content"])

	// ListDocuments
	listResp := call(t, p, "ListDocuments", `{}`)
	assert.Equal(t, 200, listResp.StatusCode)
	lm := parseJSON(t, listResp)
	docs := lm["DocumentIdentifiers"].([]any)
	assert.Len(t, docs, 1)
	assert.Equal(t, "MyDoc", docs[0].(map[string]any)["Name"])

	// DeleteDocument
	_ = content
	delResp := call(t, p, "DeleteDocument", `{"Name":"MyDoc"}`)
	assert.Equal(t, 200, delResp.StatusCode)

	// After delete, DescribeDocument should fail
	afterResp := call(t, p, "DescribeDocument", `{"Name":"MyDoc"}`)
	assert.Equal(t, 400, afterResp.StatusCode)
}

func TestSSM_UpdateDocument(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateDocument", `{"Name":"UpdDoc","Content":"{\"schemaVersion\":\"2.2\"}","DocumentType":"Command"}`)

	resp := call(t, p, "UpdateDocument", `{"Name":"UpdDoc","Content":"{\"schemaVersion\":\"2.2\",\"mainSteps\":[]}","DocumentVersion":"$LATEST"}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	doc := m["DocumentDescription"].(map[string]any)
	assert.Equal(t, "2", doc["DocumentVersion"])
}

func TestSSM_SessionStubs(t *testing.T) {
	p := newTestProvider(t)

	startResp := call(t, p, "StartSession", `{"Target":"i-1234567890abcdef0"}`)
	assert.Equal(t, 200, startResp.StatusCode)
	m := parseJSON(t, startResp)
	sessionID, ok := m["SessionId"].(string)
	assert.True(t, ok)
	assert.NotEmpty(t, sessionID)
	assert.NotEmpty(t, m["TokenValue"])

	termResp := call(t, p, "TerminateSession", `{"SessionId":"`+sessionID+`"}`)
	assert.Equal(t, 200, termResp.StatusCode)
}

func callOK(t *testing.T, p *Provider, target, body string) map[string]any {
	t.Helper()
	resp := call(t, p, target, body)
	require.Equal(t, 200, resp.StatusCode, string(resp.Body))
	return parseJSON(t, resp)
}

func value(t *testing.T, p *Provider, body string) any {
	t.Helper()
	return callOK(t, p, "GetParameter", body)["Parameter"].(map[string]any)["Value"]
}

func errorCode(t *testing.T, p *Provider, target, body string) any {
	t.Helper()
	return parseJSON(t, call(t, p, target, body))["__type"]
}

func TestSSM_OverwriteKeepsTypeAndDescription(t *testing.T) {
	p := newTestProvider(t)
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"v1","Type":"SecureString","Description":"d"}`)
	describe := func() (any, any) {
		param := callOK(t, p, "DescribeParameters", `{}`)["Parameters"].([]any)[0].(map[string]any)
		return param["Type"], param["Description"]
	}
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"v2","Overwrite":true}`)
	paramType, description := describe()
	assert.Equal(t, "SecureString", paramType)
	assert.Equal(t, "d", description)
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"v3","Overwrite":true,"Type":"String","Description":""}`)
	paramType, description = describe()
	assert.Equal(t, "String", paramType)
	assert.Equal(t, "", description)
}

func TestSSM_PathMatchesWholeLevels(t *testing.T) {
	p := newTestProvider(t)
	for _, name := range []string{"/app/one", "/app/sub/two", "/application/other", "/APP/x", "/a_b/one", "/axb/one"} {
		callOK(t, p, "PutParameter", `{"Name":"`+name+`","Value":"v","Type":"String"}`)
	}
	for body, want := range map[string][]string{
		`{"Path":"/app"}`:                   {"/app/one"},
		`{"Path":"/app/"}`:                  {"/app/one"},
		`{"Path":"/app","Recursive":true}`:  {"/app/one", "/app/sub/two"},
		`{"Path":"/a_b","Recursive":true}`:  {"/a_b/one"},
		`{"Path":"/a%","Recursive":true}`:   {},
		`{"Path":"/app/one"}`:               {},
		`{"Path":"/application"}`:           {"/application/other"},
		`{"Path":"/","Recursive":false}`:    {},
		`{"Path":"/APP","Recursive":false}`: {"/APP/x"},
	} {
		got := []string{}
		for _, param := range callOK(t, p, "GetParametersByPath", body)["Parameters"].([]any) {
			got = append(got, param.(map[string]any)["Name"].(string))
		}
		assert.Equal(t, want, got, body)
	}
}

func TestSSM_RecreatedParameterStartsAgain(t *testing.T) {
	p := newTestProvider(t)
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"old","Type":"String","Tags":[{"Key":"k","Value":"v"}]}`)
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"old2","Overwrite":true}`)
	callOK(t, p, "DeleteParameter", `{"Name":"/p"}`)
	assert.Equal(t, "ParameterNotFound", errorCode(t, p, "GetParameterHistory", `{"Name":"/p"}`))
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"new","Type":"String"}`)
	history := callOK(t, p, "GetParameterHistory", `{"Name":"/p"}`)["Parameters"].([]any)
	require.Len(t, history, 1)
	assert.Equal(t, "new", history[0].(map[string]any)["Value"])
	assert.Empty(t, callOK(t, p, "ListTagsForResource", `{"ResourceType":"Parameter","ResourceId":"/p"}`)["TagList"])

	assert.Equal(t, map[string]any{"DeletedParameters": []any{"/p"}, "InvalidParameters": []any{"/none"}},
		callOK(t, p, "DeleteParameters", `{"Names":["/p","/none","/p"]}`))
	assert.Equal(t, "ParameterNotFound", errorCode(t, p, "GetParameter", `{"Name":"/p"}`))
}

func TestSSM_Selectors(t *testing.T) {
	p := newTestProvider(t)
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"v1","Type":"String"}`)
	callOK(t, p, "PutParameter", `{"Name":"/p","Value":"v2","Overwrite":true}`)
	labelled := callOK(t, p, "LabelParameterVersion", `{"Name":"/p","ParameterVersion":1,"Labels":["prod","1x","awsx","a,b"]}`)
	assert.Equal(t, []any{"1x", "awsx", "a,b"}, labelled["InvalidLabels"])

	param := callOK(t, p, "GetParameter", `{"Name":"/p:1"}`)["Parameter"].(map[string]any)
	assert.Equal(t, []any{"/p", ":1", "v1", 1.0}, []any{param["Name"], param["Selector"], param["Value"], param["Version"]})
	assert.Equal(t, "v1", value(t, p, `{"Name":"/p:prod"}`))
	// A label is on one version, so labelling another moves it.
	callOK(t, p, "LabelParameterVersion", `{"Name":"/p","Labels":["prod"]}`)
	assert.Equal(t, "v2", value(t, p, `{"Name":"/p:prod"}`))

	batch := callOK(t, p, "GetParameters", `{"Names":["/p:1","/p:9","/none:1"]}`)
	assert.Equal(t, "v1", batch["Parameters"].([]any)[0].(map[string]any)["Value"])
	assert.Equal(t, []any{"/p:9", "/none:1"}, batch["InvalidParameters"])

	assert.Equal(t, "ParameterVersionNotFound", errorCode(t, p, "GetParameter", `{"Name":"/p:9"}`))
	assert.Equal(t, "ParameterNotFound", errorCode(t, p, "GetParameter", `{"Name":"/none:1"}`))
	assert.Equal(t, "ParameterVersionNotFound", errorCode(t, p, "LabelParameterVersion", `{"Name":"/p","ParameterVersion":9,"Labels":["x"]}`))
}

func TestSSM_SecureStringNeedsDecryption(t *testing.T) {
	p := newTestProvider(t)
	callOK(t, p, "PutParameter", `{"Name":"/s/p","Value":"secret","Type":"SecureString"}`)
	for target, body := range map[string]string{
		"GetParameter":        `{"Name":"/s/p"`,
		"GetParameters":       `{"Names":["/s/p"]`,
		"GetParametersByPath": `{"Path":"/s"`,
		"GetParameterHistory": `{"Name":"/s/p"`,
	} {
		read := func(body string) any {
			m := callOK(t, p, target, body)
			if param, ok := m["Parameter"].(map[string]any); ok {
				return param["Value"]
			}
			return m["Parameters"].([]any)[0].(map[string]any)["Value"]
		}
		assert.Equal(t, "secret", read(body+`,"WithDecryption":true}`), target)
		for _, hidden := range []any{read(body + `}`), read(body + `,"WithDecryption":false}`)} {
			assert.NotEmpty(t, hidden, target)
			assert.NotContains(t, hidden, "secret", target)
		}
	}
}

func TestSSM_UpgradeFromV1_8(t *testing.T) {
	dir := t.TempDir()
	old, err := sqlite.Open(filepath.Join(dir, "ssm", "ssm.db"), migrations[:2])
	require.NoError(t, err)
	for _, stmt := range []string{
		`INSERT INTO parameters (name, account_id, type, value, version, last_modified) VALUES ('/again','000000000000','String','new',1,9), ('/plain','000000000000','String','two',2,9)`,
		`INSERT INTO parameter_history (name, account_id, version, value, type, description, last_modified, labels) VALUES
			('/again','000000000000',1,'old','String','',1,''), ('/again','000000000000',2,'old2','String','',1,''),
			('/gone','000000000000',1,'x','String','',1,''),
			('/plain','000000000000',1,'one','String','',1,''), ('/plain','000000000000',2,'two','String','',9,'prod')`,
	} {
		_, err = old.DB().Exec(stmt)
		require.NoError(t, err)
	}
	require.NoError(t, old.Close())

	p := &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	history := callOK(t, p, "GetParameterHistory", `{"Name":"/again"}`)["Parameters"].([]any)
	require.Len(t, history, 1)
	assert.Equal(t, "new", history[0].(map[string]any)["Value"])
	assert.Equal(t, "ParameterNotFound", errorCode(t, p, "GetParameterHistory", `{"Name":"/gone"}`))
	assert.Equal(t, "one", value(t, p, `{"Name":"/plain:1"}`))
	assert.Equal(t, "two", value(t, p, `{"Name":"/plain:prod"}`))
}
