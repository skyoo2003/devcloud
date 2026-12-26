// SPDX-License-Identifier: Apache-2.0

// internal/services/secretsmanager/provider_test.go
package secretsmanager

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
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
	req.Header.Set("X-Amz-Target", "secretsmanager."+target)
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

func TestSM_CreateSecret(t *testing.T) {
	p := newTestProvider(t)
	resp := call(t, p, "CreateSecret", `{"Name":"my-secret","SecretString":"supersecret"}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	assert.Contains(t, m["ARN"].(string), "my-secret")
}

func TestSM_GetSecretValue(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"get-secret","SecretString":"hello"}`)
	resp := call(t, p, "GetSecretValue", `{"SecretId":"get-secret"}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	assert.Equal(t, "hello", m["SecretString"])
}

func TestSM_PutSecretValue_Rotation(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"rotate-secret","SecretString":"v1"}`)
	call(t, p, "PutSecretValue", `{"SecretId":"rotate-secret","SecretString":"v2"}`)

	// AWSCURRENT should be v2.
	resp := call(t, p, "GetSecretValue", `{"SecretId":"rotate-secret"}`)
	m := parseJSON(t, resp)
	assert.Equal(t, "v2", m["SecretString"])

	// AWSPREVIOUS should be v1.
	prevResp := call(t, p, "GetSecretValue", `{"SecretId":"rotate-secret","VersionStage":"AWSPREVIOUS"}`)
	pm := parseJSON(t, prevResp)
	assert.Equal(t, "v1", pm["SecretString"])
}

func TestSM_DeleteSecret(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"del-secret","SecretString":"bye"}`)
	resp := call(t, p, "DeleteSecret", `{"SecretId":"del-secret"}`)
	assert.Equal(t, 200, resp.StatusCode)

	list := call(t, p, "ListSecrets", `{}`)
	lm := parseJSON(t, list)
	assert.Len(t, lm["SecretList"], 0)
}

func TestSM_ListSecrets(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"sec-a","SecretString":"a"}`)
	call(t, p, "CreateSecret", `{"Name":"sec-b","SecretString":"b"}`)
	resp := call(t, p, "ListSecrets", `{}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	assert.Len(t, m["SecretList"], 2)
}

func TestSM_DescribeSecret(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"desc-secret","Description":"a test secret","SecretString":"x"}`)
	resp := call(t, p, "DescribeSecret", `{"SecretId":"desc-secret"}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	assert.Equal(t, "a test secret", m["Description"])
}

func TestSM_UntagResource(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"untag-secret","SecretString":"x"}`)
	call(t, p, "TagResource", `{"SecretId":"untag-secret","Tags":[{"Key":"env","Value":"test"},{"Key":"app","Value":"myapp"}]}`)
	call(t, p, "UntagResource", `{"SecretId":"untag-secret","TagKeys":["env"]}`)
	resp := call(t, p, "DescribeSecret", `{"SecretId":"untag-secret"}`)
	m := parseJSON(t, resp)
	tags, _ := m["Tags"].([]any)
	for _, raw := range tags {
		t2 := raw.(map[string]any)
		assert.NotEqual(t, "env", t2["Key"])
	}
}

func TestSM_GetRandomPassword(t *testing.T) {
	p := newTestProvider(t)
	resp := call(t, p, "GetRandomPassword", `{"PasswordLength":16}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	pw, _ := m["RandomPassword"].(string)
	assert.Len(t, pw, 16)
}

func TestSM_BatchGetSecretValue(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"batch-1","SecretString":"v1"}`)
	call(t, p, "CreateSecret", `{"Name":"batch-2","SecretString":"v2"}`)
	resp := call(t, p, "BatchGetSecretValue", `{"SecretIdList":["batch-1","batch-2"]}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	vals, _ := m["SecretValues"].([]any)
	assert.Len(t, vals, 2)
	found := map[string]string{}
	for _, raw := range vals {
		item := raw.(map[string]any)
		found[item["Name"].(string)] = item["SecretString"].(string)
	}
	assert.Equal(t, "v1", found["batch-1"])
	assert.Equal(t, "v2", found["batch-2"])
}

func TestSM_ListSecretVersionIds(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"ver-secret","SecretString":"v1"}`)
	call(t, p, "PutSecretValue", `{"SecretId":"ver-secret","SecretString":"v2"}`)
	resp := call(t, p, "ListSecretVersionIds", `{"SecretId":"ver-secret"}`)
	assert.Equal(t, 200, resp.StatusCode)
	m := parseJSON(t, resp)
	versions, _ := m["Versions"].([]any)
	assert.GreaterOrEqual(t, len(versions), 2)
}

func TestSM_ResourcePolicy(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"rp-secret","SecretString":"s"}`)
	// Use properly escaped JSON string within the outer JSON.
	putResp := call(t, p, "PutResourcePolicy", `{"SecretId":"rp-secret","ResourcePolicy":"{\"Version\":\"2012-10-17\",\"Statement\":[]}"}`)
	assert.Equal(t, 200, putResp.StatusCode)

	getResp := call(t, p, "GetResourcePolicy", `{"SecretId":"rp-secret"}`)
	gm := parseJSON(t, getResp)
	assert.Contains(t, gm["ResourcePolicy"], "2012-10-17")

	delResp := call(t, p, "DeleteResourcePolicy", `{"SecretId":"rp-secret"}`)
	assert.Equal(t, 200, delResp.StatusCode)

	valResp := call(t, p, "ValidateResourcePolicy", `{"ResourcePolicy":"{\"Version\":\"2012-10-17\",\"Statement\":[]}"}`)
	vm := parseJSON(t, valResp)
	assert.Equal(t, true, vm["PolicyValidationPassed"])
}

func TestSM_UpdateSecretVersionStage(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "CreateSecret", `{"Name":"stage-secret","SecretString":"v1"}`)
	putResp := call(t, p, "PutSecretValue", `{"SecretId":"stage-secret","SecretString":"v2"}`)
	pm := parseJSON(t, putResp)
	v2ID := pm["VersionId"].(string)

	stageResp := call(t, p, "UpdateSecretVersionStage", `{"SecretId":"stage-secret","VersionStage":"mine","MoveToVersionId":"`+v2ID+`"}`)
	assert.Equal(t, 200, stageResp.StatusCode)
}

func TestDeleteSecret_ForceFreesTheName(t *testing.T) {
	p := newTestProvider(t)
	call(t, p, "secretsmanager.CreateSecret", `{"Name":"s","SecretString":"x"}`)
	assert.NotContains(t, string(call(t, p, "secretsmanager.GetResourcePolicy", `{"SecretId":"s"}`).Body), "ResourcePolicy")

	call(t, p, "secretsmanager.DeleteSecret", `{"SecretId":"s"}`)
	assert.Contains(t, string(call(t, p, "secretsmanager.DescribeSecret", `{"SecretId":"s"}`).Body), "DeletedDate")

	require.Equal(t, 200, call(t, p, "secretsmanager.DeleteSecret", `{"SecretId":"s","ForceDeleteWithoutRecovery":true}`).StatusCode)
	assert.Equal(t, 400, call(t, p, "secretsmanager.DescribeSecret", `{"SecretId":"s"}`).StatusCode)
	assert.Equal(t, 200, call(t, p, "secretsmanager.CreateSecret", `{"Name":"s","SecretString":"y"}`).StatusCode)
}

const (
	tokenA = "aaaaaaaa-0000-0000-0000-000000000001"
	tokenB = "bbbbbbbb-0000-0000-0000-000000000002"
	tokenC = "cccccccc-0000-0000-0000-000000000003"
)

func callOK(t *testing.T, p *Provider, target, body string) map[string]any {
	t.Helper()
	resp := call(t, p, target, body)
	require.Equal(t, 200, resp.StatusCode, string(resp.Body))
	return parseJSON(t, resp)
}

func callErr(t *testing.T, p *Provider, target, body, code string) {
	t.Helper()
	resp := call(t, p, target, body)
	require.Equal(t, 400, resp.StatusCode, string(resp.Body))
	require.Equal(t, code, parseJSON(t, resp)["__type"], string(resp.Body))
}

func TestSM_BinaryReadsBack(t *testing.T) {
	p := newTestProvider(t)
	const value, next = "AAFoZWxsbw==", "/////w==" // b"\x00\x01hello", b"\xff\xff\xff\xff"
	callOK(t, p, "CreateSecret", `{"Name":"s","SecretBinary":"`+value+`"}`)
	assert.Equal(t, value, callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretBinary"])
	callOK(t, p, "PutSecretValue", `{"SecretId":"s","SecretBinary":"`+next+`"}`)
	values := callOK(t, p, "BatchGetSecretValue", `{"SecretIdList":["s"]}`)["SecretValues"].([]any)
	assert.Equal(t, next, values[0].(map[string]any)["SecretBinary"])
	callErr(t, p, "PutSecretValue", `{"SecretId":"s","SecretBinary":"not base64!"}`, "InvalidParameterException")
}

func TestSM_UpdateSecretStoresTheValue(t *testing.T) {
	p := newTestProvider(t)
	callOK(t, p, "CreateSecret", `{"Name":"s","SecretString":"one","Description":"d"}`)
	updated := callOK(t, p, "UpdateSecret", `{"SecretId":"s","SecretString":"two","ClientRequestToken":"`+tokenA+`"}`)
	assert.Equal(t, tokenA, updated["VersionId"])
	assert.Equal(t, "two", callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretString"])
	assert.Equal(t, "one", callOK(t, p, "GetSecretValue", `{"SecretId":"s","VersionStage":"AWSPREVIOUS"}`)["SecretString"])

	// Without a value, only the metadata changes. An absent field stays.
	assert.NotContains(t, callOK(t, p, "UpdateSecret", `{"SecretId":"s","KmsKeyId":"k"}`), "VersionId")
	described := callOK(t, p, "DescribeSecret", `{"SecretId":"s"}`)
	assert.Equal(t, "d", described["Description"])
	assert.Len(t, described["VersionIdsToStages"], 2)
	callOK(t, p, "UpdateSecret", `{"SecretId":"s","Description":""}`)
	assert.Equal(t, "", callOK(t, p, "DescribeSecret", `{"SecretId":"s"}`)["Description"])

	// A refused value leaves the metadata alone.
	callErr(t, p, "UpdateSecret", `{"SecretId":"s","Description":"new","SecretString":"x","ClientRequestToken":"`+tokenA+`"}`, "ResourceExistsException")
	assert.Equal(t, "", callOK(t, p, "DescribeSecret", `{"SecretId":"s"}`)["Description"])
}

func TestSM_PutSecretValueStagesAndToken(t *testing.T) {
	p := newTestProvider(t)
	assert.Equal(t, tokenA, callOK(t, p, "CreateSecret", `{"Name":"s","SecretString":"one","ClientRequestToken":"`+tokenA+`"}`)["VersionId"])
	put := `{"SecretId":"s","SecretString":"two","ClientRequestToken":"` + tokenB + `","VersionStages":["AWSPENDING"]}`
	first := callOK(t, p, "PutSecretValue", put)
	assert.Equal(t, tokenB, first["VersionId"])
	assert.Equal(t, []any{"AWSPENDING"}, first["VersionStages"])
	assert.Equal(t, "one", callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretString"])
	assert.Equal(t, "two", callOK(t, p, "GetSecretValue", `{"SecretId":"s","VersionStage":"AWSPENDING"}`)["SecretString"])

	// The same token with the same value does nothing; another value is refused.
	callOK(t, p, "PutSecretValue", put)
	callErr(t, p, "PutSecretValue", strings.Replace(put, "two", "three", 1), "ResourceExistsException")
	assert.Len(t, callOK(t, p, "ListSecretVersionIds", `{"SecretId":"s","IncludeDeprecated":true}`)["Versions"], 2)

	// A stage name is matched whole.
	callErr(t, p, "GetSecretValue", `{"SecretId":"s","VersionStage":"PENDING"}`, "ResourceNotFoundException")
	callErr(t, p, "GetSecretValue", `{"SecretId":"s","VersionId":"`+tokenA+`","VersionStage":"AWSPENDING"}`, "InvalidRequestException")

	move := `{"SecretId":"s","VersionStage":"AWSCURRENT","MoveToVersionId":"` + tokenB + `"`
	callErr(t, p, "UpdateSecretVersionStage", move+`}`, "InvalidParameterException")
	callErr(t, p, "UpdateSecretVersionStage", move+`,"RemoveFromVersionId":"`+tokenB+`"}`, "InvalidParameterException")
	callOK(t, p, "UpdateSecretVersionStage", move+`,"RemoveFromVersionId":"`+tokenA+`"}`)
	assert.Equal(t, map[string]any{
		tokenA: []any{"AWSPREVIOUS"},
		tokenB: []any{"AWSPENDING", "AWSCURRENT"},
	}, callOK(t, p, "DescribeSecret", `{"SecretId":"s"}`)["VersionIdsToStages"])
	assert.Equal(t, "two", callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretString"])
	callErr(t, p, "UpdateSecretVersionStage", `{"SecretId":"s","VersionStage":"AWSCURRENT","RemoveFromVersionId":"`+tokenB+`"}`, "InvalidParameterException")

	// Only one version holds AWSPREVIOUS.
	callOK(t, p, "PutSecretValue", `{"SecretId":"s","SecretString":"three","ClientRequestToken":"`+tokenC+`"}`)
	assert.Equal(t, map[string]any{
		tokenB: []any{"AWSPENDING", "AWSPREVIOUS"},
		tokenC: []any{"AWSCURRENT"},
	}, callOK(t, p, "DescribeSecret", `{"SecretId":"s"}`)["VersionIdsToStages"])
}

func TestSM_NoEmptyVersion(t *testing.T) {
	p := newTestProvider(t)
	assert.NotContains(t, callOK(t, p, "CreateSecret", `{"Name":"s"}`), "VersionId")
	callErr(t, p, "GetSecretValue", `{"SecretId":"s"}`, "ResourceNotFoundException")
	callErr(t, p, "PutSecretValue", `{"SecretId":"s"}`, "InvalidRequestException")
	callErr(t, p, "PutSecretValue", `{"SecretId":"s","SecretString":""}`, "ValidationException")
	callErr(t, p, "PutSecretValue", `{"SecretId":"s","SecretString":"a","SecretBinary":"YQ=="}`, "InvalidParameterException")
	// The first version is current whatever stages the caller names.
	callOK(t, p, "PutSecretValue", `{"SecretId":"s","SecretString":"one","VersionStages":["mine"]}`)
	assert.Equal(t, "one", callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretString"])

	callOK(t, p, "DeleteSecret", `{"SecretId":"s"}`)
	callErr(t, p, "GetSecretValue", `{"SecretId":"s"}`, "InvalidRequestException")
	callErr(t, p, "PutSecretValue", `{"SecretId":"s","SecretString":"two"}`, "InvalidRequestException")
	callErr(t, p, "UpdateSecret", `{"SecretId":"s","SecretString":"two"}`, "InvalidRequestException")
	failed := callOK(t, p, "BatchGetSecretValue", `{"SecretIdList":["s","missing"]}`)["Errors"].([]any)
	assert.Equal(t, "InvalidRequestException", failed[0].(map[string]any)["ErrorCode"])
	assert.Equal(t, "ResourceNotFoundException", failed[1].(map[string]any)["ErrorCode"])
}
