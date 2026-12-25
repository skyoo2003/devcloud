// SPDX-License-Identifier: Apache-2.0

// internal/services/sfn/provider_test.go
package sfn

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestProvider(t *testing.T) *Provider {
	t.Helper()
	p := &Provider{}
	err := p.Init(plugin.PluginConfig{DataDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func callSFN(t *testing.T, p *Provider, action, body string) *plugin.Response {
	t.Helper()
	req := httptest.NewRequest("POST", "/", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/x-amz-json-1.0")
	req.Header.Set("X-Amz-Target", "AmazonStepFunctions."+action)
	resp, err := p.HandleRequest(context.Background(), "", req)
	require.NoError(t, err)
	return resp
}

func parseBody(t *testing.T, resp *plugin.Response) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(resp.Body, &m))
	return m
}

const passState = `{"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}`

// passDefinition is passState as the JSON string a request carries.
var passDefinition = strconv.Quote(passState)

// ---- Tests ----

func TestStateMachineCRUD(t *testing.T) {
	p := newTestProvider(t)

	// Create
	resp := callSFN(t, p, "CreateStateMachine", `{
		"name": "my-sm",
		"definition": `+passDefinition+`,
		"roleArn": "arn:aws:iam::000000000000:role/test",
		"type": "STANDARD"
	}`)
	assert.Equal(t, 200, resp.StatusCode)
	b := parseBody(t, resp)
	smARN, _ := b["stateMachineArn"].(string)
	assert.NotEmpty(t, smARN)

	// Describe
	resp2 := callSFN(t, p, "DescribeStateMachine", `{"stateMachineArn":"`+smARN+`"}`)
	assert.Equal(t, 200, resp2.StatusCode)
	b2 := parseBody(t, resp2)
	assert.Equal(t, "my-sm", b2["name"])
	assert.Equal(t, "STANDARD", b2["type"])
	assert.Equal(t, "ACTIVE", b2["status"])

	// List
	resp3 := callSFN(t, p, "ListStateMachines", `{}`)
	assert.Equal(t, 200, resp3.StatusCode)
	b3 := parseBody(t, resp3)
	sms, _ := b3["stateMachines"].([]any)
	assert.Len(t, sms, 1)

	// Update
	resp4 := callSFN(t, p, "UpdateStateMachine", `{
		"stateMachineArn":"`+smARN+`",
		"definition": "{\"StartAt\":\"B\",\"States\":{\"B\":{\"Type\":\"Succeed\"}}}"
	}`)
	assert.Equal(t, 200, resp4.StatusCode)

	// Verify updated definition
	resp5 := callSFN(t, p, "DescribeStateMachine", `{"stateMachineArn":"`+smARN+`"}`)
	b5 := parseBody(t, resp5)
	assert.Equal(t, `{"StartAt":"B","States":{"B":{"Type":"Succeed"}}}`, b5["definition"])

	// Delete
	resp6 := callSFN(t, p, "DeleteStateMachine", `{"stateMachineArn":"`+smARN+`"}`)
	assert.Equal(t, 200, resp6.StatusCode)

	// Verify deleted
	resp7 := callSFN(t, p, "DescribeStateMachine", `{"stateMachineArn":"`+smARN+`"}`)
	assert.Equal(t, 400, resp7.StatusCode)

	// Duplicate create
	resp8 := callSFN(t, p, "CreateStateMachine", `{"name":"dup-sm","definition":`+passDefinition+`,"roleArn":""}`)
	assert.Equal(t, 200, resp8.StatusCode)
	resp9 := callSFN(t, p, "CreateStateMachine", `{"name":"dup-sm","definition":`+passDefinition+`,"roleArn":""}`)
	assert.Equal(t, 400, resp9.StatusCode)
}

// storeV160Execution writes the row v1.6.0 stored for every StartExecution call.
func storeV160Execution(t *testing.T, p *Provider, smARN, name string) string {
	t.Helper()
	arn := strings.Replace(smARN, ":stateMachine:", ":execution:", 1) + ":" + name
	_, err := p.store.store.DB().Exec(
		`INSERT INTO executions (arn, name, state_machine, status, input, output, start_date, stop_date)
		 VALUES (?, ?, ?, 'SUCCEEDED', '{"key":"val"}', '{}', 1700000000, 1700000000)`, arn, name, smARN)
	require.NoError(t, err)
	return arn
}

func TestOperationsThatNeedAnExecutorDecline(t *testing.T) {
	p := newTestProvider(t)
	cr := callSFN(t, p, "CreateStateMachine", `{"name":"exec-sm","definition":`+passDefinition+`,"roleArn":""}`)
	smARN := parseBody(t, cr)["stateMachineArn"].(string)
	execARN := storeV160Execution(t, p, smARN, "old")
	act := callSFN(t, p, "CreateActivity", `{"name":"worker"}`)
	actARN := parseBody(t, act)["activityArn"].(string)

	for action, body := range map[string]string{
		"StartExecution":      `{"stateMachineArn":"` + smARN + `"}`,
		"StartSyncExecution":  `{"stateMachineArn":"` + smARN + `"}`,
		"TestState":           `{"definition":"{\"Type\":\"Fail\"}"}`,
		"RedriveExecution":    `{"executionArn":"` + execARN + `"}`,
		"StopExecution":       `{"executionArn":"` + execARN + `"}`,
		"GetExecutionHistory": `{"executionArn":"` + execARN + `"}`,
		"GetActivityTask":     `{"activityArn":"` + actARN + `"}`,
		"SendTaskSuccess":     `{"taskToken":"t","output":"{}"}`,
		"SendTaskFailure":     `{"taskToken":"t"}`,
		"SendTaskHeartbeat":   `{"taskToken":"t"}`,
		"DescribeMapRun":      `{"mapRunArn":"` + execARN + `"}`,
		"UpdateMapRun":        `{"mapRunArn":"` + execARN + `"}`,
	} {
		t.Run(action, func(t *testing.T) {
			resp := callSFN(t, p, action, body)
			// SDKs retry 500, 502, 503 and 504, but not 501.
			assert.Equal(t, 501, resp.StatusCode)
			b := parseBody(t, resp)
			assert.Equal(t, "NotImplemented", b["__type"])
			assert.Contains(t, b["message"], "executor")
		})
	}

	list := parseBody(t, callSFN(t, p, "ListExecutions", `{"stateMachineArn":"`+smARN+`"}`))
	execs, _ := list["executions"].([]any)
	require.Len(t, execs, 1, "a declined call must not store an execution")
	assert.Equal(t, "SUCCEEDED", execs[0].(map[string]any)["status"])
}

func TestExecutionsStoredByV160StayReadable(t *testing.T) {
	p := newTestProvider(t)
	cr := callSFN(t, p, "CreateStateMachine", `{"name":"old-sm","definition":`+passDefinition+`,"roleArn":""}`)
	smARN := parseBody(t, cr)["stateMachineArn"].(string)
	execARN := storeV160Execution(t, p, smARN, "e1")
	storeV160Execution(t, p, smARN, "e2")

	for filter, want := range map[string]int{"": 2, `,"statusFilter":"SUCCEEDED"`: 2, `,"statusFilter":"FAILED"`: 0} {
		resp := callSFN(t, p, "ListExecutions", `{"stateMachineArn":"`+smARN+`"`+filter+`}`)
		assert.Equal(t, 200, resp.StatusCode)
		execs, _ := parseBody(t, resp)["executions"].([]any)
		assert.Len(t, execs, want, filter)
	}

	resp := callSFN(t, p, "DescribeExecution", `{"executionArn":"`+execARN+`"}`)
	assert.Equal(t, 200, resp.StatusCode)
	b := parseBody(t, resp)
	assert.Equal(t, "SUCCEEDED", b["status"])
	assert.Equal(t, `{"key":"val"}`, b["input"])

	resp = callSFN(t, p, "DescribeStateMachineForExecution", `{"executionArn":"`+execARN+`"}`)
	assert.Equal(t, 200, resp.StatusCode)
	assert.Equal(t, smARN, parseBody(t, resp)["stateMachineArn"])
}

func TestDefinitionValidation(t *testing.T) {
	const leaf = `{"StartAt":"X","States":{"X":{"Type":"Succeed"}}}`
	const brokenLeaf = `{"StartAt":"X","States":{"X":{"Type":"Pass","Next":"Outer"}}}`
	cases := []struct {
		name, definition string
		valid            bool
	}{
		{"every state type in JSONPath", `{"StartAt":"T","States":{
			"T":{"Type":"Task","Resource":"arn:aws:states:::sqs:sendMessage","Parameters":{"MessageBody.$":"$.m"},"Catch":[{"ErrorEquals":["States.ALL"],"Next":"F"}],"Next":"P"},
			"P":{"Type":"Pass","Result":{"Next":"data, not a target"},"Next":"W"},
			"W":{"Type":"Wait","SecondsPath":"$.s","Next":"C"},
			"C":{"Type":"Choice","Choices":[{"And":[{"Variable":"$.a","NumericEquals":1},{"Variable":"$.b","IsPresent":true}],"Next":"PA"},{"Variable":"$.a","NumericEquals":2,"Next":"M"}],"Default":"S"},
			"PA":{"Type":"Parallel","Branches":[` + leaf + `,` + leaf + `],"Next":"M"},
			"M":{"Type":"Map","ItemsPath":"$.i","ItemProcessor":{"ProcessorConfig":{"Mode":"INLINE"},"StartAt":"X","States":{"X":{"Type":"Pass","End":true}}},"Next":"L"},
			"L":{"Type":"Map","Iterator":` + leaf + `,"End":true},
			"S":{"Type":"Succeed"},
			"F":{"Type":"Fail","ErrorPath":"$.e"}}}`, true},
		{"JSONata", `{"QueryLanguage":"JSONata","StartAt":"C","States":{
			"C":{"Type":"Choice","Choices":[{"Condition":"{% $states.input.a = 1 %}","Next":"T"}]},
			"T":{"Type":"Task","Resource":"arn:aws:states:::lambda:invoke","Arguments":{"FunctionName":"f"},"Output":"{% $states.result %}","End":true}}}`, true},
		{"End false beside Next", `{"StartAt":"A","States":{"A":{"Type":"Pass","End":false,"Next":"B"},"B":{"Type":"Succeed"}}}`, true},

		{"not JSON", `{`, false},
		{"trailing data", passState + `}`, false},
		{"not an object", `[]`, false},
		{"null", `null`, false},
		{"empty object", `{}`, false},
		{"no StartAt", `{"States":{"A":{"Type":"Succeed"}}}`, false},
		{"StartAt names no state", `{"StartAt":"B","States":{"A":{"Type":"Succeed"}}}`, false},
		{"empty States", `{"StartAt":"A","States":{}}`, false},
		{"field names are case-sensitive", `{"startAt":"A","states":{"A":{"type":"Succeed"}}}`, false},
		{"state is not an object", `{"StartAt":"A","States":{"A":"Pass"}}`, false},
		{"no Type", `{"StartAt":"A","States":{"A":{"End":true}}}`, false},
		{"unknown Type", `{"StartAt":"A","States":{"A":{"Type":"Loop","End":true}}}`, false},
		{"Next names no state", `{"StartAt":"A","States":{"A":{"Type":"Pass","Next":"B"}}}`, false},
		{"neither Next nor End", `{"StartAt":"A","States":{"A":{"Type":"Pass"}}}`, false},
		{"End is not a boolean", `{"StartAt":"A","States":{"A":{"Type":"Pass","End":"true"}}}`, false},
		{"Choice without Choices", `{"StartAt":"A","States":{"A":{"Type":"Choice","Default":"B"},"B":{"Type":"Succeed"}}}`, false},
		{"Choice rule without Next", `{"StartAt":"A","States":{"A":{"Type":"Choice","Choices":[{"Variable":"$.a","IsNull":true}]}}}`, false},
		{"Choice rule Next names no state", `{"StartAt":"A","States":{"A":{"Type":"Choice","Choices":[{"Variable":"$.a","IsNull":true,"Next":"B"}]}}}`, false},
		{"Default names no state", `{"StartAt":"A","States":{"A":{"Type":"Choice","Choices":[{"Variable":"$.a","IsNull":true,"Next":"S"}],"Default":"B"},"S":{"Type":"Succeed"}}}`, false},
		{"Catch Next names no state", `{"StartAt":"A","States":{"A":{"Type":"Task","Resource":"r","Catch":[{"ErrorEquals":["States.ALL"],"Next":"B"}],"End":true}}}`, false},
		{"Parallel without Branches", `{"StartAt":"A","States":{"A":{"Type":"Parallel","End":true}}}`, false},
		{"Parallel branch leaves its scope", `{"StartAt":"Outer","States":{"Outer":{"Type":"Parallel","Branches":[` + leaf + `,` + brokenLeaf + `],"End":true}}}`, false},
		{"Map without a processor", `{"StartAt":"A","States":{"A":{"Type":"Map","End":true}}}`, false},
		{"Map processor leaves its scope", `{"StartAt":"Outer","States":{"Outer":{"Type":"Map","ItemProcessor":` + brokenLeaf + `,"End":true}}}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newTestProvider(t)
			def, err := json.Marshal(tc.definition)
			require.NoError(t, err)
			cr := callSFN(t, p, "CreateStateMachine", `{"name":"base","definition":`+passDefinition+`,"roleArn":"r"}`)
			smARN := parseBody(t, cr)["stateMachineArn"].(string)

			validated := parseBody(t, callSFN(t, p, "ValidateStateMachineDefinition", `{"definition":`+string(def)+`}`))
			diagnostics, _ := validated["diagnostics"].([]any)
			created := callSFN(t, p, "CreateStateMachine", `{"name":"new","definition":`+string(def)+`,"roleArn":"r"}`)
			updated := callSFN(t, p, "UpdateStateMachine", `{"stateMachineArn":"`+smARN+`","definition":`+string(def)+`}`)
			stored := parseBody(t, callSFN(t, p, "DescribeStateMachine", `{"stateMachineArn":"`+smARN+`"}`))["definition"]

			if tc.valid {
				assert.Equal(t, "OK", validated["result"], validated)
				assert.Empty(t, diagnostics)
				assert.Equal(t, 200, created.StatusCode, string(created.Body))
				assert.Equal(t, 200, updated.StatusCode, string(updated.Body))
				assert.Equal(t, tc.definition, stored)
				return
			}
			assert.Equal(t, "FAIL", validated["result"])
			require.Len(t, diagnostics, 1)
			d := diagnostics[0].(map[string]any)
			assert.Equal(t, "ERROR", d["severity"])
			assert.NotEmpty(t, d["code"])
			assert.NotEmpty(t, d["message"])
			for _, resp := range []*plugin.Response{created, updated} {
				assert.Equal(t, 400, resp.StatusCode)
				assert.Equal(t, "InvalidDefinition", parseBody(t, resp)["__type"])
			}
			assert.Equal(t, passState, stored, "a rejected update must not change the definition")
		})
	}
}

func TestCreateStateMachineNeedsADefinition(t *testing.T) {
	p := newTestProvider(t)
	resp := callSFN(t, p, "CreateStateMachine", `{"name":"none","roleArn":"r"}`)
	assert.Equal(t, 400, resp.StatusCode)
	assert.Equal(t, "InvalidDefinition", parseBody(t, resp)["__type"])
}

func TestUpdateRoleOfStateMachineStoredWithAnInvalidDefinition(t *testing.T) {
	p := newTestProvider(t)
	cr := callSFN(t, p, "CreateStateMachine", `{"name":"old","definition":`+passDefinition+`,"roleArn":"r"}`)
	smARN := parseBody(t, cr)["stateMachineArn"].(string)
	// v1.6.0 accepted any definition.
	_, err := p.store.store.DB().Exec(`UPDATE state_machines SET definition = '{}'`)
	require.NoError(t, err)

	resp := callSFN(t, p, "UpdateStateMachine", `{"stateMachineArn":"`+smARN+`","roleArn":"r2"}`)
	assert.Equal(t, 200, resp.StatusCode)
	b := parseBody(t, callSFN(t, p, "DescribeStateMachine", `{"stateMachineArn":"`+smARN+`"}`))
	assert.Equal(t, "r2", b["roleArn"])
	assert.Equal(t, "{}", b["definition"])
}

func TestActivityCRUD(t *testing.T) {
	p := newTestProvider(t)

	// Create
	resp := callSFN(t, p, "CreateActivity", `{"name":"my-activity"}`)
	assert.Equal(t, 200, resp.StatusCode)
	b := parseBody(t, resp)
	actARN, _ := b["activityArn"].(string)
	assert.NotEmpty(t, actARN)
	assert.Contains(t, actARN, "my-activity")

	// Describe
	resp2 := callSFN(t, p, "DescribeActivity", `{"activityArn":"`+actARN+`"}`)
	assert.Equal(t, 200, resp2.StatusCode)
	b2 := parseBody(t, resp2)
	assert.Equal(t, "my-activity", b2["name"])

	// List
	resp3 := callSFN(t, p, "ListActivities", `{}`)
	assert.Equal(t, 200, resp3.StatusCode)
	b3 := parseBody(t, resp3)
	acts, _ := b3["activities"].([]any)
	assert.Len(t, acts, 1)

	// Delete
	resp5 := callSFN(t, p, "DeleteActivity", `{"activityArn":"`+actARN+`"}`)
	assert.Equal(t, 200, resp5.StatusCode)

	// Verify deleted
	resp6 := callSFN(t, p, "DescribeActivity", `{"activityArn":"`+actARN+`"}`)
	assert.Equal(t, 400, resp6.StatusCode)
}

func TestStateMachineAliasCRUD(t *testing.T) {
	p := newTestProvider(t)

	// Create SM and publish version
	cr := callSFN(t, p, "CreateStateMachine", `{"name":"alias-sm","definition":`+passDefinition+`,"roleArn":""}`)
	smARN := parseBody(t, cr)["stateMachineArn"].(string)

	pvr := callSFN(t, p, "PublishStateMachineVersion", `{"stateMachineArn":"`+smARN+`"}`)
	assert.Equal(t, 200, pvr.StatusCode)
	pvb := parseBody(t, pvr)
	versionARN, _ := pvb["stateMachineVersionArn"].(string)
	assert.NotEmpty(t, versionARN)

	// Create alias
	createBody := `{
		"name":"prod",
		"routingConfiguration":[{"stateMachineVersionArn":"` + versionARN + `","weight":100}]
	}`
	resp := callSFN(t, p, "CreateStateMachineAlias", createBody)
	assert.Equal(t, 200, resp.StatusCode)
	b := parseBody(t, resp)
	aliasARN, _ := b["stateMachineAliasArn"].(string)
	assert.NotEmpty(t, aliasARN)

	// Describe alias
	resp2 := callSFN(t, p, "DescribeStateMachineAlias", `{"stateMachineAliasArn":"`+aliasARN+`"}`)
	assert.Equal(t, 200, resp2.StatusCode)
	b2 := parseBody(t, resp2)
	assert.Equal(t, "prod", b2["name"])

	// List aliases
	resp3 := callSFN(t, p, "ListStateMachineAliases", `{"stateMachineArn":"`+smARN+`"}`)
	assert.Equal(t, 200, resp3.StatusCode)
	b3 := parseBody(t, resp3)
	aliases, _ := b3["stateMachineAliases"].([]any)
	assert.Len(t, aliases, 1)

	// Update alias
	resp4 := callSFN(t, p, "UpdateStateMachineAlias", `{
		"stateMachineAliasArn":"`+aliasARN+`",
		"description":"updated desc"
	}`)
	assert.Equal(t, 200, resp4.StatusCode)

	// Delete alias
	resp5 := callSFN(t, p, "DeleteStateMachineAlias", `{"stateMachineAliasArn":"`+aliasARN+`"}`)
	assert.Equal(t, 200, resp5.StatusCode)

	// Verify deleted
	resp6 := callSFN(t, p, "DescribeStateMachineAlias", `{"stateMachineAliasArn":"`+aliasARN+`"}`)
	assert.Equal(t, 404, resp6.StatusCode)
}

func TestTags(t *testing.T) {
	p := newTestProvider(t)

	// Create SM
	cr := callSFN(t, p, "CreateStateMachine", `{"name":"tag-sm","definition":`+passDefinition+`,"roleArn":""}`)
	smARN := parseBody(t, cr)["stateMachineArn"].(string)

	// TagResource
	resp := callSFN(t, p, "TagResource", `{
		"resourceArn":"`+smARN+`",
		"tags":[{"key":"env","value":"test"},{"key":"team","value":"platform"}]
	}`)
	assert.Equal(t, 200, resp.StatusCode)

	// ListTagsForResource
	resp2 := callSFN(t, p, "ListTagsForResource", `{"resourceArn":"`+smARN+`"}`)
	assert.Equal(t, 200, resp2.StatusCode)
	b2 := parseBody(t, resp2)
	tags, _ := b2["tags"].([]any)
	assert.Len(t, tags, 2)

	// UntagResource
	resp3 := callSFN(t, p, "UntagResource", `{"resourceArn":"`+smARN+`","tagKeys":["env"]}`)
	assert.Equal(t, 200, resp3.StatusCode)

	// Verify one tag removed
	resp4 := callSFN(t, p, "ListTagsForResource", `{"resourceArn":"`+smARN+`"}`)
	b4 := parseBody(t, resp4)
	tags4, _ := b4["tags"].([]any)
	assert.Len(t, tags4, 1)
	tag0, _ := tags4[0].(map[string]any)
	assert.Equal(t, "team", tag0["key"])
}
