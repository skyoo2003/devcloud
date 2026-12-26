// SPDX-License-Identifier: Apache-2.0

package secretsmanager

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/skyoo2003/devcloud/internal/storage/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const rotatorARN = "arn:aws:lambda:us-east-1:000000000000:function:rotator"

// newRotatingProvider returns a provider whose Lambda service is step.
func newRotatingProvider(t *testing.T, step func(p *Provider, name, token string) bool) *Provider {
	t.Helper()
	p := &Provider{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path != "/2015-03-31/functions/rotator/invocations":
			w.WriteHeader(http.StatusNotFound)
		case r.Header.Get("X-Amz-Invocation-Type") == "DryRun":
			w.WriteHeader(http.StatusNoContent)
		default:
			var event map[string]string
			_ = json.NewDecoder(r.Body).Decode(&event)
			if !step(p, event["Step"], event["ClientRequestToken"]) {
				w.Header().Set("X-Amz-Function-Error", "Unhandled")
			}
		}
	}))
	t.Cleanup(server.Close)
	port := server.Listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: t.TempDir(), Options: map[string]any{"server_port": port}}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func TestSM_RotateSecretRunsTheFunction(t *testing.T) {
	var steps []string
	// This is what the rotation function templates of AWS do.
	p := newRotatingProvider(t, func(p *Provider, step, token string) bool {
		steps = append(steps, step)
		described := parseJSON(t, call(t, p, "DescribeSecret", `{"SecretId":"s"}`))
		assert.Equal(t, []any{"AWSPENDING"}, described["VersionIdsToStages"].(map[string]any)[token])
		pending := call(t, p, "GetSecretValue", `{"SecretId":"s","VersionId":"`+token+`","VersionStage":"AWSPENDING"}`)
		switch step {
		case "createSecret":
			assert.Contains(t, string(pending.Body), "ResourceNotFoundException")
			return call(t, p, "PutSecretValue", `{"SecretId":"s","ClientRequestToken":"`+token+`","SecretString":"new","VersionStages":["AWSPENDING"]}`).StatusCode == 200
		case "finishSecret":
			return call(t, p, "UpdateSecretVersionStage", `{"SecretId":"s","VersionStage":"AWSCURRENT","MoveToVersionId":"`+token+`","RemoveFromVersionId":"`+tokenA+`"}`).StatusCode == 200
		}
		assert.Equal(t, "new", parseJSON(t, pending)["SecretString"])
		return true
	})
	callOK(t, p, "CreateSecret", `{"Name":"s","SecretString":"old","ClientRequestToken":"`+tokenA+`"}`)
	rotated := callOK(t, p, "RotateSecret", `{"SecretId":"s","ClientRequestToken":"`+tokenB+`","RotationLambdaARN":"`+rotatorARN+`","RotationRules":{"AutomaticallyAfterDays":30}}`)
	assert.Equal(t, tokenB, rotated["VersionId"])
	p.rotationWG.Wait()

	assert.Equal(t, []string{"createSecret", "setSecret", "testSecret", "finishSecret"}, steps)
	assert.Equal(t, "new", callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretString"])
	assert.Equal(t, "old", callOK(t, p, "GetSecretValue", `{"SecretId":"s","VersionStage":"AWSPREVIOUS"}`)["SecretString"])

	// The same token again starts nothing.
	callOK(t, p, "RotateSecret", `{"SecretId":"s","ClientRequestToken":"`+tokenB+`"}`)
	p.rotationWG.Wait()
	assert.Len(t, steps, 4)
	described := callOK(t, p, "DescribeSecret", `{"SecretId":"s"}`)
	assert.Equal(t, rotatorARN, described["RotationLambdaARN"])
	assert.Equal(t, map[string]any{"AutomaticallyAfterDays": 30.0}, described["RotationRules"])
}

func TestSM_FailedRotationKeepsTheValue(t *testing.T) {
	putFirst := false
	p := newRotatingProvider(t, func(p *Provider, step, token string) bool {
		if step == "createSecret" && putFirst {
			return call(t, p, "PutSecretValue", `{"SecretId":"s","ClientRequestToken":"`+token+`","SecretString":"new","VersionStages":["AWSPENDING"]}`).StatusCode == 200
		}
		return false
	})
	callOK(t, p, "CreateSecret", `{"Name":"s","SecretString":"old"}`)
	callErr(t, p, "RotateSecret", `{"SecretId":"s"}`, "InvalidRequestException")
	callErr(t, p, "RotateSecret", `{"SecretId":"s","RotationLambdaARN":"`+rotatorARN+`-missing"}`, "AccessDeniedException")
	assert.Equal(t, false, callOK(t, p, "DescribeSecret", `{"SecretId":"s"}`)["RotationEnabled"])

	// Neither a delayed nor a failed rotation leaves an empty version.
	assert.NotContains(t, callOK(t, p, "RotateSecret", `{"SecretId":"s","RotateImmediately":false,"RotationLambdaARN":"`+rotatorARN+`"}`), "VersionId")
	callOK(t, p, "RotateSecret", `{"SecretId":"s"}`)
	p.rotationWG.Wait()
	assert.Len(t, callOK(t, p, "ListSecretVersionIds", `{"SecretId":"s","IncludeDeprecated":true}`)["Versions"], 1)
	assert.Equal(t, "old", callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretString"])

	// A new value that never became current blocks the next rotation.
	putFirst = true
	callOK(t, p, "RotateSecret", `{"SecretId":"s"}`)
	p.rotationWG.Wait()
	assert.Equal(t, "old", callOK(t, p, "GetSecretValue", `{"SecretId":"s"}`)["SecretString"])
	assert.Equal(t, "new", callOK(t, p, "GetSecretValue", `{"SecretId":"s","VersionStage":"AWSPENDING"}`)["SecretString"])
	callErr(t, p, "RotateSecret", `{"SecretId":"s"}`, "InvalidRequestException")
}

// Up to v1.8.0 every binary value was stored as base64 text, and RotateSecret
// put an empty version in front of the value.
func TestSM_UpgradeFromV1_8(t *testing.T) {
	dir := t.TempDir()
	old, err := sqlite.Open(filepath.Join(dir, "secretsmanager", "secretsmanager.db"), migrations[:3])
	require.NoError(t, err)
	for _, stmt := range []string{
		`INSERT INTO secrets (arn, name, account_id, created_at) VALUES ('a:bin','bin','000000000000',1), ('a:rot','rot','000000000000',1), ('a:none','none','000000000000',1)`,
		`INSERT INTO secret_versions (secret_arn, version_id, version_stages, secret_string, secret_binary, created_at) VALUES
			('a:bin', 'b1', 'AWSCURRENT', '', CAST('AAFoZWxsbw==' AS BLOB), 1),
			('a:rot', 'r1', 'AWSPREVIOUS', 'older', NULL, 1),
			('a:rot', 'r2', 'AWSPREVIOUS,mine', 'value', NULL, 1),
			('a:rot', 'r3', 'AWSPREVIOUS', '', NULL, 1),
			('a:rot', 'r4', 'AWSCURRENT', '', NULL, 1),
			('a:none', 'n1', 'AWSCURRENT', '', NULL, 1)`,
	} {
		_, err = old.DB().Exec(stmt)
		require.NoError(t, err)
	}
	require.NoError(t, old.Close())

	p := &Provider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: dir}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	assert.Equal(t, "AAFoZWxsbw==", callOK(t, p, "GetSecretValue", `{"SecretId":"bin"}`)["SecretBinary"])
	rotated := callOK(t, p, "GetSecretValue", `{"SecretId":"rot"}`)
	assert.Equal(t, "value", rotated["SecretString"])
	assert.Equal(t, []any{"mine", "AWSCURRENT"}, rotated["VersionStages"])
	assert.Equal(t, "older", callOK(t, p, "GetSecretValue", `{"SecretId":"rot","VersionStage":"AWSPREVIOUS"}`)["SecretString"])
	callErr(t, p, "GetSecretValue", `{"SecretId":"none"}`, "ResourceNotFoundException")
}
