// SPDX-License-Identifier: Apache-2.0

package lambda

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/require"
)

const functionsPath = "/2015-03-31/functions"

func createWithRuntime(t *testing.T, p *LambdaProvider, name, runtime string, env map[string]string) *plugin.Response {
	t.Helper()
	return handleLambda(t, p, http.MethodPost, functionsPath, map[string]any{
		"FunctionName": name,
		"Runtime":      runtime,
		"Handler":      "index.handler",
		"Role":         "arn:aws:iam::000000000000:role/r",
		"Code":         map[string]string{"ZipFile": base64.StdEncoding.EncodeToString(handlerZIP(t, "def handler(e, c): return e"))},
		"Environment":  map[string]any{"Variables": env},
	})
}

func jsonBody(t *testing.T, resp *plugin.Response) map[string]any {
	t.Helper()
	var v map[string]any
	require.NoError(t, json.Unmarshal(resp.Body, &v), string(resp.Body))
	return v
}

// invokeRecordingCreate invokes the function with a stand-in container CLI and
// returns the arguments the container was created with.
func invokeRecordingCreate(t *testing.T, p *LambdaProvider, name string) []string {
	t.Helper()
	var create []string
	p.runtime.(*Runtime).docker = func(_ context.Context, input []byte, args ...string) ([]byte, error) {
		if args[0] == "create" {
			create = args
			return []byte("test-container"), nil
		}
		if args[0] == "exec" && len(input) > 0 {
			return []byte(`{"success":true,"payload":"{}"}`), nil
		}
		return nil, nil
	}
	resp := handleLambda(t, p, http.MethodPost, functionsPath+"/"+name+"/invocations", map[string]any{})
	require.Equal(t, http.StatusOK, resp.StatusCode, string(resp.Body))
	return create
}

func TestFunctionGetsLocalEndpoint(t *testing.T) {
	const local = "http://host.docker.internal:5858"
	for _, tc := range []struct {
		name, override string
		env            map[string]string
		want           string
	}{
		{name: "default", want: local},
		{name: "server override", override: "http://devcloud:4747", want: "http://devcloud:4747"},
		{name: "function setting wins", override: "http://devcloud:4747", env: map[string]string{"AWS_ENDPOINT_URL": "http://mine:1"}, want: "http://mine:1"},
		// An SDK reads an empty value as "not set" and calls real AWS.
		{name: "empty function setting", env: map[string]string{"AWS_ENDPOINT_URL": ""}, want: local},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DEVCLOUD_LAMBDA_ENDPOINT_URL", tc.override)
			p := &LambdaProvider{}
			require.NoError(t, p.Init(plugin.PluginConfig{DataDir: t.TempDir(), Options: map[string]any{"server_port": 5858}}))
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			require.Equal(t, http.StatusCreated, createWithRuntime(t, p, "f", "python3.12", tc.env).StatusCode)

			var got []string
			for _, arg := range invokeRecordingCreate(t, p, "f") {
				if strings.HasPrefix(arg, "AWS_ENDPOINT_URL=") {
					got = append(got, arg)
				}
			}
			require.Equal(t, []string{"AWS_ENDPOINT_URL=" + tc.want}, got)

			// The injected address is not part of the function's configuration.
			cfg := jsonBody(t, handleLambda(t, p, http.MethodGet, functionsPath+"/f", nil))["Configuration"].(map[string]any)
			vars := cfg["Environment"].(map[string]any)["Variables"].(map[string]any)
			require.Len(t, vars, len(tc.env))
		})
	}
}

func TestRuntimeImages(t *testing.T) {
	p := newTestLambdaProvider(t)
	for runtime, image := range map[string]string{
		"python3.8":  "python:3.8",
		"python3.9":  "python:3.9",
		"python3.10": "python:3.10",
		"python3.11": "python:3.11",
		"python3.12": "python:3.12",
		"python3.13": "python:3.13",
		"python3.14": "python:3.14",
		"python3.15": "python:3.15",
		"nodejs18.x": "nodejs:18",
		"nodejs20.x": "nodejs:20",
		"nodejs22.x": "nodejs:22",
		"nodejs24.x": "nodejs:24",
		"nodejs26.x": "nodejs:26",
	} {
		name := strings.ReplaceAll(runtime, ".", "-")
		require.Equal(t, http.StatusCreated, createWithRuntime(t, p, name, runtime, nil).StatusCode, runtime)
		require.Contains(t, invokeRecordingCreate(t, p, name), "public.ecr.aws/lambda/"+image)
	}
}

func TestUnknownRuntimeIsRejected(t *testing.T) {
	p := newTestLambdaProvider(t)
	// AWS no longer creates functions on nodejs14.x and go1.x.
	for _, runtime := range []string{"no-such-runtime", "python3.99", "nodejs14.x", "go1.x"} {
		resp := createWithRuntime(t, p, "bad", runtime, nil)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, runtime)
		require.Equal(t, "InvalidParameterValueException", resp.Headers["X-Amzn-Errortype"])
	}
	require.Equal(t, http.StatusNotFound, handleLambda(t, p, http.MethodGet, functionsPath+"/bad", nil).StatusCode)

	require.Equal(t, http.StatusCreated, createWithRuntime(t, p, "ok", "python3.12", nil).StatusCode)
	update := func(runtime string) *plugin.Response {
		return handleLambda(t, p, http.MethodPut, functionsPath+"/ok/configuration", map[string]any{"Runtime": runtime, "Description": "changed"})
	}
	require.Equal(t, http.StatusBadRequest, update("no-such-runtime").StatusCode)
	cfg := jsonBody(t, handleLambda(t, p, http.MethodGet, functionsPath+"/ok", nil))["Configuration"].(map[string]any)
	require.Equal(t, "python3.12", cfg["Runtime"])
	require.Equal(t, "", cfg["Description"])
	require.Equal(t, http.StatusOK, update("python3.13").StatusCode)
	// AWS still updates existing functions on go1.x.
	require.Equal(t, http.StatusOK, update("go1.x").StatusCode)
}

func TestRuntimeDevCloudCannotRun(t *testing.T) {
	p := newTestLambdaProvider(t)
	resp := createWithRuntime(t, p, "java", "java21", nil)
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	cfg := jsonBody(t, resp)
	require.Equal(t, "Active", cfg["State"])
	require.Contains(t, cfg["StateReason"], "java21")
	for _, kind := range []string{"RequestResponse", "Event", "DryRun"} {
		req := httptest.NewRequest(http.MethodPost, functionsPath+"/java/invocations", strings.NewReader(`{}`))
		req.Header.Set("X-Amz-Invocation-Type", kind)
		resp, err := p.HandleRequest(context.Background(), "", req)
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode, kind)
		require.Contains(t, string(resp.Body), "java21")
	}
}

func TestFunctionState(t *testing.T) {
	p := newTestLambdaProvider(t)
	ready := func(cfg map[string]any) {
		t.Helper()
		require.Equal(t, "Active", cfg["State"])
		require.Equal(t, "Successful", cfg["LastUpdateStatus"])
		require.NotContains(t, cfg, "StateReason")
	}
	ready(jsonBody(t, createWithRuntime(t, p, "f", "python3.12", nil)))
	ready(jsonBody(t, handleLambda(t, p, http.MethodGet, functionsPath+"/f", nil))["Configuration"].(map[string]any))
	ready(jsonBody(t, handleLambda(t, p, http.MethodPut, functionsPath+"/f/configuration", map[string]any{"Timeout": 5})))
	ready(jsonBody(t, handleLambda(t, p, http.MethodPut, functionsPath+"/f/code", map[string]any{"ZipFile": base64.StdEncoding.EncodeToString(handlerZIP(t, "pass"))})))
	ready(jsonBody(t, handleLambda(t, p, http.MethodPost, functionsPath+"/f/versions", nil)))
	ready(jsonBody(t, handleLambda(t, p, http.MethodGet, functionsPath+"/f?Qualifier=1", nil))["Configuration"].(map[string]any))

	// AWS leaves the state out of ListFunctions.
	listed := jsonBody(t, handleLambda(t, p, http.MethodGet, functionsPath, nil))["Functions"].([]any)[0]
	require.NotContains(t, listed, "State")
}
