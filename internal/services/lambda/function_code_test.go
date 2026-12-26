// SPDX-License-Identifier: Apache-2.0

package lambda

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/require"
)

// newLambdaWithS3 returns a provider whose server port serves one S3 object,
// "bucket/dir/code.zip". The object is stored as gzip-encoded, which must not
// make the HTTP client change its bytes.
func newLambdaWithS3(t *testing.T, code []byte) *LambdaProvider {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/bucket/dir/code.zip" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code><Message>no such key</Message></Error>`))
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(code)
	}))
	t.Cleanup(srv.Close)
	p := &LambdaProvider{}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: t.TempDir(), Options: map[string]any{"server_port": serverPort(t, srv)}}))
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func createBody(name string, code map[string]any) map[string]any {
	return map[string]any{
		"FunctionName": name, "Runtime": "python3.12", "Handler": "index.handler",
		"Role": "arn:aws:iam::000000000000:role/role", "Code": code,
	}
}

func zipBase64(code string) string { return base64.StdEncoding.EncodeToString([]byte(code)) }

func requireLambdaError(t *testing.T, resp *plugin.Response, status int, code string) {
	t.Helper()
	require.Equal(t, status, resp.StatusCode, string(resp.Body))
	require.Equal(t, code, resp.Headers["X-Amzn-Errortype"])
}

func storedCode(t *testing.T, p *LambdaProvider, name string) string {
	t.Helper()
	code, err := p.store.GetFunctionCode(defaultAccountID, name)
	require.NoError(t, err)
	return string(code)
}

func TestFunctionCodeFromS3(t *testing.T) {
	p := newLambdaWithS3(t, []byte("from s3"))
	object := map[string]any{"S3Bucket": "bucket", "S3Key": "dir/code.zip"}

	resp := handleLambda(t, p, "POST", functionsPath, createBody("fn", object))
	require.Equal(t, 201, resp.StatusCode, string(resp.Body))
	require.EqualValues(t, len("from s3"), jsonBody(t, resp)["CodeSize"])
	require.Equal(t, "from s3", storedCode(t, p, "fn"))

	handleLambda(t, p, "PUT", functionsPath+"/fn/code", map[string]any{"ZipFile": zipBase64("inline")})
	require.Equal(t, 200, handleLambda(t, p, "PUT", functionsPath+"/fn/code", object).StatusCode)
	require.Equal(t, "from s3", storedCode(t, p, "fn"))

	resp = handleLambda(t, p, "POST", "/2018-10-31/layers/layer/versions", map[string]any{"Content": object})
	require.Equal(t, 201, resp.StatusCode, string(resp.Body))
	require.EqualValues(t, len("from s3"), jsonBody(t, resp)["Content"].(map[string]any)["CodeSize"])
}

func TestFunctionCodeRefusals(t *testing.T) {
	p := newLambdaWithS3(t, []byte("from s3"))
	handleLambda(t, p, "POST", functionsPath, createBody("fn", map[string]any{"ZipFile": zipBase64("working")}))
	for name, code := range map[string]map[string]any{
		"no source":       {},
		"missing key":     {"S3Bucket": "bucket", "S3Key": "none"},
		"missing bucket":  {"S3Bucket": "none", "S3Key": "dir/code.zip"},
		"bucket only":     {"S3Bucket": "bucket"},
		"key only":        {"S3Key": "dir/code.zip"},
		"object version":  {"S3Bucket": "bucket", "S3Key": "dir/code.zip", "S3ObjectVersion": "v1"},
		"zip and s3":      {"ZipFile": zipBase64("x"), "S3Bucket": "bucket", "S3Key": "dir/code.zip"},
		"invalid zipfile": {"ZipFile": "%"},
	} {
		t.Run(name, func(t *testing.T) {
			requireLambdaError(t, handleLambda(t, p, "PUT", functionsPath+"/fn/code", code), 400, "InvalidParameterValueException")
			require.Equal(t, "working", storedCode(t, p, "fn"))
			requireLambdaError(t, handleLambda(t, p, "POST", functionsPath, createBody("refused", code)), 400, "InvalidParameterValueException")
			_, err := p.store.GetFunction(defaultAccountID, "refused")
			require.ErrorIs(t, err, ErrFunctionNotFound)
			requireLambdaError(t, handleLambda(t, p, "POST", "/2018-10-31/layers/layer/versions", map[string]any{"Content": code}), 400, "InvalidParameterValueException")
		})
	}
	requireLambdaError(t, handleLambda(t, p, "PUT", functionsPath+"/fn/code", map[string]any{"ImageUri": "image"}), 400, "InvalidParameterValueException")
	require.Equal(t, "working", storedCode(t, p, "fn"))
}

func TestUpdateFunctionCodeDryRunChangesNothing(t *testing.T) {
	p := newLambdaWithS3(t, []byte("from s3"))
	handleLambda(t, p, "POST", functionsPath, createBody("fn", map[string]any{"ZipFile": zipBase64("working")}))
	before, err := p.store.GetFunction(defaultAccountID, "fn")
	require.NoError(t, err)

	for _, code := range []map[string]any{
		{"ZipFile": zipBase64("other"), "DryRun": true},
		{"S3Bucket": "bucket", "S3Key": "dir/code.zip", "DryRun": true},
	} {
		require.Equal(t, 200, handleLambda(t, p, "PUT", functionsPath+"/fn/code", code).StatusCode)
	}
	requireLambdaError(t, handleLambda(t, p, "PUT", functionsPath+"/fn/code", map[string]any{"S3Bucket": "bucket", "S3Key": "none", "DryRun": true}), 400, "InvalidParameterValueException")
	after, err := p.store.GetFunction(defaultAccountID, "fn")
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Equal(t, "working", storedCode(t, p, "fn"))
}

func TestImageFunctionIsStillManaged(t *testing.T) {
	p := newTestLambdaProvider(t)
	body := map[string]any{"FunctionName": "image", "PackageType": "Image", "Role": "role", "Code": map[string]any{"ImageUri": "repo:1"}}
	require.Equal(t, 201, handleLambda(t, p, "POST", functionsPath, body).StatusCode)
	require.Equal(t, 200, handleLambda(t, p, "PUT", functionsPath+"/image/code", map[string]any{"ImageUri": "repo:2"}).StatusCode)
}
