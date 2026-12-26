// SPDX-License-Identifier: Apache-2.0

package lambda

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDeleteFunctionQualifierDeletesOnlyThatVersion(t *testing.T) {
	p := newTestLambdaProvider(t)
	handleLambda(t, p, "POST", functionsPath, createBody("fn", map[string]any{"ZipFile": zipBase64("code")}))
	for range 3 {
		require.Equal(t, 201, handleLambda(t, p, "POST", functionsPath+"/fn/versions", nil).StatusCode)
	}
	handleLambda(t, p, "POST", functionsPath+"/fn/aliases", map[string]any{"Name": "prod", "FunctionVersion": "1"})
	v2, err := p.store.GetVersion(defaultAccountID, "fn", "2")
	require.NoError(t, err)

	requireLambdaError(t, handleLambda(t, p, "DELETE", functionsPath+"/fn?Qualifier=$LATEST", nil), 400, "InvalidParameterValueException")
	requireLambdaError(t, handleLambda(t, p, "DELETE", functionsPath+"/fn?Qualifier=prod", nil), 400, "InvalidParameterValueException")
	requireLambdaError(t, handleLambda(t, p, "DELETE", functionsPath+"/fn?Qualifier=1", nil), 409, "ResourceConflictException")
	requireLambdaError(t, handleLambda(t, p, "DELETE", functionsPath+"/fn?Qualifier=9", nil), 404, "ResourceNotFoundException")
	require.Equal(t, 204, handleLambda(t, p, "DELETE", functionsPath+"/fn?Qualifier=2", nil).StatusCode)
	require.Equal(t, 204, handleLambda(t, p, "DELETE", functionsPath+"/fn:3", nil).StatusCode)

	versions := jsonBody(t, handleLambda(t, p, "GET", functionsPath+"/fn/versions", nil))["Versions"].([]any)
	require.Len(t, versions, 2)
	require.Equal(t, "1", versions[1].(map[string]any)["Version"])
	require.Equal(t, "code", storedCode(t, p, "fn"))
	require.NoFileExists(t, v2.CodePath)

	// AWS never gives a version number out twice.
	require.Equal(t, "4", jsonBody(t, handleLambda(t, p, "POST", functionsPath+"/fn/versions", nil))["Version"])

	require.Equal(t, 204, handleLambda(t, p, "DELETE", functionsPath+"/fn", nil).StatusCode)
	requireLambdaError(t, handleLambda(t, p, "GET", functionsPath+"/fn", nil), 404, "ResourceNotFoundException")
}

func TestGetFunctionConfiguration(t *testing.T) {
	p := newTestLambdaProvider(t)
	handleLambda(t, p, "POST", functionsPath, createBody("fn", map[string]any{"ZipFile": zipBase64("code")}))
	handleLambda(t, p, "POST", functionsPath+"/fn/versions", nil)
	handleLambda(t, p, "PUT", functionsPath+"/fn/configuration", map[string]any{"Handler": "index.changed"})

	resp := handleLambda(t, p, "GET", functionsPath+"/fn/configuration", nil)
	require.Equal(t, 200, resp.StatusCode)
	latest := jsonBody(t, resp)
	require.Equal(t, "Active", latest["State"])
	require.Equal(t, "Successful", latest["LastUpdateStatus"])
	require.Equal(t, "$LATEST", latest["Version"])
	require.Equal(t, "index.changed", latest["Handler"])

	published := jsonBody(t, handleLambda(t, p, "GET", functionsPath+"/fn/configuration?Qualifier=1", nil))
	require.Equal(t, "1", published["Version"])
	require.Equal(t, "index.handler", published["Handler"])

	requireLambdaError(t, handleLambda(t, p, "GET", functionsPath+"/fn/configuration?Qualifier=2", nil), 404, "ResourceNotFoundException")
	requireLambdaError(t, handleLambda(t, p, "GET", functionsPath+"/none/configuration", nil), 404, "ResourceNotFoundException")
}

func TestAddPermissionDuplicateStatementIsAConflict(t *testing.T) {
	p := newTestLambdaProvider(t)
	body := map[string]any{"StatementId": "one", "Action": "lambda:InvokeFunction", "Principal": "s3.amazonaws.com"}
	require.Equal(t, 201, handleLambda(t, p, "POST", functionsPath+"/fn/policy", body).StatusCode)
	requireLambdaError(t, handleLambda(t, p, "POST", functionsPath+"/fn/policy", body), 409, "ResourceConflictException")
}

// A database from before version deletion must keep its versions and numbering.
func TestVersionNumbersSurviveUpgrade(t *testing.T) {
	dir := t.TempDir()
	s, err := NewLambdaStore(dir+"/lambda.db", dir+"/code")
	require.NoError(t, err)
	_, err = s.CreateFunction(regressionFunction(), []byte("code"))
	require.NoError(t, err)
	_, err = s.PublishVersion(defaultAccountID, "immutable")
	require.NoError(t, err)
	_, err = s.store.DB().Exec(`ALTER TABLE functions DROP COLUMN last_version; DELETE FROM schema_version WHERE version = 11`)
	require.NoError(t, err)
	require.NoError(t, s.Close())

	s, err = NewLambdaStore(dir+"/lambda.db", dir+"/code")
	require.NoError(t, err)
	defer func() { _ = s.Close() }()
	v, err := s.PublishVersion(defaultAccountID, "immutable")
	require.NoError(t, err)
	require.Equal(t, "2", v.Version)
	code, err := os.ReadFile(v.CodePath)
	require.NoError(t, err)
	require.Equal(t, "code", string(code))
}
