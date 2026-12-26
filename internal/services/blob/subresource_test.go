// SPDX-License-Identifier: Apache-2.0

package blob

import (
	"net/http"
	"net/http/httptest"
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

func TestBlobProvider_RefusedRequestsKeepTheBlob(t *testing.T) {
	p := newTestProvider(t)
	require.Equal(t, 201, send(t, p, "PUT", "/c?restype=container", "").StatusCode)
	require.Equal(t, 201, send(t, p, "PUT", "/c/b", "keep me").StatusCode)

	for _, tc := range []struct {
		method, path string
		headers      []string
	}{
		{"PUT", "/c/b?comp=tier", []string{"x-ms-access-tier", "Cool"}},
		{"PUT", "/c/b?comp=lease", []string{"x-ms-lease-action", "acquire"}},
		{"PUT", "/c/b?comp=snapshot", nil},
		{"PUT", "/c/b?comp=tags", nil},
		{"PUT", "/c/b?comp=page", nil},
		{"PUT", "/c/b?comp=no-such-comp", nil},
		{"PUT", "/c/b?comp=block&blockid=AA==", []string{"x-ms-copy-source", "http://example.com/devstoreaccount1/c/b"}},
		{"PUT", "/c/b", []string{"x-ms-copy-source", "http://elsewhere.invalid/devstoreaccount1/c/b"}},
		{"PUT", "/c/b", []string{"x-ms-copy-source", "http://example.com/devstoreaccount1/c/b", "x-ms-blob-type", "BlockBlob"}},
		{"PUT", "/c/b", []string{"x-ms-blob-type", "PageBlob", "x-ms-blob-content-length", "512"}},
		{"PUT", "/c/b", []string{"x-ms-structured-body", "XSM/1.0; properties=crc64"}},
		{"GET", "/c/b?comp=tags", nil},
		{"GET", "/c/b?snapshot=2026-01-01T00:00:00.0000000Z", nil},
		{"DELETE", "/c/b?snapshot=2026-01-01T00:00:00.0000000Z", nil},
		{"DELETE", "/c/b?versionid=2026-01-01T00:00:00.0000000Z", nil},
		{"PUT", "/new?restype=container&comp=acl", nil},
	} {
		resp := send(t, p, tc.method, tc.path, "", tc.headers...)
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s %s %v", tc.method, tc.path, tc.headers)
		assert.NotEmpty(t, resp.Headers["x-ms-error-code"], tc.path)
		assert.Equal(t, "keep me", string(send(t, p, "GET", "/c/b", "").Body), "%s %s %v", tc.method, tc.path, tc.headers)
	}
	assert.Equal(t, 404, send(t, p, "GET", "/new?restype=container", "").StatusCode)
}
