// SPDX-License-Identifier: Apache-2.0

package blob

import (
	"encoding/xml"
	"net/http"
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

func newBlob(t *testing.T, body string, headers ...string) (*Provider, *plugin.Response) {
	t.Helper()
	p := newTestProvider(t)
	require.Equal(t, 201, send(t, p, "PUT", "/c?restype=container", "").StatusCode)
	resp := send(t, p, "PUT", "/c/b", body, headers...)
	require.Equal(t, 201, resp.StatusCode)
	return p, resp
}

func TestBlobProvider_Properties(t *testing.T) {
	p, _ := newBlob(t, "data", "Content-Type", "application/octet-stream", "x-ms-blob-content-type", "text/csv",
		"x-ms-blob-cache-control", "no-store", "x-ms-blob-content-encoding", "gzip", "x-ms-meta-k", "v")
	head := send(t, p, "HEAD", "/c/b", "").Headers
	assert.Equal(t, "text/csv", head["Content-Type"])
	assert.Equal(t, "no-store", head["Cache-Control"])
	assert.Equal(t, "gzip", head["Content-Encoding"])
	assert.Equal(t, "jXd/OF09/siBXSD3SWAm3A==", head["Content-MD5"])

	resp := send(t, p, "PUT", "/c/b?comp=properties", "", "x-ms-blob-content-type", "text/plain", "x-ms-blob-content-language", "ko")
	assert.Equal(t, 200, resp.StatusCode)
	get := send(t, p, "GET", "/c/b", "")
	assert.Equal(t, "data", string(get.Body))
	assert.Equal(t, "text/plain", get.Headers["Content-Type"])
	assert.Equal(t, "ko", get.Headers["Content-Language"])
	assert.Equal(t, "v", get.Headers["x-ms-meta-k"])
	assert.NotContains(t, get.Headers, "Cache-Control", "a property that the request does not name is cleared")
	assert.NotEqual(t, head["ETag"], get.Headers["ETag"])

	assert.Equal(t, 400, send(t, p, "PUT", "/c/b?comp=properties", "", "x-ms-blob-content-length", "512").StatusCode)
	assert.Equal(t, 404, send(t, p, "PUT", "/c/none?comp=properties", "").StatusCode)
	require.Equal(t, 201, send(t, p, "PUT", "/c/list?comp=blocklist", "<BlockList></BlockList>", "Content-Type", "application/xml").StatusCode)
	assert.Equal(t, "application/octet-stream", send(t, p, "HEAD", "/c/list", "").Headers["Content-Type"], "Content-Type describes the list, not the blob")
	meta := send(t, p, "GET", "/c/b?comp=metadata", "")
	assert.Equal(t, "v", meta.Headers["x-ms-meta-k"])
	assert.Empty(t, meta.Body)
}

func TestBlobProvider_Copy(t *testing.T) {
	p, src := newBlob(t, "data", "x-ms-blob-content-type", "text/csv", "x-ms-meta-k", "v")
	const source = "http://example.com/devstoreaccount1/c/b"
	resp := send(t, p, "PUT", "/c/a%20copy", "", "x-ms-copy-source", source+"?sv=1&sig=secret")
	assert.Equal(t, 202, resp.StatusCode)
	assert.Equal(t, "success", resp.Headers["x-ms-copy-status"])
	got := send(t, p, "GET", "/c/a%20copy", "")
	assert.Equal(t, "data", string(got.Body))
	assert.Equal(t, "text/csv", got.Headers["Content-Type"])
	assert.Equal(t, "v", got.Headers["x-ms-meta-k"])
	assert.Equal(t, resp.Headers["x-ms-copy-id"], got.Headers["x-ms-copy-id"])
	assert.Equal(t, source, got.Headers["x-ms-copy-source"])
	assert.Equal(t, "4/4", got.Headers["x-ms-copy-progress"])

	// The new metadata replaces the old, also when a blob is copied to itself.
	assert.Equal(t, 202, send(t, p, "PUT", "/c/a%20copy", "", "x-ms-copy-source", "/devstoreaccount1/c/a%20copy", "x-ms-meta-n", "1").StatusCode)
	got = send(t, p, "GET", "/c/a%20copy", "")
	assert.Equal(t, "data", string(got.Body))
	assert.Equal(t, "1", got.Headers["x-ms-meta-n"])
	assert.NotContains(t, got.Headers, "x-ms-meta-k")

	for _, tc := range []struct {
		status  int
		code    string
		headers []string
	}{
		{404, "BlobNotFound", []string{"x-ms-copy-source", source + "-none"}},
		{404, "ContainerNotFound", []string{"x-ms-copy-source", "http://example.com/devstoreaccount1/none/b"}},
		{400, "UnsupportedHeader", []string{"x-ms-copy-source", source + "?snapshot=2026"}},
		{412, "SourceConditionNotMet", []string{"x-ms-copy-source", source, "x-ms-source-if-match", `"stale"`}},
		{412, "SourceConditionNotMet", []string{"x-ms-copy-source", source, "x-ms-source-if-none-match", src.Headers["ETag"]}},
		{412, "ConditionNotMet", []string{"x-ms-copy-source", source, "If-Match", `"stale"`}},
		{409, "BlobAlreadyExists", []string{"x-ms-copy-source", source, "If-None-Match", "*"}},
	} {
		resp := send(t, p, "PUT", "/c/a%20copy", "", tc.headers...)
		assert.Equal(t, tc.status, resp.StatusCode, tc.headers)
		assert.Equal(t, tc.code, resp.Headers["x-ms-error-code"], tc.headers)
		assert.Equal(t, "data", string(send(t, p, "GET", "/c/a%20copy", "").Body))
	}
}

func TestBlobProvider_AppendBlob(t *testing.T) {
	p, _ := newBlob(t, "", "x-ms-blob-type", "AppendBlob", "x-ms-blob-content-type", "text/log", "x-ms-meta-k", "v")
	resp := send(t, p, "PUT", "/c/b?comp=appendblock", "one,", "x-ms-blob-condition-appendpos", "0")
	assert.Equal(t, 201, resp.StatusCode)
	assert.Equal(t, "0", resp.Headers["x-ms-blob-append-offset"])
	resp = send(t, p, "PUT", "/c/b?comp=appendblock", "two", "If-Match", resp.Headers["ETag"], "Content-MD5", "uKnp6eXlQE50r/HVQiRJbw==")
	assert.Equal(t, "Md5Mismatch", resp.Headers["x-ms-error-code"])
	resp = send(t, p, "PUT", "/c/b?comp=appendblock", "two")
	assert.Equal(t, "4", resp.Headers["x-ms-blob-append-offset"])
	assert.Equal(t, "2", resp.Headers["x-ms-blob-committed-block-count"])

	for _, tc := range []struct {
		status            int
		path, code        string
		header, headerVal string
	}{
		{412, "/c/b?comp=appendblock", "AppendPositionConditionNotMet", "x-ms-blob-condition-appendpos", "4"},
		{412, "/c/b?comp=appendblock", "MaxBlobSizeConditionNotMet", "x-ms-blob-condition-maxsize", "8"},
		{400, "/c/b?comp=appendblock", "InvalidHeaderValue", "x-ms-blob-condition-maxsize", "x"},
		{412, "/c/b?comp=appendblock", "ConditionNotMet", "If-Match", `"stale"`},
		{404, "/c/none?comp=appendblock", "BlobNotFound", "x-ms-meta-a", "b"},
		{409, "/c/b?comp=block&blockid=AA==", "InvalidBlobType", "x-ms-meta-a", "b"},
		{409, "/c/b?comp=blocklist", "InvalidBlobType", "x-ms-meta-a", "b"},
		{400, "/c/b", "InvalidHeaderValue", "x-ms-blob-type", "AppendBlob"},
	} {
		body := "xx"
		if tc.path == "/c/b?comp=blocklist" {
			body = "<BlockList></BlockList>"
		}
		resp := send(t, p, "PUT", tc.path, body, tc.header, tc.headerVal)
		assert.Equal(t, tc.status, resp.StatusCode, tc)
		assert.Equal(t, tc.code, resp.Headers["x-ms-error-code"], tc)
	}
	require.NoError(t, p.Init(plugin.PluginConfig{DataDir: p.dataDir}))
	got := send(t, p, "GET", "/c/b", "")
	assert.Equal(t, "one,two", string(got.Body))
	assert.Equal(t, "AppendBlob", got.Headers["x-ms-blob-type"])
	assert.Equal(t, "text/log", got.Headers["Content-Type"])
	assert.Equal(t, "v", got.Headers["x-ms-meta-k"])

	require.Equal(t, 201, send(t, p, "PUT", "/c/block", "block").StatusCode)
	assert.Equal(t, 409, send(t, p, "PUT", "/c/block?comp=appendblock", "x").StatusCode)
	assert.Equal(t, 409, send(t, p, "PUT", "/c/block", "", "x-ms-copy-source", "/devstoreaccount1/c/b").StatusCode)
	assert.Equal(t, "block", string(send(t, p, "GET", "/c/block", "").Body))
}

func TestBlobProvider_Conditions(t *testing.T) {
	p, put := newBlob(t, "data")
	etag := put.Headers["ETag"]
	const past, future = "Mon, 01 Jan 2024 00:00:00 GMT", "Fri, 01 Jan 2100 00:00:00 GMT"
	for _, failing := range [][2]string{
		{"If-Match", `"stale"`}, {"If-None-Match", etag}, {"If-Modified-Since", future}, {"If-Unmodified-Since", past},
	} {
		for _, call := range [][2]string{
			{"PUT", "/c/b"}, {"PUT", "/c/b?comp=blocklist"}, {"PUT", "/c/b?comp=metadata"}, {"PUT", "/c/b?comp=properties"}, {"DELETE", "/c/b"},
		} {
			resp := send(t, p, call[0], call[1], "", failing[0], failing[1])
			assert.Equal(t, 412, resp.StatusCode, "%v %v", call, failing)
			assert.Equal(t, "ConditionNotMet", resp.Headers["x-ms-error-code"], "%v %v", call, failing)
		}
		want := 304
		if failing[0] == "If-Match" || failing[0] == "If-Unmodified-Since" {
			want = 412
		}
		for _, method := range []string{"GET", "HEAD"} {
			assert.Equal(t, want, send(t, p, method, "/c/b", "", failing[0], failing[1]).StatusCode, "%s %v", method, failing)
		}
	}
	assert.Equal(t, 200, send(t, p, "GET", "/c/b", "", "If-None-Match", etag, "If-Modified-Since", past).StatusCode)
	assert.Equal(t, 200, send(t, p, "GET", "/c/b", "", "If-Match", `"stale", `+etag).StatusCode)
	assert.Equal(t, 400, send(t, p, "DELETE", "/c/b", "", "If-Modified-Since", "yesterday").StatusCode)
	assert.Equal(t, 400, send(t, p, "DELETE", "/c/b", "", "x-ms-if-tags", "a='b'").StatusCode)
	assert.Equal(t, 412, send(t, p, "DELETE", "/c/b", "", "x-ms-lease-id", "id").StatusCode)
	assert.Equal(t, 412, send(t, p, "DELETE", "/c?restype=container", "", "If-Unmodified-Since", past).StatusCode)
	assert.Equal(t, 202, send(t, p, "DELETE", "/c/b", "", "x-ms-delete-snapshots", "only").StatusCode)
	assert.Equal(t, "data", string(send(t, p, "GET", "/c/b", "").Body))
	assert.Equal(t, 202, send(t, p, "DELETE", "/c/b", "", "If-Match", etag).StatusCode)
	assert.Equal(t, 404, send(t, p, "DELETE", "/c/b", "", "If-Match", etag).StatusCode)
}

func TestBlobProvider_ListPages(t *testing.T) {
	p, _ := newBlob(t, "")
	for _, name := range []string{"a", "d/1", "d/2", "d/e/3", "z"} {
		require.Equal(t, 201, send(t, p, "PUT", "/c/"+name, "").StatusCode)
	}
	list := func(query string) (keys []string, next string) {
		t.Helper()
		resp := send(t, p, "GET", "/c?restype=container&comp=list"+query, "")
		require.Equal(t, 200, resp.StatusCode, string(resp.Body))
		var got struct {
			Names    []string `xml:"Blobs>Blob>Name"`
			Prefixes []string `xml:"Blobs>BlobPrefix>Name"`
			Next     string   `xml:"NextMarker"`
		}
		require.NoError(t, xml.Unmarshal(resp.Body, &got))
		return append(got.Names, got.Prefixes...), got.Next
	}
	keys, _ := list("&prefix=d/")
	assert.Equal(t, []string{"d/1", "d/2", "d/e/3"}, keys)
	keys, _ = list("&delimiter=/")
	assert.Equal(t, []string{"a", "b", "z", "d/"}, keys)
	keys, _ = list("&delimiter=/&prefix=d/")
	assert.Equal(t, []string{"d/1", "d/2", "d/e/"}, keys)
	for query, want := range map[string][]string{
		"&maxresults=2":              {"a", "b", "d/1", "d/2", "d/e/3", "z"},
		"&maxresults=1&delimiter=/":  {"a", "b", "d/", "z"},
		"&maxresults=2&prefix=d%2F":  {"d/1", "d/2", "d/e/3"},
		"&maxresults=9000&prefix=zz": nil,
	} {
		var all []string
		for next := ""; ; {
			keys, after := list(query + "&marker=" + url.QueryEscape(next))
			all = append(all, keys...)
			if next = after; next == "" {
				break
			}
		}
		assert.Equal(t, want, all, query)
	}
	for _, query := range []string{"&maxresults=0", "&maxresults=x", "&marker=%25"} {
		assert.Equal(t, 400, send(t, p, "GET", "/c?restype=container&comp=list"+query, "").StatusCode, query)
	}

	require.Equal(t, 201, send(t, p, "PUT", "/other?restype=container", "").StatusCode)
	body := string(send(t, p, "GET", "?comp=list&prefix=ot", "").Body)
	assert.Contains(t, body, "<Name>other</Name>")
	assert.NotContains(t, body, "<Name>c</Name>")
	assert.Contains(t, string(send(t, p, "GET", "?comp=list&maxresults=1", "").Body), "<NextMarker>b3RoZXI=</NextMarker>")
}

func TestBlobProvider_UnknownOperationIsAnError(t *testing.T) {
	p := newTestProvider(t)
	// The gateway would answer ErrUnhandledOp for these with a made-up success.
	for _, call := range [][2]string{{"PUT", "/c"}, {"DELETE", "/c"}, {"GET", "/c"}, {"POST", "/c/b"}, {"PUT", "?restype=service&comp=properties"}} {
		resp := send(t, p, call[0], call[1], "")
		assert.Equal(t, 400, resp.StatusCode, call)
		assert.Equal(t, "InvalidUri", resp.Headers["x-ms-error-code"], call)
	}
}
