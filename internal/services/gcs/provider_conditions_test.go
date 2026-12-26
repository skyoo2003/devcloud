// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

func send(t *testing.T, p *Provider, method, target, body string, headers ...string) *plugin.Response {
	t.Helper()
	req := httptest.NewRequest(method, target, stringsReader(body))
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := p.HandleRequest(t.Context(), "", req)
	require.NoError(t, err)
	return resp
}

const (
	upload = "/upload/storage/v1/b/b/o?uploadType=media&name="
	object = "/storage/v1/b/b/o/"
)

func TestGCSProvider_Preconditions(t *testing.T) {
	p := newTestProvider(t)
	require.Equal(t, 200, send(t, p, "POST", "/storage/v1/b?project=proj", `{"name":"b"}`).StatusCode)

	for _, condition := range []string{"ifGenerationMatch=5", "ifMetagenerationMatch=1"} {
		assert.Equal(t, 412, send(t, p, "POST", upload+"k&"+condition, "x").StatusCode, condition)
	}
	assert.Equal(t, 304, send(t, p, "POST", upload+"k&ifGenerationNotMatch=0", "x").StatusCode)
	assert.Equal(t, 404, send(t, p, "GET", object+"k", "").StatusCode)

	created := send(t, p, "POST", upload+"k&ifGenerationMatch=0", "first")
	require.Equal(t, 200, created.StatusCode)
	var info struct{ Generation, Metageneration, Etag string }
	require.NoError(t, json.Unmarshal(created.Body, &info))
	assert.Equal(t, "1", info.Metageneration)
	require.NotEmpty(t, info.Generation)

	// A record of an earlier release has no generation, but its ETag names one.
	records, err := filepath.Glob(filepath.Join(p.dataDir, "proj", "b", "records", "*"))
	require.NoError(t, err)
	require.Len(t, records, 1)
	raw, err := os.ReadFile(records[0])
	require.NoError(t, err)
	old := regexp.MustCompile(`,\s*"(meta)?generation": ?"\d+"`).ReplaceAll(raw, nil)
	require.Less(t, len(old), len(raw))
	require.NoError(t, os.WriteFile(records[0], old, 0o600))

	refused := map[string]int{
		"ifGenerationMatch=0": 412, "ifGenerationMatch=5": 412, "ifMetagenerationMatch=2": 412,
		"ifGenerationNotMatch=" + info.Generation: 304, "ifMetagenerationNotMatch=1": 304,
		"ifGenerationMatch=x": 400,
	}
	for condition, status := range refused {
		for _, resp := range []*plugin.Response{
			send(t, p, "POST", upload+"k&"+condition, "overwritten"),
			send(t, p, "DELETE", object+"k?"+condition, ""),
			send(t, p, "GET", object+"k?"+condition, ""),
			send(t, p, "GET", object+"k?alt=media&"+condition, ""),
		} {
			assert.Equal(t, status, resp.StatusCode, condition)
		}
	}
	assert.Equal(t, 404, send(t, p, "GET", object+"k?generation=5", "").StatusCode)
	assert.Equal(t, 404, send(t, p, "DELETE", object+"k?generation=5", "").StatusCode)
	assert.Equal(t, 412, send(t, p, "GET", object+"k", "", "If-Match", `"other"`).StatusCode)
	assert.Equal(t, 304, send(t, p, "GET", object+"k?alt=media", "", "If-None-Match", info.Etag).StatusCode)

	kept := send(t, p, "GET", object+"k?alt=media&ifMetagenerationMatch=1&ifGenerationMatch="+info.Generation, "", "If-Match", info.Etag)
	assert.Equal(t, "first", string(kept.Body))
	assert.Equal(t, info.Generation, kept.Headers["x-goog-generation"])
	assert.Equal(t, 200, send(t, p, "POST", upload+"k&ifGenerationNotMatch=5&ifGenerationMatch="+info.Generation, "second").StatusCode)
	assert.Equal(t, 412, send(t, p, "DELETE", object+"k?ifGenerationMatch="+info.Generation, "").StatusCode)
	assert.Equal(t, 204, send(t, p, "DELETE", object+"k?ifMetagenerationMatch=1", "").StatusCode)
}

func TestGCSProvider_RefusedUploadsStoreNothing(t *testing.T) {
	p := newTestProvider(t)
	require.Equal(t, 200, send(t, p, "POST", "/storage/v1/b", `{"name":"b"}`).StatusCode)
	require.Equal(t, 200, send(t, p, "POST", upload+"k", "keep").StatusCode)
	for _, uploadType := range []string{"resumable", "other"} {
		resp := send(t, p, "POST", "/upload/storage/v1/b/b/o?name=k&uploadType="+uploadType, `{"name":"k"}`)
		assert.Equal(t, 400, resp.StatusCode)
		// The gateway replaces an error with one of these words by a made-up success.
		assert.NotRegexp(t, "NotImplemented|UnsupportedOperation|MethodNotAllowed", string(resp.Body))
	}
	assert.Equal(t, "keep", string(send(t, p, "GET", object+"k?alt=media", "").Body))
}

func TestGCSProvider_Range(t *testing.T) {
	p := newTestProvider(t)
	require.Equal(t, 200, send(t, p, "POST", "/storage/v1/b", `{"name":"b"}`).StatusCode)
	require.Equal(t, 200, send(t, p, "POST", upload+"k", "0123456789").StatusCode)
	require.Equal(t, 200, send(t, p, "POST", upload+"empty", "").StatusCode)
	for _, c := range []struct {
		header       string
		status       int
		body, ranges string
	}{
		{"bytes=2-4", 206, "234", "bytes 2-4/10"},
		{"bytes=7-", 206, "789", "bytes 7-9/10"},
		{"bytes=7-99", 206, "789", "bytes 7-9/10"},
		{"bytes=-3", 206, "789", "bytes 7-9/10"},
		{"bytes=-99", 206, "0123456789", "bytes 0-9/10"},
		{"bytes=4-2", 200, "0123456789", ""},
		{"bytes=x", 200, "0123456789", ""},
		{"bytes=0-1,3-4", 200, "0123456789", ""},
	} {
		resp := send(t, p, "GET", object+"k?alt=media", "", "Range", c.header)
		assert.Equal(t, c.status, resp.StatusCode, c.header)
		assert.Equal(t, c.body, string(resp.Body), c.header)
		assert.Equal(t, c.ranges, resp.Headers["Content-Range"], c.header)
	}
	for _, target := range []string{"k?alt=media", "empty?alt=media"} {
		assert.Equal(t, 416, send(t, p, "GET", object+target, "", "Range", "bytes=10-").StatusCode)
	}
	assert.Equal(t, 416, send(t, p, "GET", object+"k?alt=media", "", "Range", "bytes=-0").StatusCode)
}

func TestGCSProvider_ListPages(t *testing.T) {
	p := newTestProvider(t)
	require.Equal(t, 200, send(t, p, "POST", "/storage/v1/b?project=proj", `{"name":"b"}`).StatusCode)
	require.Equal(t, 200, send(t, p, "POST", "/storage/v1/b?project=proj", `{"name":"c"}`).StatusCode)
	for _, name := range []string{"a", "d/", "d/1", "d/2", "e/f/g", "z"} {
		require.Equal(t, 200, send(t, p, "POST", upload+name, "x").StatusCode)
	}
	// list returns the items and prefixes of all pages, with | between pages.
	list := func(path, query string) (got string) {
		t.Helper()
		for token := ""; ; {
			resp := send(t, p, "GET", path+"?project=proj&"+query+"&pageToken="+token, "")
			require.Equal(t, 200, resp.StatusCode, string(resp.Body))
			var page struct {
				Items         []struct{ Name string }
				Prefixes      []string
				NextPageToken string
			}
			require.NoError(t, json.Unmarshal(resp.Body, &page))
			for _, item := range page.Items {
				got += item.Name + " "
			}
			for _, prefix := range page.Prefixes {
				got += "[" + prefix + "] "
			}
			if token = page.NextPageToken; token == "" {
				return got
			}
			got += "| "
		}
	}
	const objects = "/storage/v1/b/b/o"
	assert.Equal(t, "a d/ | d/1 d/2 | e/f/g z ", list(objects, "maxResults=2"))
	assert.Equal(t, "a z [d/] [e/] ", list(objects, "delimiter=/"))
	assert.Equal(t, "a | [d/] | [e/] | z ", list(objects, "delimiter=/&maxResults=1"))
	assert.Equal(t, "a | d/ | [d/] | [e/] | z ", list(objects, "delimiter=/&maxResults=1&includeTrailingDelimiter=true"))
	assert.Equal(t, "d/ d/1 d/2 ", list(objects, "delimiter=/&prefix=d/"))
	assert.Equal(t, "[e/f/] ", list(objects, "delimiter=/&prefix=e/"))
	assert.Equal(t, "d/1 d/2 ", list(objects, "startOffset=d/1&endOffset=e"))
	assert.Equal(t, "b | c ", list("/storage/v1/b", "maxResults=1"))
	assert.Equal(t, "c ", list("/storage/v1/b", "prefix=c"))
	for _, query := range []string{"maxResults=x", "maxResults=-1", "pageToken=!", "matchGlob=*", "softDeleted=true", "filter=x"} {
		assert.Equal(t, 400, send(t, p, "GET", objects+"?"+query, "").StatusCode, query)
	}
}
