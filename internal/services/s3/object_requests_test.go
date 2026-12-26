// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"encoding/xml"
	"net/http"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCopyObjectDecodesTheSource(t *testing.T) {
	p := newDigitsProvider(t)
	require.Equal(t, 200, s3Call(t, p, "PUT", "/b/a%20b%2B%C3%A9%3F.txt", "x").StatusCode)
	for source, status := range map[string]int{
		"b/a%20b%2B%C3%A9%3F.txt":                 200,
		"/b/a+b%2B%C3%A9%3F.txt":                  200, // AWS reads + as a space
		"b%2Fa%20b%2B%C3%A9%3F.txt":               200,
		"b/a%20b%2B%C3%A9%3F.txt?versionId=null":  200,
		"b/a%20b%2B%C3%A9%3F.txt?versionId=other": 400,
		"b/a%2520b.txt":                           404,
		"b/%zz":                                   400,
		"b/%ff":                                   400,
		"absent/k":                                404,
	} {
		resp := s3Call(t, p, "PUT", "/b/copy", "", "X-Amz-Copy-Source", source)
		assert.Equal(t, status, resp.StatusCode, "%s: %s", source, resp.Body)
	}
	requireS3Error(t, s3Call(t, p, "PUT", "/b/copy", "", "X-Amz-Copy-Source", "absent/k"), 404, "NoSuchBucket")
}

func TestListObjectsPages(t *testing.T) {
	p := newTestProvider(t)
	s3Call(t, p, "PUT", "/b", "")
	for _, key := range []string{"a/1", "a/2", "b", "c/1", "d"} {
		s3Call(t, p, "PUT", "/b/"+key, "x")
	}
	list := func(query string) (page listBucketResult, names []string) {
		require.NoError(t, xml.Unmarshal(s3Call(t, p, "GET", "/b?"+query, "").Body, &page))
		for _, o := range page.Contents {
			names = append(names, o.Key)
		}
		for _, c := range page.CommonPrefixes {
			names = append(names, c.Prefix)
		}
		return page, names
	}
	for _, tc := range []struct {
		query     string
		names     []string
		truncated bool
		next      string
	}{
		{"max-keys=2", []string{"a/1", "a/2"}, true, ""},
		{"max-keys=2&marker=a/2", []string{"b", "c/1"}, true, ""},
		{"max-keys=2&marker=c/1", []string{"d"}, false, ""},
		{"max-keys=1&delimiter=/", []string{"a/"}, true, "a/"},
		{"max-keys=1&delimiter=/&marker=a/", []string{"b"}, true, "b"},
		{"max-keys=2&delimiter=/&marker=b", []string{"d", "c/"}, false, ""},
		// A group that does not sort after the marker is left out.
		{"delimiter=/&marker=a/1", []string{"b", "d", "c/"}, false, ""},
		{"max-keys=0", nil, false, ""},
	} {
		page, names := list(tc.query)
		assert.Equal(t, tc.names, names, tc.query)
		assert.Equal(t, tc.truncated, page.IsTruncated, tc.query)
		assert.Equal(t, tc.next, page.NextMarker, tc.query)
	}
	page, _ := list("max-keys=5000&marker=a")
	assert.Equal(t, 1000, page.MaxKeys)
	assert.Equal(t, "a", page.Marker)
	for _, query := range []string{"max-keys=x", "max-keys=-1", "list-type=2&max-keys=-1"} {
		requireS3Error(t, s3Call(t, p, "GET", "/b?"+query, ""), 400, "InvalidArgument")
	}
}

func TestMissingBucketIsReported(t *testing.T) {
	p := newDigitsProvider(t)
	for _, request := range [][2]string{
		{"GET", "/absent"}, {"GET", "/absent?list-type=2"}, {"GET", "/absent?uploads"},
		{"GET", "/absent/k"}, {"DELETE", "/absent/k"}, {"POST", "/absent?delete"},
	} {
		resp := s3Call(t, p, request[0], request[1], "<Delete><Object><Key>k</Key></Object></Delete>")
		requireS3Error(t, resp, http.StatusNotFound, "NoSuchBucket")
	}
	assert.Equal(t, http.StatusNoContent, s3Call(t, p, "DELETE", "/b/absent", "").StatusCode)
}

func TestCompleteMultipartUploadChecksTheParts(t *testing.T) {
	p := newDigitsProvider(t)
	var upload initiateMultipartUploadResult
	require.NoError(t, xml.Unmarshal(s3Call(t, p, "POST", "/b/m?uploads", "", "X-Amz-Tagging", "team=a%26b").Body, &upload))
	target := "/b/m?uploadId=" + upload.UploadID
	one := s3Call(t, p, "PUT", target+"&partNumber=1", "one").Headers["ETag"]
	two := s3Call(t, p, "PUT", target+"&partNumber=2", "two").Headers["ETag"]
	part := func(number, etag string) string {
		return "<Part><PartNumber>" + number + "</PartNumber><ETag>" + etag + "</ETag></Part>"
	}
	for _, tc := range [][2]string{
		{part("1", two), "InvalidPart"},
		{part("1", ""), "InvalidPart"},
		{part("3", one), "InvalidPart"},
		{part("2", two) + part("1", one), "InvalidPartOrder"},
		{part("1", one) + part("1", one), "InvalidPartOrder"},
		{"", "MalformedXML"},
		{"<Part>", "MalformedXML"},
	} {
		resp := s3Call(t, p, "POST", target, "<CompleteMultipartUpload>"+tc[0]+"</CompleteMultipartUpload>")
		requireS3Error(t, resp, http.StatusBadRequest, tc[1])
		require.Equal(t, 404, s3Call(t, p, "GET", "/b/m", "").StatusCode)
	}
	// Clients may send the ETags without quotes.
	resp := s3Call(t, p, "POST", target, "<CompleteMultipartUpload>"+part("1", one[1:len(one)-1])+part("2", two)+"</CompleteMultipartUpload>")
	require.Equal(t, 200, resp.StatusCode, string(resp.Body))
	object := s3Call(t, p, "GET", "/b/m", "")
	assert.Equal(t, "onetwo", string(object.Body))
	assert.NotContains(t, object.Headers, "x-amz-tagging")
	assert.Contains(t, string(s3Call(t, p, "GET", "/b/m?tagging", "").Body), "<Key>team</Key><Value>a&amp;b</Value>")
}

func TestContentMD5IsChecked(t *testing.T) {
	p := newDigitsProvider(t)
	const right, wrong = "XUFAKrxLKna5cZ2REBfFkg==", "XrY7u+Ae7tCTyyK7j1rNww==" // hello, hello world
	requireS3Error(t, s3Call(t, p, "PUT", "/b/k", "hello", "Content-MD5", wrong), 400, "BadDigest")
	for _, invalid := range []string{"AAAA", "!!", "XUFAKrxLKna5cZ2REBfFkg"} {
		requireS3Error(t, s3Call(t, p, "PUT", "/b/k", "hello", "Content-MD5", invalid), 400, "InvalidDigest")
	}
	assert.Equal(t, "0123456789", string(s3Call(t, p, "GET", "/b/k", "").Body))
	assert.Equal(t, 200, s3Call(t, p, "PUT", "/b/k", "hello", "Content-MD5", right).StatusCode)
	assert.Equal(t, 200, s3Call(t, p, "PUT", "/b/k", "5\r\nhello\r\n0\r\n\r\n", "Content-MD5", right,
		"X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER").StatusCode)
}

func TestObjectTagsFromHeaders(t *testing.T) {
	p := newDigitsProvider(t)
	tags := func(key string) map[string]string {
		got, err := parseTags(s3Call(t, p, "GET", "/b/"+key+"?tagging", "").Body)
		require.NoError(t, err)
		return got
	}
	put := func(value string) int {
		return s3Call(t, p, "PUT", "/b/k", "x", "X-Amz-Tagging", value).StatusCode
	}
	require.Equal(t, 200, put("a=1&b+c="+url.QueryEscape("é=")))
	want := map[string]string{"a": "1", "b c": "é="}
	require.Equal(t, want, tags("k"))
	for _, value := range []string{"a=1&a=2", "a=1;b=2", "a=%zz", "a=&b=&c=&d=&e=&f=&g=&h=&i=&j=&k="} {
		assert.Equal(t, 400, put(value), value)
	}
	require.Equal(t, want, tags("k"))

	s3Call(t, p, "PUT", "/b/copy", "", "X-Amz-Copy-Source", "b/k", "X-Amz-Tagging", "ignored=1")
	assert.Equal(t, want, tags("copy"))
	s3Call(t, p, "PUT", "/b/copy", "", "X-Amz-Copy-Source", "b/k", "X-Amz-Tagging-Directive", "REPLACE", "X-Amz-Tagging", "new=1")
	assert.Equal(t, map[string]string{"new": "1"}, tags("copy"))
	s3Call(t, p, "PUT", "/b/k", "x")
	assert.Empty(t, tags("k"))
}
