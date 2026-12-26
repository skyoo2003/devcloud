// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnknownObjectSubresourcesChangeNothing(t *testing.T) {
	p := newDigitsProvider(t)
	for _, request := range []string{
		"PUT acl", "PUT legal-hold", "PUT retention", "PUT encryption", "PUT annotation&annotationName=a",
		"PUT acl=private", "PUT uploads", "PUT restore", "PUT delete", "PUT tagging&acl",
		"PUT versionId=v1", "PUT uploadId=0123", "PUT uploadId=", "PUT partNumber=1",
		"DELETE acl", "DELETE legal-hold", "DELETE annotation", "DELETE uploads",
		"DELETE uploadId=", "DELETE versionId=v1", "DELETE versionId=",
		"GET acl", "GET attributes", "GET legal-hold", "GET retention", "GET torrent", "GET uploads",
		"GET uploadId=", "GET versionId=v1", "HEAD acl", "HEAD versionId=v1",
		"POST ", "POST acl", "POST select-type=2",
	} {
		method, query, _ := strings.Cut(request, " ")
		resp := s3Call(t, p, method, "/b/k?"+query, "replaced")
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, request)
		// The gateway hands these to the CRUD engine, which answers with a success.
		for _, code := range []string{"NotImplemented", "UnsupportedOperation", "MethodNotAllowed"} {
			assert.NotContains(t, string(resp.Body), code, request)
		}
		require.Equal(t, "0123456789", string(s3Call(t, p, "GET", "/b/k", "").Body), request)
	}
}

func TestDeleteObjectsKeepsAnObjectWhoseVersionIsUnknown(t *testing.T) {
	p := newDigitsProvider(t)
	resp := s3Call(t, p, "POST", "/b?delete", `<Delete><Object><Key>k</Key><VersionId>v1</VersionId></Object></Delete>`)
	assert.Contains(t, string(resp.Body), "<Error><Key>k</Key><VersionId>v1</VersionId><Code>InvalidArgument</Code>")
	assert.NotContains(t, string(resp.Body), "<Deleted>")
	assert.Equal(t, http.StatusOK, s3Call(t, p, "GET", "/b/k", "").StatusCode)

	resp = s3Call(t, p, "POST", "/b?delete", `<Delete><Object><Key>k</Key><VersionId>null</VersionId></Object></Delete>`)
	assert.Contains(t, string(resp.Body), "<Deleted><Key>k</Key><VersionId>null</VersionId></Deleted>")
	assert.Equal(t, http.StatusNotFound, s3Call(t, p, "GET", "/b/k", "").StatusCode)
}

func TestKnownRequestParametersAreAccepted(t *testing.T) {
	p := newDigitsProvider(t)
	const v4 = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=0&x-amz-security-token=t"
	for _, query := range []string{
		v4, "AWSAccessKeyId=a&Signature=b&Expires=1", "x-id=Any", "x-custom",
	} {
		assert.Equal(t, http.StatusOK, s3Call(t, p, "PUT", "/b/k?"+query, "new").StatusCode, query)
		assert.Equal(t, "new", string(s3Call(t, p, "GET", "/b/k?"+query, "").Body), query)
		assert.Equal(t, http.StatusNoContent, s3Call(t, p, "DELETE", "/b/k?"+query, "").StatusCode, query)
	}
	// S3 ignores other parameters of a read. Browsers add them to avoid a cache.
	s3Call(t, p, "PUT", "/b/k", "new")
	assert.Equal(t, "new", string(s3Call(t, p, "GET", "/b/k?v=2&partNumber=1&response-expires=0", "").Body))

	for _, query := range []string{v4, "AWSAccessKeyId=a&Signature=b&Expires=1"} {
		assert.Contains(t, string(s3Call(t, p, "GET", "/b?"+query, "").Body), "<Key>k</Key>", query)
	}
}
