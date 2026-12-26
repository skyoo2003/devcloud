// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHeadersFromRequest(t *testing.T) {
	got, err := headersFromRequest(http.Header{
		"X-Amz-Meta-Owner": {"kim", "lee"},
		"Content-Encoding": {"aws-chunked, gzip"},
		"Expires":          {"0"},
		"Authorization":    {"secret"},
		"Content-Type":     {"text/plain"},
	})
	require.NoError(t, err)
	require.Equal(t, objectHeaders{"x-amz-meta-owner": "kim,lee", "content-encoding": "gzip", "expires": "0"}, got)
	got, err = headersFromRequest(http.Header{"Content-Encoding": {"aws-chunked"}})
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestRenameKeepsHeaders(t *testing.T) {
	p, c := renameSetup(t)
	meta, err := p.metaStore.GetObjectMeta(directoryTestBucket, "source", defaultAccountID)
	require.NoError(t, err)
	meta.Headers = objectHeaders{"x-amz-meta-owner": "kim"}
	require.NoError(t, p.metaStore.PutObjectMeta(*meta))
	require.Equal(t, 200, renameRun(t, p, renameHTTP(directoryTestBucket, "source", "moved", "", c)).StatusCode)
	require.Equal(t, "kim", directoryCall(t, p, "HEAD", "/"+directoryTestBucket+"/moved", nil, c).Headers["x-amz-meta-owner"])
}
