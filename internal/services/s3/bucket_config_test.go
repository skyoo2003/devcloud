// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/skyoo2003/devcloud/internal/plugin"
)

func TestS3Provider_BucketConfigs(t *testing.T) {
	p := newTestProvider(t)
	defer func() { _ = p.Shutdown(context.Background()) }()
	do := func(method, target, body string) *plugin.Response {
		t.Helper()
		resp, err := p.HandleRequest(context.Background(), "", httptest.NewRequest(method, target, strings.NewReader(body)))
		require.NoError(t, err)
		return resp
	}
	require.Equal(t, 404, do("GET", "/b?website", "").StatusCode)
	require.Equal(t, 200, do("PUT", "/b", `<CreateBucketConfiguration><Tags><Tag><Key>a</Key><Value>b</Value></Tag></Tags></CreateBucketConfiguration>`).StatusCode)
	assert.Contains(t, string(do("GET", "/b?tagging", "").Body), "<Key>a</Key><Value>b</Value>")

	for name, config := range bucketConfigs {
		t.Run(name, func(t *testing.T) {
			target := "/b?" + name
			unset := do("GET", target, "")
			if config.missingCode != "" {
				assert.Equal(t, 404, unset.StatusCode)
				assert.Contains(t, string(unset.Body), config.missingCode)
			} else {
				assert.Equal(t, 200, unset.StatusCode)
			}

			assert.Equal(t, 400, do("PUT", target, "<Other/>").StatusCode)
			assert.Equal(t, 400, do("PUT", target, "<"+config.root+">").StatusCode)

			document := "<" + config.root + "><X>1</X></" + config.root + ">"
			require.Equal(t, 200, do("PUT", target, document).StatusCode)
			assert.Equal(t, document, string(do("GET", target, "").Body))

			if config.deletable {
				require.Equal(t, 204, do("DELETE", target, "").StatusCode)
				assert.Equal(t, unset.Body, do("GET", target, "").Body)
			} else {
				assert.Equal(t, 405, do("DELETE", target, "").StatusCode)
			}
		})
	}
	require.Equal(t, 200, do("HEAD", "/b", "").StatusCode, "no setting may delete the bucket")

	// A bucket created again under the same name starts without the old settings.
	require.Equal(t, 200, do("PUT", "/b?website", "<WebsiteConfiguration/>").StatusCode)
	require.Equal(t, 204, do("DELETE", "/b", "").StatusCode)
	require.Equal(t, 200, do("PUT", "/b", "").StatusCode)
	assert.Equal(t, 404, do("GET", "/b?website", "").StatusCode)
}

func TestS3Provider_DeletingAnUnknownSettingKeepsTheBucket(t *testing.T) {
	p := newTestProvider(t)
	defer func() { _ = p.Shutdown(context.Background()) }()
	_, err := p.HandleRequest(context.Background(), "", httptest.NewRequest("PUT", "/b", nil))
	require.NoError(t, err)

	_, err = p.HandleRequest(context.Background(), "", httptest.NewRequest("DELETE", "/b?analytics&id=x", nil))
	require.ErrorIs(t, err, plugin.ErrUnhandledOp)

	resp, err := p.HandleRequest(context.Background(), "", httptest.NewRequest("HEAD", "/b", nil))
	require.NoError(t, err)
	assert.Equal(t, 200, resp.StatusCode)
}
