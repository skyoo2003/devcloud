// SPDX-License-Identifier: Apache-2.0

package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/assert"
)

func serviceFor(t *testing.T, method, target, body string, header map[string]string) string {
	t.Helper()
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	for k, v := range header {
		req.Header.Set(k, v)
	}
	// The gateway routes with the identity already on the context.
	var service string
	IdentityMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, service = DetectProtocol(r)
	})).ServeHTTP(httptest.NewRecorder(), req)
	return service
}

func TestDetectProtocol_AWSSignatureOutranksThePath(t *testing.T) {
	signed := func(service string) map[string]string {
		return map[string]string{"Authorization": "AWS4-HMAC-SHA256 Credential=AKIA/20130524/us-east-1/" + service + "/aws4_request, Signature=abc"}
	}
	for _, path := range []string{
		"/secrets-backup", "/secrets", "/secrets/k", "/kv-store", "/kv/k", "/identity-docs", "/identity/k",
		"/devstoreaccount1/k", "/storage/v1/k", "/v1/projects/k", "/service/k",
	} {
		assert.Equal(t, "s3", serviceFor(t, "PUT", path, "", signed("s3")), "signed %s", path)
		assert.Equal(t, "s3", serviceFor(t, "GET", path+"?X-Amz-Credential=AKIA%2F20130524%2Fus-east-1%2Fs3%2Faws4_request", "", nil), "presigned %s", path)
		if path == "/service/k" {
			continue // the RPC path, which only an S3 credential scope outranks
		}
		// boto3 still presigns S3 links with Signature Version 2 by default.
		assert.Equal(t, "s3", serviceFor(t, "GET", path+"?AWSAccessKeyId=AKIA&Signature=x&Expires=1", "", nil), "presigned v2 %s", path)
	}

	cbor := signed("s3")
	cbor["Content-Type"] = "application/cbor"
	assert.Equal(t, "s3", serviceFor(t, "PUT", "/b/data.cbor", "", cbor))

	withAgent := signed("lambda")
	withAgent["User-Agent"] = "google-cloud-sdk"
	assert.Equal(t, "lambda", serviceFor(t, "GET", "/2015-03-31/functions", "", withAgent))
	assert.Equal(t, "identity", serviceFor(t, "GET", "/devcloud/identity/jwks.json", "", signed("sts")))
}

func TestDetectProtocol_UnsignedPrefixesEndAtASegment(t *testing.T) {
	for path, want := range map[string]string{
		"/secrets-backup/k":           "s3",
		"/kv-store/k":                 "s3",
		"/identity-docs/k":            "s3",
		"/devcloud/identity-docs/k":   "s3",
		"/devstoreaccount10/k":        "s3",
		"/secrets/k?api-version=7.4":  "azurekeyvault",
		"/secrets/messages":           "azurekeyvault",
		"/kv/k":                       "azureappconfig",
		"/identity/token":             "identity",
		"/devcloud/identity":          "identity",
		"/devstoreaccount1?comp=list": "blob",
	} {
		assert.Equal(t, want, serviceFor(t, "GET", path, "", nil), path)
	}
}

func TestDetectProtocol_GCPResourceNames(t *testing.T) {
	for path, want := range map[string]string{
		"/v1/projects/p/topics/secrets":        "gcppubsub",
		"/v1/projects/p/topics/secrets-feed":   "gcppubsub",
		"/v1/projects/p/subscriptions/secrets": "gcppubsub",
		"/v1/projects/secrets/topics/t":        "gcppubsub",
		"/v1/projects/p/secrets/topics":        "gcpsecrets",
		"/v1/projects/p/secrets/s:addVersion":  "gcpsecrets",
	} {
		assert.Equal(t, want, serviceFor(t, "GET", path, "", nil), path)
	}
}

func TestDetectProtocol_AzureStorageShapes(t *testing.T) {
	const account = "/devstoreaccount1"
	sharedKey := map[string]string{"x-ms-version": "2023-11-03", "Authorization": "SharedKey devstoreaccount1:sig="}
	with := func(k, v string) map[string]string {
		h := map[string]string{k: v}
		for k, v := range sharedKey {
			h[k] = v
		}
		return h
	}
	blockBlob := with("x-ms-blob-type", "BlockBlob")
	odata := with("Accept", "application/json;odata=minimalmetadata")

	for _, c := range []struct {
		method, path string
		header       map[string]string
		want         string
	}{
		// Containers and blobs named like another service's paths.
		{"PUT", "/messages-archive?restype=container", sharedKey, "blob"},
		{"GET", "/messages-archive/a", sharedKey, "blob"},
		{"DELETE", "/messages-archive/a", sharedKey, "blob"},
		{"PUT", "/normal/messages/1.txt", blockBlob, "blob"},
		{"GET", "/normal/messages/1.txt", sharedKey, "blob"},
		{"HEAD", "/normal/messages/1.txt", sharedKey, "blob"},
		{"DELETE", "/normal/messages/1.txt", sharedKey, "blob"},
		{"PUT", "/normal/messages", blockBlob, "blob"},
		{"GET", "/normal/messages?sr=b&sig=x&sv=2023-11-03", nil, "blob"},
		{"GET", "/keys-backup?restype=container&comp=list", sharedKey, "blob"},
		{"PUT", "/keys/a", blockBlob, "blob"},
		{"PUT", "/secrets?restype=container", sharedKey, "blob"},
		{"GET", "/secrets/a", sharedKey, "blob"},
		{"PUT", "/dbs/a", blockBlob, "blob"},
		{"GET", "/dbs/a", sharedKey, "blob"},
		{"GET", "/kv/a", sharedKey, "blob"},
		{"GET", "/table/a", sharedKey, "blob"},
		{"PUT", "/queue?restype=container", sharedKey, "blob"},
		{"PUT", "/queue/a", blockBlob, "blob"},
		{"GET", "/queue/a", sharedKey, "blob"},
		{"GET", "/c/Tables", sharedKey, "blob"},
		{"PUT", "/c/a", with("x-ms-blob-type", "BlockBlob"), "blob"},
		{"GET", "?comp=list", sharedKey, "blob"},

		{"PUT", "/q", sharedKey, "azurequeue"},
		{"DELETE", "/q", sharedKey, "azurequeue"},
		{"GET", "/q?comp=metadata", sharedKey, "azurequeue"},
		{"POST", "/q/messages", sharedKey, "azurequeue"},
		{"GET", "/q/messages?peekonly=true", sharedKey, "azurequeue"},
		{"DELETE", "/q/messages/id?popreceipt=r", sharedKey, "azurequeue"},
		{"PUT", "/q/messages/id?popreceipt=r&visibilitytimeout=0", sharedKey, "azurequeue"},
		{"GET", "/queue?comp=list", sharedKey, "azurequeue"},
		{"PUT", "/queue/q", sharedKey, "azurequeue"},
		{"DELETE", "/queue/q/messages/id?popreceipt=r", sharedKey, "azurequeue"},

		{"GET", "/Tables", sharedKey, "azuretable"},
		{"DELETE", "/Tables('t')", sharedKey, "azuretable"},
		{"GET", "/Users(PartitionKey='messages',RowKey='a')", sharedKey, "azuretable"},
		{"POST", "/Users", odata, "azuretable"},

		{"GET", "/dbs/d/colls/c/docs", map[string]string{"Authorization": "type=master&ver=1.0&sig=x"}, "cosmosdb"},
		// The Cosmos SDKs send this header URL-encoded.
		{"GET", "/dbs/d", map[string]string{"x-ms-version": "2020-07-15", "Authorization": "type%3Dmaster%26ver%3D1.0%26sig%3Dx"}, "cosmosdb"},

		// The official SDKs name themselves, which settles the shapes that Blob
		// and Queue share.
		{"GET", "?comp=list", with("User-Agent", "azsdk-python-storage-queue/12.9.0 Python/3.13"), "azurequeue"},
		{"GET", "?comp=list", with("User-Agent", "azsdk-net-Storage.Queues/12.17.0 (.NET 8)"), "azurequeue"},
		{"GET", "/c/messages", with("User-Agent", "queue-app azsdk-python-storage-blob/12.19.0 Python/3.13"), "blob"},
		{"DELETE", "/c/messages", with("User-Agent", "azsdk-go-azblob/v1.3.0"), "blob"},
	} {
		assert.Equal(t, c.want, serviceFor(t, c.method, account+c.path, "", c.header), "%s %s", c.method, c.path)
	}

	// Vault and configuration endpoints have no account in the path.
	assert.Equal(t, "azurekeyvault", serviceFor(t, "GET", "http://v.vault.azure.net/keys/a", "", nil))
	assert.Equal(t, "azureappconfig", serviceFor(t, "GET", "http://c.azconfig.io/kv", "", nil))
	assert.Equal(t, "cosmosdb", serviceFor(t, "POST", "/dbs", "", map[string]string{"x-ms-version": "2020-07-15"}))
	assert.Equal(t, "azurequeue", serviceFor(t, "POST", "/acct/q/messages", "", map[string]string{"Authorization": "SharedKey acct:sig="}))
}

func TestDetectProtocol_FormContentTypeOnAnUploadIsNotAQuery(t *testing.T) {
	form := map[string]string{"Content-Type": "application/x-www-form-urlencoded"}
	assert.Equal(t, "s3", serviceFor(t, "PUT", "/b/k", "x Action=ListQueues", form))
	assert.Equal(t, "sqs", serviceFor(t, "POST", "/", "Action=ListQueues", form))
}

type countingReader struct{ n int64 }

func (r *countingReader) Read(p []byte) (int, error) {
	r.n += int64(len(p))
	return len(p), nil
}

func TestGateway_LimitsTheBodyBeforeRouting(t *testing.T) {
	previous := maxBodySize
	maxBodySize = 1 << 10
	defer func() { maxBodySize = previous }()
	gw := New(0, newRegistryWithStub("s3", &plugin.Response{StatusCode: http.StatusOK}), http.NotFoundHandler(), nil, nil)

	body := &countingReader{}
	req := httptest.NewRequest(http.MethodPost, "http://localhost/b/x//y", io.LimitReader(body, 1<<20))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	gw.server.Handler.ServeHTTP(httptest.NewRecorder(), req)
	assert.Less(t, body.n, int64(10<<10))
}
