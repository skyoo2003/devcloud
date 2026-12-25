// SPDX-License-Identifier: Apache-2.0
package s3

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/skyoo2003/devcloud/internal/plugin"
	"github.com/stretchr/testify/require"
)

// storedObject returns the bytes that the metadata points at, or "".
func storedObject(t *testing.T, p *S3Provider, bucket, key string) string {
	t.Helper()
	meta, err := p.metaStore.GetObjectMeta(bucket, key, defaultAccountID)
	if err != nil {
		return ""
	}
	data, err := p.fileStore.ReadObject(*meta)
	require.NoError(t, err)
	return string(data)
}

func objectCall(t *testing.T, p *S3Provider, method, target, body string) (int, string) {
	t.Helper()
	resp, err := p.HandleRequest(context.Background(), "", httptest.NewRequest(method, target, strings.NewReader(body)))
	require.NoError(t, err)
	return resp.StatusCode, string(resp.Body)
}

func reopen(t *testing.T, p *S3Provider) *S3Provider {
	t.Helper()
	require.NoError(t, p.Shutdown(context.Background()))
	again := &S3Provider{}
	require.NoError(t, again.Init(plugin.PluginConfig{DataDir: p.fileStore.baseDir}))
	t.Cleanup(func() { _ = again.Shutdown(context.Background()) })
	return again
}

func TestKeysThatCollideAsPathsStaySeparate(t *testing.T) {
	p := newTestProvider(t)
	keys := []string{"dir/", "dir/a", "p", "p/q", "Key", "key", "x//y", "x/y"}
	objectCall(t, p, "PUT", "/b", "")
	for _, key := range keys {
		status, body := objectCall(t, p, "PUT", "/b/"+key, "bytes of "+key)
		require.Equal(t, 200, status, body)
	}
	p = reopen(t, p)
	for _, key := range keys {
		_, body := objectCall(t, p, "GET", "/b/"+key, "")
		require.Equal(t, "bytes of "+key, body)
	}
	status, _ := objectCall(t, p, "DELETE", "/b/dir/", "")
	require.Equal(t, 204, status)
	_, body := objectCall(t, p, "GET", "/b/dir/a", "")
	require.Equal(t, "bytes of dir/a", body)
}

func TestStartRemovesFilesWithoutAnObject(t *testing.T) {
	p := newTestProvider(t)
	objectCall(t, p, "PUT", "/b", "")
	objectCall(t, p, "PUT", "/b/k", "first")
	objectCall(t, p, "PUT", "/b/k", "second")
	objectCall(t, p, "PUT", "/b/gone", "x")
	objectCall(t, p, "DELETE", "/b/gone", "")
	dir := filepath.Join(p.fileStore.baseDir, objectsDir)
	files := func() int {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		return len(entries)
	}
	require.Equal(t, 1, files())

	require.NoError(t, os.WriteFile(filepath.Join(dir, "CRASHED"), []byte("partial"), 0o600))
	p = reopen(t, p)
	require.Equal(t, 1, files())
	_, body := objectCall(t, p, "GET", "/b/k", "")
	require.Equal(t, "second", body)
}

// olderObject turns key into an object as v1.5.0 and earlier stored it.
func olderObject(t *testing.T, p *S3Provider, bucket, key, body string) string {
	t.Helper()
	path := filepath.Join(p.fileStore.baseDir, defaultAccountID, bucket, key)
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	require.NoError(t, p.metaStore.PutObjectMeta(ObjectMeta{Bucket: bucket, Key: key, Size: int64(len(body)), AccountID: defaultAccountID}))
	return path
}

func TestOlderObjectsKeepWorking(t *testing.T) {
	p := newTestProvider(t)
	objectCall(t, p, "PUT", "/b", "")
	read := olderObject(t, p, "b", "photos/read", "read")
	replaced := olderObject(t, p, "b", "replaced", "old")
	deleted := olderObject(t, p, "b", "deleted", "old")
	p = reopen(t, p)

	_, body := objectCall(t, p, "GET", "/b/photos/read", "")
	require.Equal(t, "read", body)
	require.FileExists(t, read)

	status, _ := objectCall(t, p, "PUT", "/b/replaced", "new")
	require.Equal(t, 200, status)
	_, body = objectCall(t, p, "GET", "/b/replaced", "")
	require.Equal(t, "new", body)
	require.NoFileExists(t, replaced)

	status, _ = objectCall(t, p, "DELETE", "/b/deleted", "")
	require.Equal(t, 204, status)
	require.NoFileExists(t, deleted)
}

func TestRenameAnOlderObject(t *testing.T) {
	p, c := renameSetup(t)
	path := olderObject(t, p, directoryTestBucket, "older", "older bytes")
	require.Equal(t, 200, renameRun(t, p, renameHTTP(directoryTestBucket, "older", "moved", "", c)).StatusCode)
	require.Equal(t, "older bytes", storedObject(t, p, directoryTestBucket, "moved"))
	require.NoFileExists(t, path)
}

func TestANewBucketOrObjectStartsWithoutTheOldSettings(t *testing.T) {
	p := newTestProvider(t)
	const tags = `<Tagging><TagSet><Tag><Key>k</Key><Value>v</Value></Tag></TagSet></Tagging>`
	settings := map[string]string{
		"policy":       `{"Version":"2012-10-17","Statement":[]}`,
		"versioning":   `<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`,
		"cors":         `<CORSConfiguration><CORSRule><AllowedMethod>GET</AllowedMethod><AllowedOrigin>*</AllowedOrigin></CORSRule></CORSConfiguration>`,
		"tagging":      tags,
		"notification": `<NotificationConfiguration><QueueConfiguration><Queue>arn:aws:sqs:us-east-1:000000000000:q</Queue><Event>s3:ObjectCreated:*</Event></QueueConfiguration></NotificationConfiguration>`,
	}
	objectCall(t, p, "PUT", "/b", "")
	fresh := map[string]string{}
	for name, body := range settings {
		_, fresh[name] = objectCall(t, p, "GET", "/b?"+name, "")
		status, _ := objectCall(t, p, "PUT", "/b?"+name, body)
		require.Less(t, status, 300, name)
	}
	_, noUploads := objectCall(t, p, "GET", "/b?uploads", "")
	objectCall(t, p, "POST", "/b/part?uploads", "")

	// A deleted or replaced object takes its tags with it.
	objectCall(t, p, "PUT", "/b/k", "1")
	_, noTags := objectCall(t, p, "GET", "/b/k?tagging", "")
	for _, method := range []string{"PUT", "DELETE"} {
		objectCall(t, p, "PUT", "/b/k?tagging", tags)
		objectCall(t, p, method, "/b/k", "2")
		objectCall(t, p, "PUT", "/b/k", "3")
		_, after := objectCall(t, p, "GET", "/b/k?tagging", "")
		require.Equal(t, noTags, after, method)
	}
	objectCall(t, p, "DELETE", "/b/k", "")

	status, _ := objectCall(t, p, "DELETE", "/b", "")
	require.Equal(t, 204, status)
	objectCall(t, p, "PUT", "/b", "")
	for name, want := range fresh {
		_, after := objectCall(t, p, "GET", "/b?"+name, "")
		require.Equal(t, want, after, name)
	}
	_, uploads := objectCall(t, p, "GET", "/b?uploads", "")
	require.Equal(t, noUploads, uploads)
}
