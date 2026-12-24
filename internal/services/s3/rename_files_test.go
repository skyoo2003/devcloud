// SPDX-License-Identifier: Apache-2.0
package s3

import (
	"encoding/xml"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// Keys have no hierarchy: "a" and "a/child" are unrelated objects.
func TestRenameBetweenParentAndChildKeys(t *testing.T) {
	p, c := renameSetup(t)
	require.Equal(t, 200, directoryCall(t, p, "PUT", "/"+directoryTestBucket+"/a", []byte("keep"), c).StatusCode)
	require.Equal(t, 200, renameRun(t, p, renameHTTP(directoryTestBucket, "a", "a/child", "", c)).StatusCode)
	require.Equal(t, []byte("keep"), directoryCall(t, p, "GET", "/"+directoryTestBucket+"/a/child", nil, c).Body)
	require.Equal(t, 200, renameRun(t, p, renameHTTP(directoryTestBucket, "a/child", "a", "", c)).StatusCode)
	require.Equal(t, []byte("keep"), directoryCall(t, p, "GET", "/"+directoryTestBucket+"/a", nil, c).Body)
	require.Equal(t, 404, directoryCall(t, p, "GET", "/"+directoryTestBucket+"/a/child", nil, c).StatusCode)
}

func TestRenameKeepsALargeObject(t *testing.T) {
	p, c := renameSetup(t)
	meta, err := p.metaStore.GetObjectMeta(directoryTestBucket, "source", defaultAccountID)
	require.NoError(t, err)
	path, err := p.fileStore.objectFile(*meta)
	require.NoError(t, err)
	size := int64(5*1024*1024*1024 + 1)
	require.NoError(t, os.Truncate(path, size))
	meta.Size = size
	require.NoError(t, p.metaStore.PutObjectMeta(*meta))
	require.Equal(t, 200, renameRun(t, p, renameHTTP(directoryTestBucket, "source", "sparse", "sparse", c)).StatusCode)
	after, err := p.metaStore.GetObjectMeta(directoryTestBucket, "sparse", defaultAccountID)
	require.NoError(t, err)
	path, err = p.fileStore.objectFile(*after)
	require.NoError(t, err)
	stat, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, size, stat.Size())
	require.Equal(t, meta.ETag, after.ETag)
	require.Equal(t, meta.LastModified, after.LastModified)
	var list struct {
		Contents []struct{ Key string } `xml:"Contents"`
	}
	require.NoError(t, xml.Unmarshal(directoryCall(t, p, "GET", "/"+directoryTestBucket+"?list-type=2", nil, c).Body, &list))
	require.NotEmpty(t, list.Contents)
}
