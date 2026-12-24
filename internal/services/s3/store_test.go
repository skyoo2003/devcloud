// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFileStore_CreateAndDeleteBucketDir(t *testing.T) {
	store := NewFileStore(t.TempDir())
	err := store.CreateBucketDir("000000000000", "test-bucket")
	require.NoError(t, err)
	err = store.DeleteBucketDir("000000000000", "test-bucket")
	require.NoError(t, err)
}

func TestFileStore_BucketDirRejectsTraversal(t *testing.T) {
	store := NewFileStore(t.TempDir())

	assert.Error(t, store.CreateBucketDir("000000000000", ".."))
	assert.Error(t, store.DeleteBucketDir("000000000000", "."))
	assert.Error(t, store.CreateBucketDir("000000000000", "../escape"))
	assert.Error(t, store.CreateBucketDir("000000000000", "/abs"))
	assert.Error(t, store.DeleteBucketDir("..", "bucket"))
}

// Objects from v1.5.0 and earlier are found by their key, so the key must not lead out
// of the bucket.
func TestFileStore_OlderObjectsStayInTheirBucket(t *testing.T) {
	store := NewFileStore(t.TempDir())
	victim := filepath.Join(store.baseDir, "000000000000", "victim", "secret.txt")
	require.NoError(t, os.MkdirAll(filepath.Dir(victim), 0o755))
	require.NoError(t, os.WriteFile(victim, []byte("secret"), 0o600))

	for _, meta := range []ObjectMeta{
		{AccountID: "000000000000", Bucket: "attacker", Key: "../victim/secret.txt"},
		{AccountID: "111111111111", Bucket: "attacker", Key: "../../000000000000/victim/secret.txt"},
		{AccountID: "000000000000", Bucket: "../000000000000/victim", Key: "secret.txt"},
		{AccountID: "x/../000000000000", Bucket: "victim", Key: "secret.txt"},
		{AccountID: "000000000000", Bucket: "victim", Key: "secret.txt", File: "../000000000000/victim/secret.txt"},
	} {
		_, err := store.ReadObject(meta)
		assert.Error(t, err, meta)
		assert.Error(t, store.DeleteObject(meta), meta)
	}

	data, err := store.ReadObject(ObjectMeta{AccountID: "000000000000", Bucket: "victim", Key: "secret.txt"})
	require.NoError(t, err)
	assert.Equal(t, "secret", string(data))
}

func TestFileStore_MultipartOperations(t *testing.T) {
	store := NewFileStore(t.TempDir())
	uploadID := "0123456789abcdef0123456789abcdef"

	// Non-existent read
	data, existed, err := store.ReadMultipartPart(uploadID, 1)
	require.NoError(t, err)
	assert.False(t, existed)
	assert.Nil(t, data)

	// Write part atomically
	payload := []byte("part-1-content")
	require.NoError(t, store.WriteMultipartPartAtomic(uploadID, 1, payload))

	// Read back
	data, existed, err = store.ReadMultipartPart(uploadID, 1)
	require.NoError(t, err)
	assert.True(t, existed)
	assert.Equal(t, payload, data)

	// Delete part
	require.NoError(t, store.DeleteMultipartPart(uploadID, 1))
	data, existed, err = store.ReadMultipartPart(uploadID, 1)
	require.NoError(t, err)
	assert.False(t, existed)
	assert.Nil(t, data)

	// Traversal checks
	assert.Error(t, store.WriteMultipartPartAtomic("../escape", 1, payload))
	assert.Error(t, store.WriteMultipartPartAtomic("valid", 0, payload))
	_, _, err = store.ReadMultipartPart("..", 1)
	assert.Error(t, err)
}
