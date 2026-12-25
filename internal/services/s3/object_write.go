// SPDX-License-Identifier: Apache-2.0
package s3

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
)

// storeObjectWithMetadata writes the bytes to a new file and then points the
// object at it. The commit of the row is the only step that readers and a
// restart after a crash can see. The conditional headers of the request decide
// whether the write may happen. Caller holds objectMu.
func (p *S3Provider) storeObjectWithMetadata(meta ObjectMeta, data []byte, headers http.Header) error {
	if _, err := p.metaStore.GetBucketInfo(meta.Bucket, meta.AccountID); err != nil {
		return err
	}
	previous, err := p.metaStore.GetObjectMeta(meta.Bucket, meta.Key, meta.AccountID)
	if err != nil && !errors.Is(err, ErrObjectNotFound) {
		return err
	}
	if err := checkWriteConditions(headers, previous); err != nil {
		return err
	}
	if meta.File, err = p.fileStore.WriteObject(bytes.NewReader(data)); err != nil {
		return err
	}
	if err = p.metaStore.PutObjectMeta(meta); err != nil {
		return errors.Join(err, p.fileStore.DeleteObject(meta))
	}
	p.discardFile(previous)
	return nil
}

// removeObject deletes the object's row and then its bytes. Caller holds
// objectMu.
func (p *S3Provider) removeObject(bucket, key string) error {
	meta, err := p.metaStore.GetObjectMeta(bucket, key, defaultAccountID)
	if err != nil {
		return err
	}
	if err := p.metaStore.DeleteObjectMeta(bucket, key, defaultAccountID); err != nil {
		return err
	}
	p.discardFile(meta)
	return nil
}

// discardFile deletes bytes that no row refers to any more. The change is
// already committed, so a failure is not the caller's: the next start tries
// again.
func (p *S3Provider) discardFile(meta *ObjectMeta) {
	if meta == nil {
		return
	}
	if err := p.fileStore.DeleteObject(*meta); err != nil {
		slog.Warn("s3: could not delete unused object file", "bucket", meta.Bucket, "key", meta.Key, "error", err)
	}
}
